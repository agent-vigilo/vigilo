"""Local publisher admission tests. No signing keys or release writes."""
import gzip
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

import core_evaluators as publisher
from verifier_fixture import package_fixture


def package(name, version, digest):
    return dict(name=name, version=version, asset=f"{name}-{version}.tar.gz",
                archive_blake3=digest * 64, size_bytes=10, artifact_blake3="f" * 64, wit={})


class SigningReached(AssertionError):
    """Stop at the signing boundary without generating a signature."""


class PublicationHistoryTests(unittest.TestCase):
    def publish(self, history, candidate, *, untrusted=None):
        """Exercise release selection with complete snapshots in chronological order."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "evaluators").mkdir()
            (root / "evaluators/LICENSE").write_bytes(b"license")
            keys = root / "vigilo/trust/vigilo-evaluators-signer.pem"
            keys.parent.mkdir(parents=True)
            keys.write_bytes(b"fixture key")
            releases, downloads = [], {}
            for number, entries in enumerate(history, 1):
                collection = f"2026.01.01.{number}"
                tag = f"evaluators/{collection}"
                body = json.dumps(dict(format=publisher.FORMAT, collection=collection,
                                       source_commit="a" * 40, evaluators=entries)).encode()
                downloads[tag] = {publisher.SIGNED_CATALOG: body,
                                  publisher.SIGNATURE: b"signature:" + body,
                                  publisher.BLAKE3SUMS: b"checksums"}
                assets = [dict(name=k, size=len(v)) for k, v in downloads[tag].items()]
                assets.extend(dict(name=e["asset"], size=e["size_bytes"]) for e in entries)
                releases.append(dict(tag_name=tag, draft=False, prerelease=False, assets=assets))

            def command(*args):
                if args[:2] == ("git", "status"):
                    return ""
                if args[:2] == ("git", "rev-parse"):
                    return "b" * 40
                if args[:3] == ("gh", "release", "download"):
                    asset = args[args.index("--pattern") + 1]
                    path = Path(args[args.index("--dir") + 1]) / asset
                    path.write_bytes(downloads[args[3]][asset])
                    return ""
                self.fail(f"unexpected command before admission: {args[:3]}")

            def verify(body, signature, public_keys):
                self.assertEqual(public_keys, keys.read_bytes())
                self.assertEqual(signature, b"signature:" + body)
                return body != downloads[untrusted][publisher.SIGNED_CATALOG] if untrusted else True

            def sign(*args):
                raise SigningReached("candidate reached signing")

            argv = ["core_evaluators", "--prepared", temporary, "--output", str(root / "out")]
            with (
                patch("sys.argv", argv),
                patch.dict(publisher.os.environ, {publisher.SIGNING_SECRET: "fixture"}),
                patch.object(publisher, "__file__", str(root / "scripts/releases/core_evaluators.py")),
                patch.object(publisher.os, "chdir"),
                patch.object(publisher, "command", side_effect=command),
                patch.object(publisher, "copy_prepared", return_value=candidate),
                patch.object(publisher, "releases", return_value=releases[::-1]),
                patch.object(publisher, "verify_catalog_signature", side_effect=verify),
                patch.object(publisher, "sign_catalog", side_effect=sign),
                patch("builtins.print"),
            ):
                return publisher.main()

    def test_verified_unchanged_snapshot_is_reusable(self):
        entry = package("sample", "1.0.0", "a")
        self.assertEqual(self.publish([[entry]], [entry]), "2026.01.01.1")

    def test_history_is_ordered_numerically_and_independent_of_listing_order(self):
        entries = [package("sample", f"1.0.{i}", "a") for i in range(10)]
        self.assertEqual(self.publish([[e] for e in entries], [entries[-1]]), "2026.01.01.10")

    def test_signed_catalog_must_match_its_tag_and_have_unique_fields(self):
        body = json.dumps(dict(format=publisher.FORMAT, collection="2026.01.01.1",
                               evaluators=[package("sample", "1.0.0", "a")])).encode()
        for data, message in [(body, "identity"), (b'{"format":"other",' + body[1:], "duplicate")]:
            files = {publisher.SIGNED_CATALOG: data, publisher.SIGNATURE: b"proof"}
            assets = {k: dict(size=len(v)) for k, v in files.items()}

            def download(*args):
                name = args[args.index("--pattern") + 1]
                (Path(args[args.index("--dir") + 1]) / name).write_bytes(files[name])

            with self.subTest(message=message), patch.object(publisher, "command", side_effect=download), patch.object(
                publisher, "verify_catalog_signature", return_value=True
            ), self.assertRaisesRegex(ValueError, message):
                publisher.authenticated_catalog("evaluators/2026.01.01.2", assets, b"fixture")

    def test_missing_or_oversized_proofs_are_never_trusted(self):
        tag = "evaluators/2026.01.01.1"
        for size in [0, publisher.MAX_SIGNATURE_BYTES + 1]:
            with self.subTest(size=size), patch.object(publisher, "command") as command:
                def download(*args):
                    name = args[args.index("--pattern") + 1]
                    self.assertEqual(name, publisher.SIGNED_CATALOG)
                    (Path(args[args.index("--dir") + 1]) / name).write_bytes(b"{}")
                command.side_effect = download
                assets = {publisher.SIGNED_CATALOG: dict(size=2), publisher.SIGNATURE: dict(size=size)}
                with self.assertRaisesRegex(ValueError, "jws"):
                    publisher.authenticated_catalog(tag, assets, b"fixture")

    def test_trusted_version_increase_can_reach_signing(self):
        old = package("sample", "1.0.0", "a")
        new = package("sample", "1.0.1", "b")
        with self.assertRaises(SigningReached):
            self.publish([[old]], [new])

    def test_changed_archive_requires_a_new_version_even_after_removal(self):
        original = package("sample", "1.0.0", "a")
        changed = dict(original, archive_blake3="b" * 64)
        other = package("other", "1.0.0", "c")
        for removed in (False, True):
            with self.subTest(removed=removed):
                history = [[original, other]]
                if removed:
                    history.append([other])
                with self.assertRaisesRegex(ValueError, "version|immutable|conflict"):
                    self.publish(history, [changed, other])

    def test_missing_history_cannot_authorize_a_fresh_start(self):
        with self.assertRaisesRegex(ValueError, "history|baseline"):
            self.publish([], [package("sample", "1.0.0", "a")])

    def test_older_invalid_signature_blocks_even_an_unchanged_latest_snapshot(self):
        old = package("sample", "1.0.0", "a")
        new = package("sample", "1.0.1", "b")
        with self.assertRaisesRegex(ValueError, "signature"):
            self.publish([[old], [new]], [new], untrusted="evaluators/2026.01.01.1")

    def test_reintroduction_allows_exact_bytes_or_an_increase_only(self):
        original = package("sample", "1.0.10", "a")
        other = package("other", "1.0.0", "c")
        history = [[original], [other]]
        for allowed in [original, package("sample", "1.0.11", "b")]:
            with self.subTest(allowed=allowed), self.assertRaises(SigningReached):
                self.publish(history, [allowed])
        with self.assertRaisesRegex(ValueError, "decrease"):
            self.publish(history, [package("sample", "1.0.9", "b")])

    def test_conflicting_history_cannot_be_hidden_by_later_releases(self):
        entry = package("sample", "1.0.0", "a")
        current = package("sample", "2.0.0", "c")
        for invalid in [[entry, entry], [dict(entry, artifact_blake3="b" * 64)],
                        [dict(entry, wit={"world": "changed"})]]:
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "duplicate|version|conflict"):
                self.publish([[entry], invalid, [current]], [current])

    def test_changed_release_requires_an_authenticated_baseline(self):
        old = package("sample", "1.0.0", "a")
        new = package("sample", "1.0.1", "b")
        for candidate in [new, dict(old, archive_blake3="d" * 64)]:
            with self.subTest(candidate=candidate), self.assertRaisesRegex(ValueError, "signature|trust|authentic"):
                self.publish([[old]], [candidate], untrusted="evaluators/2026.01.01.1")


class PreparedMetadataTests(unittest.TestCase):
    def test_clean_signer_requires_its_own_verifier_before_admitting_build_output(self):
        entry, data = package_fixture()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            prepared = root / "prepared"
            prepared.mkdir()
            (prepared / entry["asset"]).write_bytes(data)
            publisher.write_catalog(prepared, publisher.PREPARED_CATALOG, "1970.01.01.1", [entry])
            # The prepared files alone cannot supply the signing job's verifier.
            checkout = root / "clean/scripts/releases/core_evaluators.py"
            with patch.object(publisher, "trusted_wit", return_value=entry["wit"]):
                failed = root / "failed"
                failed.mkdir()
                with patch.object(publisher, "__file__", str(checkout)), self.assertRaisesRegex(
                    ValueError, "missing trusted release verifier"
                ):
                    publisher.copy_prepared(prepared, failed)
                retry = root / "retry"
                retry.mkdir()
                self.assertEqual(publisher.copy_prepared(prepared, retry), [entry])

    def test_catalog_cannot_override_the_archived_artifact_digest(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            entry, data = package_fixture()
            archive = root / entry["asset"]
            archive.write_bytes(data)
            wasm = b"\x00asm\x0d\x00\x01\x00"
            with patch.object(publisher, "trusted_wit", return_value=entry["wit"]):
                def admit(directory, metadata):
                    output = root / directory
                    output.mkdir()
                    publisher.write_catalog(root, publisher.PREPARED_CATALOG, "1970.01.01.1", [metadata])
                    return publisher.copy_prepared(root, output)

                self.assertEqual(admit("original", entry), [entry])
                with self.assertRaisesRegex(ValueError, "artifact|digest|metadata|changed before signing"):
                    admit("modified", dict(entry, artifact_blake3="b" * 64))

                with self.assertRaisesRegex(ValueError, "metadata|changed before signing|wit"):
                    admit("forged-wit", dict(entry, wit={"world": "other"}))
                with self.assertRaisesRegex(ValueError, "identity|manifest|metadata"):
                    renamed = root / "other-1.0.0.tar.gz"
                    renamed.write_bytes(archive.read_bytes())
                    admit("renamed", dict(entry, name="other", asset=renamed.name))

                # Reject each specific inner defect before comparing the outer pin.
                original = gzip.decompress(archive.read_bytes())
                with tarfile.open(archive, "r:gz") as tar:
                    end = tar.getmember("README.md").offset_data + tarfile.BLOCKSIZE
                altered = wasm[:-1] + b"\x01"
                for name, raw, error in [
                    ("component", original.replace(wasm, altered, 1), "artifact hash mismatch"),
                    ("shadow", original[:end] + original, "trailer"),
                ]:
                    with self.subTest(name=name):
                        archive.write_bytes(gzip.compress(raw))
                        with self.assertRaisesRegex(ValueError, error):
                            admit(name, dict(entry, archive_blake3="e" * 64, size_bytes=archive.stat().st_size))

                archive.write_bytes(gzip.compress(original))
                with self.assertRaisesRegex(ValueError, "WIT"):
                    publisher.archive_summary(archive, {"world": "expected"})
