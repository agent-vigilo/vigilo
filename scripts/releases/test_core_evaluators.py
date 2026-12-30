"""Service-free release policy tests; no builds, network, tags, or publication."""
import io
import tarfile
import unittest
from unittest.mock import patch
from core_evaluators import collection_key, compare, release_notes


def evaluator_archive(path, manifest, wasm=None):
    with tarfile.open(path, "w:gz", format=tarfile.USTAR_FORMAT) as archive:
        info = tarfile.TarInfo("Vigilo.toml")
        info.size = len(manifest)
        archive.addfile(info, io.BytesIO(manifest))
        if wasm is not None:
            info = tarfile.TarInfo("evaluator.wasm")
            info.size = len(wasm)
            archive.addfile(info, io.BytesIO(wasm))


class ReleasePolicyTests(unittest.TestCase):
    def test_build_refuses_inconsistent_companion_verification(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from core_evaluators import build

        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "evaluators" / "sample"
            source.mkdir(parents=True)
            (source / "Vigilo.toml").touch()
            (source / "Cargo.toml").write_text('[package]\nname="sample"\nversion="1.0.0"\n')
            package = {"cases": {"inventory_blake3": "a" * 64}, "publication_id": "v1:" + "b" * 64}
            for verified in (dict(package, cases={}), dict(package, publication_id="v1:" + "c" * 64)):
                with self.subTest(verified=verified):
                    results = ["", "", json.dumps({"data": package}), json.dumps({"data": verified})]
                    with patch("core_evaluators.command", side_effect=results), patch("core_evaluators.describe"):
                        with self.assertRaisesRegex(ValueError, "changed before release"):
                            build(root, root, Path("vigilo"))

    def test_signing_checks_manifest_independently_of_prepared_catalog(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from core_evaluators import archive_summary, admit_cases

        with TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.tar.gz"
            manifest = ('format="vigilo/evaluator-package/v2"\n[package]\nname="fixture"\nversion="1.0.0"\n'
                        '[artifact]\npath="evaluator.wasm"\nblake3="' + 'c' * 64 + '"\n[wit]\n')
            evaluator_archive(path, manifest.encode() + b'[cases]\ninventory_bytes=1\n', b"component")
            with patch("core_evaluators.blake3_digest", return_value="c" * 64):
                _, cases = archive_summary(path, {})
            with self.assertRaisesRegex(ValueError, "metadata disagree"):
                admit_cases(path.parent, path.parent, {}, cases)
            evaluator_archive(path, b" " * (1024 * 1024 + 1))
            with self.assertRaisesRegex(ValueError, "bounded regular member"):
                archive_summary(path, {})

    def test_case_assets_are_rehashed_and_bound_to_exact_inventory_order(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from core_evaluators import admit_cases, asset_name, check_asset_budget

        # Model the checksum oracle without requiring a host binary.
        identities = {}

        def digest(data):
            return identities.setdefault(data, f"{len(identities):064x}")

        with TemporaryDirectory() as directory, patch(
            "core_evaluators.blake3_digest", side_effect=lambda p: digest(p.read_bytes())
        ):
            src = Path(directory)

            def asset(data):
                pin = dict(bytes=len(data), blake3=digest(data))
                (src / asset_name(pin)).write_bytes(data)
                return pin

            first, second = asset(b"case volume"), asset(b"media volume")
            raw = json.dumps([first, second]).encode()
            root = dict(pages=[dict(table="volumes", bytes=len(raw))])
            inventory = asset(json.dumps(root).encode() + b"\n" + raw)
            index = asset(bytes(17))
            summary = dict(inventory_bytes=inventory["bytes"], inventory_blake3=inventory["blake3"],
                           collections=[dict(case_count=1)])
            entry = dict(cases=dict(objects=[inventory, first, second], index=[index]))

            def admit(name):
                dest = src / name
                dest.mkdir()
                admit_cases(src, dest, entry, summary)
                return dest

            self.assertEqual(len(list(admit("ok").iterdir())), 4)
            check_asset_budget([entry] * 992)
            with self.assertRaisesRegex(ValueError, "1000"):
                check_asset_budget([entry] * 993)
            entry["cases"]["objects"] = [inventory, second, first]
            with self.assertRaisesRegex(ValueError, "reordered"):
                admit("wrong-order")
            entry["cases"]["objects"] = [inventory, first, second]
            (src / asset_name(first)).write_bytes(b"fake volume")
            with self.assertRaisesRegex(ValueError, "changed before signing"):
                admit("tampered")
            asset(b"case volume")
            (src / asset_name(index)).unlink()
            with self.assertRaisesRegex(ValueError, "missing"):
                admit("missing-index")

    def test_partial_draft_cannot_publish(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from core_evaluators import check_draft

        tag = "evaluators/2026.10.28.1"
        asset = dict(name="cases-fixture", size=3, state="uploaded")
        draft = dict(tag_name=tag, draft=True, assets=[asset])
        with TemporaryDirectory() as directory, patch("core_evaluators.releases", return_value=[draft]):
            output = Path(directory)
            (output / asset["name"]).write_bytes(b"abc")
            check_draft(tag, output)
            for assets in ([], [dict(asset, size=1)], [dict(asset, state="new")], [asset, asset]):
                draft["assets"] = assets
                with self.assertRaisesRegex(ValueError, "draft asset set"):
                    check_draft(tag, output)

    def test_signing_entry_point_preserves_checkout_cleanliness(self):
        import os
        from pathlib import Path
        import shutil
        import subprocess
        import sys
        from tempfile import TemporaryDirectory

        root = Path(__file__).resolve().parents[2]
        env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "PYTHONDONTWRITEBYTECODE",
                     "PYTHONPYCACHEPREFIX", "VIGILO_CORE_EVALUATOR_SIGNING_KEY"):
            env.pop(name, None)
        with TemporaryDirectory() as temporary:
            scratch = Path(temporary)
            checkout = scratch / "checkout"
            scripts = checkout / "scripts/releases"
            scripts.mkdir(parents=True)
            subprocess.run(["git", "init", "--quiet", "--template="], cwd=checkout, env=env, check=True)
            # The copied source files represent tracked inputs in this fixture.
            files = [".gitignore", "scripts/releases/core_evaluators.py", "scripts/releases/checksums.py"]
            exclude = checkout / ".git/info/exclude"
            exclude.parent.mkdir(exist_ok=True)
            exclude.write_text("".join(f"/{file}\n" for file in files))
            for file in files:
                shutil.copyfile(root / file, checkout / file)

            command = [sys.executable, str(scripts / "core_evaluators.py"),
                       "--prepared", str(scratch / "prepared"), "--output", str(scratch / "signed")]
            clean = subprocess.run(command, cwd=checkout, env=env, capture_output=True, text=True)
            self.assertNotEqual(clean.returncode, 0)
            self.assertIn("configure VIGILO_CORE_EVALUATOR_SIGNING_KEY", clean.stderr)

            (checkout / "unexpected-source.txt").touch()
            dirty = subprocess.run(command, cwd=checkout, env=env, capture_output=True, text=True)
            self.assertNotEqual(dirty.returncode, 0)
            self.assertIn("official evaluator releases require a clean source checkout", dirty.stderr)
            self.assertFalse((scratch / "signed").exists())

    def test_numeric_sequence(self):
        self.assertGreater(collection_key("2026.10.28.10"), collection_key("2026.10.28.2"))
        for invalid in ["latest", "2026.02.29.1", "2026.1.01.1", "2026.10.28.0", "2026.10.28.01"]:
            with self.assertRaises(ValueError):
                collection_key(invalid)

    def test_unchanged_is_not_a_release_and_changed_bytes_require_version(self):
        entry = dict(name="sentiment", version="0.1.0", archive_blake3="a")
        self.assertFalse(compare([entry], [dict(entry)]))
        self.assertTrue(compare([entry], []))
        self.assertTrue(compare([], [entry]))
        with self.assertRaisesRegex(ValueError, "version bump"):
            compare([dict(entry, archive_blake3="b")], [entry])
        self.assertTrue(compare([dict(entry, version="0.2.0", archive_blake3="b")], [entry]))
        with self.assertRaisesRegex(ValueError, "cannot decrease"):
            compare([dict(entry, version="0.0.9")], [entry])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            compare([entry, entry], [])

    def test_notes_list_added_updated_and_removed_versions(self):
        retained = dict(name="unchanged", version="1.0.0")
        previous = [retained, dict(name="updated", version="1.0.0"),
                    dict(name="removed", version="1.1.0")]
        current = [dict(name="added", version="2.0.0"), retained,
                   dict(name="updated", version="1.0.1")]
        notes = release_notes(compare(current, previous))
        self.assertIn("## Added\n\n- `vigilo/added:2.0.0`", notes)
        self.assertIn("## Updated\n\n- `vigilo/updated` from `1.0.0` to `1.0.1`", notes)
        self.assertIn("## Removed\n\n- `vigilo/removed:1.1.0`", notes)
        self.assertNotIn("vigilo/unchanged", notes)
        self.assertIn("versions are unchanged", release_notes(compare(current, current)))

    def test_matching_packages_reuse_only_a_trusted_complete_collection(self):
        import base64
        import json
        import subprocess
        import tempfile
        from pathlib import Path
        from checksums import BLAKE3SUMS
        from core_evaluators import FORMAT, REPO, SIGNATURE, SIGNATURE_TYPE, SIGNED_CATALOG, main, write_catalog

        entry = dict(name="sentiment", version="1.0.0", asset="sentiment-1.0.0.tar.gz",
                     archive_blake3="a" * 64, artifact_blake3="b" * 64, size_bytes=16, wit={})
        collection = "2026.10.28.1"
        release = dict(tag_name=f"evaluators/{collection}", draft=False, prerelease=False,
                       assets=[{"name": entry["asset"], "size": entry["size_bytes"]},
                               {"name": SIGNED_CATALOG}, {"name": SIGNATURE}, {"name": BLAKE3SUMS}])
        old_key = b"-----BEGIN PUBLIC KEY-----\nb2xk\n-----END PUBLIC KEY-----\n"
        new_key = b"-----BEGIN PUBLIC KEY-----\nbmV3\n-----END PUBLIC KEY-----\n"
        signed_body = (json.dumps(dict(format=FORMAT, collection=collection, source_commit="a" * 40,
                                      evaluators=[entry]), indent=2) + "\n").encode()
        release["assets"][1]["size"] = len(signed_body)
        raw_signature = b"s" * 4627

        def b64(value):
            return base64.urlsafe_b64encode(value).rstrip(b"=").decode()

        protected = b64(json.dumps({"alg": "ML-DSA-87", "typ": SIGNATURE_TYPE}).encode())
        jws = json.dumps({"protected": protected, "signature": b64(raw_signature)}) + "\n"
        signature_asset = next(asset for asset in release["assets"] if asset["name"] == SIGNATURE)
        signature_asset["size"] = len(jws)

        def verify(args, **_options):
            self.assertEqual(args[:4], ["openssl", "pkeyutl", "-verify", "-rawin"])
            self.assertEqual(Path(args[args.index("-sigfile") + 1]).read_bytes(), raw_signature)
            self.assertEqual(Path(args[args.index("-in") + 1]).read_bytes(),
                             f"{protected}.{b64(signed_body)}".encode())
            key = Path(args[args.index("-inkey") + 1]).read_bytes()
            self.assertIn(key, [old_key, new_key])
            return subprocess.CompletedProcess(args, 0 if key == old_key else 1)

        def prepare(_source, output):
            (output / entry["asset"]).write_bytes(b"verified archive")
            return [entry]

        def command(*args):
            if args[:2] == ("git", "status"):
                return ""
            if args[:3] == ("gh", "release", "download"):
                destination = Path(args[args.index("--dir") + 1])
                self.assertEqual(args[3], release["tag_name"])
                asset = args[args.index("--pattern") + 1]
                if asset == SIGNED_CATALOG:
                    (destination / asset).write_bytes(signed_body)
                else:
                    self.assertEqual(asset, SIGNATURE)
                    (destination / asset).write_text(jws)
                return ""
            if args[:2] == ("git", "rev-parse"):
                return "a" * 40
            if args[:3] in (("gh", "release", "create"), ("gh", "release", "upload"),
                            ("gh", "release", "edit")):
                return ""
            self.fail(f"unexpected release command {args[0:3]}")

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            license_path = root / "evaluators" / "LICENSE"
            license_path.parent.mkdir()
            license_path.write_text("fixture license")
            signer = root / "vigilo" / "trust" / "vigilo-evaluators-signer.pem"
            signer.parent.mkdir(parents=True)
            signer.write_bytes(old_key)
            script = root / "scripts" / "releases" / "core_evaluators.py"
            with patch("core_evaluators.__file__", str(script)), patch("core_evaluators.os.chdir"), patch(
                "core_evaluators.copy_prepared", side_effect=prepare
            ), patch("core_evaluators.releases", return_value=[release]), patch(
                "core_evaluators.command", side_effect=command
            ) as git, patch("core_evaluators.sign_catalog", return_value="fixture signature") as sign, patch(
                "core_evaluators.subprocess.run", side_effect=verify
            ), patch("builtins.print"
            ):
                def publish(output):
                    with patch("sys.argv", ["core_evaluators", "--prepared", temporary,
                                            "--output", str(root / output)]), patch.dict(
                        "core_evaluators.os.environ", {"VIGILO_CORE_EVALUATOR_SIGNING_KEY": "fixture"}
                    ):
                        return main()

                self.assertEqual(publish("out"), collection)
                sign.assert_not_called()

                signer.write_bytes(new_key)
                with self.assertRaisesRegex(ValueError, "signature"):
                    publish("untrusted")
                sign.assert_not_called()

                signer.write_bytes(new_key + old_key)
                self.assertEqual(publish("overlap"), collection)
                valid_jws = jws
                jws = jws.replace('"signature":', '"signature": "", "signature":')
                signature_asset["size"] = len(jws)
                with self.assertRaisesRegex(ValueError, "signature"):
                    publish("malformed-signature")
                sign.assert_not_called()

                # Only a verified baseline can justify a repair release.
                jws = valid_jws
                signature_asset["size"] = len(jws)
                release["assets"].pop()
                signed_collection = publish("signed")
                self.assertNotEqual(signed_collection, collection)
                sign.assert_called_once()
                manifest = (root / "signed" / SIGNED_CATALOG).read_bytes()
                self.assertEqual(sign.call_args.args[0], manifest)
                self.assertEqual(json.loads(manifest)["format"], FORMAT)
                self.assertEqual(json.loads(manifest)["evaluators"], [entry])
                self.assertEqual((root / "signed" / BLAKE3SUMS).read_text(),
                                 f'{"a" * 64}  {entry["asset"]}\n')
                self.assertFalse((root / "signed" / "catalog.json").exists())
                self.assertFalse((root / "signed" / "SHA256SUMS").exists())
                git.assert_any_call("gh", "release", "upload", f"evaluators/{signed_collection}",
                                    str(root / "signed" / BLAKE3SUMS), "--repo", REPO)
                git.assert_called_with("gh", "release", "edit", f"evaluators/{signed_collection}",
                                       "--repo", REPO, "--draft=false", "--latest=false")


class ArchiveCatalogTests(unittest.TestCase):
    def test_catalog_describes_exact_archive_without_extracting(self):
        from pathlib import Path
        import tempfile
        from core_evaluators import describe
        package = dict(name="test", version="0.1.0", artifact_blake3="content",
                       wit={"package": "vigilo:evaluator"}, files={"README.md": "digest"})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test-0.1.0.tar.gz"
            path.write_bytes(b"exact bytes from the verified packager")
            with patch("checksums.subprocess.check_output", return_value="a" * 64 + "\n") as b3sum:
                entry = describe(path, package)
            b3sum.assert_called_once_with(
                ["b3sum", "--no-mmap", "--no-names", "--", str(path)], text=True,
            )
            self.assertEqual(entry["size_bytes"], path.stat().st_size)
            self.assertEqual(entry["archive_blake3"], "a" * 64)
            self.assertEqual(entry["name"], "test")
            self.assertEqual(entry["artifact_blake3"], "content")
            self.assertEqual(list(Path(directory).iterdir()), [path])
            renamed = path.with_name("wrong.tar.gz")
            path.rename(renamed)
            with self.assertRaisesRegex(ValueError, "filename"):
                describe(renamed, package)

    def test_collection_checks_the_tracked_paths_reported_by_the_packager(self):
        import json
        from pathlib import Path
        import subprocess
        import tempfile
        from core_evaluators import build

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "evaluators" / "example"
            source.mkdir(parents=True)
            (source / "Vigilo.toml").touch()
            (source / "Cargo.toml").write_text('[package]\nname = "example"\nversion = "0.1.0"\n')
            archive = root / "example-0.1.0.tar.gz"
            archive.write_bytes(b"archive")
            description = json.dumps({"data": {
                "name": "example", "version": "0.1.0", "artifact_blake3": "content",
                "wit": {}, "files": {"README.md": "digest", "docs/data.json": "digest"},
            }})
            with patch("core_evaluators.command", side_effect=["", "", description, ""]) as command, \
                 patch("core_evaluators.blake3_digest", return_value="a" * 64):
                self.assertEqual(build(root, root, Path("vigilo"))[0]["asset"], archive.name)
                command.assert_called_with(
                    "git", "--literal-pathspecs", "ls-files", "--error-unmatch", "--",
                    str(Path("evaluators/example/README.md")),
                    str(Path("evaluators/example/docs/data.json")),
                )
            missing = subprocess.CalledProcessError(1, "git ls-files")
            with patch("core_evaluators.command", side_effect=["", "", description, missing]):
                with self.assertRaises(subprocess.CalledProcessError):
                    build(root, root, Path("vigilo"))

    def test_signing_job_rehashes_prepared_archives(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from core_evaluators import PREPARED_CATALOG, copy_prepared, describe, write_catalog

        with TemporaryDirectory() as directory:
            root = Path(directory)
            prepared, output, rejected = (root / name for name in ("prepared", "out", "rejected"))
            for path in (prepared, output, rejected):
                path.mkdir()
            archive = prepared / "fixture-1.0.0.tar.gz"
            manifest = ('format="vigilo/evaluator-package/v2"\n[package]\nname="fixture"\nversion="1.0.0"\n'
                        '[artifact]\npath="evaluator.wasm"\nblake3="' + 'c' * 64 + '"\n[wit]\n')
            evaluator_archive(archive, manifest.encode(), b"component")
            original = archive.read_bytes()

            def digest(path):
                if path.read_bytes() == b"component":
                    return "c" * 64
                return ("a" if path.read_bytes() == original else "b") * 64

            package = dict(name="fixture", version="1.0.0", artifact_blake3="c" * 64, wit={})
            with patch("core_evaluators.blake3_digest", side_effect=digest), patch(
                "core_evaluators.trusted_wit", return_value={}
            ):
                entry = describe(archive, package)
                write_catalog(prepared, PREPARED_CATALOG, "1970.01.01.1", [entry])
                self.assertEqual(copy_prepared(prepared, output), [entry])
                # Change only gzip mtime so the contents and CRC remain valid.
                archive.write_bytes(original[:4] + bytes([original[4] ^ 1]) + original[5:])
                with self.assertRaisesRegex(ValueError, "changed before signing"):
                    copy_prepared(prepared, rejected)


class LicensePackagingTests(unittest.TestCase):
    def test_crate_license_copies_match_their_component_license(self):
        from pathlib import Path
        import tomllib
        root = Path(__file__).resolve().parents[2]
        engine_license = (root / "LICENSE").read_bytes()
        evaluator_license = (root / "evaluators" / "LICENSE").read_bytes()
        workspace = tomllib.loads((root / "Cargo.toml").read_text())
        for member in workspace["workspace"]["members"]:
            with self.subTest(crate=member):
                crate = root / member
                package = tomllib.loads((crate / "Cargo.toml").read_text())["package"]
                # ABI fixtures are evaluators even when stored under host tests.
                is_fixture = package.get("metadata", {}).get("vigilo", {}).get("abi-fixture") is True
                is_evaluator = member.startswith("evaluators/") or is_fixture
                license_text = evaluator_license if is_evaluator else engine_license
                self.assertEqual((crate / "LICENSE").read_bytes(), license_text)
                self.assertEqual(package["license"], "Apache-2.0" if is_evaluator else "FSL-1.1-ALv2")
                self.assertNotIn("license-file", package)

        self.assertEqual((root / "vigilo/wit/LICENSE").read_bytes(), evaluator_license)


    def test_collection_release_carries_evaluator_license(self):
        import contextlib
        import io
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from core_evaluators import main

        root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "collection"
            with patch("sys.argv", ["core_evaluators", "--prepare-only", "--output", str(output)]), \
                 patch("core_evaluators.build", return_value=[]), \
                 contextlib.redirect_stdout(io.StringIO()):
                main()
            self.assertEqual((output / "LICENSE").read_bytes(),
                             (root / "evaluators/LICENSE").read_bytes())
            self.assertNotEqual((output / "LICENSE").read_bytes(),
                                (root / "LICENSE").read_bytes())


if __name__ == "__main__":
    unittest.main()
