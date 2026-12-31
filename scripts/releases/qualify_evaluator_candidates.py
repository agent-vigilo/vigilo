"""Local-only qualification with b3sum, Rust and disposable OpenSSL ML-DSA-87 keys."""
import base64
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

import core_evaluators as release
import evaluator_candidates as candidates
import mirror_fixture
from verifier_fixture import FIXTURES, build_verifier, package_fixture

SAMPLE = "vigilo/sample:1.0.0"
NATIVE = "vigilo/sentiment-basic-en:0.2.0"


def fixture(name):
    return (FIXTURES / name).read_bytes()


def keypair():
    key = subprocess.check_output(["openssl", "genpkey", "-algorithm", "ML-DSA-87"])
    public = subprocess.check_output(["openssl", "pkey", "-pubout"], input=key)
    return key.decode(), public


class CandidateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_verifier()
        cls.secret, cls.public = keypair()
        cls.rotated, cls.next_key = keypair()

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        vectors = json.loads(fixture("vectors.json"))
        self.keys = b"".join(("-----BEGIN PUBLIC KEY-----\n" + k["der"]
                              + "\n-----END PUBLIC KEY-----\n").encode() for k in vectors["keys"])
        for name, encoded in vectors["files"].items():
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(base64.b64decode(encoded, validate=True))
        sample = self.root / "sample.tar.gz"
        sample.write_bytes(package_fixture()[1])
        self.originals = {SAMPLE: (fixture("historical.json"), fixture("historical.jws"))}
        self.initial = {SAMPLE: candidates.Input(sample, "a" * 40)}
        self.inputs = {**self.initial, NATIVE: candidates.Input(self.root / "package.tar.gz", "b" * 40)}
        self.seed = {SAMPLE: json.loads(fixture("sample.json"))["versions"][0]["proof"]}
        self.store = candidates.Workspace(self.root / "store", self.keys + self.public,
                                          self.keys + self.public, self.seed)

    def initial_head(self):
        return self.store.publish(self.initial, self.originals, self.secret, self.secret)

    def test_missing_original_cannot_be_replaced_with_a_new_signature(self):
        with self.assertRaisesRegex(ValueError, "missing release history"):
            self.store.publish(self.initial, {}, self.secret, self.secret)
        self.assertIsNone(self.store.head())

    def test_frozen_bytes_and_signers(self):
        def frozen(body, purpose, key):
            name = "record" if purpose == "record" else ("genesis" if json.loads(body)["generation"] == 1 else "current")
            self.assertEqual(body, fixture(name + ".json"))
            return fixture(name + ".jws")
        with patch.object(candidates, "sign", side_effect=frozen):
            self.initial_head()
            token = self.store.publish(self.inputs, self.originals, None, None)
        self.assertEqual(token, json.loads(fixture("vectors.json"))["directories"]["current"]["pin"])
        _, history = self.store.history(self.store.head())
        for ref, name in [(NATIVE, "sentiment-basic-en"), (SAMPLE, "sample")]:
            self.assertEqual(history[ref], json.loads(fixture(name + ".json"))["versions"][0])

        mirror = mirror_fixture.mirror(self.store, self.inputs[NATIVE].archive)
        self.assertEqual(mirror, json.loads(fixture("mirror.json")))

    def test_repository_names_preserve_exact_identity(self):
        names = ["Sample", "sample", "SAMPLE", "a_b", "a-b", "A" * 4083]
        paths = {mirror_fixture.repository(name) for name in names}
        self.assertEqual(len(paths), len(names))
        for path in paths:
            self.assertRegex(path, r"^evaluator-[a-f0-9]{64}$")
        for bad in ("", "a/b", ".", "..", "å"):
            with self.assertRaises(ValueError):
                mirror_fixture.repository(bad)

    def test_retry_after_interruption_and_rotation(self):
        self.initial_head()
        old = self.store.head()
        with patch.object(self.store, "promote", side_effect=InterruptedError), self.assertRaises(InterruptedError):
            self.store.publish(self.inputs, self.originals, self.secret, self.secret)
        self.assertEqual(self.store.head(), old)
        rotated = candidates.Workspace(self.store.root, self.keys + self.public + self.next_key,
                                       self.public + self.next_key, self.seed)
        with patch.object(candidates, "sign", side_effect=AssertionError("unexpected re-sign")):
            token = rotated.publish(self.inputs, self.originals, None, None)
            self.assertEqual(token, rotated.publish(self.inputs, self.originals, None, None))
        _, rows = rotated.history(rotated.head())
        updated = dict(self.inputs)
        updated[NATIVE] = replace(updated[NATIVE], state="deprecated")
        rotated.publish(updated, self.originals, self.rotated, self.rotated)
        head = rotated.head()
        root, newer = rotated.history(head)
        self.assertEqual(root["generation"], 3)
        self.assertEqual(newer[NATIVE]["proof"], rows[NATIVE]["proof"])
        self.assertEqual(newer[SAMPLE], rows[SAMPLE])
        revoked = candidates.Workspace(self.store.root, self.keys + self.next_key, self.next_key, self.seed)
        with self.assertRaisesRegex(ValueError, "trusted key"):
            revoked.publish(updated, self.originals, self.rotated, self.rotated)
        self.assertEqual(rotated.head(), head)

    def test_conflicts_missing_history_and_corruption_leave_head_intact(self):
        self.store.publish(self.inputs, self.originals, self.secret, self.secret)
        before = self.store.head()
        with self.assertRaisesRegex(ValueError, "missing release history"):
            self.initial_head()
        with self.assertRaisesRegex(ValueError, "immutable release differs"):
            self.store.publish({**self.inputs, NATIVE: replace(self.inputs[NATIVE], source_commit="d" * 40)},
                               self.originals, self.secret, self.secret)
        body, signature = self.originals[SAMPLE]
        with self.assertRaises(ValueError):
            self.store.publish(self.inputs, {SAMPLE: (body, signature[:-1])}, self.secret, self.secret)
        digest = json.loads(before[1])["names"][0]["history"][0]["page"]["blake3"]
        (self.store.blobs / digest).unlink()
        with self.assertRaisesRegex(ValueError, "missing history page"):
            self.store.publish(self.inputs, self.originals, self.secret, self.secret)
        self.assertEqual(self.store.head(), before)

    def test_competing_promotions(self):
        self.initial_head()
        barrier = threading.Barrier(2, timeout=60)
        promote = self.store.promote

        def race(*args):
            barrier.wait()
            return promote(*args)

        def attempt(state):
            try:
                return self.store.publish({**self.inputs, NATIVE: replace(self.inputs[NATIVE], state=state)},
                                          self.originals, self.secret, self.secret)
            except ValueError as err:
                return str(err)

        with patch.object(self.store, "promote", side_effect=race), ThreadPoolExecutor(2) as pool:
            outcomes = list(pool.map(attempt, ["active", "deprecated"]))
        self.assertCountEqual(outcomes, [self.store.head()[0], "competing directory promotion"])
        root, rows = self.store.history(self.store.head())
        self.assertEqual(root["generation"], 2)
        self.assertEqual(set(rows), set(self.inputs))

    def test_identical_concurrent_promotions_converge(self):
        self.initial_head()
        barrier = threading.Barrier(2, timeout=60)
        promote = self.store.promote

        def race(*args):
            barrier.wait()
            return promote(*args)

        with patch.object(self.store, "promote", side_effect=race), ThreadPoolExecutor(2) as pool:
            attempts = [pool.submit(self.store.publish, self.inputs, self.originals,
                                    self.secret, self.secret) for _ in range(2)]
            tokens = [attempt.result() for attempt in attempts]
        self.assertEqual(tokens, [self.store.head()[0]] * 2)

    def test_repacked_archive_cannot_replace_original_under_same_id(self):
        self.store.publish(self.inputs, self.originals, self.secret, self.secret)
        before = self.store.head()
        path = self.inputs[NATIVE].archive
        archive = bytearray(path.read_bytes())
        archive[4] ^= 1
        path.write_bytes(archive)
        self.assertEqual(release.verify_release("inspect", path)["publication_id"],
                         json.loads(fixture("record.json"))["publication_id"])
        with self.assertRaisesRegex(ValueError, "immutable release differs"):
            self.store.publish(self.inputs, self.originals, self.secret, self.secret)
        self.assertEqual(before, self.store.head())

    def test_preparer_cannot_replace_index_and_update_digest(self):
        source = self.inputs[NATIVE].archive
        entry = json.loads(fixture("record.json"))
        index = self.root / "index"
        verified = release.verify_release("replay", source, index)
        cases = release.prepare_cases(source, verified, index)
        archive = source.rename(self.root / "sentiment-basic-en-0.2.0.tar.gz")
        metadata = dict(release.describe(archive, verified), cases=cases)

        def admit(name):
            release.write_catalog(self.root, release.PREPARED_CATALOG, "1970.01.01.1", [metadata])
            output = self.root / name
            output.mkdir()
            return release.copy_prepared(self.root, output)

        self.assertEqual(admit("valid"), [metadata])
        self.assertEqual(verified["publication_id"], entry["publication_id"])
        forged = bytes(17)
        cases["index"] = [candidates.pin(forged)]
        (self.root / release.asset_name(cases["index"][0])).write_bytes(forged)
        with self.assertRaisesRegex(ValueError, "regenerated case index differs"):
            admit("invalid")

    def test_page_boundaries(self):
        names = [dict(name=f"name-{n:04}") for n in range(251)]
        self.assertEqual(len(candidates.layout(names[:100], 1, None)[0]["names"]), 100)
        for count, expected in [(101, [51]), (250, [200]), (251, [200, 1])]:
            root, _ = candidates.layout(names[:count], 1, None)
            self.assertEqual([p["count"] for p in root["pages"]], expected)
        versions = [dict(version=f"0.0.{i}") for i in reversed(range(201))]
        chunk = candidates.pages(versions[1:], "version", "sample")
        self.assertEqual(candidates.pages(versions, "version", "sample")[1:], chunk)
        for count, expected in [(256, [256]), (257, [256, 1]), (995, [256, 256, 256, 227])]:
            groups = candidates.groups("objects", [candidates.pin(b"x")] * count)
            self.assertEqual([g["count"] for g, _ in groups], expected)


if __name__ == "__main__":
    unittest.main()
