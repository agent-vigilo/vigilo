"""Offline signing-boundary checks using the Rust verifier's frozen package bytes."""

import base64
import gzip
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import core_evaluators as publisher
from verifier_fixture import FIXTURES, build_verifier



class DistributionAdmissionTests(unittest.TestCase):
    def setUp(self):
        build_verifier()
        vectors = json.loads((FIXTURES / "vectors.json").read_bytes())
        self.record = json.loads((FIXTURES / "record.json").read_bytes())
        self.archive = base64.b64decode(vectors["files"]["package.tar.gz"], validate=True)
        self.wasm = bytes.fromhex("0061736d0d000100")
        self.assertEqual(len(self.archive), self.record["archive"]["bytes"])
        self.assertEqual(len(self.wasm), self.record["artifact"]["bytes"])

    def inspect(self, data):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sentiment-basic-en-0.2.0.tar.gz"
            path.write_bytes(data)
            return publisher.archive_summary(path, self.record["wit"])

    def test_archive_binds_the_expected_wit_component_and_case_inventory(self):
        package, cases = self.inspect(self.archive)
        self.assertEqual(f'vigilo/{package["name"]}:{package["version"]}', self.record["evaluator_ref"])
        self.assertEqual(package["artifact_blake3"], self.record["artifact"]["blake3"])
        self.assertEqual(package["wit"], self.record["wit"])
        self.assertEqual(package["archive_blake3"], self.record["archive"]["blake3"])
        self.assertEqual(package["archive_bytes"], len(self.archive))
        self.assertEqual(package["artifact_bytes"], len(self.wasm))
        self.assertIn("README.md", package["files"])
        self.assertEqual(cases, self.record["cases"]["summary"])

    def test_verifier_uses_checkout_and_receives_no_signing_credentials(self):
        with patch.dict(os.environ, {publisher.SIGNING_SECRET: "fixture", "GH_TOKEN": "fixture"}), patch.object(
                publisher.subprocess, "run", wraps=publisher.subprocess.run) as run:
            self.inspect(self.archive)
        args, kwargs = run.call_args
        self.assertEqual(args[0][0].parent, FIXTURES.parents[3] / "target/debug/examples")
        self.assertNotIn(publisher.SIGNING_SECRET, kwargs["env"])
        self.assertNotIn("GH_TOKEN", kwargs["env"])

    def test_signer_derives_content_id_without_prepared_metadata(self):
        package, _ = self.inspect(self.archive)
        self.assertEqual(package.get("publication_id"), self.record["publication_id"])

    def test_prepared_archive_cannot_hide_edited_documentation_with_a_new_digest(self):
        vectors = json.loads((FIXTURES / "vectors.json").read_bytes())
        entry = json.loads((FIXTURES / "historical.json").read_bytes())["evaluators"][0]
        original = base64.b64decode(vectors["historical_archive"], validate=True)
        changed = vectors["changed_documentation"]
        edited = base64.b64decode(changed["archive"], validate=True)
        raw = gzip.decompress(original)
        self.assertEqual(raw.count(b"# Example\n"), 1)
        self.assertEqual(gzip.decompress(edited), raw.replace(b"# Example\n", b"# Changed\n"))
        digests = {original: entry["archive_blake3"], edited: changed["blake3"]}

        def admit(data):
            with tempfile.TemporaryDirectory() as tmp, patch.object(
                    publisher, "trusted_wit", return_value=entry["wit"]):
                root = Path(tmp)
                (root / entry["asset"]).write_bytes(data)
                metadata = dict(entry, archive_blake3=digests[data], size_bytes=len(data))
                publisher.write_catalog(root, publisher.PREPARED_CATALOG, "1970.01.01.1", [metadata])
                output = root / "out"
                output.mkdir()
                return publisher.copy_prepared(root, output)

        self.assertEqual(admit(original)[0]["archive_blake3"], entry["archive_blake3"])
        with self.assertRaisesRegex(ValueError, "file|digest|README|documentation"):
            admit(edited)


class DirectoryVectorTests(unittest.TestCase):
    """Cross-check the frozen inputs and outcomes before a head store exists."""

    def test_checkpoint_oracle_uses_exact_signed_predecessors(self):
        proofs = json.loads((FIXTURES / "vectors.json").read_bytes())["directories"]
        roots = {name: json.loads((FIXTURES / f"{name}.json").read_bytes()) for name in proofs}

        def classify(head, mode, chain):
            if mode == "pinned":
                return "historical", head
            if head is None:
                return "establish", chain[0]
            previous = head
            for name in chain:
                delta = roots[name]["generation"] - roots[previous]["generation"]
                prior = proofs[previous]["body"]["blake3"]
                if delta < 0:
                    return "rollback", head
                if delta == 0:
                    return ("replay" if proofs[name]["body"]["blake3"] == prior else "fork"), head
                if delta != 1:
                    return "gap", head
                if roots[name]["previous"] != prior:
                    return "disconnected", head
                previous = name
            return "advance", previous

        cases = json.loads((FIXTURES / "checkpoints.json").read_bytes())
        self.assertEqual(len(cases), 10)
        for case in cases:
            with self.subTest(case=case):
                self.assertEqual(classify(case["head"], case["mode"], case["chain"]),
                                 (case["result"], case["after"]))

    def test_snapshot_selector_commits_to_both_digests_in_wire_order(self):
        proofs = json.loads((FIXTURES / "vectors.json").read_bytes())["directories"]
        for name, proof in proofs.items():
            with self.subTest(name=name):
                manifest = bytes.fromhex(proof["manifest"]["digest"].removeprefix("sha256:"))
                root = bytes.fromhex(proof["body"]["blake3"])
                encoded = base64.urlsafe_b64encode(manifest + root).rstrip(b"=").decode("ascii")
                self.assertEqual(len(encoded), 86)
                self.assertEqual(proof["pin"], "v1." + encoded)
