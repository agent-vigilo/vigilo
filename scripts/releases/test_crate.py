"""Service-free checks for the crate release identity boundary."""
import hashlib
import json
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from crate import validate_tag
from package_identity import qualify, standalone_archives
from verify_package import main as verify_package, verify


class CrateReleaseTests(unittest.TestCase):
    def test_exact_release_and_prerelease_versions(self):
        for version in ["0.1.0", "1.2.3", "0.2.0-beta.1"]:
            self.assertEqual(validate_tag(dict(name="vigilo", version=version),
                                          f"v{version}"), version)

    def test_wrong_version_and_other_release_families_fail(self):
        package = dict(name="vigilo", version="0.1.0")
        for tag in ["v0.2.0", "vigilo/v0.1.0", "0.1.0",
                    "evaluators/2026.10.29.1", "v0.1.0\n", ""]:
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                validate_tag(package, tag)

    def test_only_vigilo_with_an_explicit_version_can_be_published(self):
        for package in [dict(name="xtask", version="0.1.0"),
                        dict(name="sentiment-basic-en", version="0.1.0"),
                        dict(name="vigilo"), dict(name="vigilo", version=""),
                        dict(name="vigilo", version={"workspace": True})]:
            with self.subTest(package=package), self.assertRaises(ValueError):
                validate_tag(package, "v0.1.0")

    def test_release_verifier_writes_the_verified_archive_checksum(self):
        with TemporaryDirectory() as temporary:
            artifact = Path(temporary) / "vigilo-0.1.0.crate"
            contents = b"verified archive bytes"
            artifact.write_bytes(contents)
            checksum = Path(temporary) / "checksum"
            blake3sums = Path(temporary) / "BLAKE3SUMS"

            with patch("verify_package.verify", return_value=artifact), patch(
                "sys.argv", ["verify_package.py", "--checksum-output", str(checksum),
                             "--blake3-sums-output", str(blake3sums)]
            ), patch("checksums.subprocess.check_output", return_value="a" * 64 + "\n") as b3sum:
                verify_package()

            self.assertEqual(checksum.read_text().strip(), hashlib.sha256(contents).hexdigest())
            self.assertEqual(blake3sums.read_text(), f'{"a" * 64}  {artifact.name}\n')
            b3sum.assert_called_once_with(
                ["b3sum", "--no-mmap", "--no-names", "--", str(artifact)], text=True
            )

    def test_invalid_blake3_output_cannot_be_published(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            checksum = root / "BLAKE3SUMS"
            with patch("verify_package.verify", return_value=root / "vigilo-0.1.0.crate"), patch(
                "sys.argv", ["verify_package.py", "--blake3-sums-output", str(checksum)]
            ), patch("checksums.subprocess.check_output", return_value="invalid\n"):
                with self.assertRaisesRegex(ValueError, "invalid BLAKE3-256 checksum"):
                    verify_package()
            self.assertFalse(checksum.exists())

    def test_release_verifier_builds_cli_from_packaged_sources(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            # Windows temporary directories can use a different spelling from the resolved path.
            root = root / ".." / root.name
            manifest = root / "vigilo" / "Cargo.toml"
            manifest.parent.mkdir()
            manifest.write_text('[package]\nname = "vigilo"\nversion = "1.0.0"\n')
            package_dir = root / "target" / "package"
            package_dir.mkdir(parents=True)
            archive = package_dir / "vigilo-1.0.0.crate"
            trust = manifest.parent / "trust"
            trust.mkdir()
            for name in ("vigilo-directory-signer.pem", "vigilo-evaluators-signer.pem"):
                (trust / name).write_bytes(name.encode())
            with tarfile.open(archive, "w:gz") as package:
                package.add(manifest, arcname="vigilo-1.0.0/Cargo.toml")
                package.add(trust, arcname="vigilo-1.0.0/trust")
            output = root / "copied-vigilo"

            commands = []

            def cargo(command, cwd, **_):
                commands.append(command)
                if command[1] == "build":
                    self.assertNotEqual(cwd, manifest.parent)
                    self.assertEqual((cwd / "Cargo.toml").read_text(), manifest.read_text())
                    binary = cwd / "vigilo"
                    binary.write_bytes(b"packaged executable")
                    return SimpleNamespace(stdout=json.dumps(
                        {"reason": "compiler-artifact", "executable": str(binary),
                         "target": {"name": "vigilo", "kind": ["bin"]}}
                    ))

            with patch("verify_package.qualify") as check, patch(
                "verify_package.subprocess.run", side_effect=cargo
            ), patch.dict(
                "verify_package.os.environ", {"CARGO_TARGET_DIR": str(root / "target")}
            ):
                verified = verify(root, binary_output=output)
                self.assertTrue(verified.samefile(archive), f"{verified} differs from {archive}")
            check.assert_called_once()
            self.assertEqual(check.call_args.args[3].name, "vigilo")
            self.assertEqual(output.read_bytes(), b"packaged executable")
            self.assertTrue(any("evaluator_publication_id" in cmd for cmd in commands))
            self.assertTrue(any(cmd[-4:] == ["--lib", "--", "publication_id_", "packaged_official_trust"]
                                for cmd in commands))
            self.assertTrue(any("--bins" in cmd for cmd in commands))
            self.assertTrue(any("--doc" in cmd for cmd in commands))

    def test_focused_identity_checks_cannot_emit_release_artifacts(self):
        for flag in ["--binary-output", "--checksum-output", "--blake3-sums-output"]:
            with self.subTest(flag=flag), patch("verify_package.verify") as run, patch(
                "sys.argv", ["verify_package.py", "--identity-only", flag, "output"]
            ), patch("sys.stderr"), self.assertRaises(SystemExit) as error:
                verify_package()
            self.assertEqual(error.exception.code, 2)
            run.assert_not_called()

    def test_identity_archives_have_no_host_timestamp_or_filename(self):
        source = Path(__file__).resolve().parents[2] / "vigilo"
        with TemporaryDirectory() as tmp:
            for row, path in standalone_archives(source, Path(tmp)):
                header = path.read_bytes()[:10]
                self.assertEqual(header[3:8], bytes(5), row["case"])

    def test_packaged_comparison_requires_frozen_ids_and_complete_consumer_output(self):
        root = Path(__file__).resolve().parents[2]
        vectors = Path("fixtures/examples/evaluator-publication-id/vectors.json")
        data = (root / "vigilo" / vectors).read_bytes()
        self.assertNotIn(b"\r", data)
        self.assertNotIn(b"\r", (root / "vigilo/wit/evaluator/v1.0.0/evaluator.wit").read_bytes())
        pins = [row["publication_id"] for row in json.loads(data)["valid"] if row["case"] != "companion"]
        digest = "a" * 64
        for fault in ("none", "missing", "extra", "both", "cli", "consumer", "archive"):
            with self.subTest(fault=fault), TemporaryDirectory() as tmp:
                source = Path(tmp) / "extracted"
                (source / vectors).parent.mkdir(parents=True)
                (source / vectors).write_bytes(data)
                (source / "Cargo.lock").touch()
                cli = pins.copy()
                consumer = pins.copy()
                if fault in ("both", "cli"):
                    cli[0] = pins[-1]
                if fault in ("both", "consumer"):
                    consumer[0] = pins[-1]
                if fault == "missing":
                    consumer.pop()
                if fault == "extra":
                    consumer.append(pins[0])

                def invoke(command, cwd, **_):
                    if command[0] == "cargo":
                        self.assertTrue((cwd / "../../..").samefile(source))
                        self.assertIn("--offline", command)
                        return SimpleNamespace(stdout="".join(f"{pin} {digest}\n" for pin in consumer))
                    self.assertEqual(command[:4], ["packaged", "-q", "evaluator", "verify"])
                    payload = dict(publication_id=cli.pop(0), signature_verified=False,
                                   archive_blake3="b" * 64 if fault == "archive" else digest)
                    return SimpleNamespace(stdout=json.dumps({"data": payload}))

                with patch("package_identity.subprocess.run", side_effect=invoke):
                    if fault == "none":
                        qualify(root, source, Path(tmp), Path("packaged"))
                        self.assertFalse(cli)
                    else:
                        with self.assertRaises(ValueError):
                            qualify(root, source, Path(tmp), Path("packaged"))


if __name__ == "__main__":
    unittest.main()
