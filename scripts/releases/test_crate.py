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
            with tarfile.open(archive, "w:gz") as package:
                package.add(manifest, arcname="vigilo-1.0.0/Cargo.toml")
            output = root / "copied-vigilo"

            def cargo(command, cwd, **_):
                if command[1] == "build":
                    self.assertNotEqual(cwd, manifest.parent)
                    self.assertEqual((cwd / "Cargo.toml").read_text(), manifest.read_text())
                    binary = cwd / "vigilo"
                    binary.write_bytes(b"packaged executable")
                    return SimpleNamespace(stdout=json.dumps(
                        {"reason": "compiler-artifact", "executable": str(binary),
                         "target": {"name": "vigilo", "kind": ["bin"]}}
                    ))

            with patch("verify_package.subprocess.run", side_effect=cargo), patch.dict(
                "verify_package.os.environ", {"CARGO_TARGET_DIR": str(root / "target")}
            ):
                verified = verify(root, binary_output=output)
                self.assertTrue(verified.samefile(archive), f"{verified} differs from {archive}")
            self.assertEqual(output.read_bytes(), b"packaged executable")


if __name__ == "__main__":
    unittest.main()
