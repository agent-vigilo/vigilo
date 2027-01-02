"""Exercise the release-output boundary without registry or signing access."""
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from verify_package import main


class ReleaseTrustTests(unittest.TestCase):
    def test_release_outputs_require_both_trust_sets_from_the_checkout(self):
        # Stop at the first Cargo test. No package code executes in this fixture.
        class Accepted(Exception):
            pass

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "vigilo"
            trust = crate / "trust"
            trust.mkdir(parents=True)
            (crate / "Cargo.toml").write_text('[package]\nname="vigilo"\nversion="1.0.0"\n')
            target = root / "target"
            (target / "package").mkdir(parents=True)
            output = root / "checksum"
            names = ["vigilo-directory-signer.pem", "vigilo-evaluators-signer.pem"]

            def cargo(command, **kwargs):
                if command[1] != "package":
                    raise Accepted

            with patch("verify_package.__file__", str(root / "scripts/releases/verify_package.py")), \
                 patch.dict(os.environ, CARGO_TARGET_DIR=str(target)), \
                 patch("verify_package.subprocess.run", side_effect=cargo), \
                 patch("sys.argv", ["verify_package.py", "--checksum-output", str(output)]):
                for name in names:
                    for fault in ("missing", "empty", "oversized", "omitted", "changed", "restored"):
                        with self.subTest(name=name, fault=fault):
                            for key in names:
                                (trust / key).write_bytes(key.encode())
                            if fault == "missing":
                                (trust / name).unlink()
                            if fault == "empty":
                                (trust / name).write_bytes(b"")
                            if fault == "oversized":
                                (trust / name).write_bytes(b"a" * 32769)
                            with tarfile.open(target / "package/vigilo-1.0.0.crate", "w:gz") as package:
                                for key in trust.iterdir():
                                    if key.name != name or fault != "omitted":
                                        package.add(key, arcname=f"vigilo-1.0.0/trust/{key.name}")
                            if fault == "changed":
                                (trust / name).write_bytes(b"replacement")
                            with self.assertRaises(Accepted if fault == "restored" else ValueError):
                                main()
                            self.assertFalse(output.exists())
