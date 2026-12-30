#!/usr/bin/env python3
"""Verify the distributed crate and its tests without repository-relative assets.

Dependencies are fetched separately. Cargo packages and verifies the locked crate
without network access, then its library/binary tests and operation doctests run
from an extracted temporary directory outside the checkout. No publication occurs.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import tomllib

from checksums import write_blake3sums
from package_identity import qualify


def verify(root, allow_dirty=False, binary_output=None, *, identity_only=False):
    """Use the package itself as the boundary; always remove extracted sources."""
    target = Path(os.environ.get("CARGO_TARGET_DIR", root / "target"))
    if not target.is_absolute():
        target = root / target
    target = target.resolve()
    package = tomllib.loads((root / "vigilo/Cargo.toml").read_text())["package"]
    identity = f'{package["name"]}-{package["version"]}'
    command = ["cargo", "package", "-p", "vigilo", "--locked", "--offline",
               "--target-dir", str(target)]
    if allow_dirty:
        command.append("--allow-dirty")
    subprocess.run(command, cwd=root, check=True)
    artifact = target / "package" / f"{identity}.crate"
    with tempfile.TemporaryDirectory(prefix="vigilo-package-") as temporary:
        with tarfile.open(artifact, "r:gz") as archive:
            archive.extractall(temporary, filter="data")
        source = Path(temporary) / identity
        arguments = ["cargo", "test", "--locked", "--offline", "--target-dir", str(target)]
        subprocess.run([*arguments, "--test", "evaluator_publication_id"], cwd=source, check=True)
        subprocess.run([*arguments, "--lib", "publication_id_"], cwd=source, check=True)
        result = subprocess.run(
            ["cargo", "build", "--locked", "--offline", "--target-dir", str(target),
             "--bin", "vigilo", "--message-format=json-render-diagnostics"],
            cwd=source, check=True, text=True, stdout=subprocess.PIPE,
        )
        executables = [
            message["executable"]
            for message in map(json.loads, result.stdout.splitlines())
            if message["reason"] == "compiler-artifact" and message.get("executable")
            and message["target"]["name"] == "vigilo" and message["target"]["kind"] == ["bin"]
        ]
        if len(executables) != 1:
            raise ValueError("expected one executable built from the packaged crate")
        qualify(root, source, target, Path(executables[0]))
        if not identity_only:
            subprocess.run([*arguments, "--lib", "--bins"], cwd=source, check=True)
            subprocess.run([*arguments, "--doc", "operations"], cwd=source, check=True)
        if binary_output is not None:
            shutil.copy2(executables[0], binary_output)
    return artifact


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-dirty", action="store_true",
                        help="permit packaging local uncommitted changes")
    parser.add_argument("--checksum-output", type=Path,
                        help="write the verified crate's SHA-256 checksum")
    parser.add_argument("--blake3-sums-output", type=Path,
                        help="write a BLAKE3SUMS entry for the verified crate")
    parser.add_argument("--binary-output", type=Path,
                        help="copy the CLI built from the packaged crate to this path")
    parser.add_argument("--identity-only", action="store_true",
                        help="run only packaged publication identity checks without release outputs")
    arguments = parser.parse_args()
    if arguments.identity_only and (arguments.binary_output or arguments.checksum_output
                                    or arguments.blake3_sums_output):
        parser.error("--identity-only cannot produce release outputs")
    artifact = verify(Path(__file__).resolve().parents[2], arguments.allow_dirty,
                      arguments.binary_output, identity_only=arguments.identity_only)
    if arguments.checksum_output:
        with artifact.open("rb") as package:
            checksum = hashlib.file_digest(package, "sha256").hexdigest()
        arguments.checksum_output.write_text(f"{checksum}\n")
    if arguments.blake3_sums_output:
        write_blake3sums(arguments.blake3_sums_output, [artifact])


if __name__ == "__main__":
    main()
