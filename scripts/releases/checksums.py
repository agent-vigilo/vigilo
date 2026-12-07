"""Write portable BLAKE3-256 checksum files for exact release artifacts."""

import re
import subprocess

BLAKE3SUMS = "BLAKE3SUMS"


def write_blake3sums(output, artifacts):
    """Hash the supplied files and write sorted entries using their basenames."""
    lines = []
    for artifact in sorted(artifacts, key=lambda path: path.name):
        digest = subprocess.check_output(
            ["b3sum", "--no-mmap", "--no-names", "--", str(artifact)], text=True
        ).strip()
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"invalid BLAKE3-256 checksum for {artifact.name}")
        lines.append(f"{digest}  {artifact.name}\n")
    output.write_text("".join(lines), encoding="utf-8", newline="\n")
