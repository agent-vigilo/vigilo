"""Build the signing checkout's verifier once for local release tests."""
import base64
from functools import cache
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "vigilo/fixtures/examples/evaluator-distribution"


@cache
def build_verifier():
    subprocess.run(["cargo", "build", "--locked", "-p", "vigilo", "--features", "release-verifier",
                    "--example", "release_verifier", "--target-dir", "target"], cwd=ROOT, check=True)


def package_fixture(native=False):
    build_verifier()
    vectors = json.loads((FIXTURES / "vectors.json").read_bytes())
    if native:
        return (json.loads((FIXTURES / "record.json").read_bytes()),
                base64.b64decode(vectors["files"]["package.tar.gz"], validate=True))
    return (json.loads((FIXTURES / "historical.json").read_bytes())["evaluators"][0],
            base64.b64decode(vectors["historical_archive"], validate=True))
