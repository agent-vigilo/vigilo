"""Prepare a local evaluator release from an independently reviewed inventory.

Run in the trusted verifier checkout, separately from compilation. The input
directory holds untrusted archives named by digest. The review file, original
evidence, trust roots, keys and persistent workspace belong to the operator.
This command cannot contact a registry or activate a public snapshot.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess

import core_evaluators as release
import evaluator_candidates as candidate
from evaluator_export import export


def read(path, limit):
    if path.is_symlink() or not path.is_file():
        raise ValueError("expected regular release input")
    with path.open("rb") as source:
        data = source.read(limit + 1)
    if not 0 < len(data) <= limit:
        raise ValueError("invalid release input size")
    return data


def inventory(review, prepared, evidence):
    """Require an explicit archive and publication ID for each exact release."""
    plan = json.loads(read(review, 4 << 20), object_pairs_hook=release.unique_fields)
    if not isinstance(plan, dict) or not plan:
        raise ValueError("missing approved releases")
    inputs, originals, seed, proofs = {}, {}, {}, {}
    for ref, row in plan.items():
        fields = {"source_commit", "state", "publication_id", "archive_blake3"}
        if not isinstance(row, dict) or set(row) not in (fields, fields | {"original"}):
            raise ValueError("invalid review fields")
        if not re.fullmatch(r"vigilo/[A-Za-z0-9_-]+:[0-9]+\.[0-9]+\.[0-9]+", ref):
            raise ValueError("invalid approved reference")
        release.stable_version(ref.split(":")[1])
        digest = row["archive_blake3"]
        if not re.fullmatch("[0-9a-f]{64}", digest) or not re.fullmatch("v1:[0-9a-f]{64}", row["publication_id"]):
            raise ValueError("invalid approved digest")
        inputs[ref] = candidate.Input(prepared / (digest + ".tar.gz"), row["source_commit"], row["state"],
                                      (digest, row["publication_id"]))
        if "original" in row:
            proof = seed[ref] = row["original"]
            pins = tuple(proof[key]["blake3"] for key in ("body", "signature"))
            if not all(re.fullmatch("[0-9a-f]{64}", pin) for pin in pins):
                raise ValueError("invalid original evidence pin")
            if pins not in proofs:
                proofs[pins] = (read(evidence / pins[0], release.MAX_CATALOG_BYTES),
                                read(evidence / pins[1], release.MAX_SIGNATURE_BYTES))
            originals[ref] = proofs[pins]
    return inputs, originals, seed


def public_der(key):
    return subprocess.check_output(["openssl", "pkey", "-pubout", "-outform", "DER", "-passin", "pass:"],
                                   input=key.encode(), timeout=15)


def stage(args):
    if os.path.lexists(args.output):
        raise FileExistsError(args.output)
    inputs, originals, seed = inventory(args.review, args.prepared, args.evidence)
    store = candidate.Workspace(args.workspace, read(args.publisher_trust, 32768),
                                read(args.directory_trust, 32768), seed)
    if args.snapshot is not None:
        if args.publisher_key or args.directory_key:
            raise ValueError("export requires no signing keys")
        token = args.snapshot
    else:
        if not args.publisher_key or not args.directory_key:
            raise ValueError("both signing keys required")
        publisher, directory = (read(path, 32768).decode() for path in (args.publisher_key, args.directory_key))
        if public_der(publisher) == public_der(directory):
            raise ValueError("separate signing keys required")
        token = store.publish(inputs, originals, publisher, directory)
    export(store, token, inputs, originals, args.output, include_cases=args.include_cases)
    return token


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("review", "prepared", "evidence", "workspace", "publisher-trust", "directory-trust", "output"):
        parser.add_argument("--" + option, required=True, type=Path)
    parser.add_argument("--publisher-key", type=Path)
    parser.add_argument("--directory-key", type=Path)
    parser.add_argument("--snapshot", help="export an existing checkpoint without signing")
    parser.add_argument("--include-cases", action="store_true")
    print(stage(parser.parse_args()))


if __name__ == "__main__":
    main()
