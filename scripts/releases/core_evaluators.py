#!/usr/bin/env python3
"""Build and release an immutable core evaluator collection on GitHub.

The CLI packages and validates each evaluator. This script indexes those packages,
compares the published collection, and publishes a draft only after change checks.
Use --prepare-only to build and inspect assets without any GitHub mutation.
"""
import argparse
import base64
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import tomllib

from checksums import BLAKE3SUMS, write_blake3sums

REPO = "agent-vigilo/vigilo"
FORMAT = "vigilo/core-evaluators/v1"
SIGNED_FORMAT = "vigilo/core-evaluators/v2"
SIGNED_CATALOG = "catalog.v2.json"
SIGNATURE = "catalog.v2.jws"
SIGNATURE_TYPE = "vigilo-evaluator-catalog-v2+json"
SIGNING_SECRET = "VIGILO_CORE_EVALUATOR_SIGNING_KEY"


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def collection_key(value):
    match = re.fullmatch(r"(\d{4}\.\d{2}\.\d{2})\.([1-9][0-9]*)", value)
    if not match or int(match[2]) > 4294967295:
        raise ValueError(f"invalid collection: {value}")
    return datetime.datetime.strptime(match[1], "%Y.%m.%d").date(), int(match[2])


def describe(path, package):
    """Index the exact archive using the packager's verified description."""
    size = path.stat().st_size
    if size <= 0:
        raise ValueError("empty evaluator archive")
    asset = f'{package["name"]}-{package["version"]}.tar.gz'
    if path.name != asset:
        raise ValueError("archive filename disagrees with manifest")
    sha256, sha384 = hashlib.sha256(), hashlib.sha384()
    with path.open("rb") as file:
        while chunk := file.read(128 * 1024):
            sha256.update(chunk)
            sha384.update(chunk)
    return dict(name=package["name"], version=package["version"], asset=asset,
                size_bytes=size, sha256=sha256.hexdigest(), sha384=sha384.hexdigest(),
                artifact_blake3=package["artifact_blake3"], wit=package["wit"])


def write_catalog(output, filename, format_name, collection, entries, omit, **metadata):
    catalog = dict(format=format_name, collection=collection, **metadata,
                   evaluators=[{k: v for k, v in entry.items() if k != omit} for entry in entries])
    body = (json.dumps(catalog, indent=2) + "\n").encode()
    if len(body) > 4 * 1024 * 1024:
        raise ValueError("catalog exceeds byte limit")
    (output / filename).write_bytes(body)
    return body


def sign_catalog(body, private_key, public_keys):
    """Sign exact catalog bytes and check the signature against shipped trust."""
    def b64(value):
        return base64.urlsafe_b64encode(value).rstrip(b"=")

    protected = b64(json.dumps({"alg": "ML-DSA-87", "typ": SIGNATURE_TYPE}).encode())
    signing_input = protected + b"." + b64(body)
    keys = re.findall(rb"-----BEGIN PUBLIC KEY-----\s+[A-Za-z0-9+/=\s]+?-----END PUBLIC KEY-----", public_keys)
    if not 1 <= len(keys) <= 8 or len(public_keys) > 32 * 1024:
        raise ValueError("expected 1..=8 trusted evaluator signer public keys")
    with tempfile.TemporaryDirectory(prefix="vigilo-evaluator-signing-") as directory:
        scratch = Path(directory)
        with os.fdopen(os.open(scratch / "private.pem", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(private_key.encode())
        message = scratch / "input"
        signature = scratch / "signature"
        message.write_bytes(signing_input)
        command("openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(scratch / "private.pem"),
                "-in", str(message), "-out", str(signature))
        raw = signature.read_bytes()
        if len(raw) != 4627:
            raise ValueError("official evaluator signature must use ML-DSA-87")
        public = scratch / "public.pem"
        for key in keys:
            public.write_bytes(key + b"\n")
            result = subprocess.run(
                ["openssl", "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", str(public),
                 "-in", str(message), "-sigfile", str(signature)],
                capture_output=True, check=False)
            if result.returncode == 0:
                return json.dumps({"protected": protected.decode(), "signature": b64(raw).decode()}) + "\n"
    raise ValueError("signing key is not trusted by the shipped evaluator verifier")


def compare(entries, previous):
    """Validate version transitions and return changed package entries in name order."""
    old = {e["name"]: e for e in previous}
    current = {e["name"]: e for e in entries}
    if len(current) != len(entries):
        raise ValueError("duplicate evaluator name")
    for entry in entries:
        prior = old.get(entry["name"])
        def stable_version(version):
            if not re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", version):
                raise ValueError("core releases require stable semantic evaluator versions")
            return tuple(map(int, version.split(".")))
        version = stable_version(entry["version"])
        if prior and version < stable_version(prior["version"]):
            raise ValueError(f'{entry["name"]}: evaluator version cannot decrease')
        if prior and prior["version"] == entry["version"] and prior != entry:
            raise ValueError(f'{entry["name"]}: changed package requires a version bump')
    return [(name, old.get(name), current.get(name))
            for name in sorted(old.keys() | current.keys())
            if old.get(name) != current.get(name)]


def release_notes(changes):
    """Describe the difference from the previous collection for release readers."""
    sections = {"Added": [], "Updated": [], "Removed": []}
    for name, before, after in changes:
        if before is None:
            sections["Added"].append(f'- `vigilo/{name}:{after["version"]}`')
        elif after is None:
            sections["Removed"].append(f'- `vigilo/{name}:{before["version"]}`')
        else:
            sections["Updated"].append(
                f'- `vigilo/{name}` from `{before["version"]}` to `{after["version"]}`')

    notes = [f'## {heading}\n\n' + "\n".join(items)
             for heading, items in sections.items() if items]
    if not notes:
        notes.append("Evaluator versions are unchanged. This collection updates the verification assets.")
    notes.append("See `catalog.v2.json` for the full collection, archive digests, and source commit.")
    return "\n\n".join(notes)


def releases():
    result = []
    for page in range(1, 11):
        batch = json.loads(command("gh", "api", f"repos/{REPO}/releases?per_page=100&page={page}"))
        result.extend(batch)
        if len(batch) < 100:
            return result
    raise ValueError("release discovery limit reached (1000 releases)")


def build(root, output, binary):
    entries = []
    sources = sorted((root / "evaluators").glob("*/Vigilo.toml"))
    if not 1 <= len(sources) <= 1000:
        raise ValueError("expected 1..=1000 core evaluator packages")
    for source in sources:
        package = tomllib.loads((source.parent / "Cargo.toml").read_text())["package"]
        command("cargo", "test", "--locked", "-p", package["name"], "--lib")
        command("cargo", "build", "--locked", "-p", package["name"], "--target", "wasm32-wasip2", "--release")
        archive = output / f'{package["name"]}-{package["version"]}.tar.gz'
        result = json.loads(command(
            str(binary), "-q", "-f", "json", "evaluator", "package",
            str(source.parent), "--release", "--output", str(archive),
        ))["data"]
        files = [str((source.parent / path).relative_to(root)) for path in result["files"]]
        if files:
            command("git", "--literal-pathspecs", "ls-files", "--error-unmatch", "--", *files)
        entries.append(describe(archive, result))
    return entries


def copy_prepared(source, output):
    """Admit only catalogued archives from the separate build job."""
    path = source / "catalog.json"
    if path.stat().st_size > 4 * 1024 * 1024:
        raise ValueError("prepared catalog exceeds byte limit")
    catalog = json.loads(path.read_bytes())
    entries = catalog["evaluators"]
    if (catalog["format"], catalog["collection"]) != (FORMAT, "1970.01.01.1") or not 1 <= len(entries) <= 1000:
        raise ValueError("invalid prepared catalog")
    result = []
    for entry in entries:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", entry["name"]) or not re.fullmatch(
                r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", entry["version"]):
            raise ValueError("invalid prepared evaluator identity")
        asset = f'{entry["name"]}-{entry["version"]}.tar.gz'
        archive = source / asset
        target = output / asset
        if (entry["asset"] != asset or archive.is_symlink() or not archive.is_file()
                or target.exists() or not 0 < archive.stat().st_size == entry["size_bytes"] <= 86 * 1024 * 1024):
            raise ValueError("invalid prepared evaluator archive")
        shutil.copyfile(archive, target)
        copy = describe(target, entry)
        if {k: v for k, v in copy.items() if k != "sha384"} != entry:
            raise ValueError("prepared evaluator archive changed before signing")
        result.append(copy)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare-only", action="store_true")
    parser.add_argument("--prepared", type=Path, help="use archives produced by --prepare-only")
    parser.add_argument("--output", type=Path, required=True, help="new, nonexistent output directory")
    parser.add_argument("--binary", type=Path, default=Path("target/release/vigilo"))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    os.chdir(root)
    signing_key = os.environ.pop(SIGNING_SECRET, None)
    if args.prepare_only == (args.prepared is not None):
        parser.error("choose --prepare-only or --prepared")
    if not args.prepare_only and command("git", "status", "--porcelain", "--untracked-files=all"):
        raise ValueError("official evaluator releases require a clean source checkout")
    if not args.prepare_only and not signing_key:
        raise ValueError(f"configure {SIGNING_SECRET} for official evaluator releases")
    args.output.mkdir(parents=True, exist_ok=False)
    entries = (build(root, args.output, args.binary.resolve()) if args.prepared is None
               else copy_prepared(args.prepared, args.output))
    (args.output / "LICENSE").write_bytes((root / "evaluators" / "LICENSE").read_bytes())
    if args.prepare_only:
        write_catalog(args.output, "catalog.json", FORMAT, "1970.01.01.1", entries, "sha384")
        print("Prepared assets only; catalog uses a placeholder collection. Nothing published.")
        return
    all_releases = releases()
    published = sorted((r for r in all_releases if not r["draft"] and not r["prerelease"]
                        and r["tag_name"].startswith("evaluators/")),
                       key=lambda r: collection_key(r["tag_name"].removeprefix("evaluators/")), reverse=True)
    previous = []
    if published:
        with tempfile.TemporaryDirectory() as directory:
            command("gh", "release", "download", published[0]["tag_name"], "--repo", REPO,
                    "--pattern", "catalog.json", "--dir", directory)
            path = Path(directory) / "catalog.json"
            if path.stat().st_size > 4 * 1024 * 1024:
                raise ValueError("catalog exceeds byte limit")
            catalog = json.loads(path.read_text())
            if catalog["format"] != FORMAT or catalog["collection"] != published[0]["tag_name"].removeprefix("evaluators/"):
                raise ValueError("published catalog identity mismatch")
            previous = catalog["evaluators"]
    previous_complete = bool(published and {SIGNED_CATALOG, SIGNATURE, BLAKE3SUMS}.issubset(
        {asset["name"] for asset in published[0]["assets"]}))
    changes = compare([{k: v for k, v in entry.items() if k != "sha384"} for entry in entries],
                      previous)
    if not changes and previous_complete:
        collection = published[0]["tag_name"].removeprefix("evaluators/")
        print(f"No evaluator changes. Reusing evaluators/{collection}.")
        return collection
    # Include drafts when reserving the next sequence: never overwrite a failed release.
    today = datetime.datetime.now(datetime.timezone.utc).date()
    sequence = 1
    for release in all_releases:
        if release["tag_name"].startswith("evaluators/"):
            date, number = collection_key(release["tag_name"].removeprefix("evaluators/"))
            if date == today:
                sequence = max(sequence, number + 1)
    collection = f'{today:%Y.%m.%d}.{sequence}'
    collection_key(collection)
    sha = command("git", "rev-parse", "HEAD")
    write_blake3sums(args.output / BLAKE3SUMS, [args.output / entry["asset"] for entry in entries])
    write_catalog(args.output, "catalog.json", FORMAT, collection, entries, "sha384")
    manifest = write_catalog(args.output, SIGNED_CATALOG, SIGNED_FORMAT, collection, entries,
                             "sha256", source_commit=sha)
    public_keys = (root / "vigilo/trust/vigilo-evaluators-signer.pem").read_bytes()
    (args.output / SIGNATURE).write_text(sign_catalog(manifest, signing_key, public_keys))
    checksums = "".join(f'{e["sha256"]}  {e["asset"]}\n' for e in entries)
    (args.output / "SHA256SUMS").write_text(checksums)
    tag = f"evaluators/{collection}"
    command("gh", "release", "create", tag, "--repo", REPO, "--target", sha, "--draft",
            "--latest=false", "--title", f"Core Evaluators {collection}",
            "--notes", release_notes(changes))
    # Upload bounded groups; a failure leaves a hidden draft for operator inspection.
    for asset in sorted(args.output.iterdir()):
        command("gh", "release", "upload", tag, str(asset), "--repo", REPO)
    command("gh", "release", "edit", tag, "--repo", REPO, "--draft=false", "--latest=false")
    print(f"Published {tag} at {sha}")
    return collection


if __name__ == "__main__":
    collection = main()
    if collection and (output := os.environ.get("GITHUB_OUTPUT")):
        with open(output, "a", encoding="utf-8") as file:
            file.write(f"collection={collection}\n")
