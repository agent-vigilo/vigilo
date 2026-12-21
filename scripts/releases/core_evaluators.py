#!/usr/bin/env python3
"""Build and release an immutable core evaluator collection on GitHub.

The CLI packages and validates each evaluator. This script indexes those packages,
compares the published collection, and publishes a draft only after change checks.
Use --prepare-only to build and inspect assets without any GitHub mutation.
"""
import argparse
import base64
import datetime
import gzip
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import tomllib

from checksums import BLAKE3SUMS, blake3_digest

REPO = "agent-vigilo/vigilo"
FORMAT = "vigilo/core-evaluators/v3"
PREPARED_CATALOG = "catalog.json"
SIGNED_CATALOG = "catalog.v3.json"
SIGNATURE = "catalog.v3.jws"
SIGNATURE_TYPE = "vigilo-evaluator-catalog-v3+json"
MAX_SIGNATURE_BYTES = 8 * 1024
ML_DSA_87_SIGNATURE_BYTES = 4627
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
    return dict(name=package["name"], version=package["version"], asset=asset,
                size_bytes=size, archive_blake3=blake3_digest(path),
                artifact_blake3=package["artifact_blake3"], wit=package["wit"])


def write_catalog(output, filename, collection, entries, **metadata):
    catalog = dict(format=FORMAT, collection=collection, **metadata, evaluators=entries)
    body = (json.dumps(catalog, indent=2) + "\n").encode()
    if len(body) > 4 * 1024 * 1024:
        raise ValueError("catalog exceeds byte limit")
    (output / filename).write_bytes(body)
    return body


def base64url(value):
    return base64.urlsafe_b64encode(value).rstrip(b"=")


PROTECTED_HEADER = base64url(json.dumps({"alg": "ML-DSA-87", "typ": SIGNATURE_TYPE}).encode())


def verify_catalog_signature(body, document, public_keys):
    """Check the release script's detached JWS over the original catalog bytes."""
    keys = re.findall(rb"-----BEGIN PUBLIC KEY-----\s+[A-Za-z0-9+/=\s]+?-----END PUBLIC KEY-----", public_keys)
    if not 1 <= len(keys) <= 8 or len(public_keys) > 32 * 1024:
        raise ValueError("expected 1..=8 trusted evaluator signer public keys")

    def unique_fields(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError("duplicate signature document fields")
        return fields

    if len(document) > MAX_SIGNATURE_BYTES:
        return False
    try:
        envelope = json.loads(document.decode("utf-8"), object_pairs_hook=unique_fields)
        if (not isinstance(envelope, dict) or envelope.keys() != {"protected", "signature"}
                or envelope["protected"] != PROTECTED_HEADER.decode()
                or not isinstance(envelope["signature"], str)):
            return False
        encoded = envelope["signature"].encode("ascii")
        raw = base64.b64decode(encoded + b"=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
    except (ValueError, RecursionError):
        return False
    if len(raw) != ML_DSA_87_SIGNATURE_BYTES or base64url(raw) != encoded:
        return False

    with tempfile.TemporaryDirectory(prefix="vigilo-evaluator-verification-") as directory:
        scratch = Path(directory)
        message = scratch / "input"
        signature = scratch / "signature"
        message.write_bytes(PROTECTED_HEADER + b"." + base64url(body))
        signature.write_bytes(raw)
        public = scratch / "public.pem"
        for key in keys:
            public.write_bytes(key + b"\n")
            result = subprocess.run(
                ["openssl", "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", str(public),
                 "-in", str(message), "-sigfile", str(signature)],
                capture_output=True, check=False)
            if result.returncode == 0:
                return True
    return False


def sign_catalog(body, private_key, public_keys):
    """Sign exact catalog bytes and check the signature against shipped trust."""
    with tempfile.TemporaryDirectory(prefix="vigilo-evaluator-signing-") as directory:
        scratch = Path(directory)
        private = scratch / "private.pem"
        with os.fdopen(os.open(private, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(private_key.encode())
        message = scratch / "input"
        signature = scratch / "signature"
        message.write_bytes(PROTECTED_HEADER + b"." + base64url(body))
        command("openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(private),
                "-in", str(message), "-out", str(signature))
        raw = signature.read_bytes()
    if len(raw) != ML_DSA_87_SIGNATURE_BYTES:
        raise ValueError("official evaluator signature must use ML-DSA-87")
    document = json.dumps({"protected": PROTECTED_HEADER.decode(), "signature": base64url(raw).decode()}) + "\n"
    if not verify_catalog_signature(body, document.encode(), public_keys):
        raise ValueError("signing key is not trusted by the shipped evaluator verifier")
    return document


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


def compare_published(entries, release, public_keys):
    """Reuse an unchanged collection only if its original signature still verifies."""
    tag = release["tag_name"]
    with tempfile.TemporaryDirectory() as directory:
        command("gh", "release", "download", tag, "--repo", REPO,
                "--pattern", SIGNED_CATALOG, "--dir", directory)
        path = Path(directory) / SIGNED_CATALOG
        if path.stat().st_size > 4 * 1024 * 1024:
            raise ValueError("catalog exceeds byte limit")
        body = path.read_bytes()
        catalog = json.loads(body)
        if catalog["format"] != FORMAT or catalog["collection"] != tag.removeprefix("evaluators/"):
            raise ValueError("published catalog identity mismatch")
        changes = compare(entries, catalog["evaluators"])
        assets = {asset["name"]: asset for asset in release["assets"]}
        if (changes or not {SIGNED_CATALOG, SIGNATURE, BLAKE3SUMS}.issubset(assets)
                or not 0 < assets[SIGNATURE]["size"] <= MAX_SIGNATURE_BYTES):
            return changes, False
        command("gh", "release", "download", tag, "--repo", REPO,
                "--pattern", SIGNATURE, "--dir", directory)
        with (Path(directory) / SIGNATURE).open("rb") as file:
            signature = file.read(MAX_SIGNATURE_BYTES + 1)
        return changes, verify_catalog_signature(body, signature, public_keys)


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
    notes.append(f"See `{SIGNED_CATALOG}` for the full collection, archive digests, and source commit.")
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
        if "cases" in result:
            verified = json.loads(command(
                str(binary), "-q", "-f", "json", "evaluator", "verify", str(archive),
            ))["data"]
            if verified["cases"] != result["cases"] or verified["fingerprint"] != result["fingerprint"]:
                raise ValueError("packaged case companion changed before release")
            raise ValueError("archive-only release cannot distribute case companions")
        files = [str((source.parent / path).relative_to(root)) for path in result["files"]]
        if files:
            command("git", "--literal-pathspecs", "ls-files", "--error-unmatch", "--", *files)
        entries.append(describe(archive, result))
    return entries


def require_archive_only(archive):
    """The signing job never executes a build-job binary or signs a partial suite."""
    with gzip.open(archive, "rb") as stream:
        member = tarfile.TarInfo.frombuf(stream.read(512), "utf-8", "strict")
        if (member.name != "Vigilo.toml" or member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE)
                or not 0 < member.size <= 1024 * 1024):
            raise ValueError("expected a bounded evaluator manifest as the first member")
        raw = stream.read(member.size)
        if len(raw) != member.size:
            raise ValueError("truncated evaluator manifest")
        if "cases" in tomllib.loads(raw.decode("utf-8")):
            raise ValueError("archive-only release cannot distribute case companions")


def copy_prepared(source, output):
    """Admit only catalogued archives from the separate build job."""
    path = source / PREPARED_CATALOG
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
        if copy != entry:
            raise ValueError("prepared evaluator archive changed before signing")
        require_archive_only(target)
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
        write_catalog(args.output, PREPARED_CATALOG, "1970.01.01.1", entries)
        print("Prepared assets only; catalog uses a placeholder collection. Nothing published.")
        return
    all_releases = releases()
    published = sorted((r for r in all_releases if not r["draft"] and not r["prerelease"]
                        and r["tag_name"].startswith("evaluators/")),
                       key=lambda r: collection_key(r["tag_name"].removeprefix("evaluators/")), reverse=True)
    public_keys = (root / "vigilo/trust/vigilo-evaluators-signer.pem").read_bytes()
    if published:
        changes, reusable = compare_published(entries, published[0], public_keys)
        if reusable:
            collection = published[0]["tag_name"].removeprefix("evaluators/")
            print(f"No evaluator changes. Reusing evaluators/{collection}.")
            return collection
    else:
        changes = compare(entries, [])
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
    manifest = write_catalog(args.output, SIGNED_CATALOG, collection, entries, source_commit=sha)
    (args.output / SIGNATURE).write_text(sign_catalog(manifest, signing_key, public_keys))
    checksums = "".join(f'{entry["archive_blake3"]}  {entry["asset"]}\n'
                        for entry in sorted(entries, key=lambda entry: entry["asset"]))
    (args.output / BLAKE3SUMS).write_text(checksums, encoding="utf-8", newline="\n")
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
