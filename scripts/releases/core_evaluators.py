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
import io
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
MAX_CATALOG_BYTES = 4 * 1024 * 1024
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


def describe(path, package, *, verified_digest=None):
    """Index the exact archive using the packager's verified description."""
    size = path.stat().st_size
    if size <= 0:
        raise ValueError("empty evaluator archive")
    asset = f'{package["name"]}-{package["version"]}.tar.gz'
    if path.name != asset:
        raise ValueError("archive filename disagrees with manifest")
    return dict(name=package["name"], version=package["version"], asset=asset,
                size_bytes=size, archive_blake3=verified_digest or blake3_digest(path),
                artifact_blake3=package["artifact_blake3"], wit=package["wit"])


def write_catalog(output, filename, collection, entries, **metadata):
    catalog = dict(format=FORMAT, collection=collection, **metadata, evaluators=entries)
    body = (json.dumps(catalog, indent=2) + "\n").encode()
    if len(body) > MAX_CATALOG_BYTES:
        raise ValueError("catalog exceeds byte limit")
    (output / filename).write_bytes(body)
    return body


def base64url(value):
    return base64.urlsafe_b64encode(value).rstrip(b"=")


PROTECTED_HEADER = base64url(json.dumps({"alg": "ML-DSA-87", "typ": SIGNATURE_TYPE}).encode())


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON fields")
    return fields


def verify_catalog_signature(body, document, public_keys):
    """Check the release script's detached JWS over the original catalog bytes."""
    keys = re.findall(rb"-----BEGIN PUBLIC KEY-----\s+[A-Za-z0-9+/=\s]+?-----END PUBLIC KEY-----", public_keys)
    if not 1 <= len(keys) <= 8 or len(public_keys) > 32 * 1024:
        raise ValueError("expected 1..=8 trusted evaluator signer public keys")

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


def sign_bytes(body, private_key, protected):
    """Create a detached signature. Callers must authenticate it for their specific purpose."""
    with tempfile.TemporaryDirectory(prefix="vigilo-evaluator-signing-") as directory:
        scratch = Path(directory)
        private = scratch / "private.pem"
        with os.fdopen(os.open(private, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(private_key.encode())
        message = scratch / "input"
        signature = scratch / "signature"
        message.write_bytes(protected + b"." + base64url(body))
        command("openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(private),
                "-in", str(message), "-out", str(signature))
        raw = signature.read_bytes()
    if len(raw) != ML_DSA_87_SIGNATURE_BYTES:
        raise ValueError("official evaluator signature must use ML-DSA-87")
    return raw


def sign_catalog(body, private_key, public_keys):
    """Sign exact catalog bytes and check the signature against shipped trust."""
    raw = sign_bytes(body, private_key, PROTECTED_HEADER)
    document = json.dumps({"protected": PROTECTED_HEADER.decode(), "signature": base64url(raw).decode()}) + "\n"
    if not verify_catalog_signature(body, document.encode(), public_keys):
        raise ValueError("signing key is not trusted by the shipped evaluator verifier")
    return document


def stable_version(version):
    if not re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", version):
        raise ValueError("core releases require stable semantic evaluator versions")
    return tuple(map(int, version.split(".")))


def validate_snapshot(entries, latest):
    """Check each name against its last appearance, including withdrawn names."""
    current = {}
    for entry in entries:
        name = entry["name"]
        if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
            raise ValueError("invalid evaluator identity")
        if name in current:
            raise ValueError("duplicate evaluator name")
        current[name] = entry
        version = stable_version(entry["version"])
        prior = latest.get(name)
        if prior and version < stable_version(prior["version"]):
            raise ValueError(f"{name}: evaluator version cannot decrease")
        if prior and prior["version"] == entry["version"] and prior != entry:
            raise ValueError(f"{name}: changed package requires a version bump")
    return current


def compare(entries, previous, *, history=None):
    """Enforce history across removals but describe changes relative to the last snapshot."""
    old = {e["name"]: e for e in previous}
    current = validate_snapshot(entries, old if history is None else history)
    return [(name, old.get(name), current.get(name))
            for name in sorted(old.keys() | current.keys())
            if old.get(name) != current.get(name)]


def authenticated_catalog(tag, assets, public_keys):
    """Authenticate the exact bytes before parsing any version or digest."""
    def download(name, limit):
        size = assets.get(name, {}).get("size")
        if type(size) is not int or not 0 < size <= limit:
            raise ValueError(f"{tag}: missing or invalid {name}")
        command("gh", "release", "download", tag, "--repo", REPO,
                "--pattern", name, "--dir", directory)
        with (Path(directory) / name).open("rb") as file:
            data = file.read(size + 1)
        if len(data) != size:
            raise ValueError(f"{tag}: incorrect size for {name}")
        return data

    with tempfile.TemporaryDirectory() as directory:
        body = download(SIGNED_CATALOG, MAX_CATALOG_BYTES)
        signature = download(SIGNATURE, MAX_SIGNATURE_BYTES)
    if not verify_catalog_signature(body, signature, public_keys):
        raise ValueError(f"{tag}: invalid catalog signature")
    catalog = json.loads(body, object_pairs_hook=unique_fields)
    entries = catalog["evaluators"]
    if (catalog["format"] != FORMAT or catalog["collection"] != tag.removeprefix("evaluators/")
            or not isinstance(entries, list) or not 1 <= len(entries) <= 1000):
        raise ValueError(f"{tag}: invalid published catalog identity or entry count")
    for entry in entries:
        if (entry.get("asset") != f'{entry["name"]}-{entry["version"]}.tar.gz'
                or type(entry.get("size_bytes")) is not int or entry["size_bytes"] <= 0
                or not isinstance(entry.get("wit"), dict)
                or not all(re.fullmatch("[0-9a-f]{64}", entry.get(key, ""))
                           for key in ("archive_blake3", "artifact_blake3"))):
            raise ValueError(f"{tag}: invalid historical package metadata")
    return entries


def compare_published(entries, published, public_keys):
    """Replay signed snapshots oldest first. Only a complete latest release can be reused."""
    if not published:
        raise ValueError("missing official evaluator release history")
    history = {}
    seen = set()
    for release in published:
        tag = release["tag_name"]
        assets = {a["name"]: a for a in release["assets"]}
        if tag in seen or len(assets) != len(release["assets"]):
            raise ValueError(f"{tag}: duplicate release or asset")
        seen.add(tag)
        previous = authenticated_catalog(tag, assets, public_keys)
        # Stable versions only increase, so one entry per name catches both
        # conflicting reuse and rollback without retaining every snapshot.
        history.update(validate_snapshot(previous, history))

    changes = compare(entries, previous, history=history)
    reusable = (not changes and BLAKE3SUMS in assets
                and all(assets.get(e["asset"], {}).get("size") == e["size_bytes"] for e in entries)
                and all(assets.get(asset_name(p), {}).get("size") == p["bytes"]
                        for e in entries for p in case_pins(e)))
    return changes, reusable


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


# Each index row is a 16-byte UUID and a one-byte task dictionary ordinal.
INDEX_ROWS = 65536
INDEX_WIDTH = 17


def case_pins(entry):
    if "cases" in entry:
        yield from entry["cases"]["objects"]
        yield from entry["cases"]["index"]


def asset_name(pin):
    if (set(pin) != {"blake3", "bytes"} or not re.fullmatch("[a-f0-9]{64}", pin["blake3"])
            or type(pin["bytes"]) is not int or not 0 < pin["bytes"] <= 1 << 30):
        raise ValueError("invalid case asset pin")
    return "cases-" + pin["blake3"]


def check_asset_budget(entries):
    names = {asset_name(p) for entry in entries for p in case_pins(entry)}
    # LICENSE, catalog, detached signature and BLAKE3SUMS accompany the archives.
    if len(entries) + len(names) + 4 > 1000:
        raise ValueError("official evaluator collection exceeds 1000 release assets")


def prepare_cases(archive, verified, index):
    """Flatten only verified sidecar members into content-addressed release assets."""
    objects, pages = [], []
    sidecar = archive.with_name(archive.name + ".cases")
    for obj in verified["objects"]:
        name = obj["name"]
        if name != "inventory.jsonl" and not re.fullmatch(r"volumes/[a-f0-9]{64}\.tar(?:\.gz)?", name):
            raise ValueError("invalid companion path")
        pin = dict(blake3=obj["blake3"], bytes=obj["bytes"])
        target = archive.parent / asset_name(pin)
        path = sidecar / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size != pin["bytes"]:
            raise ValueError("missing verified companion")
        if not target.exists():
            path.rename(target)
        else:
            if target.stat().st_size != pin["bytes"] or blake3_digest(target) != pin["blake3"]:
                raise ValueError("conflicting release asset")
            path.unlink()
        objects.append(pin)
    (sidecar / "volumes").rmdir()
    sidecar.rmdir()
    with index.open("rb") as stream:
        while page := stream.read(INDEX_ROWS * INDEX_WIDTH):
            with tempfile.NamedTemporaryFile(dir=archive.parent) as tmp:
                tmp.write(page)
                tmp.flush()
                pin = dict(blake3=blake3_digest(Path(tmp.name)), bytes=len(page))
            target = archive.parent / asset_name(pin)
            if not target.exists():
                target.write_bytes(page)
            pages.append(pin)
    index.unlink()
    return dict(objects=objects, index=pages)


def replay_cases(archive, package, cases, volumes):
    """Recreate only validated paths and compare the independently regenerated index byte for byte."""
    with tempfile.TemporaryDirectory(dir=archive.parent) as directory:
        root = Path(directory)
        local = root / "package.tar.gz"
        local.hardlink_to(archive)
        sidecar = root / "package.tar.gz.cases"
        (sidecar / "volumes").mkdir(parents=True)
        for name, pin in zip(["inventory.jsonl", *volumes], cases["objects"], strict=True):
            (sidecar / name).hardlink_to(archive.parent / asset_name(pin))
        index = root / "index"
        verified = verify_release("replay", local, index)
        if (verified["publication_id"] != package["publication_id"]
                or verified["archive_blake3"] != package["archive_blake3"]
                or verified["cases"] != package["cases"]):
            raise ValueError("replayed package differs")
        with index.open("rb") as stream:
            for pin in cases["index"]:
                if stream.read(pin["bytes"]) != (archive.parent / asset_name(pin)).read_bytes():
                    raise ValueError("regenerated case index differs")
            if stream.read(1):
                raise ValueError("incomplete regenerated case index")


def admit_cases(source, output, entry, summary):
    """Recompute the exact asset set in the isolated signer without executing build output."""
    if summary is None and "cases" not in entry:
        return
    if not summary or set(entry.get("cases", {})) != {"objects", "index"}:
        raise ValueError("archive and prepared companion metadata disagree")
    cases = entry["cases"]
    objects = cases["objects"]
    if (not 2 <= len(objects) <= 994 or not cases["index"]
            or objects[0] != dict(bytes=summary["inventory_bytes"], blake3=summary["inventory_blake3"])):
        raise ValueError("missing or mismatched signed inventory")
    remaining = sum(c["case_count"] for c in summary["collections"])
    if not 1 <= remaining < 2**31:
        raise ValueError("invalid collection count")
    for page in cases["index"]:
        rows = min(remaining, INDEX_ROWS)
        if page["bytes"] != rows * INDEX_WIDTH:
            raise ValueError("invalid case index length")
        remaining -= rows
    if remaining:
        raise ValueError("incomplete case index")
    for pin in case_pins(entry):
        name = asset_name(pin)
        path, target = source / name, output / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size != pin["bytes"]:
            raise ValueError("missing or invalid case asset")
        if not target.exists():
            shutil.copyfile(path, target)
            if blake3_digest(target) != pin["blake3"]:
                raise ValueError("case asset changed before signing")
        elif target.stat().st_size != pin["bytes"]:
            raise ValueError("conflicting case asset length")
    # The archive pins every byte of the paged inventory. Derive volume order
    # from those bytes so omitted, reordered and injected objects fail closed.
    volumes, names = [], []
    with (output / asset_name(objects[0])).open("rb") as stream:
        root = stream.readline(1024 * 1024 + 1)
        if not root.endswith(b"\n") or len(root) > 1024 * 1024:
            raise ValueError("invalid inventory root")
        pages = json.loads(root)["pages"]
        if not 1 <= len(pages) <= 4096:
            raise ValueError("invalid inventory page count")
        for page in pages:
            if not 0 < page["bytes"] <= 8 * 1024 * 1024:
                raise ValueError("invalid companion page length")
            raw = stream.read(page["bytes"])
            if len(raw) != page["bytes"]:
                raise ValueError("truncated companion page")
            if page["table"] == "volumes":
                for v in json.loads(raw):
                    volumes.append(dict(blake3=v["blake3"], bytes=v["bytes"]))
                    suffix = {"jsonl": ".tar.gz", "media": ".tar"}.get(v.get("kind"))
                    if suffix is None:
                        raise ValueError("unknown companion volume kind")
                    names.append(f'volumes/{v["blake3"]}{suffix}')
                    if len(volumes) >= len(objects):
                        raise ValueError("unexpected companion volume")
        if stream.read(1) or volumes != objects[1:]:
            raise ValueError("incomplete or reordered companion volumes")
    return names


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
        entry = describe(archive, result)
        if "cases" in result:
            index = output / "case-index"
            verified = json.loads(command(
                str(binary), "-q", "-f", "json", "evaluator", "verify", str(archive), "--case-index", str(index),
            ))["data"]
            if verified["cases"] != result["cases"] or verified["publication_id"] != result["publication_id"]:
                raise ValueError("packaged case companion changed before release")
            entry["cases"] = prepare_cases(archive, verified, index)
        files = [str((source.parent / path).relative_to(root)) for path in result["files"]]
        if files:
            command("git", "--literal-pathspecs", "ls-files", "--error-unmatch", "--", *files)
        entries.append(entry)
        check_asset_budget(entries)
    return entries


def trusted_wit():
    """Use the signing checkout's ABI contract, independent of build-job metadata."""
    contract = Path(__file__).resolve().parents[2] / "vigilo/wit/evaluator/v1.0.0/evaluator.wit"
    return dict(package="vigilo:evaluator", version="1.0.0", world="evaluator-world",
                interface="evaluator", contract_hash=blake3_digest(contract))


def read_member(stream, name, maximum, output):
    """Stream a canonical regular tar member without extracting archive-provided paths."""
    member = tarfile.TarInfo.frombuf(stream.read(512), "utf-8", "strict")
    if (member.name != name or member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE)
            or not 0 <= member.size <= maximum):
        raise ValueError(f"expected a bounded regular member: {name}")
    remaining = member.size
    while remaining:
        chunk = stream.read(min(remaining, 1024 * 1024))
        if not chunk:
            raise ValueError(f"truncated evaluator member: {name}")
        if output is not None:
            output.write(chunk)
        remaining -= len(chunk)
    padding = -member.size % 512
    if stream.read(padding) != bytes(padding):
        raise ValueError(f"invalid tar padding: {name}")
    return member.size


def verify_release(*args):
    """Only use the separately built tool in the trusted checkout, with no signing environment."""
    root = Path(__file__).resolve().parents[2]
    binary = root / "target/debug/examples" / ("release_verifier.exe" if os.name == "nt" else "release_verifier")
    if not binary.is_file() or binary.is_symlink():
        raise ValueError("missing trusted release verifier")
    result = subprocess.run([binary, *args], capture_output=True, timeout=900, stdin=subprocess.DEVNULL,
                            env={k: os.environ[k] for k in ("SystemRoot", "TEMP", "TMP") if k in os.environ})
    if result.returncode:
        raise ValueError("release verification failed: " + result.stderr[:1024].decode(errors="replace"))
    return json.loads(result.stdout, object_pairs_hook=unique_fields)


def archive_summary(archive, wit):
    """Derive signer metadata from the exact archive without running build output."""
    with gzip.open(archive, "rb") as stream:
        raw = io.BytesIO()
        read_member(stream, "Vigilo.toml", 1024 * 1024, raw)
        manifest = tomllib.loads(raw.getvalue().decode("utf-8"))
        if (manifest.get("format") != "vigilo/evaluator-package/v2" or manifest.get("wit") != wit
                or manifest.get("artifact", {}).get("path") != "evaluator.wasm"):
            raise ValueError("unexpected evaluator manifest format, WIT or component path")
        if not read_member(stream, "evaluator.wasm", 64 * 1024 * 1024, None):
            raise ValueError("empty evaluator component")

        # The package writer emits documentation in sorted order after Wasm.
        # Check the complete framing so no later member can shadow either input.
        files = manifest.get("files", {})
        if not isinstance(files, dict) or len(files) > 126 or {"Vigilo.toml", "evaluator.wasm"} & files.keys():
            raise ValueError("invalid evaluator file list")
        remaining = 20 * 1024 * 1024
        for name in sorted(files):
            limit = 256 * 1024 if name == "README.md" else 5 * 1024 * 1024
            remaining -= read_member(stream, name, min(remaining, limit), None)
        tail = stream.read(1024 + 128 * 1024 + 1)
        if not 1024 <= len(tail) <= 1024 + 128 * 1024 or any(tail):
            raise ValueError("unexpected evaluator archive trailer")

    package = verify_release("inspect", archive)
    if not re.fullmatch("v1:[a-f0-9]{64}", package.get("publication_id", "")):
        raise ValueError("invalid verified publication ID")
    if package["wit"] != wit or "README.md" not in package["files"]:
        raise ValueError("unexpected WIT or missing README.md")
    return package, package.get("cases")


def copy_prepared(source, output):
    """Admit only catalogued archives from the separate build job."""
    path = source / PREPARED_CATALOG
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_CATALOG_BYTES:
        raise ValueError("missing, invalid or oversized prepared catalog")
    catalog = json.loads(path.read_bytes(), object_pairs_hook=unique_fields)
    entries = catalog["evaluators"]
    if ((catalog["format"], catalog["collection"]) != (FORMAT, "1970.01.01.1")
            or not isinstance(entries, list) or not 1 <= len(entries) <= 1000):
        raise ValueError("invalid prepared catalog")
    check_asset_budget(entries)
    validate_snapshot(entries, {})
    wit = trusted_wit()
    result = []
    for entry in entries:
        asset = f'{entry["name"]}-{entry["version"]}.tar.gz'
        archive = source / asset
        target = output / asset
        if (entry["asset"] != asset or archive.is_symlink() or not archive.is_file()
                or target.exists() or not 0 < archive.stat().st_size == entry["size_bytes"] <= 86 * 1024 * 1024):
            raise ValueError("invalid prepared evaluator archive")
        shutil.copyfile(archive, target)
        try:
            package, cases = archive_summary(target, wit)
        except (gzip.BadGzipFile, EOFError, tarfile.HeaderError) as error:
            raise ValueError("prepared evaluator archive changed before signing") from error
        if package["archive_bytes"] != entry["size_bytes"] or package["archive_blake3"] != entry["archive_blake3"]:
            raise ValueError("prepared evaluator archive changed before signing")
        verified = describe(target, package, verified_digest=package["archive_blake3"])
        if "cases" in entry:
            verified["cases"] = entry["cases"]
        if verified != entry:
            raise ValueError("prepared evaluator archive changed before signing")
        names = admit_cases(source, output, verified, cases)
        if cases:
            replay_cases(target, package, verified["cases"], names)
        result.append(verified)
    return result


def check_draft(tag, output):
    """Leave incomplete uploads in draft before making their catalog discoverable."""
    drafts = [r for r in releases() if r["tag_name"] == tag and r["draft"]]
    if len(drafts) != 1:
        raise ValueError("missing unique evaluator draft")
    assets = drafts[0]["assets"]
    expected = {path.name: path.stat().st_size for path in output.iterdir()}
    if (len(assets) != len(expected)
            or any(a["state"] != "uploaded" for a in assets)
            or {a["name"]: a["size"] for a in assets} != expected):
        raise ValueError("draft asset set differs from prepared release")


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
                       key=lambda r: collection_key(r["tag_name"].removeprefix("evaluators/")))
    public_keys = (root / "vigilo/trust/vigilo-evaluators-signer.pem").read_bytes()
    changes, reusable = compare_published(entries, published, public_keys)
    if reusable:
        collection = published[-1]["tag_name"].removeprefix("evaluators/")
        print(f"No evaluator changes. Reusing evaluators/{collection}.")
        return collection
    # Include drafts when reserving the next sequence: never overwrite a failed release.
    today = datetime.datetime.now(datetime.timezone.utc).date()
    if today < collection_key(published[-1]["tag_name"].removeprefix("evaluators/"))[0]:
        raise ValueError("new collection date would precede published history")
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
    digests = {entry["asset"]: entry["archive_blake3"] for entry in entries}
    digests.update({asset_name(p): p["blake3"] for entry in entries for p in case_pins(entry)})
    checksums = "".join(f"{digest}  {name}\n" for name, digest in sorted(digests.items()))
    (args.output / BLAKE3SUMS).write_text(checksums, encoding="utf-8", newline="\n")
    tag = f"evaluators/{collection}"
    command("gh", "release", "create", tag, "--repo", REPO, "--target", sha, "--draft",
            "--latest=false", "--title", f"Core Evaluators {collection}",
            "--notes", release_notes(changes))
    # Upload bounded groups; a failure leaves a hidden draft for operator inspection.
    for asset in sorted(args.output.iterdir()):
        command("gh", "release", "upload", tag, str(asset), "--repo", REPO)
    if any("cases" in e for e in entries):
        check_draft(tag, args.output)
    command("gh", "release", "edit", tag, "--repo", REPO, "--draft=false", "--latest=false")
    print(f"Published {tag} at {sha}")
    return collection


if __name__ == "__main__":
    collection = main()
    if collection and (output := os.environ.get("GITHUB_OUTPUT")):
        with open(output, "a", encoding="utf-8") as file:
            file.write(f"collection={collection}\n")
