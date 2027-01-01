"""Local candidate construction. No registry, release client or credential lookup.

The caller supplies a private persistent workspace, reviewed historical proofs,
trusted public keys and separate signing keys. Retain immutable objects first. A
short local transaction selects one verified proof per reference and advances
discovery only after every referenced object has been checked.
"""
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import tempfile

import core_evaluators as release
from checksums import blake3_digest


def wire(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode()


def pin(data):
    digest = subprocess.check_output(["b3sum", "--no-names"], input=data).decode().strip()
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("invalid content digest")
    return dict(bytes=len(data), blake3=digest)


def address(data):
    return dict(bytes=len(data), digest="sha256:" + hashlib.sha256(data).hexdigest())


def layer(data, media):
    return dict(size=len(data), digest=address(data)["digest"], mediaType=media)


def manifest(layers):
    return wire(dict(schemaVersion=2, mediaType="application/vnd.oci.image.manifest.v1+json",
                     config=layer(b"{}", "application/vnd.oci.empty.v1+json"), layers=layers))


def envelope(body, signature):
    return manifest([layer(body, "application/json"), layer(signature, "application/jose+json")])


def selector(body, proof):
    return "v1." + release.base64url(hashlib.sha256(proof).digest()
                                    + bytes.fromhex(pin(body)["blake3"])).decode()


def sign(body, purpose, key):
    header = release.base64url(wire(dict(alg="ML-DSA-87", typ=f"vigilo-evaluator-{purpose}-v1+json")))
    raw = release.sign_bytes(body, key, header)
    return wire(dict(protected=header.decode(), signature=release.base64url(raw).decode()))


@dataclass(frozen=True)
class Input:
    archive: Path
    source_commit: str
    state: str = "active"
    approved: tuple[str, str] | None = None


def groups(kind, members):
    for first in range(0, len(members), 256):
        batch = members[first:first + 256]
        page = wire(dict(format="vigilo/evaluator-descriptors/v1", kind=kind, first=first, members=batch))
        yield dict(kind=kind, first=first, count=len(batch), page=pin(page)), page


def pages(rows, field, name=None):
    """Pack from the oldest version so new releases preserve sealed history."""
    history = name is not None
    prefix = (dict(format="vigilo/evaluator-history/v1", name=name) if history
              else dict(format="vigilo/evaluator-names/v1"))
    key = "versions" if history else "names"
    pos = len(rows) if history else 0
    chunks = []
    while (pos > 0 if history else pos < len(rows)):
        count = min(200, pos if history else len(rows) - pos)
        while count:
            part = rows[pos-count:pos] if history else rows[pos:pos+count]
            data = wire({**prefix, key: part})
            if len(data) <= 4 << 20:
                break
            count //= 2
        if not count:
            raise ValueError("oversized directory entry")
        chunks.append((dict(count=count, first=part[0][field], last=part[-1][field], page=pin(data)), data))
        pos += -count if history else count
    return chunks[::-1] if history else chunks


def layout(names, generation, previous):
    root = dict(format="vigilo/evaluator-directory/v1", generation=generation, names=names, pages=[])
    if previous:
        root["previous"] = previous
    if len(names) <= 100 and len(wire(root)) <= 1 << 20:
        return root, []
    for count in (min(50, len(names) - 1), 0):
        chunks = pages(names[count:], "name")
        root.update(names=names[:count], pages=[r for r, _ in chunks])
        if len(wire(root)) <= 1 << 20:
            return root, [data for _, data in chunks]
    raise ValueError("directory root exceeds limit")


def repository(name):
    if not re.fullmatch("[A-Za-z0-9_-]+", name):
        raise ValueError("invalid evaluator name")
    return "evaluator-" + pin(name.encode("ascii"))["blake3"]


class Workspace:
    """One local authority per workspace. Immutable files survive an interrupted attempt."""

    def __init__(self, path, publishers, directories, reviewed_seed):
        self.seed = dict(reviewed_seed)
        self.root = path
        self.blobs = path / "objects"
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.keys = {"record": publishers, "catalog": publishers, "directory": directories}
        self.retain(b"{}")
        db = sqlite3.connect(path / "local.sqlite")
        try:
            db.execute("CREATE TABLE IF NOT EXISTS proofs (id TEXT PRIMARY KEY, body BLOB, signature BLOB)")
            db.execute("CREATE TABLE IF NOT EXISTS discovery (id INTEGER PRIMARY KEY, pin TEXT, body BLOB, signature BLOB)")
        finally:
            db.close()

    def retain_page(self, data):
        self.retain(data)
        self.retain(manifest([layer(data, "application/json")]))

    def retain(self, data):
        target = self.blobs / pin(data)["blake3"]
        if not target.exists():
            with tempfile.TemporaryDirectory(dir=self.root) as temp:
                path = Path(temp) / "content"
                path.write_bytes(data)
                self.link(path, target)
        if target.is_symlink() or target.stat().st_size != len(data) or target.read_bytes() != data:
            raise ValueError("conflicting retained object")
        return target

    @staticmethod
    def link(source, target):
        try:
            os.link(source, target)
        except FileExistsError:
            pass  # Always verify the winner.

    def retain_file(self, source, expected, media):
        target = self.blobs / expected["blake3"]
        if not target.exists():
            with tempfile.TemporaryDirectory(dir=self.root) as temp:
                path = Path(temp) / "content"
                with source.open("rb") as src, path.open("xb") as dest:
                    remaining = expected["bytes"]
                    while remaining:
                        chunk = src.read(min(remaining, 1 << 20))
                        if not chunk:
                            raise ValueError("truncated payload")
                        dest.write(chunk)
                        remaining -= len(chunk)
                    if src.read(1):
                        raise ValueError("oversized payload")
                if blake3_digest(path) != expected["blake3"]:
                    raise ValueError("payload changed")
                self.link(path, target)
        if (target.is_symlink() or target.stat().st_size != expected["bytes"]
                or blake3_digest(target) != expected["blake3"]):
            raise ValueError("retained payload differs")
        with target.open("rb") as stream:
            sha = hashlib.file_digest(stream, "sha256").hexdigest()
        return dict(size=expected["bytes"], digest="sha256:" + sha, mediaType=media)

    def verify(self, purpose, body, signature, *args):
        with tempfile.TemporaryDirectory(dir=self.root) as temp:
            keys = Path(temp) / "public.pem"
            keys.write_bytes(self.keys[purpose])
            proof = envelope(body, signature)
            location = self.retain(proof)
            extra = [location, *args] if purpose == "directory" else list(args)
            if purpose != "catalog":
                extra.append(self.blobs)
            signer = release.verify_release(purpose, keys, self.retain(body), self.retain(signature), *extra)
            return dict(signer_id=signer, body=pin(body), signature=pin(signature), manifest=address(proof))

    def signed(self, identity, body, purpose, key, validate, required=False):
        """Verify before reserving a reference. Reuse the exact winner even after key rotation."""
        db = sqlite3.connect(self.root / "local.sqlite")
        try:
            def existing():
                return db.execute("SELECT body, signature FROM proofs WHERE id=?", (identity,)).fetchone()

            winner = existing()
            if not winner:
                if required:
                    raise ValueError("missing original proof")
                signature = sign(body, purpose, key)
                result = validate(signature)
                with db:
                    if db.execute("INSERT OR IGNORE INTO proofs VALUES (?,?,?)",
                                  (identity, body, signature)).rowcount:
                        return signature, result
                winner = existing()
            if winner[0] != body:
                raise ValueError("immutable release differs")
            return winner[1], validate(winner[1])
        finally:
            db.close()

    def companions(self, archive, package):
        """Obtain file order and index solely from the Rust portable replay."""
        if "cases" not in package:
            if os.path.lexists(str(archive) + ".cases"):
                raise ValueError("unexpected companion files")
            return {}, [], []
        sidecar = archive.with_name(archive.name + ".cases")
        objects, indexes, layers = [], [], []
        with tempfile.TemporaryDirectory(dir=self.root) as temp:
            index = Path(temp) / "index"
            checked = release.verify_release("replay", archive, index)
            if any(checked[k] != package[k] for k in ("publication_id", "archive_blake3", "cases")):
                raise ValueError("companion replay differs")
            for item in checked["objects"]:
                obj = dict(bytes=item["bytes"], blake3=item["blake3"])
                objects.append(obj)
                layers.append(self.retain_file(sidecar / item["name"], obj, "application/octet-stream"))
            with index.open("rb") as stream:
                while chunk := stream.read(release.INDEX_ROWS * release.INDEX_WIDTH):
                    indexes.append(pin(chunk))
                    self.retain(chunk)
                    layers.append(layer(chunk, "application/octet-stream"))
        members = dict(objects=objects, index=indexes)
        descriptors, files = [], []
        offset = 0
        for kind, items in members.items():
            for group, data in groups(kind, items):
                end = offset + group["count"]
                self.retain(manifest(layers[offset:end]))
                offset = end
                descriptors.append(group)
                files.append(self.retain(data))
        return members, descriptors, files

    def version(self, ref, item, historical, key, prior):
        row, summary, _ = self.verified_version(ref, item, historical, key, prior)
        return row, summary

    def verified_version(self, ref, item, historical, key, prior):
        """Return the exact admitted row, case summary and ordered companion pins."""
        archive = item.archive
        if item.state not in ("active", "deprecated", "yanked", "disabled", "removed"):
            raise ValueError("invalid lifecycle state")
        if (archive.is_symlink() or not archive.is_file() or archive.stat().st_size > 86 << 20
                or not re.fullmatch("[0-9a-f]{40}", item.source_commit)):
            raise ValueError("invalid release input")
        package, cases = release.archive_summary(archive, release.trusted_wit())
        if item.approved is not None and item.approved != (package["archive_blake3"], package["publication_id"]):
            raise ValueError("package differs from approved identity")
        name, version = package["name"], package["version"]
        if ref != f"vigilo/{name}:{version}":
            raise ValueError("package reference differs")
        release.stable_version(version)
        blob = dict(bytes=package["archive_bytes"], blake3=package["archive_blake3"])
        layers = [self.retain_file(archive, blob, "application/gzip")]
        members, descriptors, files = self.companions(archive, package)
        if historical is None:
            layers.extend(layer(path.read_bytes(), "application/json") for path in files)
        payload = manifest(layers)
        location = self.retain(payload)
        row = dict(version=version, publication_id=package["publication_id"], archive=blob,
                   wit=package["wit"], state=item.state)
        if historical is not None:
            proof, original = historical
            entry = dict(name=name, version=version, asset=f"{name}-{version}.tar.gz",
                         size_bytes=blob["bytes"], archive_blake3=blob["blake3"],
                         artifact_blake3=package["artifact_blake3"], wit=package["wit"])
            if cases:
                entry["cases"] = members
            if entry != original:
                raise ValueError("historical package differs")
            row.update(authority="catalog-v3", payload=address(payload), proof=proof)
        else:
            record = dict(format="vigilo/evaluator-record/v1", evaluator_ref=ref,
                          source_commit=item.source_commit, publication_id=row["publication_id"],
                          wit=package["wit"], archive=blob, payload=address(payload),
                          artifact=dict(bytes=package["artifact_bytes"], blake3=package["artifact_blake3"]),
                          documentation="README.md", license="evaluators/LICENSE")
            if cases:
                record["cases"] = dict(summary=cases, groups=descriptors)
            body = wire(record)
            if len(body) > 4 << 20:
                raise ValueError("oversized record")

            def check(signature):
                return self.verify("record", body, signature, location, self.blobs / blob["blake3"])

            _, proof = self.signed(ref, body, "record", key, check, required=prior is not None)
            row.update(authority="record-v1", proof=proof)
        if prior and row != dict(prior, state=item.state):
            raise ValueError("original release differs")
        return row, cases or {}, members

    def head(self):
        db = sqlite3.connect(self.root / "local.sqlite")
        try:
            return db.execute("SELECT pin,body,signature FROM discovery WHERE id=1").fetchone()
        finally:
            db.close()

    def read_page(self, desc):
        expected = desc["page"]
        if not 0 < expected["bytes"] <= 4 << 20 or not re.fullmatch("[a-f0-9]{64}", expected["blake3"]):
            raise ValueError("invalid page pin")
        path = self.blobs / expected["blake3"]
        if path.is_symlink() or not path.is_file() or path.stat().st_size != expected["bytes"]:
            raise ValueError("missing history page")
        data = path.read_bytes()
        if pin(data) != expected:
            raise ValueError("history page differs")
        return json.loads(data, object_pairs_hook=release.unique_fields)

    def history(self, head):
        token, body, signature = head
        proof = envelope(body, signature)
        if selector(body, proof) != token:
            raise ValueError("invalid discovery checkpoint")
        self.verify("directory", body, signature, token)
        root = json.loads(body, object_pairs_hook=release.unique_fields)
        names = list(root["names"])
        for desc in root["pages"]:
            page = self.read_page(desc)
            names.extend(page["names"])
        prior = {}
        for name in names:
            for desc in name["history"]:
                page = self.read_page(desc)
                for row in page["versions"]:
                    prior[f'vigilo/{name["name"]}:{row["version"]}'] = row
        return root, prior

    def authenticate_seed(self, originals, inputs):
        """Check the independent review inventory, including overlaps across original catalogs."""
        verified, seen, claims = {}, {}, {}
        for ref, expected in self.seed.items():
            body, signature = originals[ref]
            if not 0 < len(body) <= release.MAX_CATALOG_BYTES or not 0 < len(signature) <= release.MAX_SIGNATURE_BYTES:
                raise ValueError("oversized historical evidence")
            identity = (body, signature)
            if identity not in seen:
                proof = self.verify("catalog", body, signature)
                catalog = json.loads(body, object_pairs_hook=release.unique_fields)
                entries = {}
                for entry in catalog["evaluators"]:
                    member = f'vigilo/{entry["name"]}:{entry["version"]}'
                    if member not in self.seed or claims.setdefault(member, entry) != entry:
                        raise ValueError("unreviewed or conflicting historical package")
                    entries[member] = entry
                seen[identity] = proof, catalog["source_commit"], entries
            proof, commit, entries = seen[identity]
            if proof != expected or ref not in entries or commit != inputs[ref].source_commit:
                raise ValueError("historical authority differs from reviewed evidence")
            verified[ref] = (proof, entries[ref])
        return verified

    def publish(self, inputs, originals, record_key, directory_key):
        """Rehearse a complete reviewed inventory locally. Supply withdrawn releases too."""
        before = self.head()
        current, prior = self.history(before) if before else (None, {})
        if (not inputs or not self.seed or self.seed.keys() != originals.keys()
                or not (prior.keys() | self.seed.keys()) <= inputs.keys()):
            raise ValueError("missing release history")
        seed = self.authenticate_seed(originals, inputs)
        highest = {}
        for ref in prior.keys() | seed.keys():
            name, version = ref.split(":")
            highest[name] = max(highest.get(name, ()), release.stable_version(version))
        by_name = {}
        # Reconcile retained originals before creating new authority.
        for ref in sorted(inputs, key=lambda ref: (ref not in seed, ref not in prior, ref)):
            item = inputs[ref]
            handle, _, version = ref.partition(":")
            name = handle.removeprefix("vigilo/")
            if ref not in prior and ref not in seed and release.stable_version(version) <= highest.get(handle, ()):
                raise ValueError("version regression")
            row, summary = self.version(ref, item, seed.get(ref), record_key, prior.get(ref))
            by_name.setdefault(name, []).append((row, summary))

        names = []
        for name, versions in by_name.items():
            versions.sort(key=lambda v: release.stable_version(v[0]["version"]), reverse=True)
            latest, summary = versions[0]
            chunks = pages([row for row, _ in versions], "version", name)
            for _, data in chunks:
                self.retain_page(data)
            names.append(dict(name=name, latest=latest["version"], state=latest["state"],
                              archive_bytes=latest["archive"]["bytes"], history=[r for r, _ in chunks],
                              collections=[v["name"] for v in summary.get("collections", [])],
                              task_types=summary.get("task_types", [])))
        generation = current["generation"] + 1 if current else 1
        root, chunks = layout(sorted(names, key=lambda n: n["name"]), generation,
                              pin(before[1])["blake3"] if current else None)
        if current and all(current[k] == root[k] for k in ("names", "pages")):
            return self.promote(before, before)
        for data in chunks:
            self.retain_page(data)
        body = wire(root)

        def check(signature):
            token = selector(body, envelope(body, signature))
            self.verify("directory", body, signature, token)
            return token

        signature, token = self.signed("directory/" + pin(body)["blake3"], body, "directory", directory_key, check)
        return self.promote(before, (token, body, signature))

    def promote(self, before, candidate):
        """Only discovery is mutable. An identical concurrent winner is success."""
        db = sqlite3.connect(self.root / "local.sqlite")
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                winner = db.execute("SELECT pin,body,signature FROM discovery WHERE id=1").fetchone()
                if winner == candidate:
                    return winner[0]
                if winner != before:
                    raise ValueError("competing directory promotion")
                db.execute("INSERT OR REPLACE INTO discovery VALUES (1,?,?,?)", candidate)
                return candidate[0]
        finally:
            db.close()
