"""Project one verified publisher checkpoint to a pinned mirror and static site.

The release owner supplies the reviewed inventory and an unused destination
inside a private staging directory. No private keys or deployment are needed.
Recheck the complete release before exporting each version. A failure discards
the staged tree and cannot advance the publisher checkpoint.
"""
import hashlib
import json
import os
from pathlib import Path
import tempfile

import evaluator_candidates as candidate
from checksums import BLAKE3SUMS, blake3_digest, write_blake3sums
from evaluator_site import Site


def put(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("xb") as out:
            out.write(data)
    except FileExistsError:
        if path.stat().st_size != len(data) or path.read_bytes() != data:
            raise ValueError("conflicting exported object")


class Repository:
    """Emit OCI manifests from admitted layers, with immutable mirror locators."""

    def __init__(self, root, store):
        self.root = root
        self.store = store
        self.blob(b"{}", "application/vnd.oci.empty.v1+json")

    def blob(self, data, media="application/json"):
        layer = candidate.layer(data, media)
        put(self.root / "blobs" / layer["digest"][7:], data)
        return layer

    def file(self, pin, media, flat=None):
        source = self.store.blobs / pin["blake3"]
        if source.is_symlink() or not source.is_file() or source.stat().st_size != pin["bytes"]:
            raise ValueError("invalid retained file")
        with tempfile.NamedTemporaryFile(dir=self.root, delete=False) as out:
            digest = hashlib.sha256()
            with source.open("rb") as reader:
                remaining = pin["bytes"]
                while remaining:
                    chunk = reader.read(min(1 << 20, remaining))
                    if not chunk:
                        raise ValueError("truncated retained file")
                    digest.update(chunk)
                    out.write(chunk)
                    remaining -= len(chunk)
                if reader.read(1):
                    raise ValueError("oversized retained file")
        path = Path(out.name)
        if blake3_digest(path) != pin["blake3"]:
            raise ValueError("exported file differs")
        target = flat or self.root / "blobs" / digest.hexdigest()
        if target.exists():
            if target.stat().st_size != pin["bytes"] or blake3_digest(target) != pin["blake3"]:
                raise ValueError("conflicting exported file")
            path.unlink()
        else:
            path.rename(target)
        return dict(size=pin["bytes"], digest="sha256:" + digest.hexdigest(), mediaType=media)

    def manifest(self, layers, tag=None):
        data = candidate.manifest(layers)
        digest = candidate.address(data)["digest"]
        put(self.root / "manifests" / digest[7:], data)
        put(self.root / "locators" / (tag or "retain-" + digest[7:]), digest.encode())
        return candidate.address(data)

    def page(self, desc):
        page = self.store.read_page(desc)
        data = candidate.wire(page)
        if candidate.pin(data) != desc["page"]:
            raise ValueError("noncanonical publisher page")
        self.manifest([self.blob(data)], "page-" + desc["page"]["blake3"])
        return page

    def proof(self, body, signature, tag=None):
        return self.manifest([self.blob(body), self.blob(signature, "application/jose+json")], tag)

    def read_proof(self, pin):
        path = self.store.blobs / pin["blake3"]
        if path.is_symlink() or not path.is_file():
            raise ValueError("invalid proof object")
        with path.open("rb") as stream:
            data = stream.read(pin["bytes"] + 1)
        if candidate.pin(data) != pin:
            raise ValueError("retained proof differs")
        return data

    def version(self, row, members, cases):
        proof = row["proof"]
        body, signature = (self.read_proof(proof[key]) for key in ("body", "signature"))
        if self.proof(body, signature) != proof["manifest"]:
            raise ValueError("proof envelope differs")
        record = json.loads(body)
        native = row["authority"] == "record-v1"
        payload = [self.file(row["archive"], "application/gzip")]
        for kind, pins in members.items():
            for group, page in candidate.groups(kind, pins):
                if native:
                    payload.append(self.blob(page))
                if cases:
                    selected = pins[group["first"]:group["first"] + group["count"]]
                    if native:
                        layers = [cases.file(pin, "application/octet-stream") for pin in selected]
                        cases.manifest(layers, "group-" + group["page"]["blake3"])
                        cases.blob(page)
                    else:
                        for pin in selected:
                            cases.file(pin, "application/octet-stream", cases.root.parent / ("cases-" + pin["blake3"]))
        expected = record["payload"] if native else row["payload"]
        if self.manifest(payload) != expected:
            raise ValueError("payload manifest differs")
        if cases and native:
            cases.manifest(payload)
        return record["source_commit"]


def export(store, token, inputs, originals, destination, *, include_cases=False):
    """Emit a self-contained pinned scorer mirror, optionally with a separate case source."""
    if os.path.lexists(destination):
        raise FileExistsError(destination)
    head = store.head()
    if not head or token != head[0]:
        raise ValueError("snapshot changed")
    root, prior = store.history(head)
    if inputs.keys() != prior.keys() or originals.keys() != store.seed.keys() or not store.seed.keys() <= inputs.keys():
        raise ValueError("incomplete export inventory")
    seed = store.authenticate_seed(originals, inputs)
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        stage = Path(scratch) / "release"
        directory = Repository(stage / "mirror/directory", store)
        directory.proof(head[1], head[2], "root-" + candidate.pin(head[1])["blake3"])
        put(stage / "snapshot", (token + "\n").encode())
        put(stage / "LICENSE", (Path(__file__).resolve().parents[2] / "evaluators/LICENSE").read_bytes())
        write_blake3sums(stage / BLAKE3SUMS, [stage / "LICENSE", stage / "snapshot"])
        site = Site(stage / "site", token)

        def summaries():
            yield from root["names"]
            for desc in root["pages"]:
                yield from directory.page(desc)["names"]

        for name in summaries():
            repo = candidate.repository(name["name"])
            mirror = Repository(stage / "mirror" / repo, store)
            with site.detail(name, repo) as detail:
                for desc in name["history"]:
                    for row in directory.page(desc)["versions"]:
                        ref = f'vigilo/{name["name"]}:{row["version"]}'
                        if inputs[ref].state != row["state"]:
                            raise ValueError("release state differs from signed snapshot")
                        _, summary, members = store.verified_version(ref, inputs[ref], seed.get(ref), None, row)
                        cases = Repository(stage / "cases" / repo, store) if include_cases and members else None
                        commit = mirror.version(row, members, cases)
                        size = sum(pin["bytes"] for pins in members.values() for pin in pins)
                        site.version(detail, ref, row, summary, size, commit)
        site.finish()
        stage.rename(destination)
