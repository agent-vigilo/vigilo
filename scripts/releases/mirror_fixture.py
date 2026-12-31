"""Reconstruct the tiny frozen mirror from local publisher outputs.

Keys are mirror-relative paths. JSON manifests and descriptor pages are stored
as values and encoded with the publisher's canonical wire format. Other blobs
refer to existing fixture bytes by label. This is a test oracle, not an export
format or a reader for arbitrary workspaces.
"""
import base64
import json
import re
import tempfile
from pathlib import Path

import core_evaluators as release
import evaluator_candidates as candidate
from verifier_fixture import FIXTURES

DIRECTORY = "directory"


def repository(name):
    if not re.fullmatch("[A-Za-z0-9_-]+", name):
        raise ValueError("invalid evaluator name")
    return "evaluator-" + candidate.pin(name.encode("ascii"))["blake3"]


def mirror(store, archive):
    files = {}

    def put(path, value):
        if files.setdefault(path, value) != value:
            raise ValueError("conflicting mirror path")

    def blob(repo, data, media, label):
        descriptor = candidate.layer(data, media)
        put(repo + "/blobs/" + descriptor["digest"][7:], label)
        return descriptor

    def retain(repo, layers, tag, published=True):
        data = candidate.manifest(layers)
        if published and (store.blobs / candidate.pin(data)["blake3"]).read_bytes() != data:
            raise ValueError("publisher retained different manifest bytes")
        digest = candidate.address(data)["digest"]
        put(repo + "/manifests/" + digest[7:], json.loads(data))
        put(repo + "/locators/" + (tag or "retain-" + digest[7:]), digest)
        return digest

    def proof(repo, name, published=True):
        body = (FIXTURES / (name + ".json")).read_bytes()
        sig = (FIXTURES / (name + ".jws")).read_bytes()
        tag = "root-" + candidate.pin(body)["blake3"] if repo == DIRECTORY else None
        return retain(repo, [blob(repo, body, "application/json", name + ".json"),
                             blob(repo, sig, "application/jose+json", name + ".jws")], tag, published)

    for name in ("genesis", "current", "third"):
        head = proof(DIRECTORY, name, name != "third")
    put("directory/locators/current", head)
    for name in ("sample", "sentiment-basic-en", "names"):
        data = (FIXTURES / (name + ".json")).read_bytes()
        retain(DIRECTORY, [blob(DIRECTORY, data, "application/json", name + ".json")],
               "page-" + candidate.pin(data)["blake3"], name != "names")

    sample = repository("sample")
    native = repository("sentiment-basic-en")
    proof(sample, "historical")
    proof(native, "record")
    vectors = json.loads((FIXTURES / "vectors.json").read_bytes())
    old = base64.b64decode(vectors["historical_archive"], validate=True)
    retain(sample, [blob(sample, old, "application/gzip", "historical_archive")], None)
    payload = [blob(native, archive.read_bytes(), "application/gzip", archive.name)]
    with tempfile.TemporaryDirectory() as temp:
        index = Path(temp) / "index"
        checked = release.verify_release("replay", archive, index)
        rows = index.read_bytes()
    objects = [(archive.name + ".cases/" + obj["name"], (store.blobs / obj["blake3"]).read_bytes())
               for obj in checked["objects"]]
    for kind, items in (("objects", objects), ("index", [({"base64": base64.b64encode(rows).decode()}, rows)])):
        (group, page), = candidate.groups(kind, [candidate.pin(data) for _, data in items])
        payload.append(blob(native, page, "application/json", json.loads(page)))
        retain(native, [blob(native, data, "application/octet-stream", label) for label, data in items],
               "group-" + group["page"]["blake3"])
    retain(native, payload, None)
    for repo in (DIRECTORY, sample, native):
        blob(repo, b"{}", "application/vnd.oci.empty.v1+json", {})
    return files
