"""Signed metadata workloads for bounded preflight, without package publication."""
import base64
import json

from evaluator_candidates import address, envelope, layer, manifest, pages, pin, selector, sign, wire
from verifier_fixture import FIXTURES


def workloads(root, files, secret, public):
    def retain(repo, tag, data, *blobs):
        digest = address(data)["digest"]
        files[f"{repo}/manifests/{digest[7:]}"] = data
        files[f"{repo}/locators/{tag}"] = digest.encode()
        for blob in blobs:
            files[f"{repo}/blobs/{address(blob)['digest'][7:]}"] = blob

    def ranges(rows, name=None):
        result = []
        for desc, data in pages(rows, "version" if name else "name", name):
            retain("directory", "page-" + desc["page"]["blake3"],
                   manifest([layer(data, "application/json")]), data)
            result.append(desc)
        return result

    def snapshot(label, names, spill=()):
        body = wire(dict(format="vigilo/evaluator-directory/v1", generation=1,
                         names=names, pages=ranges(spill)))
        proof = sign(body, "directory", secret)
        data = envelope(body, proof)
        retain("directory", "root-" + pin(body)["blake3"], data, body, proof)
        (root / label).write_text(selector(body, data))

    sample, native = json.loads((FIXTURES / "third.json").read_bytes())["names"]
    name = native["name"]
    row = json.loads((FIXTURES / (name + ".json")).read_bytes())["versions"][0]
    # Only the final row is selectable. The others model signed directory
    # summaries for a future ABI, with no corresponding published packages.
    future = dict(row["wit"], version="99.0.0", contract_hash="0" * 64)
    incompatible = [dict(row, version=f"1.0.{i}", wit=future) for i in reversed(range(800))]
    for label, rows in (("latest", incompatible[1:] + [row]),
                        ("too-deep", incompatible + [row]),
                        ("unsupported", incompatible[:1]),
                        ("mismatch", [dict(row, version="1.0.0"), row])):
        summary = dict(native, history=ranges(rows, name), latest=rows[0]["version"])
        snapshot(label, [summary])
        if label == "unsupported":
            snapshot("incomplete", [sample, summary])
    # Only the real target matches the query. Filler names are never resolved.
    snapshot("sparse", [], [dict(sample, name=f"filler-{i:04}") for i in range(999)] + [native])

    # Synthetic native claims model metadata cost only. The two original
    # entries still exercise both frozen authorities in the same plan.
    signer = pin(base64.b64decode(b"".join(public.splitlines()[1:-1])))["blake3"]
    template = json.loads((FIXTURES / "record.json").read_bytes())
    bulk = []
    for i in range(14):
        target = f"bulk-{i:02}"
        identity = pin(target.encode())["blake3"]
        repo = "evaluator-" + identity
        publication = "v1:" + identity
        body = wire(dict(template, evaluator_ref=f"vigilo/{target}:0.2.0", publication_id=publication))
        sig = sign(body, "record", secret)
        data = envelope(body, sig)
        retain(repo, "retain-" + address(data)["digest"][7:], data, b"{}", body, sig)
        proof = dict(body=pin(body), signature=pin(sig), manifest=address(data), signer_id=signer)
        history = ranges([dict(row, proof=proof, publication_id=publication)], target)
        bulk.append(dict(native, name=target, history=history))
    snapshot("bulk", bulk + [sample, native])
    overflow = dict(native, name="surplus", history=ranges([row], "surplus"))
    snapshot("too-many", bulk + [sample, native, overflow])
