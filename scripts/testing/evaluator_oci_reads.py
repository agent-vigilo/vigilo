"""Disposable Distribution and three loopback origins for evaluator_oci_services.

Only the generated container ID is removed. The test drives fault selection
over stdin. No credentials, endpoint overrides or external image pulls.
"""
import base64
from contextlib import contextmanager
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time
from urllib.parse import parse_qs, urlsplit

from evaluator_oci import Handler, HOST, MANIFEST, proxy, request, require, serve
import evaluator_candidates as candidate
from evaluator_oci_callers import workloads
from qualify_evaluator_candidates import keypair
from verifier_fixture import FIXTURES

IMAGE = "registry@sha256:5899cc96578f6bebce9d7cf8a910ced5f15b42ca5914544d2552ba8e89cfb92a"


def docker(*args):
    return subprocess.check_output(["docker", *args], timeout=30, text=True).strip()


@contextmanager
def registry():
    label = "vigilo.oci.read=" + secrets.token_hex(16)
    try:
        container = docker("run", "--detach", "--pull=never", "--label", label, "--rm",
                           "--tmpfs", "/var/lib/registry:size=128m", "-p", "127.0.0.1::5000",
                           "-e", "REGISTRY_HTTP_RELATIVEURLS=true", "-e", "REGISTRY_LOG_LEVEL=error", IMAGE)
        address = docker("port", container, "5000/tcp")
        require(re.fullmatch(r"127\.0\.0\.1:\d+", address), "registry must be loopback")
        port = int(address.split(":")[1])
        for _ in range(100):
            try:
                if request(port, "GET", "/v2/")[0] == 200:
                    break
            except OSError:
                pass
            time.sleep(.05)
        else:
            raise RuntimeError("registry did not start")
        yield container, port
    finally:
        owned = docker("ps", "-aq", "--no-trunc", "--filter", "label=" + label)
        if owned:
            require(re.fullmatch("[0-9a-f]{64}", owned), "ambiguous fixture ownership")
            docker("stop", "--time=3", owned)
        deadline = time.monotonic() + 10
        while docker("ps", "-aq", "--filter", "label=" + label):
            require(time.monotonic() < deadline, "registry survived cleanup")
            time.sleep(.1)


def mirror(root):
    vectors = json.loads((FIXTURES / "vectors.json").read_bytes())
    files = {}
    for path, value in json.loads((FIXTURES / "mirror.json").read_bytes()).items():
        if "/locators/" in path:
            data = value.encode()
        elif isinstance(value, dict):
            data = base64.b64decode(value["base64"]) if "base64" in value else candidate.wire(value)
        elif value == "historical_archive":
            data = base64.b64decode(vectors[value])
        elif value in vectors["files"]:
            data = base64.b64decode(vectors["files"][value])
        else:
            data = (FIXTURES / value).read_bytes()
        files[path] = data

    secret, public = keypair()
    third = (FIXTURES / "third.json").read_bytes()
    body = candidate.wire(dict(json.loads(third), generation=4, previous=candidate.pin(third)["blake3"]))
    def retain_root(data):
        signature = candidate.sign(data, "directory", secret)
        manifest = candidate.envelope(data, signature)
        for kind, layer in (("manifests", manifest), ("blobs", data), ("blobs", signature)):
            files["directory/" + kind + "/" + candidate.address(layer)["digest"][7:]] = layer
        digest = candidate.address(manifest)["digest"].encode()
        files["directory/locators/root-" + candidate.pin(data)["blake3"]] = digest
        return manifest

    proof = retain_root(body)
    files["directory/locators/current"] = candidate.address(proof)["digest"].encode()
    # Promotion inserts a name before the first row. Live offset pagination
    # would repeat that row. The last head is 16 successors from generation two.
    names = json.loads(body)["names"]
    tree = dict(json.loads(body), names=[dict(names[0], name="added")] + names)
    promotions = {}
    prior = body
    for generation in range(5, 19):
        prior = candidate.wire(dict(tree, generation=generation, previous=candidate.pin(prior)["blake3"]))
        manifest = retain_root(prior)
        if generation in (5, 18):
            promotions["advance" if generation == 5 else "catchup"] = manifest
    keys = "".join("-----BEGIN PUBLIC KEY-----\n" + k["der"] + "\n-----END PUBLIC KEY-----\n"
                   for k in vectors["keys"])
    workloads(root, files, secret, public)
    (root / "keys.pem").write_bytes(keys.encode() + public)
    (root / "release.pem").write_text(keys)
    (root / "pin").write_text(candidate.selector(body, proof))
    for name, data in files.items():
        if not name.endswith("/current"):
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
    archive = base64.b64decode(vectors["files"]["package.tar.gz"])
    (root / "range").write_bytes(archive[5:37])
    return files, candidate.address(archive)["digest"], promotions


def upload(port, base, data):
    status, headers, _ = request(port, "POST", base + "uploads/")
    location = headers["Location"]
    require(status == 202 and location.startswith(base + "uploads/") and "?" in location,
            "invalid upload session")
    digest = candidate.address(data)["digest"]
    code, headers, _ = request(port, "PUT", location + "&digest=" + digest, data,
                               {"Content-Type": "application/octet-stream"})
    require(code == 201 and headers["Docker-Content-Digest"] == digest, "upload differs")
    return base + digest


def seed(container, port, files):
    for path, data in files.items():
        repo, kind, key = path.split("/")
        if kind == "blobs":
            upload(port, f"/v2/agent-vigilo/{repo}/blobs/", data)
    for path, digest in files.items():
        repo, kind, key = path.split("/")
        if kind == "locators":
            data = files[f"{repo}/manifests/{digest.decode()[7:]}"]
            result, headers, _ = request(port, "PUT", f"/v2/agent-vigilo/{repo}/manifests/{key}",
                                         data, {"Content-Type": MANIFEST})
            require(result == 201 and headers["Docker-Content-Digest"] == digest.decode(), "manifest differs")
    unused = upload(port, "/v2/agent-vigilo/directory/blobs/", secrets.token_bytes(32))
    require(request(port, "GET", unused)[0] == 200, "unused blob absent before GC")
    docker("exec", container, "registry", "garbage-collect", "--delete-untagged", "/etc/distribution/config.yml")
    require(request(port, "GET", unused)[0] == 404, "orphan survived GC")
    for path, data in files.items():
        repo, kind, key = path.split("/")
        if kind != "locators":
            status, _, actual = request(port, "GET", f"/v2/agent-vigilo/{repo}/{kind}/sha256:{key}",
                                        headers={"Accept": MANIFEST})
            require(status == 200 and actual == data, "retained content missing after GC")


def advance(port, data):
    base = "/v2/agent-vigilo/directory/"
    code, headers, _ = request(port, "PUT", base + "manifests/current", data, {"Content-Type": MANIFEST})
    require(code == 201 and headers["Docker-Content-Digest"] == candidate.address(data)["digest"],
            "directory promotion failed")


def discovery_paths(objects):
    """Directory metadata and original proofs are the only permitted reads."""
    allowed = set()
    for path, data in objects.items():
        repo, kind, key = path.split("/")
        base = f"/v2/agent-vigilo/{repo}/"
        if repo == "directory" and kind == "locators":
            allowed.add(base + "manifests/" + key)
        if kind != "manifests":
            continue
        layers = json.loads(data)["layers"]
        if repo != "directory" and [layer["mediaType"] for layer in layers] != [
                "application/json", "application/jose+json"]:
            continue
        allowed.add(base + "manifests/sha256:" + key)
        allowed.update(base + "blobs/" + layer["digest"] for layer in layers)
    return allowed


def services(port, target, promotions, allowed):
    tokens = {}
    unexpected = []
    state = {"mode": "normal", "hits": 0, "leak": False}

    class Token(Handler):
        def do_GET(self):
            uri = urlsplit(self.path)
            query = parse_qs(uri.query)
            if "Authorization" in self.headers:
                state["leak"] = True
            scope = query.get("scope", [""])[0]
            if uri.path != "/token" or query != {"scope": [scope], "service": ["fixture"]} or not re.fullmatch(
                    r"repository:agent-vigilo/(directory|evaluator-[a-f0-9]{64}):pull", scope):
                return self.reply(403)
            if state["mode"] == "total":
                time.sleep(.6)
                return
            if state["mode"] == "token-redirect":
                return self.reply(307, headers={"Location": realm})
            if state["mode"] == "token-limit":
                return self.reply(200, b"x" * 16385)
            token = tokens.setdefault(scope, secrets.token_hex(24))
            self.reply(200, json.dumps({"token": token}).encode())

    class Download(Handler):
        def do_GET(self):
            if "Authorization" in self.headers:
                state["leak"] = True
                return self.reply(403)
            path = urlsplit(self.path).path
            if "/blobs/" not in path:
                return self.reply(403)
            mode = state["mode"] if path.endswith(target) else "normal"
            if state["mode"] == "loop":
                return self.reply(307, headers={"Location": f"http://{HOST}:{cdn}{self.path}"})
            headers = {"Range": self.headers["Range"]} if "Range" in self.headers and mode != "ignored" else {}
            status, received, data = request(port, "GET", path, headers=headers)
            outgoing = {k: received[k] for k in ("Content-Range", "Docker-Content-Digest") if k in received}
            if mode == "bad-header":
                outgoing["Docker-Content-Digest"] = "sha256:" + "0" * 64
            if mode == "bad-range":
                outgoing["Content-Range"] = "bytes 0-1/2"
            if mode in ("corrupt", "corrupt-range"):
                data = bytes([data[0] ^ 1]) + data[1:]
            if mode == "interrupted" and state["hits"] == 1:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data[:10])
                return
            self.reply(status, data, outgoing)

    class Gateway(Handler):
        def do_GET(self):
            match = re.fullmatch(r"/v2/(agent-vigilo/[^/]+)/(manifests|blobs)/[^/]+", self.path)
            if not match:
                return self.reply(403)
            scope = f"repository:{match[1]}:pull"
            mode = state["mode"]
            if mode == "metadata" and self.path not in allowed:
                unexpected.append(self.path)
                return self.reply(403)
            auth = self.headers.get("Authorization")
            if not auth:
                if mode == "total":
                    time.sleep(.6)
                if mode in ("idle", "cancel"):
                    # Wait for cancellation to close the connection before
                    # serving the next scenario on this single-threaded origin.
                    self.connection.settimeout(3)
                    require(self.connection.recv(1) == b"", "expected client cancellation")
                    return
                asked = scope + ",push" if mode == "scope" else scope
                endpoint = realm + "?secret=do-not-log" if mode == "realm" else realm
                challenge = f'Bearer realm="{endpoint}",service="fixture",scope="{asked}"'
                return self.reply(401, headers={"WWW-Authenticate": challenge})
            if auth != "Bearer " + tokens.get(scope, "missing"):
                state["leak"] = True
                return self.reply(403)
            if mode == "cases":
                if match[1] == "agent-vigilo/directory" or self.path.endswith(target):
                    unexpected.append(self.path)
                    return self.reply(403)
                state["hits"] += 1
            if match[2] == "manifests":
                return proxy(port, self)
            if self.path.endswith(target):
                state["hits"] += 1
                if mode == "busy" and state["hits"] == 1:
                    return self.reply(503)
                if mode == "exhaust" or (mode == "throttle" and state["hits"] == 1):
                    return self.reply(429, headers={"Retry-After": "0"})
            dest = issuer if mode == "foreign" else cdn
            self.reply(307, headers={"Location": f"http://{HOST}:{dest}{self.path}?sig=do-not-log"})

    with serve(Token) as issuer, serve(Download) as cdn, serve(Gateway) as front:
        realm = f"http://{HOST}:{issuer}/token"
        print(json.dumps([front, issuer, cdn]), flush=True)
        for line in sys.stdin:
            require(not state["leak"], "credential scope violation")
            require(not unexpected, "unexpected preflight reads: " + str(unexpected))
            hits = state["hits"]
            mode = line.strip()
            if mode in promotions:
                advance(port, promotions[mode])
                mode = "normal"
            state.update(mode=mode, hits=0)
            print(hits, flush=True)
        require(not state["leak"], "credential scope violation")


if __name__ == "__main__":
    objects, archive, promotions = mirror(Path(sys.argv[1]))
    with registry() as (container, port):
        seed(container, port, objects)
        services(port, archive, promotions, discovery_paths(objects))
