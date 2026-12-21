"""Exercise real OCI uploads and signed Wasm installation on loopback only.

Run through evaluator-oci.sh. Two local HTTP servers model the token service,
registry gateway and a separate redirect origin. Distribution stores the bytes.
Only fixture credentials are accepted. No hosted URLs or credentials are inputs.
"""
from contextlib import contextmanager
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/releases"))
import core_evaluators as release

HOST = "127.0.0.1"
REPO = "fixture/scorer"
BASE = f"/v2/{REPO}/"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
LIMIT = 86 * 1024 * 1024


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(port, method, path, body=b"", headers=None):
    require(path.startswith("/") and not path.startswith("//"), "relative registry path required")
    conn = HTTPConnection(HOST, port, timeout=15)
    try:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        data = response.read(LIMIT + 1)
        require(len(data) <= LIMIT, "oversized response")
        return response.status, response.headers, data
    finally:
        conn.close()


@contextmanager
def serve(handler):
    server = HTTPServer((HOST, 0), handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        require(not thread.is_alive(), "fixture thread survived shutdown")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, code, data=b"", headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def proxy(backing, handler):
    length = int(handler.headers.get("Content-Length", "0"))
    require(0 <= length <= LIMIT, "oversized upload")
    headers = {k: handler.headers[k] for k in ("Content-Type", "Accept", "Range") if k in handler.headers}
    code, response, data = request(backing, handler.command, handler.path,
                                   handler.rfile.read(length), headers)
    handler.reply(code, data, {k: response[k] for k in (
        "Location", "Docker-Content-Digest", "Range", "Content-Range", "Content-Type") if k in response})


@contextmanager
def gateway(backing):
    """Challenge both clients, grant anonymous pull and inject bounded faults."""
    publish_key, write_token, read_token = (secrets.token_hex(24) for _ in range(3))
    counters = {"redirects": 0, "throttled": 0}

    class Download(Handler):
        def do_GET(self):
            if "Authorization" in self.headers or not self.path.startswith(BASE + "blobs/"):
                return self.reply(403)
            counters["redirects"] += 1
            proxy(backing, self)

    with serve(Download) as cdn:
        class Gateway(Handler):
            def dispatch(self):
                auth = self.headers.get("Authorization")
                if self.path == "/token?scope=pull":
                    return self.reply(200, json.dumps({"token": read_token}).encode())
                if self.path == "/token?scope=push":
                    if auth != "Bearer " + publish_key:
                        return self.reply(403)
                    return self.reply(200, json.dumps({"token": write_token}).encode())
                if not self.path.startswith(BASE):
                    return self.reply(403)
                scope = "pull" if self.command == "GET" else "push"
                if not auth:
                    challenge = (f'Bearer realm="http://{HOST}:{self.server.server_port}/token",'
                                 f'service="fixture",scope="repository:{REPO}:{scope}"')
                    return self.reply(401, headers={"WWW-Authenticate": challenge})
                if auth != "Bearer " + (read_token if scope == "pull" else write_token):
                    return self.reply(403)
                if self.command == "GET" and self.path.startswith(BASE + "blobs/"):
                    if counters["throttled"] == 0 or self.path.endswith("/throttle"):
                        counters["throttled"] += 1
                        return self.reply(429, headers={"Retry-After": "0"})
                    return self.reply(307, headers={"Location": f"http://{HOST}:{cdn}{self.path}"})
                proxy(backing, self)

            do_GET = do_POST = do_PATCH = do_PUT = dispatch

        with serve(Gateway) as front:
            yield front, cdn, publish_key, counters


def authorize(front, key=None):
    scope = "push" if key else "pull"
    method, target = ("POST", "blobs/uploads/") if key else ("GET", "manifests/latest")
    code, headers, _ = request(front, method, BASE + target)
    expected = (f'Bearer realm="http://{HOST}:{front}/token",'
                f'service="fixture",scope="repository:{REPO}:{scope}"')
    require(code == 401 and headers.get("WWW-Authenticate") == expected, "invalid challenge")
    code, _, data = request(front, "GET", "/token?scope=" + scope,
                            headers={"Authorization": "Bearer " + key} if key else {})
    require(code == 200, "authorization denied")
    return {"Authorization": "Bearer " + json.loads(data)["token"]}


def descriptor(media, data):
    # The transport requires OCI digests. Signed Vigilo content uses BLAKE3.
    return {"mediaType": media, "size": len(data),
            "digest": "sha256:" + hashlib.sha256(data).hexdigest()}


def upload(front, auth, entry, data, *, split=False):
    code, headers, _ = request(front, "POST", BASE + "blobs/uploads/", headers=auth)
    require(code == 202, "upload session rejected")
    location = headers["Location"]
    require(location.startswith(BASE + "blobs/uploads/") and "?" in location, "unexpected upload URL")
    if split:
        # Close after the first chunk. The next connection uses the returned
        # session URL and offset, with no replay of the acknowledged prefix.
        cut = len(data) // 2
        code, headers, _ = request(front, "PATCH", location, data[:cut],
                                   {**auth, "Content-Type": "application/octet-stream"})
        require(code == 202 and headers["Range"] == f"0-{cut - 1}", "wrong upload offset")
        location = headers["Location"]
        require(location.startswith(BASE + "blobs/uploads/") and "?" in location, "wrong resume URL")
        data = data[cut:]
    code, headers, _ = request(front, "PUT", location + "&digest=" + entry["digest"], data,
                               {**auth, "Content-Type": "application/octet-stream"})
    require(code == 201 and headers["Docker-Content-Digest"] == entry["digest"], "wrong blob receipt")


def download(front, cdn, auth, entry, span=None):
    path = BASE + "blobs/" + entry["digest"]
    for attempt in range(3):
        code, headers, _ = request(front, "GET", path, headers=auth)
        if code != 429:
            break
        delay = int(headers["Retry-After"])
        require(0 <= delay <= 2, "excessive retry delay")
        if attempt < 2:
            time.sleep(delay)
    require(code != 429, "retry budget exhausted")
    require(code == 307, "missing redirect")
    location = urlsplit(headers["Location"])
    require(location.geturl() == f"http://{HOST}:{cdn}{path}", "unexpected redirect")
    # Use a fresh request with no credentials on the download origin.
    code, headers, data = request(cdn, "GET", path, headers={"Range": span} if span else {})
    if span:
        require(code == 206 and headers.get("Content-Range") == f"bytes 0-31/{entry['size']}"
                and len(data) == 32, "incorrect byte range")
    else:
        require(code == 200 and descriptor(entry["mediaType"], data) == entry, "wrong OCI bytes")
    return data


def roundtrip(backing, layers):
    """Leave the first upload uncommitted, then retry and verify by digest."""
    config = b"{}"
    config_desc = descriptor("application/vnd.oci.empty.v1+json", config)
    entries = [descriptor(media, data) for media, data in layers]
    manifest = json.dumps({"schemaVersion": 2, "mediaType": MANIFEST,
                           "artifactType": "application/vnd.vigilo.fixture.v1",
                           "config": config_desc, "layers": entries}).encode()
    version = BASE + "manifests/1.0.0"
    with gateway(backing) as (front, cdn, key, counts):
        push = authorize(front, key)
        pull = authorize(front)
        require(request(front, "GET", "/token?scope=push")[0] == 403, "unauthorized token")
        require(request(front, "POST", BASE + "blobs/uploads/", headers=pull)[0] == 403,
                "anonymous upload accepted")
        require(request(front, "POST", "/v2/other/blobs/uploads/", headers=push)[0] == 403,
                "wrong repository accepted")
        require(request(front, "POST", BASE + "blobs/uploads/", headers=push)[0] == 202,
                "upload not started")
        upload(front, push, config_desc, config)
        upload(front, push, entries[0], layers[0][1], split=True)
        require(request(front, "GET", version, headers=pull)[0] == 404, "partial version visible")
        for entry, (_, data) in zip(entries[1:], layers[1:], strict=True):
            upload(front, push, entry, data)
        code, headers, _ = request(front, "PUT", version, manifest, {**push, "Content-Type": MANIFEST})
        pin = descriptor(MANIFEST, manifest)
        require(code == 201 and headers["Docker-Content-Digest"] == pin["digest"], "manifest receipt")
        code, headers, remote = request(front, "GET", BASE + "manifests/" + pin["digest"],
                                        headers={**pull, "Accept": MANIFEST})
        require(code == 200 and headers["Content-Type"] == MANIFEST and remote == manifest,
                "manifest identity mismatch")
        require(download(front, cdn, pull, entries[0], "bytes=0-31") == layers[0][1][:32],
                "range bytes changed")
        require(counts["throttled"] == 1, "missed retry")
        try:
            download(front, cdn, pull, {"digest": "throttle"})
        except RuntimeError as error:
            require(str(error) == "retry budget exhausted" and counts["throttled"] == 4,
                    "wrong rate limit handling")
        else:
            raise RuntimeError("unbounded retry accepted")
        result = [download(front, cdn, pull, entry) for entry in entries]
        require(counts["redirects"] == len(entries) + 1, "unexpected redirect count")
        return result


def rehearse(root, config, backing):
    """Exercise official catalog verification and independent CLI publication."""
    binary = ROOT / "target/release/vigilo"
    source = ROOT / "evaluators/sentiment-basic-en"

    def cli(*args, reject=False):
        result = subprocess.run([binary, "--config", config, "-q", "-f", "json", *args],
                                cwd=root, capture_output=True, timeout=90)
        if reject:
            require(result.returncode != 0 and b"signature verification failed" in result.stderr + result.stdout,
                    "expected a publisher signature verification failure")
        elif result.returncode:
            raise RuntimeError((result.stderr + result.stdout).decode()[-1500:])
        return result.stdout

    def openssl(*args):
        return subprocess.check_output(["openssl", *args], cwd=root, timeout=15)

    cli("setup", "--skip-evaluators")
    archive = root / "evaluator.tar.gz"
    info = json.loads(cli("evaluator", "package", source, "--release", "--output", archive))["data"]
    name = info["name"]
    version = info["version"]
    identity = f"vigilo/{name}:{version}"
    packaged = root / f"{name}-{version}.tar.gz"
    archive.rename(packaged)
    entry = release.describe(packaged, info)
    catalog = release.write_catalog(root, release.SIGNED_CATALOG, "2000.01.01.1", [entry],
                                    source_commit="0" * 40)
    openssl("genpkey", "-algorithm", "ML-DSA-87", "-out", "signer.pem")
    public = openssl("pkey", "-in", "signer.pem", "-pubout")
    (root / "public.pem").write_bytes(public)
    jws = release.sign_catalog(catalog, (root / "signer.pem").read_text(), public).encode()
    statement = f"vigilo/evaluator-publication/v2\n{identity}\n{entry['archive_blake3']}\n"
    (root / "statement").write_text(statement)
    signature = openssl("pkeyutl", "-sign", "-rawin", "-inkey", "signer.pem", "-in", "statement")
    (root / "signer.pem").unlink()
    payload, received, proof, detached = roundtrip(backing, [
        ("application/vnd.vigilo.fixture.scorer.v1+gzip", packaged.read_bytes()),
        ("application/vnd.vigilo.fixture.catalog.v1+json", catalog),
        ("application/jose+json", jws),
        ("application/octet-stream", signature),
    ])
    require(release.verify_catalog_signature(received, proof, public), "catalog rejected")
    require(not release.verify_catalog_signature(received + b" ", proof, public), "tampering accepted")
    archive.write_bytes(payload)
    signed = json.loads(received)["evaluators"]
    require(signed == [entry] and release.blake3_digest(archive) == entry["archive_blake3"],
            "wrong signed evaluator")
    key = json.loads(cli("evaluator", "publisher-keys", "--namespace", "vigilo",
                         "register", root / "public.pem"))["data"]["key_id"]
    args = ("evaluator", "publish", archive, "--namespace", "vigilo", "--publisher-key", key,
            "--signature", root / "publication.sig")
    (root / "publication.sig").write_bytes(bytes([detached[0] ^ 1]) + detached[1:])
    cli(*args, reject=True)
    (root / "publication.sig").write_bytes(detached)
    cli(*args)
    cli(*args)
    cli("evaluator", "show", identity)
    result = cli("evaluator", "test", identity, "--input-file", source / "example-input.json")
    tested = json.loads(result)["data"]
    require((tested["namespace"], tested["name"], tested["version"]) == ("vigilo", name, version),
            "wrong evaluator identity")
    require(tested["output"]["outcome"] == {
        "kind": "completed", "value": {"kind": "ordinal", "value": "positive"}
    }, "wrong sentiment measurement")
    print("Verified signed OCI round trip, replay and Wasm execution", identity)


if __name__ == "__main__":
    scratch = Path(sys.argv[1]).resolve(strict=True)
    require(urlsplit(os.environ["DATABASE_URL"]).hostname == HOST, "expected a loopback database")
    with TemporaryDirectory(dir=scratch) as work:
        rehearse(Path(work), scratch / "System.toml", int(sys.argv[2]))
