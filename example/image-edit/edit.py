"""Small local HTTP target for the unfiltered RGB PNGs in the image example."""
import argparse
import struct
import zlib
from email import policy
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, HTTPServer

PNG = b"\x89PNG\r\n\x1a\n"


def chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))


def pixels(image):
    # This fixture accepts only our 64 by 48 RGB source with one IDAT.
    header = PNG + chunk(b"IHDR", struct.pack(">2I5B", 64, 48, 8, 2, 0, 0, 0))
    data = image[len(header)+8:-16]
    if image != header + chunk(b"IDAT", data) + chunk(b"IEND", b""):
        raise ValueError("unexpected source")
    decoder = zlib.decompressobj()
    stride = 64 * 3 + 1
    raw = decoder.decompress(data, stride * 48 + 1)
    if not decoder.eof or len(raw) != stride * 48 or any(raw[::stride]):
        raise ValueError("unexpected pixel layout")
    return [[raw[i:i+3] for i in range(y+1, y+stride, 3)] for y in range(0, len(raw), stride)]


def edit(rows, prompt):
    if prompt == "Rotate 90 degrees clockwise.":
        return list(zip(*rows[::-1]))
    if prompt == "Rotate 180 degrees.":
        return [row[::-1] for row in rows[::-1]]
    if prompt == "Rotate 270 degrees clockwise.":
        return list(zip(*rows))[::-1]
    if prompt == "Flip horizontally.":
        return [row[::-1] for row in rows]
    if prompt == "Flip vertically.":
        return rows[::-1]
    if prompt == "Crop x=16 y=0 width=32 height=48.":
        return [row[16:48] for row in rows]
    if prompt == "Crop x=32 y=16 width=32 height=32.":
        return [row[32:] for row in rows[16:]]
    if prompt == "Keep the image unchanged.":
        return rows
    raise ValueError("unknown edit")


def encode(rows):
    header = struct.pack(">2I5B", len(rows[0]), len(rows), 8, 2, 0, 0, 0)
    raw = b"".join(b"\0" + b"".join(row) for row in rows)
    return PNG + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(raw, 1)) + chunk(b"IEND", b"")


class Editor(BaseHTTPRequestHandler):
    def do_POST(self):
        self.connection.settimeout(5)
        try:
            length = int(self.headers["Content-Length"] or "0")
            if not 0 < length <= 65536 or any(k.lower().startswith("x-vigilo") for k in self.headers):
                raise ValueError("unexpected request")
            mime = f"Content-Type: {self.headers['Content-Type']}\r\n\r\n".encode()
            parts = BytesParser(policy=policy.default).parsebytes(mime + self.rfile.read(length))
            fields = {}
            for part in parts.iter_parts():
                name = part.get_param("name", header="content-disposition")
                if name in fields or part.get_filename() not in (None, "file"):
                    raise ValueError("unexpected part")
                fields[name] = part.get_payload(decode=True)
            if self.path == "/guided":
                if fields.pop("guide", None) != b"clockwise":
                    raise ValueError("missing guide")
            if fields.keys() != {"image", "prompt"}:
                raise ValueError("unexpected fields")
            rows = pixels(fields["image"])
            edited = edit(rows, fields["prompt"].decode())
            if self.path in ("/edit", "/guided"):
                response = encode(edited)
            elif self.path == "/large":
                # A private ancillary chunk changes the encoding, never the pixels.
                png = encode(edited)
                response = png[:-12] + chunk(b"vpAg", bytes(4 << 20)) + png[-12:]
            elif self.path == "/unchanged":
                response = encode(rows)
            elif self.path == "/wrong":
                response = encode(list(zip(*rows))[::-1])
            elif self.path == "/malformed":
                response = b"broken"
            elif self.path == "/missing":
                response = b""
            else:
                return self.send_error(404)
        except (ValueError, TypeError, zlib.error):
            return self.send_error(400)
        self.send_response(200)
        self.send_header("Content-Type", "image/png")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    with HTTPServer((args.host, args.port), Editor) as server:
        print(server.server_port, flush=True)
        server.serve_forever()
