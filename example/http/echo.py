"""Local quickstart endpoint. Echo one short message as JSON."""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class Echo(BaseHTTPRequestHandler):
    timeout = 5

    def do_POST(self):
        if self.path != "/echo":
            return self.send_error(404)
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 65536:
                return self.send_error(413)
            data = json.loads(self.rfile.read(length))
            if not isinstance(data, dict) or set(data) != {"user_message"} or not isinstance(data["user_message"], str):
                return self.send_error(400)
        except ValueError:
            return self.send_error(400)

        body = json.dumps({"text": data["user_message"]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8080), Echo).serve_forever()
