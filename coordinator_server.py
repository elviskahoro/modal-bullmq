"""Run the coordinator as a plain HTTP server (no Modal): `python coordinator_server.py [port]`.

POST /rpc {"op": ..., "args": [...]} -> {"result": ...}. Set COORDINATOR_TOKEN to require a bearer token.
Requests are handled one at a time, so every op is atomic, like the single Modal container.
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

from coordinator import Coordinator

C = Coordinator()
TOKEN = os.environ.get("COORDINATOR_TOKEN")


class H(BaseHTTPRequestHandler):
    def do_POST(self):
        if TOKEN and self.headers.get("authorization") != f"Bearer {TOKEN}":
            return self._send(401, {"error": "unauthorized"})
        if self.path != "/rpc":
            return self._send(404, {"error": "not found"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))))
            self._send(200, {"result": C.call(body["op"], body["args"])})
        except Exception as e:  # noqa: BLE001
            self._send(400, {"error": str(e)})

    def do_GET(self):
        self._send(200, {"ok": True})

    def _send(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", int(sys.argv[1]) if len(sys.argv) > 1 else 8787), H).serve_forever()
