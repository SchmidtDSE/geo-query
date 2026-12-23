"""A counting reverse proxy for the sentinel-cogs bucket (#644).

Engines read http://127.0.0.1:PORT/<key> instead of
https://sentinel-cogs.s3.us-west-2.amazonaws.com/<key>, so every engine's
requests and bytes are counted the same way, whatever HTTP client it uses.
GET /__stats returns the counters as JSON; GET /__reset zeroes them.

Set PROXY_UPSTREAM to count another host, and PROXY_DEBUG=1 to log each Range header.

Usage: python proxy.py PORT
"""

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

UPSTREAM = os.environ.get("PROXY_UPSTREAM", "https://sentinel-cogs.s3.us-west-2.amazonaws.com")
PASS_HEADERS = ("Content-Type", "Content-Length", "Content-Range", "Accept-Ranges",
                "ETag", "Last-Modified")

_lock = threading.Lock()
_stats = {"requests": 0, "get": 0, "head": 0, "bytes": 0, "errors": 0}
_local = threading.local()
DEBUG = bool(int(os.environ.get("PROXY_DEBUG", "0")))


def _session():
    s = getattr(_local, "s", None)
    if s is None:
        s = _local.s = requests.Session()
        s.mount("https://", requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=4))
    return s


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _json(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _forward(self, method):
        if self.path == "/__stats":
            with _lock:
                return self._json(dict(_stats))
        if self.path == "/__reset":
            with _lock:
                for k in _stats:
                    _stats[k] = 0
            return self._json({"ok": True})
        if DEBUG:
            print(method, self.path[-40:], self.headers.get("Range"), file=sys.stderr, flush=True)
        headers = {}
        if "Range" in self.headers:
            headers["Range"] = self.headers["Range"]
        try:
            r = _session().request(method, UPSTREAM + self.path, headers=headers, timeout=60)
        except Exception:
            with _lock:
                _stats["errors"] += 1
            self.send_response(502)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = r.content if method == "GET" else b""
        with _lock:
            _stats["requests"] += 1
            _stats[method.lower()] += 1
            _stats["bytes"] += len(body)
            if r.status_code >= 400:
                _stats["errors"] += 1
        self.send_response(r.status_code)
        for h in PASS_HEADERS:
            if h in r.headers and h != "Content-Length":
                self.send_header(h, r.headers[h])
        self.send_header("Content-Length", str(len(body) if method == "GET" else r.headers.get("Content-Length", "0")))
        self.end_headers()
        if method == "GET":
            self.wfile.write(body)

    def do_GET(self):
        self._forward("GET")

    def do_HEAD(self):
        self._forward("HEAD")


if __name__ == "__main__":
    port = int(sys.argv[1])
    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    srv.daemon_threads = True
    srv.serve_forever()
