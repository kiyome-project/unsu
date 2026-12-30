#!/usr/bin/env python3
"""Prints every HTTP request that a client sends to an agent, for S2: proxy.py HOST PORT AGENT-HOST. A JSON line when the answer is
there. Until stdin ends; runs in podman's network namespace."""
import http.client, json, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

host, port, agent = sys.argv[1], int(sys.argv[2]), sys.argv[3]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def any(self):
        at, body = time.time(), self.rfile.read(int(self.headers.get("Content-Length") or 0))
        c = http.client.HTTPConnection(agent, 8500, timeout=700)
        text = body.decode() if body.isascii() else f"({len(body)} bytes)"
        m = {"at": at, "method": self.command, "path": self.path, "head": dict(self.headers), "body": text, "code": "the connection ends", "index": None}
        try:
            c.request(self.command, self.path, body, {k: v for k, v in self.headers.items() if k.lower() != "host"})
            r = c.getresponse()
            data = r.read()
            m |= {"code": r.status, "index": r.headers.get("X-Consul-Index")}
        except (OSError, http.client.HTTPException):
            self.close_connection = True
        print(json.dumps(m | {"took": time.time() - at}), flush=True)
        if m["code"] == "the connection ends":
            return
        try:
            self.send_response(r.status)
            for k, v in r.getheaders():
                if k.lower() not in ("transfer-encoding", "content-length", "connection", "date"):
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except OSError:
            pass
    do_GET = do_PUT = do_POST = do_DELETE = any


threading.Thread(target=ThreadingHTTPServer((host, port), Handler).serve_forever, daemon=True).start()
sys.stdin.read()
