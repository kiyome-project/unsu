#!/usr/bin/env python3
"""An answerer for the routes of Docker's public Engine API that run a command in a container: fakedocker.py HOST PORT. Each request goes to stdout as JSON; it ends with its stdin.
The name of the container says what happens: "exit-N", "late-S" (seconds before the output), "missing", "stopped", "big", "running" (ends, but says it runs)."""
import json, struct, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def reply(self, code, body, typ="application/json"):
        body = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        for k, v in {"Content-Type": typ, "Api-Version": "1.47", "Ostype": "linux", "Content-Length": len(body)}.items():
            self.send_header(k, str(v))
        self.end_headers()
        self.wfile.write(body)

    def do(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
        if self.headers.get("Transfer-Encoding") == "chunked":
            while n := int(self.rfile.readline(), 16):
                body += self.rfile.read(n).decode()
                self.rfile.readline()
            self.rfile.readline()
        print(json.dumps({"at": time.time(), "what": "docker", "head": [f"{self.command} {self.path}", *[f"{k}: {v}" for k, v in self.headers.items()]], "body": body}), flush=True)
        p = self.path.strip("/").split("?")[0].split("/")
        p = p[1:] if p[0][:1] == "v" and p[0] != "version" else p
        who = p[1].removeprefix("id-") if len(p) > 1 else ""
        kind, _, n = who.partition("-")
        if p == ["_ping"]:
            self.reply(200, b"OK", "text/plain")
        elif p[0] == "containers" and p[-1] == "exec":
            if kind in ("missing", "stopped"):
                return self.reply(404 if kind == "missing" else 409, {"message": f"No such container: {who}" if kind == "missing" else f"container {who} is not running"})
            self.reply(201, {"Id": "id-" + who})
        elif p[0] == "exec" and p[-1] == "start":
            if kind == "late":
                time.sleep(float(n))
            out = b"".join(b"%07d\n" % i for i in range(1000)) if kind == "big" else f"out of {who}\n".encode()
            part = lambda k, d: struct.pack(">BxxxI", k, len(d)) + d
            self.reply(200, part(1, out) + part(2, b"err\n"), "application/vnd.docker.raw-stream")
        elif p[0] == "exec" and p[-1] == "json":
            self.reply(200, {"ID": p[1], "Running": kind == "running", "ExitCode": int(n) if kind == "exit" else 0})
        else:
            self.reply(404, {"message": "page not found"})
    do_GET = do_POST = do_HEAD = do


s = ThreadingHTTPServer((sys.argv[1], int(sys.argv[2])), H)
s.daemon_threads = True
print(json.dumps({"at": time.time(), "what": "ready"}), flush=True)
threading.Thread(target=s.serve_forever, daemon=True).start()
sys.stdin.read()
