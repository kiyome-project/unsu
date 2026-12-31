"""Reads a GET as it comes, in podman's network namespace: stream.py HOST PATH SECONDS [SLOW]. Prints JSON lines: the head, each piece with its time, the end.
SLOW: seconds without reading after the head. It ends with its stdin."""
import json, os, socket, sys, threading, time

host, path, limit = sys.argv[1], sys.argv[2], float(sys.argv[3])
slow = float(sys.argv[4]) if len(sys.argv) > 4 else 0
threading.Thread(target=lambda: (sys.stdin.read(), os._exit(0)), daemon=True).start()
s = socket.socket()
if slow:
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
s.connect((host, 8500))
s.sendall(f"GET {path} HTTP/1.1\r\nHost: {host}:8500\r\n\r\n".encode())
end = time.time() + limit
s.settimeout(0.5)
buf, head = b"", None
while time.time() < end:
    try:
        d = s.recv(1 << 16)
    except TimeoutError:
        continue
    except OSError as e:
        print(json.dumps({"at": time.time(), "end": str(e)}), flush=True)
        break
    if not d:
        print(json.dumps({"at": time.time(), "end": "closed"}), flush=True)
        break
    print(json.dumps({"at": time.time(), "data": d.decode("utf-8", "replace")}), flush=True)
    if slow:
        time.sleep(slow)
        slow = 0
