"""Writes at one server, and what they got: load.py HOST CLIENTS PER_SECOND SECONDS kv|register

Each client sends its next write PER_SECOND times a second, but not before the last one is answered; 0 is
without a pause. Prints one line of JSON, with each answer's text and how often it came.
"""
import collections
import http.client
import json
import sys
import threading
import time

host, n, rate, secs, kind = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]), sys.argv[5]
took, answers, lock = [], collections.Counter(), threading.Lock()
every = 1 / rate if rate else 0
start = time.monotonic()


def write(c, i, k):
    if kind == "kv":
        c.request("PUT", f"/v1/kv/a{i}/{k % 50}", "v")
    else:
        service = {"Service": "w", "Tags": [str(k)]}
        c.request("PUT", "/v1/catalog/register", json.dumps({"Node": f"w-{i}", "Address": "10.9.0.1", "Service": service}))
    r = c.getresponse()
    body = r.read().decode()
    return "200" if r.status == 200 else f"{r.status} {body}"


def client(i):
    c, k = http.client.HTTPConnection(host, 8500, timeout=60), 0
    time.sleep(i / n * every)
    while time.monotonic() - start < secs:
        begin, k = time.monotonic(), k + 1
        try:
            got = write(c, i, k)
        except (OSError, http.client.HTTPException) as e:
            got = type(e).__name__
            c.close()
        t = time.monotonic() - begin
        with lock:
            took.append(t)
            answers[got] += 1
        time.sleep(max(0, every - t))


threads = [threading.Thread(target=client, args=(i,)) for i in range(n)]
for t in threads:
    t.start()
for t in threads:
    t.join()
wall = time.monotonic() - start
took.sort()
ms = lambda q: round(took[int(q * (len(took) - 1))] * 1000)
print(json.dumps({
    "kind": kind, "clients": n, "per_second": rate, "seconds": round(wall, 1), "done_per_second": round(answers["200"] / wall, 1),
    "p50_ms": ms(0.5), "p99_ms": ms(0.99), "max_ms": ms(1), "answers": answers,
}))
