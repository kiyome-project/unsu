#!/usr/bin/env python3
"""Recording TCP proxy with timestamps (black-box capture, CR-2). usage: tapproxy.py LISTEN_PORT TARGET_HOST TARGET_PORT OUTDIR
Per accepted connection NNN it writes OUTDIR/NNN.log: one line `<seconds since accept> c2s|s2c <hex of the chunk>` per recv()."""
import os
import socket
import sys
import threading
import time

lport, thost, tport, out = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), sys.argv[4]
os.makedirs(out, exist_ok=True)
ls = socket.socket()
ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
ls.bind(("0.0.0.0", lport))
ls.listen(64)


def pump(src, dst, tag, log, t0, lock):
    try:
        while True:
            d = src.recv(65536)
            if not d:
                break
            with lock:
                log.write(f"{time.monotonic() - t0:.4f} {tag} {d.hex()}\n")
                log.flush()
            dst.sendall(d)
    except OSError:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def handle(c, n):
    t0 = time.monotonic()
    u = socket.create_connection((thost, tport))
    log = open(f"{out}/{n:03d}.log", "w")
    lock = threading.Lock()
    a = threading.Thread(target=pump, args=(c, u, "c2s", log, t0, lock))
    b = threading.Thread(target=pump, args=(u, c, "s2c", log, t0, lock))
    a.start(); b.start(); a.join(); b.join()
    log.write(f"{time.monotonic() - t0:.4f} end\n")
    log.close()
    c.close(); u.close()


n = 0
while True:
    c, _ = ls.accept()
    threading.Thread(target=handle, args=(c, n), daemon=True).start()
    n += 1
