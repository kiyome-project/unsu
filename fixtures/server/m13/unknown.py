"""A server that does not know an RPC method: in the network namespace of one agent (nsenter), port 8300 of every server is led through here, and the
name of the method is changed on its way to the server, so that the real server gives its real answer. unknown.py METHOD [METHOD ...]; ends with its stdin."""
import os, socket, struct, subprocess, sys, threading

names = [m.encode() for m in sys.argv[1:]]


def pump(a, b, change):
    try:
        while d := a.recv(1 << 16):
            for n in names if change else ():
                d = d.replace(n, n[:-1] + b"X")
            b.sendall(d)
    except OSError:
        pass
    for s in (a, b):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def one(c):
    _, port, ip = struct.unpack("!HH4s8x", c.getsockopt(socket.SOL_IP, 80, 16))  # SO_ORIGINAL_DST
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_MARK, 7)
    s.connect((socket.inet_ntoa(ip), port))
    threading.Thread(target=pump, args=(c, s, True), daemon=True).start()
    threading.Thread(target=pump, args=(s, c, False), daemon=True).start()


l = socket.create_server(("0.0.0.0", 18300))
threading.Thread(target=lambda: [one(l.accept()[0]) for _ in iter(int, 1)], daemon=True).start()
subprocess.run(["nft", "table ip swap { chain o { type nat hook output priority -100; tcp dport 8300 meta mark != 7 redirect to :18300; }; }"], check=True)
print("ready", flush=True)
sys.stdin.read()
