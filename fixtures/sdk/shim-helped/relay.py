"""Stands before unsu for a trial of the api suite: answers /v1/agent/connect/ca/roots, hands everything else on. relay.py PORT TARGET"""
import socket, sys, threading

ls = socket.create_server(("127.0.0.1", int(sys.argv[1])))
BODY = b'{"ActiveRootID":"x","TrustDomain":"","Roots":[{"ID":"x","Name":"x","Active":true}]}'


def pipe(a, b):
    try:
        while d := a.recv(65536):
            b.sendall(d)
    except OSError:
        pass
    try:
        b.shutdown(socket.SHUT_WR)
    except OSError:
        pass


def one(c):
    try:
        s = socket.create_connection(("127.0.0.1", int(sys.argv[2])))
    except OSError:
        return c.close()
    threading.Thread(target=pipe, args=(s, c), daemon=True).start()
    try:
        while d := c.recv(65536):
            if d.startswith(b"GET /v1/agent/connect/ca/roots"):
                c.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Consul-Index: 5\r\nContent-Length: %d\r\n\r\n" % len(BODY) + BODY)
            else:
                s.sendall(d)
    except OSError:
        pass
    try:
        s.shutdown(socket.SHUT_WR)
    except OSError:
        pass


while True:
    threading.Thread(target=one, args=(ls.accept()[0],), daemon=True).start()
