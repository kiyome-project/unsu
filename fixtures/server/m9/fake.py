#!/usr/bin/env python3
"""Members of a gossip pool that do not exist, for A1: fake.py HOST PORT TAGS COUNT AGENT...
COUNT members f0, f1, ... with these tags (JSON; a list has the tags of each), all at HOST:PORT, are told to every AGENT (host:port) by a push/pull of their state
every 5 s, and pings are answered. The formats: docs/protocol/gossip.md 8 and 10.10. Runs in podman's network namespace."""
import json, os, socket, struct, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE + "/../../wire/rpc-port", HERE + "/../../wire/gossip/consul-2.1.1-wire"]
from gossiplib import decode_packet, tags_meta  # noqa: E402
from rpc_probe import enc  # noqa: E402

host, port, tags, count, agents = sys.argv[1], int(sys.argv[2]), json.loads(sys.argv[3]), int(sys.argv[4]), sys.argv[5:]
udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
udp.bind((host, port))


def tell(agent):
    h, p = agent.rsplit(":", 1)
    msg = b"\x06" + enc({"Join": True, "Nodes": count, "UserStateLen": 0})
    for i in range(count):
        msg += enc({"Addr": socket.inet_aton(host), "Incarnation": 1, "Meta": tags_meta((tags[i] if isinstance(tags, list) else tags) | {"id": f"00000000-0000-4000-8000-00000001{i:04}"}), "Name": f"f{i}",
                    "Port": port, "State": 0, "Vsn": bytes([1, 5, 2, 2, 5, 4])})
    while True:
        try:
            with socket.create_connection((h, int(p)), timeout=5) as s:
                s.sendall(msg)
                while s.recv(65536):
                    pass
        except OSError as e:
            print(agent, e, flush=True)
        time.sleep(5)


for a in agents:
    threading.Thread(target=tell, args=(a,), daemon=True).start()
while True:
    data, sender = udp.recvfrom(65536)
    for name, body in decode_packet(data)[1]:
        if name == "ping":
            udp.sendto(b"\x02" + enc({"Payload": b"", "SeqNo": body["SeqNo"]}), sender)
