"""What the cases of `consul exec` share: the keys and sessions as they change, the events on the wire."""
import base64, json, os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE + "/../m13", HERE + "/../m9", HERE + "/../../wire/gossip/consul-2.1.1-wire"]
from lab import dec  # noqa: E402
import gossiplib as g  # noqa: E402


class Eye:
    """Every state of the keys below a prefix and of the sessions, asked every 20 ms; the events of Serf from the packets."""

    def __init__(self, lab, at="s1"):
        self.lab, self.quiet = lab, False
        self.p = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/../m13/e3.py", "tap", lab.iface], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        lab.helpers.append(self.p)
        self.p.stdout.readline()
        self.packets, self.told = [], set()
        threading.Thread(target=lambda: [self.packets.append(json.loads(l)) for l in self.p.stdout], daemon=True).start()
        threading.Thread(target=self.loop, args=(at,), daemon=True).start()

    def loop(self, at):
        old, sessions = {}, {}
        while not self.lab.stop:
            a, b = self.lab.get(at, "/v1/kv/?recurse"), self.lab.get(at, "/v1/session/list")
            t = a.at + a.took
            new = {e["Key"]: (e["Value"], e.get("Session"), e["Flags"], e["LockIndex"]) for e in a.json()} if a.code == 200 else {}
            now = {s["ID"]: s for s in b.json()} if b.code == 200 else {}
            if not self.quiet:
                for i in now.keys() - sessions.keys():
                    self.lab.say(f"   session + {json.dumps(now[i])}", t)
                for i in sessions.keys() - now.keys():
                    self.lab.say(f"   session - {i}", t)
                for k in sorted(new.keys() - old.keys() | {k for k in new.keys() & old.keys() if new[k] != old[k]}):
                    v = base64.b64decode(new[k][0] or "")
                    self.lab.say(f"   key {k} = {v[:1000 if len(v) <= 1000 else 30]!r}" + (f"... ({len(v)} bytes)" if len(v) > 1000 else "") + f", session {new[k][1]}, flags {new[k][2]}, LockIndex {new[k][3]}", t)
                if old.keys() - new.keys():
                    self.lab.say(f"   gone: {len(old.keys() - new.keys())} keys, {sorted(old.keys() - new.keys())[:2]} ...", t)
            old, sessions = new, now
            time.sleep(0.02)

    def events(self, since):
        for m in [m for m in list(self.packets) if m["at"] >= since]:
            for kind, body in g.decode_packet(bytes.fromhex(m["data"]), [])[1]:
                if kind == "user" and body[0] == 3 and body not in self.told:
                    self.told.add(body)
                    v = g.dec(body, 1)[0]
                    pay = v["Payload"]
                    self.lab.say(f"   event on the wire: {v['Name']!r}, LTime {v['LTime']}, CC {v['CC']}, payload {dec(pay)[0] if pay[:1] and pay[0] >= 128 else pay!r}\n           | bytes: {body.hex()}", m["at"])
