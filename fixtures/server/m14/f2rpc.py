"""F2a: an event over RPC: what a client agent sends and what it refuses itself, what a server refuses, one that does not know the method. Usage: f2rpc.py RUN
c1 asks as it is, c2 through m13/unknown.py; `raw` are calls by rpc_probe.py, which checks nothing."""
import base64, json, os, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m13")
from ops import DC2, Lab, ask, cli, load, podman  # noqa: E402
sys.path.insert(0, HERE + "/../../wire/rpc-port")
from rpc_probe import dec, enc  # noqa: E402

os.environ["RPC_PROBE_ERRORS"] = "surrogateescape"  # for the tap and the raw calls: Payload is bytes

RUN = sys.argv[1]

with Lab("f2rpc", 156, RUN) as lab:
    load(lab)
    for i, n in enumerate(("s1", "s2", "s3")):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", join=[11, 12, 13], server=True)
    for n in DC2:
        lab.agent(n, 21, "-bootstrap-expect=1", "-datacenter=dc2", f"-retry-join-wan={lab.p}11", server=True)
    for n in ("c1", "c2"):
        lab.agent(n, 30 + int(n[1]), join=[11, 12, 13], files={"s.json": '{"service": {"name": "web", "tags": ["v1"]}}'})
    for n in ("s1", "s2", "s3", *DC2, "c1", "c2"):
        lab.ready(n)
    time.sleep(2)
    lead = lab.get("s1", "/v1/status/leader").json()
    lab.say(f"   leader {lead}")

    def step(text, n, path, body=None):
        lab.say(f"=== {text}")
        t = time.time()
        a = ask(lab, n, "PUT", path, body)
        time.sleep(1)
        calls = [m for m in list(lab.events) if m["kind"] in ("call", "reply") and m["at"] >= t and "Event" in m["method"]]
        for m in calls:
            if m["kind"] == "call":
                b = m["body"]["Payload"].encode("utf-8", "surrogateescape")
                m["body"]["Payload"] = f"<{len(b)} bytes>"
                lab.say(f"   its Payload: {json.dumps(dec(b)[0])}" + (f", bytes {b.hex()}" if len(b) < 120 else ""), m["at"])
            lab.say(f"   RPC {m['kind']} {m['from']} -> {m['to']} {m['method']} {json.dumps(m['body'] if m['kind'] == 'call' else m['reply'], default=repr)}" + (f" ERROR {m['error']!r}" if m.get("error") else ""), m["at"])
        if not calls:
            lab.say("   no RPC")
        name = path.split("/")[-1].split("?")[0]
        lab.say(f"   listed by {[x for x in ('s1', 's2', 's3', *DC2, 'c1', 'c2') if name in [e['Name'] for e in lab.get(x, '/v1/event/list').json()]]}")
        for x in ("s1", "s2", "s3", "c1", "c2"):
            lab.logs(x, r"(ERR|WARN).*(event|regex|filter)", since=t)
        return a
    step("all filters and a payload", "c1", "/v1/event/fire/all?node=c&service=web&tag=v1", "pay")
    step("nothing but a name of one byte", "c1", "/v1/event/fire/x")
    step("?dc of the other", "c1", "/v1/event/fire/other?dc=dc2", "pay")
    step("?dc unknown", "c1", "/v1/event/fire/nodc?dc=nope", "pay")
    step("a payload that is no text", "c1", "/v1/event/fire/bin", bytes([0, 255, 128]))
    step("a wrong filter", "c1", "/v1/event/fire/wrong?node=%5B")
    step("a tag without a service", "c1", "/v1/event/fire/tagonly?tag=x")
    step("a payload of 301 bytes", "c1", "/v1/event/fire/long", "y" * 301)
    step("a name of 200 bytes, a payload of 100", "c1", "/v1/event/fire/" + "n" * 200, "y" * 100)
    step("a filter of 480 bytes", "c1", "/v1/event/fire/filter?node=" + "c" * 480)
    step("?token, ?stale and ?consistent", "c1", "/v1/event/fire/opts?token=unsu-test-key-token&stale&consistent")
    METHOD = next(m["method"] for m in lab.events if m["kind"] == "call" and m["from"] == "c1" and "Event" in m["method"])
    f = next(n for n in ("s1", "s2", "s3") if lab.agents[n] not in lead)
    step(f"of a server that is not the leader, {f}", f, "/v1/event/fire/server", "pay")
    step("of a server, a filter of 480 bytes", f, "/v1/event/fire/filter2?node=" + "c" * 480)
    step("of a server, with ?dc", "s1", "/v1/event/fire/server2?dc=dc2", "pay")

    lab.say("=== raw calls to s1")

    def msg(name, pay="p", **more):
        return enc({"ID": "00000000-0000-4000-8000-0000000000ff", "n": name, "p": pay, "v": 1, **more}).decode("utf-8", "surrogateescape")
    for text, body in (("as c1 sends it", {"Datacenter": "dc1", "Name": "raw1", "Payload": msg("raw1")}), ("no datacenter", {"Datacenter": "", "Name": "raw2", "Payload": msg("raw2")}),
                       ("no name", {"Datacenter": "dc1", "Payload": msg("raw3")}), ("two names", {"Datacenter": "dc1", "Name": "raw4", "Payload": msg("raw4inside")}),
                       ("a Payload that is no message", {"Datacenter": "dc1", "Name": "raw5", "Payload": "p"}), ("no Payload", {"Datacenter": "dc1", "Name": "raw6"}),
                       ("301 bytes for the event", {"Datacenter": "dc1", "Name": "raw7", "Payload": msg("raw7", "y" * 301)}), ("600 bytes for the event", {"Datacenter": "dc1", "Name": "raw8", "Payload": msg("raw8", "y" * 600)}),
                       ("the prefix of the wire in the name", {"Datacenter": "dc1", "Name": "consul:event:raw9", "Payload": msg("raw9")}), ("an unknown version and key", {"Datacenter": "dc1", "Name": "raw10", "Payload": msg("raw10", v=7, x=1)}),
                       ("a filter that is wrong", {"Datacenter": "dc1", "Name": "raw11", "Payload": msg("raw11", nf="[")})):
        t = time.time()
        r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/../../wire/rpc-port/rpc_probe.py", lab.agents["s1"], "calls", METHOD + "=" + json.dumps(body)], capture_output=True, text=True)
        lab.say(f"   {text}: {(r.stdout + r.stderr[-300:]).strip()[:500]}", t)
        time.sleep(1)
        lab.say(f"   c1 lists {[(e['Name'], base64.b64decode(e['Payload'] or '')[:9], e['Version'], e['ID'][-2:]) for e in lab.get('c1', '/v1/event/list').json()][-2:]}")
        for x in ("s1", "c1"):
            lab.logs(x, r"(ERR|WARN).*(event|regex|filter|decode)", since=t)

    lab.say("=== c2 is at servers that do not know the method")
    lab.signal("c2", "KILL")
    lab.start("c2")
    pid = podman("inspect", "-f", "{{.State.Pid}}", lab.pre + "c2").strip()
    p = subprocess.Popen(["podman", "unshare", "nsenter", "-t", pid, "-n", "python3", "-B", HERE + "/../m13/unknown.py", METHOD], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    lab.helpers.append(p)
    assert p.stdout.readline().strip() == "ready"
    lab.ready("c2")
    t = time.time()
    step("fire", "c2", "/v1/event/fire/lost", "pay")
    cli(lab, "c2", "event", "-name=lost", "pay")
    lab.logs("c2", "(ERR|WARN).*Event", since=t)
