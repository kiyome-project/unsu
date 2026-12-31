"""E2: the routes behind the commands that operate an agent, asked of a server (s1) and of a client (c1).
Usage: e2routes.py RUN"""
import sys, time
from ops import Lab, ask, load

RUN = sys.argv[1]
with Lab("e2routes", 209, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    for i, n in enumerate(("c1", "c2", "c3")):
        lab.agent(n, 31 + i, join=[11])
        lab.ready(n)
    p = lab.p
    for n in ("s1", "c1"):
        lab.say(f"=== join, asked of {n}")
        for m, path in (("PUT", f"{p}11"), ("PUT", f"{p}31"), ("PUT", f"{p}11:8301"), ("PUT", f"{p}11:1"), ("PUT", "nosuch"), ("PUT", ""), ("PUT", f"{p}11?wan=1"), ("PUT", f"{p}11?wan=0"), ("PUT", f"{p}11?wan"), ("PUT", f"{p}11:8302?wan=1"),
                        ("PUT", f"{p}11,{p}31"), ("PUT", f"{p}11/x"), ("GET", f"{p}11"), ("POST", f"{p}11"), ("PUT", f"{p}11?partition=x"), ("PUT", f"{p}11?dc=other")):
            ask(lab, n, m, "/v1/agent/join/" + path)
        ask(lab, n, "PUT", "/v1/agent/join")
        lab.say(f"=== maintenance, asked of {n}")
        for m, q in (("PUT", ""), ("PUT", "?enable"), ("PUT", "?enable="), ("PUT", "?enable=maybe"), ("PUT", "?enable=true&reason=a%20b"), ("PUT", "?enable=1&reason=other"), ("GET", "?enable=true"), ("PUT", "?enable=0"), ("PUT", "?enable=f"), ("POST", "?enable=true")):
            ask(lab, n, m, "/v1/agent/maintenance" + q)
        lab.say(f"=== reload, leave and force-leave without an effect, asked of {n}")
        for m, path in (("GET", "reload"), ("POST", "reload"), ("PUT", "reload"), ("GET", "leave"), ("POST", "leave"), ("GET", "force-leave/x"), ("PUT", "force-leave/"), ("PUT", "force-leave"), ("PUT", "force-leave/nope"), ("PUT", "force-leave/nope?prune"),
                        ("PUT", "force-leave/nope?wan=1"), ("PUT", "force-leave/nope?partition=x"), ("GET", "monitor?loglevel=x"), ("PUT", "monitor")):
            ask(lab, n, m, "/v1/agent/" + path)
        lab.say(f"=== metrics, asked of {n}")
        for m, q in (("GET", "?format=prometheus"), ("GET", "?format=bogus"), ("PUT", ""), ("POST", "")):
            ask(lab, n, m, "/v1/agent/metrics" + q, cut=200)
        ask(lab, n, "PUT", "/v1/agent/metrics/stream", cut=200)
        ask(lab, n, "GET", "/debug/pprof/")
        ask(lab, n, "GET", "/debug/pprof/heap")
        lab.say(f"=== events, asked of {n}")
        ask(lab, n, "GET", "/v1/event/list")
        for m, path in (("PUT", "fire/one"), ("PUT", "fire/two?node=^c&service=web&tag=x"), ("PUT", "fire/"), ("PUT", "fire"), ("GET", "fire/one"), ("PUT", "fire/bad?node=["), ("PUT", "fire/bad?tag=x"), ("PUT", "fire/dc?dc=nope"), ("PUT", "fire/a%2Fb"), ("PUT", "fire/a/b"), ("POST", "fire/one")):
            ask(lab, n, m, "/v1/event/" + path, body="payload" if m == "PUT" and path == "fire/one" else None)
        for size in (100, 300, 340, 400, 512, 1024, 9000):
            a = lab.get(n, "/v1/event/fire/size", method="PUT", body="x" * size)
            lab.say(f"{n}: an event `size` with {size} bytes of payload -> {a.code} {a.text.strip()[:200]!r}", a.at)
        for m, q in (("GET", "?name=one"), ("GET", "?name=nope"), ("PUT", ""), ("GET", "?node=c1&service=web")):
            ask(lab, n, m, "/v1/event/list" + q)
        lab.say(f"=== usage, features, utilization, asked of {n}")
        for m, path in (("GET", "usage"), ("GET", "usage?stale"), ("GET", "usage?global"), ("GET", "usage?dc=nope"), ("PUT", "usage"), ("GET", "utilization"), ("POST", "utilization"), ("PUT", "utilization"), ("GET", "features"), ("GET", "features?stale"),
                        ("GET", "features?dc=nope"), ("PUT", "features"), ("GET", "feature"), ("GET", "feature/"), ("GET", "feature/localized-dns"), ("GET", "feature/nope"), ("DELETE", "feature/localized-dns")):
            ask(lab, n, m, "/v1/operator/" + path, cut=1200)
        for q, body in (("", None), ("", ""), ("", {}), ("", {"Enabled": True}), ("", {"Enabled": "yes"}), ("", {"Bogus": 1, "Enabled": True}), ("?cas=1", {"Enabled": False}), ("?cas=x", {"Enabled": False}), ("?cas=0", {"Enabled": False}), ("", {"Enabled": False}), ("", {"DesiredEnabled": True})):
            ask(lab, n, "PUT", "/v1/operator/feature/localized-dns" + q, body=body)
        i = lab.get(n, "/v1/operator/feature/localized-dns").json()
        ask(lab, n, "PUT", f"/v1/operator/feature/localized-dns?cas={(i.get('Gate') or i).get('PolicyIndex')}", body={"Enabled": False})
        ask(lab, n, "PUT", "/v1/operator/feature/nope", body={"Enabled": False})
    lab.say("=== force-leave of members that live, fail or left")
    ask(lab, "c1", "PUT", "/v1/agent/force-leave/c2")
    for t in (1, 2, 5):
        lab.say(f"c2 as s1 has it: {next((m['Status'] for m in lab.get('s1', '/v1/agent/members').json() if m['Name'] == 'c2'), 'not there')}")
        time.sleep(t)
    lab.signal("c3", "KILL")
    status = lambda at, n: next((m["Status"] for m in lab.get(at, "/v1/agent/members").json() if m["Name"] == n), None)
    while status("c1", "c3") != 4:
        time.sleep(0.2)
    ask(lab, "c1", "PUT", "/v1/agent/force-leave/c3")
    lab.say(f"c3: c1 has {status('c1', 'c3')}, s1 has {status('s1', 'c3')}")
    ask(lab, "c1", "PUT", "/v1/agent/force-leave/c3?prune")
    lab.say(f"c3: c1 has {status('c1', 'c3')}, s1 has {status('s1', 'c3')}")
    ask(lab, "s1", "PUT", "/v1/agent/force-leave/s1")
    ask(lab, "s1", "PUT", "/v1/agent/force-leave/s1.dc1?wan=1")
    time.sleep(2)
    lab.say(f"s1: itself has {status('s1', 's1')}, c1 has {status('c1', 's1')}")
