"""F1, events: which filter matches where, what a list keeps and in which order, the index and how a reader waits. Usage: f1events.py RUN"""
import json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m13")
from ops import DC2, Lab, ask, load, podman  # noqa: E402

RUN = sys.argv[1]
FILES = {"c1": {"s.json": json.dumps({"services": [{"name": "web", "tags": ["v1", "blue"]}, {"name": "db", "id": "db-7", "tags": ["master"]}, {"name": "api", "id": "x1"}]})},
         "c2": {"s.json": json.dumps({"services": [{"name": "webshop", "tags": ["v2"], "check": {"ttl": "1h", "status": "critical"}}]})}}

with Lab("f1events", 241, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for n in DC2:
        lab.agent(n, 21, "-bootstrap-expect=1", "-datacenter=dc2", f"-retry-join-wan={lab.p}11", server=True)
    for n in ("c1", "c2"):
        lab.agent(n, 30 + int(n[1]), join=[11], files=FILES[n])
    for n in ("s1", *DC2, "c1", "c2"):
        lab.ready(n)
    ALL = ("s1", "c1", "c2")
    names = lambda n, q="": [e["Name"] for e in lab.get(n, "/v1/event/list" + q).json()]

    lab.say("=== the filters: which of s1 (no service but consul), c1 (web v1,blue; db-7 = db master; x1 = api), c2 (webshop v2, critical) list the event")
    cases = ["", "node=c1", "node=c", "node=1", "node=^c1$", "node=C1", "node=(?i)C1", "node=c1|s1", "node=.*", "node=", "node=zz", "node=00000000-0000", "service=web", "service=^web$", "service=WEB", "service=e", "service=db-7", "service=^db$", "service=api", "service=x1", 
             "service=consul", "service=.*", "service=web&tag=v1", "service=web&tag=v", "service=web&tag=^v2$", "service=web&tag=master", "service=web&tag=blue", "service=web&tag=", "service=db&tag=v1", "service=.*&tag=.*", "service=consul&tag=.*",
             "node=c1&service=webshop", "node=c2&service=webshop", "node=c2&service=webshop&tag=V2", "tag=v1", "node=c1&tag=v1", "service=[", "service=web&tag=["]
    for i, q in enumerate(cases):
        a = lab.get("s1", f"/v1/event/fire/f{i}?{q}", method="PUT")
        if a.code != 200:
            lab.say(f"   {q!r}: {a}", a.at)
        else:
            e = a.json()
            cases[i] = (q, e)
    time.sleep(4)
    have = {n: set(names(n)) for n in ALL}
    for i, c in enumerate(cases):
        if isinstance(c, tuple):
            lab.say(f"   {c[0]!r:45} {' '.join(n if f'f{i}' in have[n] else '--' for n in ALL)}   NodeFilter {c[1]['NodeFilter']!r}, ServiceFilter {c[1]['ServiceFilter']!r}, TagFilter {c[1]['TagFilter']!r}")

    lab.say("=== a service that comes later, a node in maintenance")
    lab.do("c2", "/v1/agent/service/register", {"Name": "late", "Tags": ["x"]})
    lab.do("c2", "/v1/agent/maintenance?enable=true")
    lab.do("s1", "/v1/event/fire/latest?service=late&tag=x")
    time.sleep(2)
    lab.say(f"   c2 has it: {'latest' in names('c2')}; the first events of `late` are not added")

    lab.say("=== the list's own parameters on c1: ?name is exact or not, others")
    for q in ("?name=f0", "?name=f", "?name=F0", "?name=", "?node=c1", "?service=web", "?tag=v1", "?filter=Name==f0", "?filter=Name==\"f0\"", "?filter=x", "?dc=dc2", "?dc=nope", "?stale", "?index=x", "?wait=x"):
        a = lab.get("c1", "/v1/event/list" + q)
        lab.say(f"   {q}: {a.code}, index {a.head.get('X-Consul-Index')}, " + (f"{[e['Name'] for e in a.json()]}" if a.code == 200 else repr(a.text)), a.at)
    lab.say("=== the list of another datacenter; an event to it")
    a = ask(lab, "s1", "PUT", "/v1/event/fire/other?dc=dc2", "x")
    time.sleep(2)
    for n in ("s1", *DC2):
        lab.say(f"   {n}: {names(n)[-3:]}")

    lab.say("=== the index and the ID of the last event")
    for i in range(3):
        a = lab.get("c1", f"/v1/event/fire/ix{i}", method="PUT")
        time.sleep(1)
        for n in ("c1", "s1"):
            b = lab.get(n, "/v1/event/list")
            last = b.json()[-1]
            h = last["ID"].replace("-", "")
            lab.say(f"   {n}: last {last['Name']} {last['ID']}, X-Consul-Index {b.head['X-Consul-Index']}, first half ^ second half of the ID: {int(h[:16], 16) ^ int(h[16:], 16)}; headers {sorted(b.head)}")
    b = lab.get("c1", "/v1/event/list?name=ix1")
    h = b.json()[-1]["ID"].replace("-", "")
    lab.say(f"   ?name=ix1: X-Consul-Index {b.head['X-Consul-Index']}, of that event's ID: {int(h[:16], 16) ^ int(h[16:], 16)}")

    lab.say("=== waiting")
    def wait(q, then=None, after=1.0, timeout=20):
        t = time.time()
        r = lab.send("c1", "/v1/event/list" + q, timeout=timeout)
        time.sleep(after)
        if then:
            lab.get("c1", then, method="PUT")
        a = r.get()
        got = f"{[e['Name'] for e in a.json()][-3:]}, index {a.head.get('X-Consul-Index')}" if a.code == 200 else a.text
        lab.say(f"   list{q}, {then or 'nothing'} after {after:g} s: {a.code} after {a.took:.2f} s, {got}", t)
        return a
    now = lambda q="": lab.get("c1", "/v1/event/list" + q).head["X-Consul-Index"]
    wait(f"?index={now()}", "/v1/event/fire/w1")
    old = now()
    lab.get("c1", "/v1/event/fire/w2", method="PUT")
    time.sleep(1)
    wait(f"?index={old}")
    wait("?index=5")
    wait("?index=1")
    wait("?index=0")
    wait(f"?index={now()}&wait=3s")
    wait(f"?index={now()}&wait=100ms")
    wait(f"?name=w1&index={now('?name=w1')}&wait=5s", "/v1/event/fire/other")
    wait(f"?name=w1&index={now('?name=w1')}&wait=8s", "/v1/event/fire/w1")
    wait("?name=never&index=1&wait=4s", "/v1/event/fire/other")
    wait("?name=never2&index=1&wait=8s", "/v1/event/fire/never2")
    wait(f"?index={now()}&wait=8s", "/v1/event/fire/notme?node=zz")
    lab.say("=== the same name and payload again")
    ids = [lab.get("c1", "/v1/event/fire/same", method="PUT", body="p").json()["ID"] for _ in range(3)]
    time.sleep(1)
    lab.say(f"   {len(set(ids))} IDs, {names('c1', '?name=same')}")

    lab.say("=== 300 events: how many are kept, in which order")
    t = time.time()
    fired = []
    for i in range(300):
        fired.append(lab.get("c1", f"/v1/event/fire/n{i}", method="PUT", body=str(i)).json()["ID"])
    lab.say(f"   fired one after another in {time.time() - t:.1f} s")
    time.sleep(8)
    for n in ALL:
        l = lab.get(n, "/v1/event/list").json()
        k = [int(e["Name"][1:]) for e in l if e["Name"][1:].isdigit() and e["Name"][0] == "n"]
        miss = [i for i in range(min(k), 300) if i not in k]
        lab.say(f"   {n}: {len(l)} events, first {l[0]['Name']}, last {l[-1]['Name']}, in order: {k == sorted(k)}, LTime rises: {all(a['LTime'] < b['LTime'] for a, b in zip(l, l[1:]))}, missing after the first {miss[:10]} ({len(miss)})")
    lab.say("=== 40 events at once from three agents")
    qs = [lab.send(ALL[i % 3], f"/v1/event/fire/m{i}", method="PUT") for i in range(40)]
    [q.get() for q in qs]
    time.sleep(6)
    ls = {n: [e["Name"] for e in lab.get(n, "/v1/event/list").json()][-40:] for n in ALL}
    for n in ALL:
        lt = [e["LTime"] for e in lab.get(n, "/v1/event/list").json()][-40:]
        lab.say(f"   {n}: {sum(x[0] == 'm' for x in ls[n])} of 40; same order as s1: {ls[n] == ls['s1']}; by LTime: {lt == sorted(lt)}; an LTime more than once: {len(lt) - len(set(lt))}")

    lab.say("=== a restart of c1; an agent that joins later")
    lab.signal("c1", "TERM")
    lab.start("c1")
    lab.agent("c3", 33, join=[11])
    lab.ready("c1")
    lab.ready("c3")
    time.sleep(2)
    for n in ("c1", "c3"):
        l = lab.get(n, "/v1/event/list").json()
        lab.say(f"   {n}: {len(l)} events {[e['Name'] for e in l][-4:]}")
    lab.do("s1", "/v1/event/fire/after", "x")
    time.sleep(1)
    for n in ("c1", "c3", "s1"):
        l = lab.get(n, "/v1/event/list").json()
        lab.say(f"   {n}: {[(e['Name'], e['LTime']) for e in l][-2:]}")

    lab.say("=== the size: name, payload, filters")
    fire = lambda name, n, q="": lab.get("c1", f"/v1/event/fire/{name}{q}", method="PUT", body="y" * n)
    for name, n in (("x", 300), ("x", 301), ("x" * 100, 300)):
        a = fire(name, n)
        lab.say(f"   name of {len(name)}, payload of {n}: {a.code} {'' if a.code == 200 else a.text.strip()}")
    for name, q in (("x" * 50, ""), ("x" * 51, ""), ("x" * 100, ""), ("x" * 150, ""), ("x" * 200, ""), ("x", "?node=" + "c" * 100), ("x", "?node=" + "c" * 200), ("x", "?service=" + "c" * 200)):
        lo, hi = -1, 301
        while hi - lo > 1:
            mid = (lo + hi) // 2
            lo, hi = (mid, hi) if fire(name, mid, q).code == 200 else (lo, mid)
        lab.say(f"   name of {len(name)}{', filter of ' + str(len(q.split('=')[1])) if q else ''}: the longest payload taken is {lo}; one more: {fire(name, lo + 1, q).text.strip()[-90:]}")
    lab.say("=== what c1 and c2 log of the first three events")
    for n in ("c1", "c2"):
        lab.logs(n, r"(user|new) event: \S*name=f[012]\b", until=t)
