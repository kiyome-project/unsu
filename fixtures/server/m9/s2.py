#!/usr/bin/env python3
"""S2: which requests consul-template v0.43.1 and envconsul v0.14.1 send (docs/protocol/agent.md 12). s2.py RUN
The released images, each through proxy.py to one server; a program for each function, so that the requests tell them apart."""
import json, subprocess, sys, threading, time
from lab import HERE, Lab, podman

CT, EC = "docker.io/hashicorp/consul-template:0.43.1", "docker.io/hashicorp/envconsul:0.14.1"
ONCE = {
    "key": '{{ key "app/a" }}', "keyOrDefault, not there": '{{ keyOrDefault "app/none" "d" }}', "keyExists": '{{ keyExists "app/a" }}', "keyExistsGet": '{{ with keyExistsGet "app/a" }}{{ .Value }}{{ end }}',
    "ls": '{{ range ls "app" }}{{ .Key }}={{ .Value }} {{ end }}', "safeLs": '{{ range safeLs "app" }}{{ .Key }} {{ end }}', "tree": '{{ range tree "app" }}{{ .Key }} {{ end }}',
    "key of a datacenter": '{{ key "app/a@dc1" }}', "service": '{{ range service "web" }}{{ .Address }}:{{ .Port }} {{ .Status }} {{ end }}', "service with a tag": '{{ range service "t.web" }}{{ .ID }} {{ end }}',
    "service, near": '{{ range service "web@dc1~_agent" }}{{ .ID }} {{ end }}', "service, any": '{{ range service "web|any" }}{{ .ID }} {{ end }}', "service, passing and warning": '{{ range service "web|passing,warning" }}{{ .ID }} {{ end }}',
    "services": '{{ range services }}{{ .Name }} {{ .Tags }} {{ end }}', "nodes": '{{ range nodes }}{{ .Node }} {{ end }}', "node, of the agent": "{{ with node }}{{ .Node.Node }} {{ range .Services }}{{ .Service }} {{ end }}{{ end }}",
    "node": '{{ with node "n1" }}{{ .Node.Address }}{{ end }}', "datacenters": "{{ datacenters }}", "connect": '{{ range connect "web" }}{{ .ID }} {{ end }}', "caRoots": "{{ range caRoots }}{{ .Name }}{{ end }}",
    "caLeaf": '{{ with caLeaf "web" }}{{ .Service }}{{ end }}', "partitions": "{{ range partitions }}{{ .Name }}{{ end }}", "exportedServices": '{{ range exportedServices "default" }}{{ .Service }}{{ end }}',
}

with Lab("s2", 110, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    for k, v in {"app/a": "1", "app/b": "2", "app/sub/c": "3"}.items():
        lab.do("s1", f"/v1/kv/{k}", v, quiet=True)
    lab.do("s1", "/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": 80, "Tags": ["t"]}, "Check": {"CheckID": "c", "Name": "c", "ServiceID": "web", "Status": "passing"}}, quiet=True)
    proxy = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/proxy.py", lab.p + "1", "8500", lab.agents["s1"]], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    lab.helpers.append(proxy)
    seen, heads = [], set()

    def read():
        for m in map(json.loads, proxy.stdout):
            seen.append(m)
            lab.say(f"   {m['method']} {m['path']} -> {m['code']}, index {m['index']}, {m['took']:.2f} s" + (f", body {m['body'][:200]}" if m["body"] else ""), m["at"])
            h = json.dumps({k: v for k, v in m["head"].items() if k not in ("Host", "Content-Length")}, sort_keys=True)
            if h not in heads:
                heads.add(h)
                lab.say(f"      its headers: {h}", m["at"])
    threading.Thread(target=read, daemon=True).start()
    n = 0

    def run(image, args, files=None, wait=True):
        global n
        n += 1
        name = f"{lab.pre}tool{n}"
        lab.agents[f"tool{n}"] = lab.p + str(100 + n)  # so that it goes with the others
        podman("create", "--name", name, "--network", lab.net, "--ip", lab.p + str(100 + n), "--memory", "512m", "--log-driver", "k8s-file", "--entrypoint", "/bin/consul-template" if image == CT else "/bin/envconsul", image,
               "-consul-addr", lab.p + "1:8500", "-log-level", "info", *args)
        for f, text in (files or {}).items():
            lab.put(f"tool{n}", f, text)
        podman("start", name)
        if wait:
            try:
                code = podman("wait", name, timeout=15).strip()
            except subprocess.TimeoutExpired:
                code = "none, it still runs after 15 s"
            end(f"tool{n}", code)
        return f"tool{n}"

    def end(t, code):
        out = [l for l in lab.output(t) if "[INFO]" not in l]
        lab.say(f"   {t}: exit code {code}, output: {' | '.join(out)[:500]}")
        podman("rm", "-f", "-v", "-t", "0", lab.pre + t)

    def stop(t):
        for sig in ("TERM", "INT", "KILL"):
            podman("kill", "-s", sig, lab.pre + t)
            try:
                return end(t, f"{podman('wait', lab.pre + t, timeout=10).strip()} after SIG{sig}")
            except subprocess.TimeoutExpired:
                lab.say(f"   {t}: SIG{sig} does not end it")

    for what, text in ONCE.items():
        lab.say(f"=== consul-template -once, {what}: {text}")
        run(CT, ["-once", "-dry", "-template", "/tmp/t.ctmpl:/tmp/out"], {"/tmp/t.ctmpl": text})
    for what, args in {"-prefix": ["-prefix", "app"], "-service-query, whole prefix": ["-service-query", "web"], "-upcase -sanitize": ["-prefix", "app", "-upcase", "-sanitize"], "-prefix that is not there": ["-prefix", "none"]}.items():
        lab.say(f"=== envconsul -once, {what}")
        run(EC, ["-once", *args, "env"])

    lab.say("=== consul-template that stays: a key, a service, a list; then changes, 70 s of quiet, the server away for 10 s")
    t = run(CT, ["-template", "/tmp/t.ctmpl:/tmp/out"], {"/tmp/t.ctmpl": '{{ key "app/a" }} {{ range service "web" }}{{ .Port }} {{ end }}{{ range ls "app" }}{{ .Key }} {{ end }}{{ keyOrDefault "app/none" "d" }}'}, wait=False)
    e = run(EC, ["-prefix", "app", "sleep", "1000"], wait=False)
    time.sleep(5)
    lab.do("s1", "/v1/kv/app/a", "changed")
    time.sleep(3)
    lab.do("s1", "/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": 81, "Tags": ["t"]}})
    time.sleep(70)
    lab.signal("s1", "KILL")
    time.sleep(10)
    lab.start("s1")
    time.sleep(30)
    lab.do("s1", "/v1/kv/app/a", "changed again")
    time.sleep(5)
    for x in (t, e):
        stop(x)
    lab.say("=== two consul-templates with -dedup")
    a, b = (run(CT, ["-dedup", "-template", "/tmp/t.ctmpl:/tmp/out"], {"/tmp/t.ctmpl": '{{ key "app/a" }}'}, wait=False) for _ in range(2))
    time.sleep(8)
    lab.do("s1", "/v1/kv/app/a", "for both")
    time.sleep(5)
    for x in (a, b):
        stop(x)
