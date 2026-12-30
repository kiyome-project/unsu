#!/usr/bin/env python3
"""The list of the Go api suite's tests: the phase of each by the routes it asks (from the log of its agent) and by whether that agent
has ACLs, and how it ended. phases.py DIR/out RUN... after run.sh; prints tab-separated lines."""
import collections, glob, os, re, sys

out, runs = sys.argv[1], sys.argv[2:]
# The first pattern that fits decides; spec 11 says which phase brings what.
PHASES = [(3, r"acl/|agent/token/|agent/connect/authorize"), (4, r"agent/connect|connect/|config($|/|\?)|discovery-chain|peering|exported-services|imported-services|exchange|internal/(service-virtual-ip|ui/(gateway|metrics|service-topology))|"
           r"catalog/(connect|gateway-services)|health/(connect|ingress)"), (2, r"agent/(?!self|members|services|service/|checks|check/|health/)|event/|operator/(keyring|usage|feature-gates?|utilization)|\.\./debug"), (1, r".")]
tests = [l for l in open(out + "/list.txt").read().split() if l.startswith("Test")]
routes = collections.defaultdict(set)
for f in glob.glob(out + "/agents.*/*"):
    name = os.path.basename(f)
    t = max((t for t in tests if name.startswith(t)), key=len, default=None)
    if t is None:
        continue
    for m in re.finditer(r"Request finished: method=(\S+) url=(\S+)", open(f, errors="replace").read()):
        path = m[2].strip('"').split("?")[0]
        if path == "/v1/agent/connect/ca/roots" and "CARoots" not in name or path == "/v1/status/leader" and "Status" not in name:
            continue  # every server the suite starts is asked for these until it is ready
        path = re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}", ":id", path)
        routes[t].add(path.removeprefix("/v1/") if path.startswith("/v1/") else ".." + path)
for t, r in routes.items():
    if r - {"catalog/nodes", "health/node"} and "Nodes" not in t:  # asked while the suite waits for serfHealth
        r -= {x for x in r if x == "catalog/nodes" or x.startswith("health/node/") and "Health" not in t}


def ended(run):
    got = {m[2]: m[1] for m in re.finditer(r"^--- (PASS|FAIL|SKIP): (\S+)", open(f"{out}/{run}.log", errors="replace").read(), re.M)}
    return lambda t: got.get(t, "none")


acls = set()
for f in glob.glob(out + "/calls.*"):
    acls |= {max((t for t in tests if m[1].startswith(t)), key=len) for m in re.finditer(r'^ARGS agent -config-file /tmp/(Test\w+)[^\n]*\nCONFIG\n[^\n]*"acl":\{"enabled":true', open(f, errors="replace").read(), re.M)}

results = [ended(r) for r in runs]
print("test\tphase\t" + "\t".join(runs))
for t in tests:
    phase = max([next(p for p, pat in PHASES if re.match(pat, r)) for r in routes[t]] + [3] * (t in acls), default="-")
    print(f"{t}\t{phase}\t" + "\t".join(r(t) for r in results))
