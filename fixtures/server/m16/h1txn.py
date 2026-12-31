#!/usr/bin/env python3
"""H1: when a check may name a service that is not there (docs/protocol/http-api.md 9.21). h1txn.py RUN
One server. Every case has a node and a service of its own, and says what the catalog has after it."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
from lab import Lab  # noqa: E402

FULL = {"Type": "tcp", "ServiceTags": ["x"], "Notes": "", "Definition": {"Interval": "40s", "Timeout": "80s", "TCP": "192.0.2.9:1"}}


def ops(n, s, check, order="NSC", verb="set"):
    d = {"N": {"Node": {"Verb": "set", "Node": {"Node": n, "Address": "192.0.2.1"}}},
         "S": {"Service": {"Verb": "set", "Node": n, "Service": {"ID": s, "Service": s + "-name", "Tags": ["t"], "Port": 80}}},
         "C": {"Check": {"Verb": verb, "Check": {"Node": n, "CheckID": "c", "Name": "c", "Status": "passing", "ServiceID": s} | check}},
         "c": {"Check": {"Verb": "delete", "Check": {"Node": n, "CheckID": "c"}}},
         "s": {"Service": {"Verb": "delete", "Node": n, "Service": {"ID": s, "Service": s + "-name"}}},
         "g": {"Check": {"Verb": "get", "Check": {"Node": n, "CheckID": "c"}}}}
    return [d[o] for o in order]


with Lab("h1txn", 164, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    i = 0

    def case(text, *steps):
        """steps: (order, fields of the check, verb); None: the node and its service first, each in a request of its own."""
        global i
        i += 1
        n, s = f"n{i}", f"s{i}"
        lab.say(f"=== {i}. {text}")
        for order, check, *verb in steps:
            check = {k: v.replace("SVC", s) if isinstance(v, str) else v for k, v in check.items()}
            lab.do("s1", "/v1/txn", ops(n, s, check, order, *verb))
        for path in (f"/v1/health/node/{n}", f"/v1/health/service/{s}-name", f"/v1/health/checks/{s}-name", "/v1/health/checks/other"):
            a = lab.get("s1", path).json()
            lab.say(f"   {path}: " + json.dumps([{k: c[k] for k in ("CheckID", "ServiceID", "ServiceName", "ServiceTags", "Type")} for x in a for c in x.get("Checks", [x])]))

    NAME = {"ServiceName": "SVC-name"}
    case("node, service and check in one transaction; the check has the ID of the service alone", ("NSC", {}))
    case("the same with every other field, but no name of the service", ("NSC", FULL))
    case("with the name of the service", ("NSC", NAME))
    case("with the name and every other field", ("NSC", NAME | FULL))
    case("with a wrong name", ("NSC", {"ServiceName": "other"}))
    case("with the name, the check before the service", ("NCS", NAME))
    case("with the name, and no such service at all", ("NC", NAME))
    case("the ID alone, and no such service at all", ("NC", {}))
    case("the service is there from an earlier transaction, no name", ("NS", {}), ("Cg", {}))
    case("the service is there from an earlier transaction, a wrong name", ("NS", {}), ("Cg", {"ServiceName": "other"}))
    case("a name without an ID", ("NSCg", {"ServiceID": "", "ServiceName": "SVC-name"}))
    case("with the name, by cas with index 0", ("NSC", NAME, "cas"))
    case("no node, with the name", ("C", NAME))
    case("with the name, read in the same transaction", ("NSCg", NAME))
    case("the service and then its check are deleted in one transaction", ("NSC", NAME), ("sc", {}))
    case("the check and then its service are deleted in one transaction", ("NSC", NAME), ("cs", {}))
    lab.say("=== the same over catalog/register")
    for n, check in (("r1", {"ServiceID": "nope"}), ("r2", {"ServiceID": "nope", "ServiceName": "nope-name"}), ("r3", {"ServiceName": "nope-name"})):
        lab.do("s1", "/v1/catalog/register", {"Node": n, "Address": "192.0.2.1", "Check": {"CheckID": "c", "Name": "c", "Status": "passing"} | check})
        lab.say(f"   /v1/health/node/{n}: {lab.get('s1', '/v1/health/node/' + n)}")
