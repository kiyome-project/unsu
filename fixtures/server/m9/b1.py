#!/usr/bin/env python3
"""B1: the messages of Subscribe on the RPC port (docs/protocol/agent.md 11.1). b1.py RUN
sub.py subscribes at a server, then entries come, change and go through the catalog. Needs `hpack` from PyPI for sub.py."""
import json, sys, time
from lab import Lab, message, subscription

HEALTH, CONNECT, LIST = 1, 2, 7
CONFIG = [{"Kind": "service-defaults", "Name": "web", "Protocol": "http"}, {"Kind": "proxy-defaults", "Name": "global", "Config": {"k": "v"}}, {"Kind": "service-resolver", "Name": "web", "ConnectTimeout": "3s"},
          {"Kind": "service-router", "Name": "web"}, {"Kind": "service-splitter", "Name": "web", "Splits": [{"Weight": 100}]}, {"Kind": "service-intentions", "Name": "web", "Sources": [{"Name": "a", "Action": "allow"}]},
          {"Kind": "ingress-gateway", "Name": "ig", "Listeners": [{"Port": 8080, "Protocol": "http", "Services": [{"Name": "web"}]}]}, {"Kind": "terminating-gateway", "Name": "tg", "Services": [{"Name": "web"}]},
          {"Kind": "mesh", "TransparentProxy": {}}, {"Kind": "exported-services", "Name": "default", "Services": []}, {"Kind": "api-gateway", "Name": "ag", "Listeners": [{"Name": "l", "Port": 81, "Protocol": "http"}]},
          {"Kind": "http-route", "Name": "hr", "Parents": [{"Kind": "api-gateway", "Name": "ag"}], "Rules": [{"Services": [{"Name": "web"}]}]}, {"Kind": "tcp-route", "Name": "tr", "Services": [{"Name": "web"}]},
          {"Kind": "jwt-provider", "Name": "jp", "JSONWebKeySet": {"Local": {"Filename": "x"}}}]

with Lab("b1", 107, sys.argv[1]) as lab:
    def reg(what, *entries, path="register"):
        lab.say(f"=== {what}")
        for e in entries:
            lab.do("s1", f"/v1/catalog/{path}", e)
        time.sleep(1)

    def node(i, **kw):
        return {"Node": f"n{i}", "Address": f"192.0.2.{i}"} | kw

    web = lambda i, **kw: node(i, Service={"ID": f"web-{i}", "Service": "web", "Port": 80} | kw)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    everything = node(1, ID="11111111-1111-4111-8111-111111111111", TaggedAddresses={"lan": "192.0.2.101", "wan": "192.0.2.102"}, NodeMeta={"node-k": "node-v"}, Locality={"Region": "reg", "Zone": "zon"},
                      Service={"Kind": "", "ID": "web-1", "Service": "web", "Tags": ["tag-a", "tag-b"], "Address": "192.0.2.103", "TaggedAddresses": {"lan": {"Address": "192.0.2.104", "Port": 1004}}, "Meta": {"svc-k": "svc-v"},
                               "Port": 1003, "SocketPath": "/sock", "Weights": {"Passing": 7, "Warning": 6}, "EnableTagOverride": True, "Locality": {"Region": "sreg", "Zone": "szon"}},
                      Checks=[{"CheckID": "chk", "Name": "chk-name", "Status": "warning", "Notes": "chk-notes", "Output": "chk-output", "ServiceID": "web-1", "Type": "ttl", "Interval": "14s", "Timeout": "15s", "ExposedPort": 1005,
                               "Definition": {"HTTP": "http://x/", "Header": {"H": ["h1", "h2"]}, "Method": "PUT", "Body": "body", "TLSServerName": "sni", "TLSSkipVerify": True, "TCP": "tcp:1", "UDP": "udp:1", "OSService": "os",
                                              "Interval": "11s", "Timeout": "12s", "DeregisterCriticalServiceAfter": "13m"}},
                              {"CheckID": "node-chk", "Name": "node-chk", "Status": "passing"}])
    reg("one instance with every field", everything)
    lab.say(f"   health of web: {json.dumps(lab.get('s1', '/v1/health/service/web').json())}")
    lab.subscribe("s1", {"web": subscription(HEALTH, "web"), "none": subscription(HEALTH, "none"), "connect web": subscription(CONNECT, "web"), "list": subscription(LIST),
                         "topic 0": subscription(0, "web"), "topic 99": subscription(99, "web"), "all of health": subscription(HEALTH), "list with a key": subscription(LIST, "web"),
                         "neither": message((1, HEALTH), (5, "dc1"))} | {f"topic {t} with a key": subscription(t, "web") for t in (18, 19, 20)})
    time.sleep(2)
    reg("a second instance", web(2))
    reg("an instance with several ports", node(5, Service={"ID": "web-5", "Service": "web", "Ports": [{"Name": "http", "Port": 5001, "Default": True}, {"Name": "admin", "Port": 5002}]}))
    lab.do("s1", "/v1/catalog/deregister", {"Node": "n5"})
    reg("the same again: nothing changes", web(2))
    reg("a field of the service changes", web(2, Port=81))
    reg("a check comes", node(2, Check={"CheckID": "c", "Name": "c", "ServiceID": "web-2", "Status": "passing"}))
    reg("the Output of a check changes", node(2, Check={"CheckID": "c", "Name": "c", "ServiceID": "web-2", "Status": "passing", "Output": "new"}))
    reg("the address of the node changes", node(2) | {"Address": "192.0.2.22"})
    reg("a check of the node comes", node(2, Address="192.0.2.22", Check={"CheckID": "of-node", "Name": "of-node", "Status": "critical"}))
    reg("a second instance on the same node", node(2, Address="192.0.2.22", Service={"ID": "web-2b", "Service": "web", "Port": 82}))
    reg("a check of a node with two instances changes", node(2, Address="192.0.2.22", Check={"CheckID": "of-node", "Name": "of-node", "Status": "passing"}))
    reg("a check goes", {"Node": "n2", "CheckID": "c"}, path="deregister")
    reg("an instance goes", {"Node": "n2", "ServiceID": "web-2b"}, path="deregister")
    reg("web-2 is called other from now on", node(2, Address="192.0.2.22", Service={"ID": "web-2", "Service": "other"}))
    reg("and web again", node(2, Address="192.0.2.22", Service={"ID": "web-2", "Service": "web"}))
    lab.say("=== two instances and a third thing in one transaction")
    lab.do("s1", "/v1/txn", [{"Service": {"Verb": "set", "Node": "n2", "Service": {"ID": f"t{i}", "Service": n}}} for i, n in enumerate(("web", "web", "third"))])
    time.sleep(1)
    reg("the node of three instances goes", {"Node": "n2"}, path="deregister")
    reg("a proxy of web", node(3, Service={"Kind": "connect-proxy", "ID": "px", "Service": "web-proxy", "Port": 90, "Proxy": {"DestinationServiceName": "web"}}))
    reg("a Connect-native instance", node(3, Service={"ID": "native", "Service": "web", "Port": 91, "Connect": {"Native": True}}))
    reg("an instance of WEB", node(4, Service={"ID": "up", "Service": "WEB"}))
    reg("the first instance goes: web has one left", {"Node": "n1"}, path="deregister")
    reg("the nodes n3 and n4 go: web has none", {"Node": "n3"}, {"Node": "n4"}, path="deregister")
    lab.say("=== 6 instances, then a new subscription")
    for i in range(6):
        lab.do("s1", "/v1/catalog/register", web(100 + i), quiet=True)
    at = int(lab.get("s1", "/v1/health/service/web").head["X-Consul-Index"])
    lab.subscribe("s1", {"many": subscription(HEALTH, "web"), "many, as WEB": subscription(HEALTH, "WEB")})
    time.sleep(2)
    lab.say(f"=== the index of the last change, {at}, in each field that is not known, as a number and as a text")
    lab.subscribe("s1", {f"field {k}": subscription(HEALTH, "web", (k, at)) for k in (2, 3, 4, 6, 7, 8)} | {f"field {k}, a text": subscription(HEALTH, "web", (k, "x")) for k in (2, 3, 4, 6, 7, 8)})
    time.sleep(2)
    lab.say("=== every kind of config entry, one after the other: which topic shows it")
    p = lab.subscribe("s1", {f"topic {t}": subscription(t) for t in range(3, 19) if t != LIST})
    time.sleep(3)
    for c in CONFIG:
        lab.do("s1", "/v1/config", c)
        time.sleep(0.5)
    time.sleep(2)
