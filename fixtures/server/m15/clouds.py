"""Stands in for AWS, Azure, GCE and Kubernetes inside the network namespace of one container that has no network but `lo`.
`clouds.py DIR [all]`: with `all` every header is noted as it came, in its order (g2.py). DIR has cert and key; DIR/plan is read for each request ({"no": [hosts that never answer], "status": {path part: code}}). Each request is one JSON line on stdout.
The answers are written from the public API references (docs/protocol/auto-join.md 8); the addresses are chosen so that each one tells where it was read."""
import http.server, json, ssl, sys, threading, time, urllib.parse

DIR = sys.argv[1]
SHOWN = ("metadata", "metadata-flavor", "x-aws-ec2-metadata-token", "x-aws-ec2-metadata-token-ttl-seconds", "x-amz-target", "x-amz-security-token", "content-type", "user-agent", "authorization", "x-goog-user-project")


def nic(index, ip, more=(), public=None, v6=()):
    assoc = f"<association><publicIp>{public}</publicIp></association>" if public else ""
    ips = "".join(f"<item><privateIpAddress>{a}</privateIpAddress><primary>{str(a == ip).lower()}</primary></item>" for a in (*more, ip))
    return (f"<item><networkInterfaceId>eni-{index}</networkInterfaceId><status>in-use</status><privateIpAddress>{ip}</privateIpAddress>"
            f"<attachment><deviceIndex>{index}</deviceIndex><status>attached</status></attachment>{assoc}<privateIpAddressesSet>{ips}</privateIpAddressesSet>"
            f"<ipv6AddressesSet>{''.join(f'<item><ipv6Address>{a}</ipv6Address></item>' for a in v6)}</ipv6AddressesSet></item>")


def instance(i, state, ip=None, public=None, v6=None, nics=""):
    return (f"<item><reservationId>r-{i}</reservationId><instancesSet><item><instanceId>i-{i}</instanceId><instanceState><code>16</code><name>{state}</name></instanceState>"
            + (f"<privateIpAddress>{ip}</privateIpAddress>" if ip else "") + (f"<ipAddress>{public}</ipAddress>" if public else "") + (f"<ipv6Address>{v6}</ipv6Address>" if v6 else "")
            + f"<networkInterfaceSet>{nics}</networkInterfaceSet></item></instancesSet></item>")


def ec2(form):
    two = form.get("NextToken") == "page2"
    items = instance(5, "running", "10.1.5.1") if two else (
        # 1: the interface with index 1 comes first; the instance names the address of index 0
        instance(1, "running", "10.1.1.1", "198.51.100.1", "2001:db8:1::1", nic(1, "10.1.1.2", public="198.51.100.2", v6=["2001:db8:1::2"]) + nic(0, "10.1.1.1", ["10.1.1.3"], "198.51.100.1", ["2001:db8:1::3", "2001:db8:1::1"]))
        + instance(2, "stopped", "10.1.2.1")
        # 3: addresses only at the interfaces
        + instance(3, "running", nics=nic(0, "10.1.3.1", public="198.51.100.3", v6=["2001:db8:3::1"]))
        + instance(4, "running", v6="2001:db8:4::1", nics=nic(0, "10.1.4.1")))
    return f'<DescribeInstancesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><requestId>q</requestId><reservationSet>{items}</reservationSet>{"" if two else "<nextToken>page2</nextToken>"}</DescribeInstancesResponse>'


def task(n, tags, ifaces, status="RUNNING", family="consul"):
    arn = f"arn:aws:ecs:eu-west-1:000000000000:task/c1/{n}"
    return {"taskArn": arn, "lastStatus": status, "desiredStatus": "RUNNING", "group": "family:" + family, "connectivity": "CONNECTED", "healthStatus": "HEALTHY", "launchType": "FARGATE", "attachments": [{"id": "a", "type": "ElasticNetworkInterface", "status": "ATTACHED", "details": [{"name": "privateIPv4Address", "value": f"10.2.{n}.9"}]}], "tags": [{"key": k, "value": v} for k, v in tags],
            "containers": [{"name": f"k{i}", "lastStatus": status, "networkInterfaces": [{"attachmentId": "a", "privateIpv4Address": a} for a in f]} for i, f in enumerate(ifaces)]}


def ecs(op, q):
    page = q.get("nextToken")
    if op == "ListClusters":
        return {"clusterArns": ["arn:aws:ecs:eu-west-1:000000000000:cluster/c2"]} if page else {"clusterArns": ["arn:aws:ecs:eu-west-1:000000000000:cluster/c1"], "nextToken": "page2"}
    if op == "ListServices":
        return {"serviceArns": ["arn:aws:ecs:eu-west-1:000000000000:service/c1/web"]}
    if op == "DescribeServices":
        return {"services": [{"serviceArn": a, "serviceName": "web", "clusterArn": q.get("cluster"), "tags": [{"key": "role", "value": "server"}]} for a in q["services"]], "failures": []}
    if op == "ListTasks":
        return {"taskArns": ["arn:aws:ecs:eu-west-1:000000000000:task/c1/4"]} if page else {"taskArns": [f"arn:aws:ecs:eu-west-1:000000000000:task/c1/{n}" for n in (1, 2, 3)], "nextToken": "page2"}
    if op == "DescribeTasks":
        have = [task(1, [("role", "server")], [["10.2.1.1", "10.2.1.2"], ["10.2.1.3"]]), task(2, [("role", "other")], [["10.2.2.1"]]), task(3, [("role", "server")], [[], ["10.2.3.1"]], "PENDING"), task(4, [("role", "server")], [["10.2.4.1"]])]
        return {"tasks": [t for t in have if t["taskArn"] in q["tasks"]], "failures": []}
    return None


def ipconf(ip, primary=True, version="IPv4"):
    return {"name": "c" + ip, "properties": {"privateIPAddress": ip, "primary": primary, "privateIPAddressVersion": version}}


def nics(vmss, page):
    def one(name, confs, tags, primary=True, vm=True):
        return {"name": name, "location": "westeurope", "tags": tags, "properties": {"primary": primary, "ipConfigurations": confs} | ({"virtualMachine": {"id": "/vm/" + name}} if vm else {})}
    t = {"role": "server"}
    if page:
        return [one("n5", [ipconf("10.3.5.1")], t)]
    if vmss:
        return [one("s1", [ipconf("10.4.1.2", False), ipconf("10.4.1.1")], {}), one("s1b", [ipconf("10.4.1.3")], {}, False)]
    return [one("n1", [ipconf("10.3.1.2", False), ipconf("10.3.1.1")], t), one("n1b", [ipconf("10.3.1.3")], t, False), one("n2", [ipconf("10.3.2.1")], {"role": "other"}), one("n3", [ipconf("10.3.3.1")], t, vm=False),
            one("n4", [ipconf("2001:db8:34::1", False, "IPv6"), ipconf("10.3.4.1")], t), one("n6", [ipconf("10.3.6.1")], {"Role": "server"}), one("n7", [ipconf("10.3.7.1")], {"role": "Server"})]


def gce(name, ips, tags, status="RUNNING", public="198.51.100.9"):
    return {"kind": "compute#instance", "name": name, "status": status, "tags": {"items": tags}, "networkInterfaces": [{"name": f"nic{i}", "networkIP": a, "accessConfigs": [{"natIP": public}]} for i, a in enumerate(ips)]}


def pods(ns):
    def one(name, ip, phase="Running", host="10.6.0.9", port=None, ready=True, ports=(), deleted=False):
        meta = {"name": name, "namespace": ns or "consul", "labels": {"app": "consul"}, "annotations": {"consul.hashicorp.com/auto-join-port": port} if port else {}}
        if deleted:
            meta["deletionTimestamp"] = "2026-12-31T00:00:00Z"
        status = {"phase": phase, "hostIP": host, "conditions": [{"type": "Ready", "status": str(ready)}]} | ({"podIP": ip, "podIPs": [{"ip": ip}, {"ip": "2001:db8:5::1"}]} if ip else {})
        return {"metadata": meta, "spec": {"containers": [{"name": "c", "ports": [{"name": n, "containerPort": p, "hostPort": h} for n, p, h in ports]}]}, "status": status}
    return [one("p1", "10.5.1.1"), one("p2", "10.5.2.1", "Pending"), one("p3", None), one("p4", "10.5.4.1", port="9301"), one("p5", "10.5.5.1", port="serflan", ports=[("rpc", 8300, 9300), ("serflan", 8311, 9311)]),
            one("p6", "10.5.6.1", port="nosuch", ports=[("rpc", 8300, 9300)]), one("p7", "10.5.7.1", ready=False), one("p8", "10.5.8.1", "Succeeded"), one("p9", "10.5.9.1", "Failed"), one("p10", "10.5.10.1", deleted=True), one("p11", "2001:db8:5::b")]


TOKEN = {"access_token": "unsu-test-key-token", "token_type": "Bearer", "expires_in": 3599}
ROLE = {"Code": "Success", "Type": "AWS-HMAC", "AccessKeyId": "unsu-test-key-role-id", "SecretAccessKey": "unsu-test-key-role", "Token": "unsu-test-key-session", "Expiration": "2099-01-01T00:00:00Z"}


def answer(host, method, path, q, body, head):
    if host.startswith("169.254.169.254") or host.startswith("metadata.google"):
        if path == "/latest/api/token":
            return "unsu-test-key-imds" if method == "PUT" else None
        if path == "/metadata/identity/oauth2/token":
            return TOKEN | {"expires_in": "3599", "expires_on": "4070908800", "not_before": "1500000000", "resource": q.get("resource")} if head.get("metadata") else None
        if path.startswith("/computeMetadata/"):
            return {"project/project-id": "p-meta", "instance/service-accounts/default/token": TOKEN, "instance/service-accounts/default/email": "sa@p", "instance/service-accounts/default/scopes": "s", "universe/universe-domain": "googleapis.com", "instance/zone": "projects/1/zones/europe-west1-b", "": "computeMetadata/"}.get(path.removeprefix("/computeMetadata/v1/"))
        return {"/": "latest\n", "/latest/meta-data/iam/security-credentials/": "role1", "/latest/meta-data/iam/security-credentials/role1": ROLE, "/latest/meta-data/iam/security-credentials-extended/": None, "/latest/meta-data/placement/region": "eu-west-1", "/latest/meta-data/placement/availability-zone": "eu-west-1a",
                "/latest/dynamic/instance-identity/document": {"region": "eu-west-1", "availabilityZone": "eu-west-1a", "instanceId": "i-1"}}.get(path)
    if host.startswith("169.254.170.2"):
        return {"AccessKeyId": "unsu-test-key-task-id", "SecretAccessKey": "unsu-test-key-task", "Token": "unsu-test-key-session", "Expiration": "2099-01-01T00:00:00Z"} if path == "/creds" else {"Cluster": "c1", "TaskARN": "arn:aws:ecs:eu-west-1:000000000000:task/c1/1", "AvailabilityZone": "eu-west-1a", "ContainerARN": "arn:aws:ecs:eu-west-1:000000000000:container/c1/1/x"}
    if "x-amz-target" in head:
        return ecs(head["x-amz-target"].split(".")[1], json.loads(body or "{}"))
    if "Action" in q:
        return ec2(q)
    if host.startswith("login."):
        if path.endswith("/openid-configuration"):
            t = f"https://{host}/ten1"
            return {"issuer": t + "/v2.0", "authorization_endpoint": t + "/oauth2/v2.0/authorize", "token_endpoint": t + "/oauth2/v2.0/token"}
        if path.endswith("/discovery/instance"):
            return {"tenant_discovery_endpoint": f"https://{host}/ten1/v2.0/.well-known/openid-configuration", "metadata": [{"preferred_network": host, "preferred_cache": host, "aliases": [host]}]}
        return TOKEN | {"expires_on": "4070908800", "not_before": "1500000000", "resource": q.get("resource", "")} if "token" in path else None
    if host.startswith("management."):
        vmss = "virtualMachineScaleSets" in path
        page = "page2" in q
        return {"value": nics(vmss, page)} | ({} if vmss or page else {"nextLink": f"https://{host}{path}?page2=1&api-version={q.get('api-version')}"})
    if path == "/token":
        return TOKEN
    if host.startswith("compute.") or host.startswith("www.googleapis"):
        p = path.split("/")
        if p[-1] == "zones":
            return {"kind": "compute#zoneList", "items": [{"name": z, "status": "UP"} for z in ("europe-west1-b", "europe-west1-c", "us-east1-b")]}
        first = [gce("g1", ["10.7.1.1", "10.7.1.2"], ["x", "consul"]), gce("g2", ["10.7.2.1"], ["consul"], "TERMINATED"), gce("g3", ["10.7.3.1"], ["consul2"]), gce("g4", [], ["consul"])]
        second = [gce("g5", ["10.7.5.1"], ["consul"])]
        if p[-1] == "instances" and p[-2] != "aggregated":
            z = p[-2]
            return {"kind": "compute#instanceList", "items": [gce("us", ["10.7.9.1"], ["consul"])] if z.startswith("us") else [] if z.endswith("c") else second if q.get("pageToken") else first} | ({"nextPageToken": "page2"} if z.endswith("west1-b") and not q.get("pageToken") else {})
        if p[-2:] == ["aggregated", "instances"]:
            return {"kind": "compute#instanceAggregatedList", "items": {"zones/europe-west1-b": {"instances": first + second}}}
        return {"name": p[-1]}
    if path.endswith("/pods"):
        return {"kind": "PodList", "apiVersion": "v1", "metadata": {}, "items": pods(path.split("/")[4] if "namespaces" in path else "")}
    return None


class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def go(self):
        at, host, (path, _, query) = time.time(), self.headers.get("Host", ""), self.path.partition("?")
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
        head = {k.lower(): v for k, v in self.headers.items()}
        form = body if "x-www-form" in head.get("content-type", "") else ""
        q = dict(urllib.parse.parse_qsl("&".join(filter(None, (query, form))), keep_blank_values=True))
        with open(DIR + "/plan") as f:
            plan = json.load(f)
        print(json.dumps({"at": at, "tls": self.server.tls, "host": host, "method": self.command, "path": self.path, "head": self.headers.items() if sys.argv[2:] else {k: head[k] for k in SHOWN if k in head}, "body": body}), flush=True)
        if any(host.startswith(h) for h in plan["no"]):
            time.sleep(100)
            return
        code = next((c for p, c in plan["status"].items() if p in host + self.path), None)
        a = answer(host, self.command, path, q, body, head) if code is None else {"error": "planned", "message": "planned"}
        out = (a if isinstance(a, str) else json.dumps(a)).encode() if a is not None else b"nothing there"
        self.send_response(code or (200 if a is not None else 404))
        self.send_header("Content-Type", "text/xml" if out[:1] == b"<" else "text/plain" if isinstance(a, str) else "application/json")
        self.send_header("Metadata-Flavor", "Google")
        if path == "/latest/api/token":
            self.send_header("X-Aws-Ec2-Metadata-Token-Ttl-Seconds", "21600")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)
    do_GET = do_POST = do_PUT = go

    def handle(self):
        try:
            super().handle()
        except OSError:
            pass  # the agent gave up

    def log_message(self, *a):
        pass


def serve(port, tls):
    s = http.server.ThreadingHTTPServer(("127.0.0.1" if tls else "0.0.0.0", port), H)
    s.tls = tls
    if tls:
        c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        c.load_cert_chain(DIR + "/cert", DIR + "/key")
        s.socket = c.wrap_socket(s.socket, server_side=True, do_handshake_on_connect=False)
    s.serve_forever()


threading.Thread(target=serve, args=(443, True), daemon=True).start()
print(json.dumps({"ready": 1}), flush=True)
threading.Thread(target=serve, args=(80, False), daemon=True).start()
if sys.argv[2:]:
    threading.Thread(target=serve, args=(8080, False), daemon=True).start()
sys.stdin.read()
