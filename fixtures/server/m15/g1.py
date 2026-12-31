"""G1: cloud auto-join of one Consul 2.1.1 client agent. `g1.py RUN [case ...]`. The container has no network at all (`--network none`): the names of the
clouds stand in its /etc/hosts as 127.0.0.1, the metadata addresses are on its `lo`, and clouds.py answers there. No request can leave it."""
import json, os, re, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
run, only = sys.argv[1], sys.argv[2:]
name = f"m15g1r{run}"
image = re.search(r"image: (docker.io/hashicorp/consul:\S+)", open(HERE + "/../../../devenv/compose.yaml").read())[1]
HOSTS = ["ec2.eu-west-1.amazonaws.com", "ecs.eu-west-1.amazonaws.com", "sts.amazonaws.com", "sts.eu-west-1.amazonaws.com", "metadata.google.internal", "compute.googleapis.com", "www.googleapis.com", "oauth2.googleapis.com",
         "login.microsoftonline.com", "management.azure.com", "k8s.test"]
AWS = "provider=aws region=eu-west-1 tag_key=role tag_value=server"
KEYS = "access_key_id=unsu-test-key-id secret_access_key=unsu-test-key-secret"
ECS = f"{AWS} {KEYS} service=ecs"
AZ = "provider=azure subscription_id=sub1"
SP = "tenant_id=ten1 client_id=cli1 secret_access_key=\"unsu-test-key=az=\""
GCE = "provider=gce project_name=p1 tag_value=consul"
SA = " credentials_file=/t/gce.json"
K8S = "provider=k8s kubeconfig=/t/kube"
NO_AWS, NO_META = "169.254.169.254", "metadata.google"
# case: (retry_join entries, environment, plan, seconds)
CASES = {
    "aws": ([f"{AWS} {KEYS}"], {}, {}, 9), "aws-public": ([f"{AWS} {KEYS} addr_type=public_v4"],), "aws-public6": ([f"{AWS} {KEYS} addr_type=public_v6"],), "aws-type": ([f"{AWS} {KEYS} addr_type=odd"],),
    "aws-notag": ([f"provider=aws region=eu-west-1 {KEYS}"],), "aws-403": ([f"{AWS} {KEYS}"], {}, {"status": {"ec2.": 403}}), "aws-503": ([f"{AWS} {KEYS}"], {}, {"status": {"ec2.": 503}}, 12), "aws-endpoint": ([f"{AWS} {KEYS} endpoint=http://127.0.0.1/"],),
    "aws-env": ([AWS], {"AWS_ACCESS_KEY_ID": "unsu-test-key-env-id", "AWS_SECRET_ACCESS_KEY": "unsu-test-key-env", "AWS_SESSION_TOKEN": "unsu-test-key-session"}),
    "aws-file": ([AWS], {"AWS_SHARED_CREDENTIALS_FILE": "/t/aws"}), "aws-container": ([AWS], {"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/creds"}),
    "aws-web": ([AWS], {"AWS_ROLE_ARN": "arn:aws:iam::000000000000:role/r", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t/sa/token"}), "aws-region": ([f"provider=aws tag_key=role tag_value=server {KEYS}"], {"AWS_REGION": "eu-west-1"}), "aws-role": (["provider=aws tag_key=role tag_value=server"],), "aws-role-v1": (["provider=aws tag_key=role tag_value=server"], {}, {"status": {"/latest/api/token": 404}}), "aws-role-403": (["provider=aws tag_key=role tag_value=server"], {}, {"status": {"/latest/": 403}}),
    "aws-silent": ([AWS], {}, {"no": [NO_AWS]}, 40), "aws-silent-region": (["provider=aws tag_key=role tag_value=server"], {}, {"no": [NO_AWS]}, 40),
    "ecs": ([ECS + " ecs_cluster=c1"],), "ecs-all": ([ECS],), "ecs-family": ([ECS + " ecs_cluster=c1 ecs_family=consul"],), "ecs-region": ([f"provider=aws service=ecs ecs_cluster=c1 tag_key=role tag_value=server {KEYS}"], {"ECS_CONTAINER_METADATA_URI_V4": "http://169.254.170.2/v4/x"}),
    "azure": ([f"{AZ} {SP} tag_name=role tag_value=server"],), "azure-single": ([f"{AZ} tenant_id=ten1 client_id=cli1 secret_access_key='unsu-test-key=az=' tag_name=role tag_value=server"],), "azure-env": (["provider=azure tag_name=role tag_value=server"], {"ARM_SUBSCRIPTION_ID": "sub1", "ARM_TENANT_ID": "ten1", "ARM_CLIENT_ID": "cli1", "ARM_CLIENT_SECRET": "unsu-test-key-az"}),
    "azure-msi": ([f"{AZ} tag_name=role tag_value=server"],), "azure-msi-id": ([f"{AZ} client_id=cli1 tag_name=role tag_value=server"], {"AZURE_CLIENT_ID": "msi1"}), "azure-silent": ([f"{AZ} tag_name=role tag_value=server"], {}, {"no": [NO_AWS]}, 60),
    "azure-vmss": ([f"{AZ} {SP} resource_group=rg1 vm_scale_set=ss1"],), "azure-vmss-only": ([f"{AZ} {SP} vm_scale_set=ss1"],), "azure-nosub": ([f"provider=azure {SP} tag_name=role tag_value=server"],), "azure-403": ([f"{AZ} {SP} tag_name=role tag_value=server"], {}, {"status": {"management.": 403}}), "azure-401": ([f"{AZ} {SP} tag_name=role tag_value=server"], {}, {"status": {"login.": 401}}),
    "gce-file": ([GCE + " credentials_file=/t/gce.json"],), "gce-env": ([GCE], {"GOOGLE_APPLICATION_CREDENTIALS": "/t/gce.json"}), "gce-home": ([GCE], {"HOME": "/t/home"}), "gce-meta": (["provider=gce tag_value=consul"],), "gce-meta-host": (["provider=gce tag_value=consul"], {"GCE_METADATA_HOST": "metadata.google.internal"}), "gce-zone": ([GCE + SA + " zone_pattern=europe-.*"],), "gce-zone-part": ([GCE + SA + " zone_pattern=west1-b"],),
    "gce-badzone": ([GCE + SA + " zone_pattern=("],), "gce-silent": ([GCE], {"GCE_METADATA_HOST": "metadata.google.internal"}, {"no": [NO_AWS, NO_META]}, 60), "gce-silent-project": (["provider=gce tag_value=consul"], {}, {"no": [NO_AWS, NO_META]}, 60), "gce-project": (["provider=gce tag_value=consul credentials_file=/t/gce.json"],), "gce-403": ([GCE + " credentials_file=/t/gce.json"], {}, {"status": {"compute.": 403}}), "gce-label": (["provider=gce project_name=p1 label_key=role label_value=server" + SA],), "gce-label-key": (["provider=gce project_name=p1 label_key=role" + SA],), "gce-both": ([GCE + " label_key=role label_value=server" + SA],), "gce-notag": (["provider=gce project_name=p1"],),
    "k8s": ([K8S],), "k8s-select": ([K8S + ' namespace=ns1 label_selector="app=consul,component=server" field_selector="status.phase=Running"'],), "k8s-empty": ([K8S + ' namespace=""'],), "k8s-host": ([K8S + " host_network=true"],), "k8s-host-odd": ([K8S + " host_network=maybe"],), "k8s-env": (["provider=k8s"], {"KUBECONFIG": "/t/kube"}), "k8s-home": (["provider=k8s"], {"HOME": "/t/home"}),
    "k8s-pod": (["provider=k8s"], {"KUBERNETES_SERVICE_HOST": "k8s.test", "KUBERNETES_SERVICE_PORT": "443"}), "k8s-none": (["provider=k8s"],), "k8s-403": ([K8S], {}, {"status": {"/pods": 403}}), "k8s-silent": ([K8S], {}, {"no": ["k8s.test"]}, 60),
    "syn-order": ([f"region=eu-west-1 {KEYS} tag_key=role provider=aws tag_value=server"],), "syn-upper": ([f"Provider=aws {AWS[13:]} {KEYS}"],), "syn-name": ([f"provider=AWS {AWS[13:]} {KEYS}"],), "syn-unknown": (["provider=nosuch x=unsu-test-key-x"],), "syn-empty": (["provider= tag_key=a"],), "syn-extra": ([f"{AWS} {KEYS} bogus=1"],),
    "syn-twice": ([f"{AWS} {KEYS} tag_value=second"],), "syn-escape": ([f'provider=aws region=eu-west-1 tag_key="a \\"b\\" \\\\ c=d" tag_value="x  y" {KEYS}'],), "syn-single": ([f"provider=aws region=eu-west-1 tag_key='a b' tag_value='c' {KEYS}"],), "syn-open": ([f'{AWS} {KEYS} bogus="x'],), "syn-noequals": ([f"{AWS} {KEYS} bogus"],), "syn-spaces": ([f"  provider=aws   region=eu-west-1 tag_key = role tag_value=server {KEYS}"],),
    "syn-plus": ([f"provider=aws region=eu-west-1 tag_key=a+b tag_value=c%20d,e {KEYS}"],), "syn-mix": (["10.9.0.1", f"{AWS} {KEYS}", K8S + " namespace=ns1"],), "syn-mix-bad": (["provider=nosuch", "10.9.0.1"],), "syn-doubled": (["10.9.0.1", f"{AWS} {KEYS}", f"{AWS} {KEYS}"],), "syn-wan": ([],),
    "retry-max": ([f"{AWS} {KEYS}"], {}, {"status": {"ec2.": 403}}, 12, ["-retry-max=2"]), "proxy": ([f"{AWS} {KEYS}", f"{AZ} tag_name=role tag_value=server"], {"HTTPS_PROXY": "http://127.0.0.2:3128", "HTTP_PROXY": "http://127.0.0.2:3128"}, {}, 20),
}
# Which credential is taken if there are several: `g1.py RUN order` runs these and writes logs/g1order-RUN.txt.
ENV = {"AWS_ACCESS_KEY_ID": "unsu-test-key-env-id", "AWS_SECRET_ACCESS_KEY": "unsu-test-key-env"}
FILE = {"AWS_SHARED_CREDENTIALS_FILE": "/t/aws"}
WEB = {"AWS_ROLE_ARN": "arn:aws:iam::000000000000:role/r", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t/sa/token"}
TASK = {"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/creds"}
POD = {"KUBERNETES_SERVICE_HOST": "k8s.test", "KUBERNETES_SERVICE_PORT": "443"}
ORDER = {
    "aws-all": ([f"{AWS} {KEYS}"], ENV | FILE | WEB | TASK), "aws-env-file-web-task": ([AWS], ENV | FILE | WEB | TASK), "aws-file-web-task": ([AWS], FILE | WEB | TASK), "aws-web-task": ([AWS], WEB | TASK), "aws-file-task": ([AWS], FILE | TASK), "aws-half": ([f"{AWS} access_key_id=unsu-test-key-id"], ENV),
    "gce-all": ([GCE + SA], {"GOOGLE_APPLICATION_CREDENTIALS": "/t/home/.config/gcloud/application_default_credentials.json", "HOME": "/t/home"}), "gce-env-home": ([GCE], {"GOOGLE_APPLICATION_CREDENTIALS": "/t/gce.json", "HOME": "/t/home"}),
    "azure-arg-env": ([f"{AZ} {SP} tag_name=role tag_value=server"], {"ARM_SUBSCRIPTION_ID": "subenv", "ARM_TENANT_ID": "tenenv", "ARM_CLIENT_ID": "clienv", "ARM_CLIENT_SECRET": "unsu-test-key-azenv"}),
    "k8s-home-pod": (["provider=k8s"], POD | {"HOME": "/t/home"}), "k8s-named-missing-pod": (["provider=k8s kubeconfig=/t/nosuch"], POD),
}
if only == ["order"]:
    CASES, only = ORDER, []
    OUT = open(f"{HERE}/logs/g1order-{run}.txt", "w")
else:
    OUT = open(f"{HERE}/logs/g1-{run}.txt" if not only else "/dev/stdout", "w")


def say(*a):
    print(*a, file=OUT, flush=True)


def sh(*a, **kw):
    return subprocess.run(a, capture_output=True, text=True, **kw)


def clean(s):
    s = re.sub(r"assertion=[\w.-]+", "assertion=<jwt>", s)
    s = re.sub(r'"user-agent": "(\S+)[^"]*"', r'"user-agent": "\1"', s)
    s = re.sub(r": cluster=LAN$|\[(?:DEBUG|INFO)\] +agent: ", "", s)
    s = re.sub(r"Signature=[0-9a-f]{64}", "Signature=<64 hex>", s)
    return re.sub(r"\d{8}(/eu-west-1/)", r"<date>\1", s)


with tempfile.TemporaryDirectory() as d:
    os.chmod(d, 0o755)
    sh("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=unsu-test", "-addext", "subjectAltName=" + ",".join("DNS:" + h for h in HOSTS), "-keyout", d + "/key", "-out", d + "/cert", check=True)
    cert, key = open(d + "/cert").read(), open(d + "/key").read()
    os.makedirs(d + "/home/.kube")
    os.makedirs(d + "/home/.config/gcloud")
    os.makedirs(d + "/sa")
    kube = f"apiVersion: v1\nkind: Config\ncurrent-context: c\nclusters: [{{name: k, cluster: {{server: 'https://k8s.test', certificate-authority: /t/cert}}}}]\nusers: [{{name: u, user: {{token: unsu-test-key-kube}}}}]\ncontexts: [{{name: c, context: {{cluster: k, user: u, namespace: fromkube}}}}]\n"
    gce = {"type": "service_account", "project_id": "p-file", "private_key_id": "kid1", "private_key": key, "client_email": "sa@p-file", "client_id": "1", "token_uri": "https://oauth2.googleapis.com/token"}
    user = {"type": "authorized_user", "client_id": "cli", "client_secret": "unsu-test-key-gsec", "refresh_token": "unsu-test-key-refresh"}
    for f, text in {"kube": kube, "home/.kube/config": kube, "gce.json": json.dumps(gce), "home/.config/gcloud/application_default_credentials.json": json.dumps(user), "sa/token": "unsu-test-key-sa", "sa/ca.crt": cert, "sa/namespace": "ownns",
                    "aws": "[default]\naws_access_key_id = unsu-test-key-file-id\naws_secret_access_key = unsu-test-key-file\n", "plan": "{}"}.items():
        with open(f"{d}/{f}", "w") as o:
            o.write(text)
    sh("chmod", "-R", "a+rX", d)
    fake = None
    try:
        r = sh("podman", "run", "-d", "--name", name, "--network", "none", *[x for h in HOSTS for x in ("--add-host", h + ":127.0.0.1")], "-v", f"{d}:/t:ro", "-v", f"{d}/sa:/var/run/secrets/kubernetes.io/serviceaccount:ro", "--entrypoint", "sleep", image, "3600")
        if r.returncode:
            sys.exit(r.stderr)
        pid = sh("podman", "inspect", "-f", "{{.State.Pid}}", name).stdout.strip()
        inside = ["podman", "unshare", "nsenter", "-t", pid, "-n"]
        for a in ("169.254.169.254", "169.254.170.2"):
            sh(*inside, "ip", "addr", "add", a + "/32", "dev", "lo", check=True)
        fake = subprocess.Popen([*inside, "python3", "-B", HERE + "/clouds.py", d], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        fake.stdout.readline()
        seen = []
        threading.Thread(target=lambda: [seen.append(json.loads(l)) for l in fake.stdout], daemon=True).start()
        for case, (joins, env, plan, secs, more) in {c: tuple(list(v) + [{}, {}, 4, []][len(v) - 1:]) for c, v in CASES.items()}.items():
            if only and case not in only:
                continue
            with open(d + "/plan", "w") as f:
                json.dump({"no": [], "status": {}} | plan, f)
            seen.clear()
            args = [f"-retry-join={j}" for j in joins] if case != "syn-wan" else [f"-retry-join-wan={AWS} {KEYS}", "-server"]
            say(f"\n=== {case}   load {os.getloadavg()[0]:.0f}")
            for a in args + more:
                say("    " + a)
            for k, v in env.items():
                say(f"    {k}={v}")
            if plan:
                say("    plan", json.dumps(plan))
            t0 = time.time()
            p = subprocess.Popen(["podman", "exec", *[x for k, v in ({"SSL_CERT_FILE": "/t/cert", "HOME": "/nohome"} | env).items() for x in ("-e", f"{k}={v}")], name, "timeout", "-s", "KILL", str(secs), "consul", "agent",
                                  "-data-dir=/tmp/" + case, "-bind=127.0.0.1", "-node=x", "-log-level=debug", "-retry-interval=5s", *args, *more], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            lines = []
            if case == "aws":
                time.sleep(2)
                said = sh(*inside, "python3", "-c", "import json, urllib.request as u; c = json.load(u.urlopen('http://127.0.0.1:8500/v1/agent/self'))['DebugConfig']; print({k: c[k] for k in c if k.startswith('RetryJoin')})")
                say("    /v1/agent/self:", said.stdout.strip() or said.stderr[-300:])
            for l in p.stdout:
                l = re.sub(r"^\d{4}-\S+Z?\s+|^\d{4}/\S+ \S+ ", "", l.rstrip())
                if re.search(r"[Dd]iscover|join|Join|provider|Provider|panic|(?:^|\W)Error|retry", l) and not re.search(r"messageJoinType|EventMemberJoin|failed to join|serverless|Retry join is supp", l):
                    lines.append((time.time() - t0, l))
            code = p.wait()
            for t, l in sorted(lines + [(s["at"] - t0, f'{"https" if s["tls"] else "http"} {s["method"]} {s["host"]}{s["path"]} {json.dumps(s["head"])} {s["body"]}') for s in seen]):
                say(f"  {t:5.1f} {clean(l)[:900]}")
            if code != 137:
                say(f"    ended by itself, code {code}")
    finally:
        sh("podman", "rm", "-f", "-v", "-t", "0", name)
        if fake:
            fake.stdin.close()
            fake.wait()
