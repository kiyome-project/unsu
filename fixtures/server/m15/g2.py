"""G2: the signed requests of Consul 2.1.1 for aws, whole. `g2.py RUN` writes vectors/consul-RUN.json and logs/g2-RUN.txt; `g2.py check` signs vectors/*.json again with the
few lines of `sign` below and compares. Container without a network and clouds.py as for g1.py; the keys are invented."""
import glob, hashlib, hmac, json, os, re, subprocess, sys, tempfile, threading, time, urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
SECRETS = {"unsu-test-key-id": "unsu-test-key-secret", "unsu-test-key-env-id": "unsu-test-key-env"}
KEYS = "access_key_id=unsu-test-key-id secret_access_key=unsu-test-key-secret"
TAG = "provider=aws tag_key=role tag_value=server"
SESSION = {"AWS_ACCESS_KEY_ID": "unsu-test-key-env-id", "AWS_SECRET_ACCESS_KEY": "unsu-test-key-env", "AWS_SESSION_TOKEN": "unsu-test-key-session/+=="}
CASES = {
    "ec2": (f"{TAG} region=eu-west-1 {KEYS}", {}), "ec2-us": (f"{TAG} region=us-east-1 {KEYS}", {}), "ec2-text": (f'provider=aws region=eu-west-1 tag_key="a b/c" tag_value="+%25 zü*~&=" {KEYS}', {}),
    "ec2-port": (f"{TAG} region=eu-west-1 endpoint=http://aws.test:8080 {KEYS}", {}), "ec2-path": (f"{TAG} region=eu-west-1 endpoint=http://aws.test:8080/a%20b/c+d//e {KEYS}", {}),
    "ec2-cn": (f"{TAG} region=cn-north-1 {KEYS}", {}), "ec2-gov": (f"{TAG} region=us-gov-west-1 {KEYS}", {}), "ec2-eusc": (f"{TAG} region=eusc-de-east-1 {KEYS}", {}), "ec2-unknown": (f"{TAG} region=xx-nowhere-9 {KEYS}", {}),
    "ecs": (f"{TAG} region=eu-west-1 service=ecs {KEYS}", {}), "ecs-text": (f'{TAG} region=eu-west-1 service=ecs ecs_cluster="c ü" ecs_family="a<b>&c" {KEYS}', {}), "ecs-cn": (f"{TAG} region=cn-north-1 service=ecs ecs_cluster=c1 {KEYS}", {}),
    "session-ec2": (f"{TAG} region=eu-west-1", SESSION), "session-ec2-us": (f"{TAG} region=us-east-1", SESSION), "session-ecs": (f"{TAG} region=eu-west-1 service=ecs", SESSION),
    # not signed: the URL that a pod makes of an IPv6 address; nobody answers there, the error in the log names it
    "pod6": ("provider=k8s", {"KUBERNETES_SERVICE_HOST": "2001:db8::1", "KUBERNETES_SERVICE_PORT": "443"}), "pod6-brackets": ("provider=k8s", {"KUBERNETES_SERVICE_HOST": "[2001:db8::1]", "KUBERNETES_SERVICE_PORT": "443"}),
    "pod-https": ("provider=k8s", {"KUBERNETES_SERVICE_HOST": "2001:db8::1", "KUBERNETES_SERVICE_PORT": "443", "KUBERNETES_SERVICE_PORT_HTTPS": "6443"}), "pod-https-only": ("provider=k8s", {"KUBERNETES_SERVICE_HOST": "2001:db8::1", "KUBERNETES_SERVICE_PORT_HTTPS": "6443"}),
}
HOSTS = ["aws.test"] + [f"{s}.{r}" for s in ("ec2", "ecs") for r in ("eu-west-1.amazonaws.com", "us-east-1.amazonaws.com", "cn-north-1.amazonaws.com.cn", "cn-north-1.amazonaws.com", "us-gov-west-1.amazonaws.com", "eusc-de-east-1.amazonaws.eu", "eusc-de-east-1.amazonaws.com", "xx-nowhere-9.amazonaws.com")]


def sign(secret, v, signed, once=False):
    """docs/protocol/auto-join.md 3.6. The path is encoded a second time, but for S3. Returns the SHA-256 of the canonical request and the signature."""
    head = {k.lower(): " ".join(x.split()) for k, x in v["headers"]}
    query = "&".join(sorted("=".join(urllib.parse.quote(urllib.parse.unquote_plus(p), safe="-_.~") for p in (q + "=").split("=")[:2]) for q in v["query"].split("&") if q))
    path = v["path"] if once else urllib.parse.quote(v["path"], safe="/-_.~")
    canonical = "\n".join([v["method"], path, query, *(f"{n}:{head[n]}" for n in signed), "", ";".join(signed), hashlib.sha256(v["body"].encode()).hexdigest()])
    scope, digest = [v["time"][:8], v["region"], v["service"], "aws4_request"], hashlib.sha256(canonical.encode()).hexdigest()
    key = ("AWS4" + secret).encode()
    for part in scope:
        key = hmac.digest(key, part.encode(), "sha256")
    return digest, hmac.new(key, "\n".join(["AWS4-HMAC-SHA256", v["time"], "/".join(scope), digest]).encode(), "sha256").hexdigest()


def check(say=print):
    bad = 0
    for f in sorted(glob.glob(HERE + "/vectors/*.json")):
        doc = json.load(open(f))
        for v in doc["vectors"]:
            if "secret" in doc:
                ok = sign("".join(doc["secret"]), v, sorted(k.lower() for k, _ in v["headers"]), once=v["service"] == "s3") == (v["canonical_sha256"], v["signature"])
            else:
                ok = sign(SECRETS[v["key_id"]], v, v["signed_headers"])[1] == v["signature"]
            bad += not ok
            say(f"{os.path.basename(f)} {v['name']}: {'the same signature' if ok else 'ANOTHER SIGNATURE'}")
    return bad


if __name__ == "__main__" and sys.argv[1] == "check":
    sys.exit(check())

run = sys.argv[1]
name = f"m15g2r{run}"
image = re.search(r"image: (docker.io/hashicorp/consul:\S+)", open(HERE + "/../../../devenv/compose.yaml").read())[1]
OUT = open(f"{HERE}/logs/g2-{run}.txt", "w")


def say(*a):
    print(*a, file=OUT, flush=True)


def sh(*a, **kw):
    return subprocess.run(a, capture_output=True, text=True, **kw)


vectors = []
with tempfile.TemporaryDirectory() as d:
    os.chmod(d, 0o755)
    sh("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=unsu-test", "-addext", "subjectAltName=" + ",".join("DNS:" + h for h in HOSTS), "-keyout", d + "/key", "-out", d + "/cert", check=True)
    with open(d + "/plan", "w") as f:
        f.write('{"no": [], "status": {}}')
    os.mkdir(d + "/sa")
    for f, text in {"token": "unsu-test-key-sa", "namespace": "ownns", "ca.crt": open(d + "/cert").read()}.items():
        with open(f"{d}/sa/{f}", "w") as o:
            o.write(text)
    sh("chmod", "-R", "a+rX", d)
    fake = None
    try:
        r = sh("podman", "run", "-d", "--name", name, "--network", "none", *[x for h in HOSTS for x in ("--add-host", h + ":127.0.0.1")], "-v", f"{d}:/t:ro", "-v", f"{d}/sa:/var/run/secrets/kubernetes.io/serviceaccount:ro", "--entrypoint", "sleep", image, "600")
        if r.returncode:
            sys.exit(r.stderr)
        inside = ["podman", "unshare", "nsenter", "-t", sh("podman", "inspect", "-f", "{{.State.Pid}}", name).stdout.strip(), "-n"]
        fake = subprocess.Popen([*inside, "python3", "-B", HERE + "/clouds.py", d, "all"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        fake.stdout.readline()
        seen = []
        threading.Thread(target=lambda: [seen.append(json.loads(l)) for l in fake.stdout], daemon=True).start()
        for case, (join, env) in CASES.items():
            seen.clear()
            say(f"\n=== {case}: {join} {env or ''}")
            r = sh("podman", "exec", *[x for k, v in ({"SSL_CERT_FILE": "/t/cert", "HOME": "/nohome"} | env).items() for x in ("-e", f"{k}={v}")], name, "timeout", "-s", "KILL", "4", "consul", "agent",
                   "-data-dir=/tmp/" + case, "-bind=127.0.0.1", "-node=x", "-log-level=debug", "-retry-interval=60s", "-retry-join=" + join)
            for l in r.stdout.splitlines():
                if re.search(r"[Dd]iscover", l):
                    say("   log", re.sub(r"^\S+\s+", "", l)[:600])
            for i, s in enumerate(list(seen)):
                head = {k.lower(): v for k, v in s["head"]}
                a = re.fullmatch(r"AWS4-HMAC-SHA256 Credential=([^/]+)/\d{8}/([^/]+)/([^/]+)/aws4_request, SignedHeaders=(\S+), Signature=([0-9a-f]{64})", head.get("authorization", ""))
                say(f"   {'https' if s['tls'] else 'http'} {s['method']} {s['host']}{s['path']}")
                for k, v in s["head"]:
                    say(f"      {k}: {v}")
                say(f"      body {s['body']!r}")
                if not a:
                    say("      not signed")
                    continue
                path, _, query = s["path"].partition("?")
                vectors.append({"name": f"{case}-{i + 1}", "key_id": a[1], "region": a[2], "service": a[3], "time": head["x-amz-date"], "method": s["method"], "path": path, "query": query,
                                "headers": s["head"], "body": s["body"], "signed_headers": a[4].split(";"), "signature": a[5]})
    finally:
        sh("podman", "rm", "-f", "-v", "-t", "0", name)
        if fake:
            fake.stdin.close()
            fake.wait()
with open(f"{HERE}/vectors/consul-{run}.json", "w") as f:
    f.write('{"about": "Whole requests of Consul 2.1.1 to a server of our own (g2.py), signed. All keys are invented: ' + "; ".join(f"{k} has the secret {v}" for k, v in SECRETS.items()) + '; the session token is one too.",\n "vectors": [\n  '
            + ",\n  ".join(json.dumps(v, ensure_ascii=False) for v in vectors) + "]}\n")
say("\n=== signed again")
say(f"{check(say)} differ")
