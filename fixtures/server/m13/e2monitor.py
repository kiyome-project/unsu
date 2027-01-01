"""E2: /v1/agent/monitor as it comes, and `consul monitor`. Usage: e2monitor.py RUN"""
import re, subprocess, sys, time
from ops import TIMEOUT, Lab, Stream, ask, cli, load

RUN = sys.argv[1]
with Lab("e2monitor", 211, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", "-log-level=warn", server=True)
    lab.ready("s1")
    lab.agent("c1", 31, "-log-level=warn", "-hcl=leave_on_terminate=true", join=[11])
    lab.ready("c1")

    def poke(text):
        lab.say(f"=== {text}: a service comes and goes, a reload")
        for path, body in (("service/register", {"Name": "m"}), ("service/deregister/m", None), ("reload", None)):
            lab.get("c1", "/v1/agent/" + path, method="PUT", body=body)
    for q in ("", "?loglevel=debug", "?loglevel=DEBUG", "?loglevel=trace", "?loglevel=warn", "?loglevel=error", "?loglevel=err", "?loglevel=", "?logjson", "?logjson=true&loglevel=debug", "?logjson=false", "?logjson=x"):
        s = Stream(lab, "c1", "/v1/agent/monitor" + q, 60)
        time.sleep(1)
        poke("with " + (q or "no parameter"))
        time.sleep(1)
        got = s.take(cut=900)
        text = "".join(t for _, t in got)
        lab.say(f"   levels seen: {sorted(set(re.findall(r'\[([A-Z]+)\]', text)) | set(re.findall(r'@level\W+(\w+)', text)))}; pieces {len(got)}")
        s.close()
    lab.say("=== what the agent says of a monitor itself; its own log is at warn")
    a, b = Stream(lab, "c1", "/v1/agent/monitor?loglevel=trace", 60), Stream(lab, "c1", "/v1/agent/monitor?loglevel=debug", 60)
    time.sleep(1)
    a.close()
    time.sleep(1)
    b.take()
    b.close()
    lab.say("=== who does not read: small buffers, 20 s without reading, while 40000 requests are made of the agent at level debug")
    s = Stream(lab, "c1", "/v1/agent/monitor?loglevel=debug", 40, slow=20)
    time.sleep(1)
    t = time.time()
    cli(lab, "c1", "sh", "-c", "for i in $(seq 8); do (yes http://127.0.0.1:8500/v1/agent/checks | head -5000 | xargs -n 500 curl -s >/dev/null) & done; wait", sh=True)
    lab.say(f"   40000 requests took {time.time() - t:.1f} s: the agent does not wait for the reader")
    time.sleep(max(0, 26 - (time.time() - t)))
    text = "".join(x for _, x in s.take(note=False))
    lab.say(f"   the reader got {len(re.findall('/v1/agent/checks', text))} lines of them; lines about loss: {[l for l in text.splitlines() if 'rop' in l][:5]}")
    s.close()
    lab.logs("c1", "onitor|rop")

    lab.say("=== the command")
    for args in ("", "-log-level=debug", "-log-json -log-level=debug", "-log-level=trace -log-json"):
        for sig in ("INT", "TERM"):
            p = subprocess.Popen(["podman", "exec", lab.pre + "c1", "sh", "-c", f"{TIMEOUT} -s {sig} 3 consul monitor {args}; echo code $?"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            time.sleep(1.5)
            lab.get("c1", "/v1/agent/reload", method="PUT")
            out = p.communicate()[0].splitlines()
            lab.say(f"c1$ consul monitor {args}, {sig} after 3 s: {out[-1]}, {len(out) - 1} lines" + "".join("\n           | " + l[:230] for l in out[:3]))
    lab.say("=== the agent leaves while two watch")
    s = Stream(lab, "c1", "/v1/agent/monitor?loglevel=info", 60)
    p = subprocess.Popen(["podman", "exec", "-e", f"CONSUL_HTTP_ADDR=http://{lab.agents['c1']}:8500", lab.pre + "s1", "sh", "-c", "consul monitor 2>/tmp/e; echo code $?; sed 's/^/stderr: /' /tmp/e"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(1.5)
    ask(lab, "c1", "PUT", "/v1/agent/leave", timeout=60)
    out = p.communicate(timeout=60)[0].splitlines()
    time.sleep(1)
    s.take(cut=300)
    lab.say("c1$ consul monitor, asked from another host:" + "".join("\n           | " + l[:230] for l in out))
