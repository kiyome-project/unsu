#!/usr/bin/env python3
"""C2: script checks (docs/protocol/checks.md 6). c2script.py RUN, 2 minutes. a1 a client agent with -enable-script-checks; scripts leave their marks (times are /proc/uptime) in /tmp of its container."""
import sys, time

from bench import Bench, Lab, short

sh = lambda text, **m: {"ScriptArgs": ["sh", "-c", text]} | m
CASES = {f"exit-{i}": sh(f"echo out {i}; exit {i}") for i in (0, 1, 2, 3, 126, 127, 255)} | {
    "kills-itself": sh("echo before; kill -9 $$"), "terms-itself": sh("echo before; kill -15 $$"), "both-streams": sh("echo o1; echo e1 >&2; echo o2; echo e2 >&2"), "says-nothing": sh("true"), "nothing-exit-2": sh("exit 2"),
    "long": sh("seq -w 1 2000"), "long-exit-1": sh("seq -w 1 2000; exit 1"), "max-10": sh("seq -w 1 2000", OutputMaxSize=10), "max-9000": sh("seq -w 1 4000", OutputMaxSize=9000), "bytes": sh("printf 'a\\377\\000\\376b\\n\\n'"), "spaces": sh("printf '  a  \\n\\n'"),
    "missing": {"ScriptArgs": ["/nope", "x"]}, "missing-in-path": {"ScriptArgs": ["nope"]}, "not-executable": {"ScriptArgs": ["/etc/passwd"]}, "directory": {"ScriptArgs": ["/tmp"]}, "no-interpreter": {"ScriptArgs": ["/tmp/plain"]}, "empty-word": {"ScriptArgs": [""]}, "no-shell": {"ScriptArgs": ["echo", "$HOME * ; exit 1"]},
    "env": sh("env | sort"), "who": sh("id; pwd; umask; readlink /proc/self/fd/0; ls -l /proc/self/fd | sed 's/.* \\([0-9]* ->\\)/\\1/'"), "group": sh("cut -d' ' -f1-7,19 /proc/$$/stat; echo parent $PPID; cut -d' ' -f1-7,19 /proc/$PPID/stat; ulimit -a | head -12"),
    "args-key": {"Args": ["sh", "-c", "echo by Args"]}, "script-key": {"Script": "echo by Script"}, "with-shell": sh("echo x", Shell="/bin/sh"), "no-interval": sh("echo x", Interval=None), "with-http": sh("echo by script", HTTP="http://{T}:8009/"), "ttl-too": sh("echo x", TTL="10s")}
SLOW = {  # what happens at the timeout, and to whom
    "sleeps": sh("echo first; echo $$ >/tmp/sleeps; exec sleep 1001", Timeout="2s", Interval="30s"),
    "with-child": sh("echo first; sleep 1002 & sleep 1003", Timeout="2s", Interval="30s"),
    "own-session": sh("echo first; setsid sleep 1004", Timeout="2s", Interval="30s"),
    "ignores-term": sh("trap '' TERM INT HUP; echo first; while :; do echo alive $(cut -d' ' -f1 /proc/uptime) >>/tmp/ignores; sleep 0.2; done", Timeout="2s", Interval="30s"),
    "notes-signals": sh("for s in TERM INT HUP QUIT; do trap \"echo $s >>/tmp/signals\" $s; done; echo first; while :; do sleep 0.2; done", Timeout="2s", Interval="30s"),
    "late-output": sh("echo first; sleep 1; echo second; sleep 5; echo third", Timeout="2s", Interval="30s"),
    "child-holds-output": sh("sleep 6 & echo done", Timeout="20s", Interval="30s"),
    "child-holds-longer": sh("sleep 1005 & echo done", Timeout="3s", Interval="30s"),
    "child-without-output": sh("sleep 1006 >/dev/null 2>&1 & echo done", Timeout="3s", Interval="30s"),
    "no-timeout": sh("echo $(cut -d' ' -f1 /proc/uptime) start >>/tmp/no-timeout; exec sleep 1007", Interval="5s"),
    "longer-than-interval": sh("cut -d' ' -f1 /proc/uptime >>/tmp/longer; sleep 3; echo x", Interval="1s", Timeout="10s"),
    "every-10ms": sh("cut -d' ' -f1 /proc/uptime >>/tmp/every; echo x", Interval="10ms", Timeout="2s"),
}

with Lab("c2script", 138, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("a1", 21, "-enable-script-checks", join=[11], create=["--env", "UNSU_OWN=from the agent"])
    lab.ready("s1")
    lab.ready("a1")
    b = Bench(lab)
    b.watch("a1")
    b.sh("a1", "echo 'echo plain' >/tmp/plain; chmod 755 /tmp/plain; ls -l /tmp/plain; ps -o pid,ppid,pgid,sid,user,args")
    for n, d in CASES.items():
        b.reg("a1", n, {k: v for k, v in ({"Interval": "4s", "Timeout": "2s"} | d).items() if v is not None})
    b.reg("a1", "in-service", sh("env | grep -i -E 'consul|serv|check'; echo that was all") | {"Interval": "4s"}, service={"Port": 81, "Tags": ["t"]})
    time.sleep(9)
    for n in [*CASES, "in-service"]:
        b.report("a1", n, requests=False)
    for n in [*CASES, "in-service"]:
        lab.get("a1", f"/v1/agent/check/deregister/{n}", method="PUT")
    lab.say("=== the slow ones")
    for n, d in SLOW.items():
        b.reg("a1", n, d)
    for _ in range(8):
        time.sleep(5)
        b.sh("a1", "ps -o pid,ppid,pgid,sid,etime,stat,args | grep -E 'sleep 100|trap|defunct|Z ' | grep -v grep")
    b.sh("a1", "echo signals:; cat /tmp/signals; echo ignores, last three:; tail -3 /tmp/ignores;cut -d' ' -f1 /proc/uptime; echo no-timeout:; cat /tmp/no-timeout; echo longer than the interval:; head -8 /tmp/longer; echo every 10 ms:; head -5 /tmp/every; wc -l </tmp/every")
    for n in SLOW:
        b.report("a1", n, requests=False)
    lab.say("=== a check that is taken away while its script runs")
    lab.get("a1", "/v1/agent/check/deregister/ignores-term", method="PUT")
    b.reg("a1", "goes", sh("trap 'echo TERM >>/tmp/goes' TERM; echo start >>/tmp/goes; for i in $(seq 1 40); do sleep 0.2; done; echo end >>/tmp/goes", Interval="1s", Timeout="30s"))
    while "start" not in b.sh("a1", "cat /tmp/goes 2>/dev/null"):
        time.sleep(0.2)
    lab.do("a1", "/v1/agent/check/deregister/goes")
    time.sleep(1)
    b.sh("a1", "ps -o pid,ppid,pgid,args | grep goes | grep -v grep | cut -c1-90; cat /tmp/goes")
    time.sleep(12)
    b.sh("a1", "echo 13 s later; ps -o pid,args | grep goes | grep -v grep | cut -c1-90; cat /tmp/goes")
    lab.say("=== the agent is stopped with SIGTERM while a script runs")
    b.reg("a1", "stays", sh("for s in TERM INT HUP; do trap \"echo $s >>/tmp/stays\" $s; done; echo start >>/tmp/stays; while :; do cut -d' ' -f1 /proc/uptime >>/tmp/stays; sleep 0.1; done", Interval="1s", Timeout="60s"))
    while "start" not in b.sh("a1", "head -1 /tmp/stays 2>/dev/null"):
        time.sleep(0.2)
    lab.signal("a1", "TERM", "")
    from bench import podman
    podman("cp", lab.pre + "a1:/tmp/stays", b.dir.name + "/stays")
    text = open(b.dir.name + "/stays").read().split()
    lab.say(f"   the script's file ends in {text[-3:]}, signals in it: {[x for x in text if x.isalpha()]}")
    lab.logs("a1", r"(WARN|ERROR).*(agent: [Cc]heck|agent: Timed)", 0)
    lab.logs("a1", r"Graceful|shutdown|Shutdown", 0)
