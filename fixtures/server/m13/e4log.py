"""E4b: the log keys. Each case is a server of its own in a container of its own; /log is a tmpfs for all. Usage: e4log.py RUN"""
import json, os, re, subprocess, sys, time
from ops import Lab, ask, load, podman

RUN = sys.argv[1]
SHOW = r"""cd /log 2>/dev/null; date -u +%H:%M:%S.; n=$(find /log /other -type f 2>/dev/null | wc -l); [ $n -gt 9 ] && echo "$n files, the last nine"; for f in $(find /log /other -type f 2>/dev/null | sort | tail -n 9); do echo "$(stat -c '%A %U:%G %s %n' $f) | $(wc -l <$f) lines | first: $(head -n 1 $f | cut -c1-110) | last: $(tail -n 1 $f | cut -c1-90)"; done; find /log -type d ! -perm 1777 -exec stat -c '%A %U %n' {} +"""

# name: flags, config, what is done before the start as a shell line
CASES = {
    "plain": (["-log-file=/log/a.log"], {}, ""),
    "noext": (["-log-file=/log/agent"], {}, ""),
    "slash": (["-log-file=/log/d/"], {}, "mkdir /log/d"),
    "dir": (["-log-file=/log/d"], {}, "mkdir /log/d"),
    "missing": (["-log-file=/log/new/deep/a.log"], {}, ""),
    "missingdir": (["-log-file=/log/new/"], {}, ""),
    "there": (["-log-file=/log/a.log"], {}, "echo an old line >/log/a.log; chmod 640 /log/a.log; echo older >/log/a-1700000000000000000.log"),
    "therebig": (["-log-file=/log/a.log", "-log-rotate-bytes=9000"], {}, "head -c 9500 /dev/zero | tr '\\0' x >/log/a.log; echo >>/log/a.log"),
    "thereold": (["-log-file=/log/a.log", "-log-rotate-duration=1h"], {}, "echo an old line >/log/a.log; touch -d '2026-01-01 00:00' /log/a.log"),
    "dirgone": (["-log-file=/log/d/a.log", "-log-rotate-bytes=9000"], {}, "mkdir /log/d"),
    "dots": (["-log-file=/log/a.b.log"], {}, ""),
    "relative": (["-log-file=rel.log"], {}, "cd /log"),
    "json": (["-log-file=/log/a.log", "-log-json"], {}, ""),
    "jsonkey": ([], {"log_file": "/log/a.log", "log_json": True}, ""),
    "bytes": (["-log-file=/log/a.log", "-log-rotate-bytes=3000"], {}, ""),
    "bytes0": (["-log-file=/log/a.log", "-log-rotate-bytes=3000", "-log-rotate-max-files=0"], {}, "echo older >/log/a-1700000000000000000.log"),
    "bytes2": (["-log-file=/log/a.log", "-log-rotate-bytes=3000", "-log-rotate-max-files=2"], {}, "echo older >/log/a-1700000000000000000.log; echo other >/log/a-b.log; echo x >/log/a2.log"),
    "bytes-1": (["-log-file=/log/a.log", "-log-rotate-bytes=3000", "-log-rotate-max-files=-1"], {}, "echo older >/log/a-1700000000000000000.log"),
    "bytes1": (["-log-file=/log/a.log", "-log-rotate-bytes=1", "-log-rotate-max-files=3"], {}, ""),
    "bytesminus": (["-log-file=/log/a.log", "-log-rotate-bytes=-5"], {}, ""),
    "time": (["-log-file=/log/a.log", "-log-rotate-duration=4s"], {}, ""),
    "time1ns": (["-log-file=/log/a.log", "-log-rotate-duration=1ns", "-log-rotate-max-files=3"], {}, ""),
    "time0": (["-log-file=/log/a.log", "-log-rotate-duration=0s"], {}, ""),
    "timeminus": (["-log-file=/log/a.log", "-log-rotate-duration=-1s"], {}, ""),
    "timebad": (["-log-file=/log/a.log"], {"log_rotate_duration": "x"}, ""),
    "keys": ([], {"log_file": "/log/k.log", "log_rotate_bytes": 3000, "log_rotate_max_files": 1, "log_rotate_duration": "1h"}, ""),
    "both": (["-log-file=/log/flag.log"], {"log_file": "/log/file.log", "log_rotate_bytes": 3000}, ""),
    "nofile": (["-log-rotate-bytes=3000", "-log-rotate-duration=4s"], {}, ""),
    "forbidden": (["-log-file=/other/a.log"], {}, "mkdir /other; chmod 555 /other; set -- su-exec consul consul \"$@\"; chmod -R 777 /consul; exec \"$@\" -config-dir=/consul/config"),
    "full": (["-log-file=/log/a.log"], {}, "head -c 1040000 /dev/zero >/log/zero"),
    "device": (["-log-file=/dev/null"], {}, ""),
}


def start(lab, name, i, level="debug"):
    flags, config, before = CASES[name]
    lab.agent(name, 11 + i, "-bootstrap-expect=1", *flags, server=True, files={"c.json": json.dumps({"disable_update_check": True} | config)}, level=level,
              create=("--tmpfs", "/log:rw,size=1m,mode=1777", "--entrypoint", json.dumps(["sh", "-c", f"{before or ':'}; exec consul \"$@\" -config-dir=/consul/config", "x"])))


def files(lab, n, text):
    r = subprocess.run(["podman", "exec", lab.pre + n, "sh", "-c", SHOW], capture_output=True, text=True)
    lab.say(f"   {n}, {text}:\n" + "\n".join("           | " + l for l in (r.stdout + r.stderr).splitlines()))


def running(lab, n):
    return podman("inspect", "-f", "{{.State.Running}}", lab.pre + n).strip() == "true"


def out(lab, n):
    """How stdout begins, how many lines it has, and what it says of the log."""
    l = lab.output(n)
    lab.say(f"   {n}, stdout and stderr: {len(l)} lines; " + " || ".join(x[:160] for x in l[:3]) + "".join(f"\n           log| {x[:300]}" for x in l if re.search(r"(?i)log.?file|rotate|rotation|no space|failed to (open|setup|create)|permission|==> [^L]*(log|open|dir)", x))[:3000])


with Lab("e4log", 153, RUN) as lab:
    load(lab)
    names = list(CASES)
    for i in range(0, len(names), 7):
        batch = names[i:i + 7]
        for j, n in enumerate(batch):
            lab.say(f"=== {n}: {' '.join(CASES[n][0])} {json.dumps(CASES[n][1]) if CASES[n][1] else ''} {'; before: ' + CASES[n][2] if CASES[n][2] else ''}")
            start(lab, n, i + j)
        time.sleep(9)
        for n in batch:
            if not running(lab, n):
                lab.say(f"   {n} has ended, exit code {podman('inspect', '-f', '{{.State.ExitCode}}', lab.pre + n).strip()}")
                out(lab, n)
                continue
            files(lab, n, "9 s after the start")
            out(lab, n)
            if n in ("bytes", "bytes2", "bytes-1", "time", "keys", "bytes1", "time1ns"):
                for _ in range(30):
                    lab.get(n, "/v1/agent/self")
                time.sleep(4.5 if n == "time" else 0.5)
                files(lab, n, "after 30 requests")
            if n == "plain":
                a, b = lab.output(n), podman("exec", lab.pre + n, "cat", "/log/" + podman("exec", lab.pre + n, "ls", "/log").split()[0]).splitlines()
                lab.say(f"   in the file and not on stdout: {len([x for x in b if x not in a])}; on stdout and not in the file: {[x[:80] for x in a if x not in b][:20]}")
                lab.say("--- the file is moved away while it runs, then SIGHUP, then a reload with another log_file, then a restart")
                podman("exec", lab.pre + n, "sh", "-c", "mkdir /log/old; mv /log/a* /log/old/")
                lab.get(n, "/v1/agent/self")
                time.sleep(1)
                files(lab, n, "the file moved, one request")
                lab.signal(n, "HUP")
                lab.get(n, "/v1/agent/self")
                time.sleep(1)
                files(lab, n, "after SIGHUP and a request")
            if n == "jsonkey":
                lab.say("--- a reload with another log_file, log_json, sizes")
                lab.put(n, "c.json", json.dumps({"log_file": "/log/z.log", "log_json": False, "log_rotate_bytes": 1000}))
                ask(lab, n, "PUT", "/v1/agent/reload")
                for _ in range(10):
                    lab.get(n, "/v1/agent/self")
                time.sleep(0.5)
                files(lab, n, "after the reload")
            if n == "dirgone":
                lab.say("--- its directory goes, so it cannot turn over")
                podman("exec", lab.pre + n, "rm", "-r", "/log/d")
                for _ in range(60):
                    lab.get(n, "/v1/agent/self")
                ask(lab, n, "GET", "/v1/status/leader")
                files(lab, n, "after 60 requests")
                out(lab, n)
                podman("exec", lab.pre + n, "mkdir", "/log/d")
                for _ in range(60):
                    lab.get(n, "/v1/agent/self")
                files(lab, n, "the directory is there again, 60 more")
            if n == "bytes2":
                lab.say("--- the process alone starts again, the files stay: a second consul in the container writes to the same name")
                r = subprocess.run(["podman", "exec", lab.pre + n, "timeout", "3", "consul", "agent", "-data-dir=/tmp/d2", "-bind=127.0.0.1", "-client=127.0.0.1", "-serf-lan-port=9301", "-server-port=9300", "-http-port=9500", "-dns-port=9600", "-grpc-port=-1", "-grpc-tls-port=-1",
                                    "-server=false", "-log-file=/log/a.log", "-log-rotate-max-files=2"], capture_output=True, text=True)
                lab.say(f"   it ended with {r.returncode}: {(r.stdout + r.stderr)[-200:]!r}")
                files(lab, n, "after it")
            if n == "full":
                for _ in range(200):
                    lab.get(n, "/v1/agent/self")
                a = ask(lab, n, "GET", "/v1/status/leader")
                files(lab, n, "after 200 requests on a full disk")
                out(lab, n)
                podman("exec", lab.pre + n, "rm", "/log/zero")
                for _ in range(20):
                    lab.get(n, "/v1/agent/self")
                files(lab, n, "there is room again")
        for n in batch:
            podman("rm", "-f", "-v", "-t", "0", lab.pre + n)
