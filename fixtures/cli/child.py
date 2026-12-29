"""The child of `consul lock` in the recordings: says what it was given and logs the signals that it gets.
child.py show [words...]    prints its words, the command line of its parent, its process group and stdin
child.py log FILE [term]    appends each signal with the time to FILE; with `term` it ends on the first one"""
import json
import os
import signal
import sys
import time

if sys.argv[1] == "show":
    read = lambda pid: open(f"/proc/{pid}/cmdline", "rb").read().decode("latin-1").split("\0")[:-1]
    parent = read(os.getppid())
    print(json.dumps({"words": sys.argv[2:], "parent": parent if "consul" not in parent[0] else parent[0], "held": os.environ.get("CONSUL_LOCK_HELD"),
                      "consul variables": sorted(k for k in os.environ if k.startswith("CONSUL")), "own group": os.getpgrp() == os.getpid(),
                      "group of the parent": os.getpgrp() == os.getpgid(os.getppid()), "stdin": sys.stdin.read()}))
else:
    out = open(sys.argv[2], "a", buffering=1)
    mine = {signal.SIGINT, signal.SIGTERM, signal.SIGHUP}
    signal.pthread_sigmask(signal.SIG_BLOCK, mine)
    out.write(f"{time.monotonic()} started {os.getpid()}\n")
    while True:
        n = signal.sigwait(mine)
        out.write(f"{time.monotonic()} {n.name}\n")
        if "term" in sys.argv:
            sys.exit(0)
