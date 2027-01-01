#!/usr/bin/env python3
"""The logs of a run with unsu's agent beside those of Consul's: compare.py consul|unsu [CASE...]   (the servers of the run)

Reads target/m12/SERVER/logs/CASE-1.txt and logs/CASE-1.txt and -2.txt. What unsu did is what Consul did in one of its two runs, or
unsu-known.txt says what both do and why; each entry there has to be of use, but for those that say "not in each run". What a log says is cut into facts: what was asked, in which
part of the run, and what came. Times, and how many answers came while an address changed, are equal within 3 or an eighth, `Age` is none, small or counting, an index none, 1 or more."""
import os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
# The network, the load, and what the agent sent or logged.
NOISE = re.compile(r"load |   log |   RPC |   call |   reply |   c1 -> |      metrics |   metric |   s1 leads|   a leader again|   \S+ has ended|(s1|c1): (PUT|POST) |   headers and body|calls for an entry"
                   r"|   (Catalog|Health|PreparedQuery|DiscoveryChain|ConnectCA|Status)\.\S* .*: at minute|   consul\.\S* \d|   \S+ asked the server after|   \S+: Age .*, before|   the watcher with an index has|   the server leads again|   entry \d+: port|\s*$")
HEADS_NOISE = re.compile(r"=== (\S+ starts|(KILL|TERM|STOP|CONT) to |the calls )")
# What falls to either side by the moment: a second after the end of the leader the contact is 0 or more; the last server finds out about the leader 10 to 15 s after its end, a call to it waits 7 to
# 16 s (cache.md 5.3), and a leave takes from 1 to 5 s. How many names follow 2 s after a server is back goes by the pauses between tries: 17 to 30.
BY_CHANCE = re.compile(r"d1noleader: 1 s without a leader .*: contact|d1noleader: 12 s without a leader .*: leader|d1noleader: .* without a leader .*: took|d2: a restart while one waits .*the waiter: took|d1node: .* \| 2 s more after the change: right")
ANSWER = re.compile(r"(?P<code>\d+) (?P<heads>.*?); (?P<took>[\d.]+) s;\s?(?P<body>.*?)(; sent .*)?$")


def near(a, b):
    a, b = float(a), float(b)
    return abs(a - b) <= max(3, max(a, b) / 8)


def age(a, b):
    """Both count, or both are about 0: how long a run took until there differs."""
    a, b = int(a), int(b)
    return min(a, b) > 0 or max(a, b) <= 2


def bare(body):
    """What is in a body, without what differs from run to run or only in the order of the fields."""
    if re.match(r"'\[(\\n|\s)*{", body):
        return "a list"
    if body.startswith("'{"):
        return "an object with " + ", ".join(sorted(re.findall(r'"([\w-]+)":\[', body))) if body.endswith("}'") else "an object"
    if m := re.match(r"port (\d+)", body):
        return "port" if int(m[1]) >= 2000 else body.split(";")[0]
    return re.sub(r"10\.9\d\.\d+\.", "NET.", body)[:60]


def answer(text):
    """The parts of what common.line() wrote, or None."""
    if not (m := ANSWER.match(text)):
        return None
    f = {"answer": m["code"] if m["code"] == "200" else f"{m['code']} {bare(m['body'])}", "Age": "none", "index": "none", "contact": "none", "leader": "none", "took": m["took"], "body": bare(m["body"])}
    for h in m["heads"].split(", "):
        name, _, value = h.partition(" ")
        if h in ("HIT", "MISS"):
            f["answer"] += " " + h
        elif h in ("streaming", "blocking-query"):
            f["backend"] = h
        elif h in ("leader", "stale", "consistent"):
            f["consistency"] = h
        elif name in ("Age", "leader"):
            f[name] = value
        elif name in ("index", "contact"):
            f[name] = "more" if int(value) > (name == "index") else value
        elif name == "hash":
            f["hash"] = "there"
    return f


def numbers(text):
    """`a 1, b 2` as a dict."""
    return {k.strip(): v for k, v in re.findall(r"(?:^|, )(.+?):? (\d+)(?: \(NOT ALL CHANGED\))?(?=, |$)", text)}


def facts(path):
    """Key to fields, in the order of the log."""
    out, part, sub = {}, "", ""

    def add(key, fields):
        key, n = " | ".join(x for x in (part, sub, key) if x), 1
        while (k := key + (f" #{n}" if n > 1 else "")) in out:
            n += 1
        out[k] = fields

    def ports(text, newest=None):
        v = numbers(text)
        newest = newest or max(v.values())
        server = {"at the server": "the newest" if v.pop("server") == newest else "an old one"} if "server" in v else {}
        return {"right": f"{sum(x == newest for x in v.values())} of {len(v)}"} | server
    late = ""
    for line in open(path):
        if m := re.match(r" *(?:sl |\d+: [0-9A-F]{8}:([0-9A-F]{4}) \S+ \w\w ([0-9A-F]{8}):)", line):
            # The sockets of c1 (d2.py): bytes of port 8500 without an ACK are an answer that the agent gave and the network lost.
            if m[1] == "2134" and int(m[2], 16):
                late = "the network lost the answer"
            continue
        text = line.rstrip("\n")[9:]
        if NOISE.match(text) or HEADS_NOISE.match(text):
            continue
        if text.startswith("=== "):
            part, sub = text[4:], ""
        elif m := re.match(r"   KVS\.Get : at minute ([\d. ]+)$", text):
            # unsu's look at its server (M12-Q25).
            at = [float(x) for x in m[1].split()]
            add("KVS.Get", {"line": "every 30 s" if len(at) > 1 and all(0.35 < b - a < 0.65 for a, b in zip(at, at[1:])) else m[1]})
        elif text.startswith("--- "):
            sub = text[4:]
        elif m := re.match(r"(?:change|port) (\d+), \d s later(?:, of \d+)?: (.*)", text):
            v = m[2].split(";")[0]
            add(f"change {m[1]}", {"right": v} if v.isdigit() else ports(v, m[1]) if re.search(r" \d{4}$", v) else numbers(v))
        elif m := re.match(r"(\d s later|plain \?cached after it|after it|first reads|the one that was not read since the first time|at the end): (.*)", text):
            add(m[1], ports(m[2]) if re.search(r" \d{4}$", m[2]) else numbers(m[2]))
        elif m := re.match(r"(first questions|without a server|\d+ s more after the change): (\d+)", text):
            add(m[1], {"right": m[2]})
        elif m := re.match(r"   after 300 s: (\d+) of \d+ have port 81; (\d+) have port 80 and an Age, (\d+)", text):
            add("after 300 s", {"right": m[1], "old with Age 0": m[3]})
        elif m := re.match(r"   (\S+) has port (\d+) ([\d.]+) s after the change: (.*)", text):
            add(f"{m[1]} follows to {m[2]}", {"after": "within 5 s" if float(m[3]) < 5 else "within 40 s" if float(m[3]) < 40 else "later"} | {k: v for k, v in answer(m[4]).items() if k in ("answer", "Age", "backend")})
        elif m := re.match(r"   (\S+) never had port (\d+)", text):
            add(f"{m[1]} follows to {m[2]}", {"after": "never"})
        elif m := re.match(r"   (\S+): (\S+) has the (new|old) address after ([\d.]+) s", text):
            add(f"{m[1]}: {m[2]}", {"address": m[3], "after": "within 6 s" if float(m[4]) < 6 else "later"})
        elif m := re.match(r"(\S+): (\S+ \d+) -> (.*?)(?: \([\d.]+ s\))?; sent ", text):
            add(f"{m[1]}: {m[2]}", {"answer": "; ".join(sorted(m[3].split("; ")))})  # not how long: each question is a process of its own
        elif m := re.match(r"   the last answer: (.*)", text):
            add("the last answer", {"address": m[1]})
        elif m := re.match(r"   (age4|age2|cache): ", text):  # one line for each new address
            f = out.setdefault(f"{m[1]}, while the address changes each second", {"answers": "0"})
            f["answers"] = str(int(f["answers"]) + 1)
        elif "s after the read" in part and (m := re.match(r"   (\d+ .*?); (.*?): (.*)", text)):
            for cc in m[3].split(" | "):
                add(f"[{cc}]", answer(f"{m[1]}; 0 s; {m[2]}"))
        elif m := re.match(r"(.*?): (\d+), header (\S+); wrong hash ([\d.]+) s (\d+); own hash ([\d.]+) s (\d+)", text):
            add(m[1], {"status": m[2], "hash": "none" if m[3] == "None" else "there", "wrong": m[5], "own": m[7], "took wrong": m[4], "took": m[6]})
        elif m := re.match(r"(.*?): (\d+) (.*?) ?hash \S+ -> \S+ (the same|ANOTHER); the waiter came after ([\d.]+) s", text):
            add(m[1], {"answer": f"{m[2]} {m[3]}".strip(), "hash": m[4], "took": m[5]})
        elif text.startswith("no answer after 30 s"):
            late = "the agent gave no answer"
        elif late and (m := re.match(r"the waiter meanwhile: (.*)", text)) and float((a := answer(m[1]))["took"]) > 30:
            add("the waiter meanwhile", a | {"took": late})
        elif m := re.match(r"(.*?): before \S+; the waiter: (.*)", text) or re.match(r"(the waiter(?: meanwhile)?|a waiter for .*?|HEAD|no wait|&?wait=\S*): (.*)", text):
            add(m[1].lstrip("&"), answer(m[2]))
        elif ", with another ID " in text:
            h = re.findall(r" ([0-9a-f]{12,16})\b", text)
            add("the same service elsewhere", {"equal to the first": str([x == h[0] for x in h])})
        elif m := re.match(r"\s*(after the restart|all bases alike): (.*)", text):
            add(m[1], {"value": "a hash" if re.fullmatch(r"[0-9a-f]{12,16}", m[2]) else m[2]})
        elif m := re.match(r"   (\S+): port (\d+) (seen|not seen) .*?: (\d+ .*)", text):
            add(f"{m[1]} has port {m[2]} within 3 s", {"seen": m[3]} | {k: v for k, v in answer(m[4]).items() if k in ("answer", "Age")})
        elif m := re.match(r"(.*?): (\[.*?\]); sent", text):
            heads = re.findall(r"'(\w+)", m[2])
            add(m[1], {"answers": str(len(heads)), "answer": "MISS or HIT" if set(heads) <= {"MISS", "HIT"} else str(sorted(set(heads)))})
        elif m := re.match(r"   (.*?), 5 s later: cached (.*?) index \d+, Age (\S+); not cached (.*?) index \d+", text):
            add(m[1], {"Age": m[3].replace("None", "none"), "as not cached": str(m[2][:30] == m[4][:30])})
        elif m := re.match(r"(.+?)(?: \[(.*?)\])? -> (\d.*)", text):
            # d1stall cuts the line before the body ends, and has the port after it.
            a = answer(re.sub(r"(\d+\.\d\d s; ).*, port (\S*); sent", r"\1port \2; sent", m[3]))
            assert a, text
            name = re.sub(r"(hash|HASH)=(%20)?[0-9a-f]{16}", r"\1=\2OWN", m[1])
            # The case takes 1 for the index of a route that has none, as health/connect at unsu.
            name = re.sub(r"index=\d+" if "health/connect" in name else r"index=(?![01]\b)\d+", "index=N", name)
            name = re.sub(r"hash=[0-9a-f]{8}\b", "hash=HALF", re.sub(r"hash=[0-9A-F]{16}", "hash=UPPER", name))
            add(name + (f" [{m[2]}]" if m[2] and m[2] != "None" else ""), a)
        else:
            raise SystemExit(f"{path}: what is this? {text!r}")
    return out


def fits(age, gone, last, ago, noleader):
    """Whether an `Age` is right `gone` seconds after the end of a server, `ago` seconds after the last event."""
    if last == "back":
        # It tries again after 30 s at most, and a server is looked at as often, and again 5 s later.
        # A call to one that starts is held for up to 10 s, and its answer says "no contact" of its begin: until the next one, that is the time (M12-Q25).
        return age == 0 or near(age, gone) and ago < 40 or ago < 11 and ago <= age + 1 <= ago + 12
    if noleader:
        # The server that is left is looked at every 30 s, with 10 s for its answer, whatever feeds the entry (M12-Q25).
        return near(age, gone) or age <= gone < 45
    if last == "STOP":
        # Gossip finds that after some 12 s. It counts from the question of the last look that was answered, which a server that starts can hold for 10 s.
        return gone - 15 < age < gone + 45
    return near(age, gone)


def ages(path):
    """What is wrong with the `Age` of unsu by the log's own times (M12-Q1): 0 while the agent follows, and without contact the time since the server ended. What is kept counts from its question."""
    lines = [line.rstrip("\n") for line in open(path)]
    events = [(float(m[1]), "back" if m[3] or m[2] == "CONT" else m[2]) for m in (re.match(r" *([\d.]+) (?:=== (KILL|STOP|CONT) to|   .*(leads again|a leader again))", x) for x in lines) if m]
    wrong, asked, follows = [], {}, {}
    for line in lines:
        m = re.match(r" *([\d.]+) (?:c1|  ) (\S+\?cached)(?: \[.*?\]| has port \d+ .*? change)? ?(?:->|:) (?:200 (HIT|MISS)(?:, Age (\d+))?.*?; ([\d.]+) s;|Age ([1-9]\d*), before)", line)
        if not m:
            continue
        at, what = float(m[1]), m[2]
        # A read of all at once is logged with the time of its question, one of a row with that of its answer.
        end = at + float(m[5] or 0) if line[9:11] == "c1" else at
        if m[3] == "MISS":
            asked[what] = at
            follows[what] = end
            continue
        age = int(m[4] or m[6])
        if what.startswith(("query/", "catalog/datacenters")):
            right, lost = near(age, end - asked[what]), asked[what]
        else:
            # The first end of a server since it was last seen to follow, or one after the server was back, as it can have followed unseen.
            before = [(t, e) for t, e in events if t <= end]
            ends = [t for i, (t, e) in enumerate(before) if e != "back" and t > follows.get(what, 0) and (i == 0 or before[i - 1][1] == "back" or before[i - 1][0] <= follows.get(what, 0))]
            last = before[-1] if before else (end, "back")
            lost = ends[0] if ends else end
            right = any(fits(age, end - t, last[1], end - last[0], "noleader" in path) for t in ends or [end])
            if age == 0 and last[1] == "back":
                follows[what] = end
        if not right:
            wrong.append(f"{os.path.basename(path)}: {line[:60].strip()}: Age {age} cannot be right" + (f", {end - lost:.0f} s after the end" if lost < end else ""))
    return wrong


def known(server):
    for n, line in enumerate(open(f"{HERE}/unsu-known.txt"), 1):
        if line.strip() and line[0] != "#":
            servers, *fields = line.rstrip("\n").split(" @ ")
            if servers in (server, "both"):
                yield dict(zip(("case", "key", "field", "consul", "unsu", "why"), fields, strict=True)) | {"n": n, "used": 0}


def main(server, cases):
    logs = f"{HERE}/../../../target/m12/{server}/logs"
    entries, broken, total = list(known(server)), [], 0
    full = not cases  # an entry may belong to a case that is left out
    cases = cases or sorted({f.rsplit("-", 1)[0] for f in os.listdir(HERE + "/logs")})
    for case in cases:
        broken += ages(f"{logs}/{case}-1.txt") if case in ("d1gone", "d1noleader") else []
        ours, theirs = facts(f"{logs}/{case}-1.txt"), [facts(f"{HERE}/logs/{case}-{i}.txt") for i in (1, 2)]
        for key in [k for k in dict.fromkeys([*theirs[0], *ours]) if k in ours or k in theirs[1]]:
            # A fact that only one side has is a difference too.
            there = {"line": "there"}
            want = [t[key] if key in ours else there | t[key] for t in theirs if key in t] or [{"line": "none"}]
            got = {"line": "none"} if key not in ours else ours[key] if any(key in t for t in theirs) else there | ours[key]
            total += 1
            for f in ["line"] if "line" in got or "line" in want[0] else dict.fromkeys([*got, *want[0]]):
                a, bs = got.get(f, "none"), [w.get(f, "none") for w in want]
                # An error has another body and no headers, and who did not have to ask has an age and not the time of a call.
                ok = lambda of: of.get("answer", "").startswith("200")  # noqa: E731
                if f not in ("answer", "line") and all(w.get("answer") != got.get("answer") for w in want) and (not ok(got) or not any(map(ok, want)) or f in ("Age", "took")):
                    continue
                same = near if f.startswith("took") or "while the address changes" in key else age if f == "Age" else None
                if a in bs or BY_CHANCE.fullmatch(f"{case}: {key}: {f}") or same and a[0].isdigit() and any(b != "none" and same(a, b) for b in bs):
                    continue
                hit = next((e for e in entries if re.fullmatch(e["case"], case) and re.search(e["key"], key) and re.fullmatch(e["field"], f) and re.fullmatch(e["unsu"], a) and any(re.fullmatch(e["consul"], b) for b in bs)), None)
                if hit:
                    hit["used"] += 1
                else:
                    broken.append(f"{case}: {key}: {f}: Consul {' or '.join(dict.fromkeys(bs))}, unsu {a}")
    for e in entries:
        if full and not e["used"] and "(not in each run)" not in e["why"]:
            broken.append(f"unsu-known.txt:{e['n']}: no such difference any more: {e['why']}")
        print(f"known, {e['used']} times: {e['case']}, {e['field']}: {e['why']}")
    print("\n".join(f"BROKEN {b}" for b in broken))
    print(f"{total} facts, {len(broken)} unexplained")
    return bool(broken)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2:]))
