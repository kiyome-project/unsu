#!/usr/bin/env python3
"""Puts what unsu did in the cases of M13 and M14 beside what Consul did: compare.py DIR [CASE...], with unsu's logs in DIR as operations.sh leaves them.
What is right is what Consul did in one of its two runs (logs/ beside the case), or what unsu-known.txt there says; each entry there has to be of use, but for those that say "(not in each run)". A log is cut into facts: what was
asked, in which part of the run, and each field of what came. A fact that one side lacks is a difference too. What the agents log is their own affair, but not which levels a monitor gets and in which form.
compare.py --self-test takes results out of Consul's own logs or changes them, and wants each to be missed."""
import contextlib, io, json, os, re, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
EVENTS = os.path.dirname(HERE) + "/m14"
sys.path.append(EVENTS)
import facts as events  # noqa: E402

WHERE = dict.fromkeys(["e2broken", "e2debug", "e2keys", "e2metrics", "e2monitor", "e2order", "e2routes", "e2slow", "e3"], HERE) | dict.fromkeys(["f1events", "f1exec", "f1watch", "f2job", "f2pattern", "f2rpc"], EVENTS)
NOISE = re.compile(r"load |   log |   request |   \S+ -> \S+: (LAN|WAN) a relay |   40000 requests took|   \d\d:\d\d:\d\d: |   s1 (Gauges|PrecisionGauges|Points|Counters|Samples) |the leader is|   a summary|   RPC reply |$")
# A header that says when, or how the answer is cut into pieces; an index is there or not.
HEADS = {"Date", "Content-Length", "Connection", "Transfer-Encoding", "Vary"}
NEAR = 3


def plain(text):
    text = re.sub(r"10\.9\d\.\d+\.", "NET.", text)
    text = re.sub(r"\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b", "ID", text)
    text = re.sub(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d+)?(Z| \+0000 UTC)?", "TIME", text)
    text = re.sub(r'(Index\\?"?: ?|index \D{0,3})\d+', r"\1N", text)
    text = re.sub(r"\(_ssl\.c:\d+\)", "(_ssl.c)", text)  # a line in the source of the Python that asked
    text = text.replace("timeout --preserve-status", "timeout")
    text = re.sub(r"cas=\d\d+", "cas=N", text)
    return re.sub(r"consul-debug-\S*?(?=[./\s'\"]|$)", "consul-debug-TIME", text)


def body(text):
    """What is in a body: JSON and the errors of a list without their order."""
    text = plain(text)
    if text.startswith('{"Timestamp":"TIME","Gauges":['):
        return "metrics"
    try:
        value = json.loads(text.strip())
    except ValueError:
        head, *errors = re.split(r"\n\t\* ", text.strip())
        return " * ".join([re.sub(r"^\d+ errors?", "errors", head), *sorted(errors)]) if errors else head
    return json.dumps(value, sort_keys=True)


def quoted(text):
    """The text of a Python literal that the log has, which can be cut."""
    try:
        return __import__("ast").literal_eval(text)
    except (ValueError, SyntaxError):
        return text


def rings(text):
    """{pool: what its keys are} of an answer with keys: at how many of how many nodes."""
    out = {}
    for pool in json.loads(text):
        n = pool["NumNodes"]
        at = lambda keys: ", ".join(f"{k} at {'all' if v == n else v}" for k, v in sorted((keys or {}).items()))  # noqa: E731,B023
        out[f"{'WAN' if pool['WAN'] else 'LAN'} {pool['Datacenter']}"] = f"{at(pool['Keys'])}; primary {at(pool['PrimaryKeys'])}; {n} nodes"
    return out


def levels(text):
    """Which levels the lines of a monitor have and in which form."""
    found = {("json", x.lower()) for x in re.findall(r'"@level":"(\w+)"', text)}
    found |= {("text", x.lower()) for x in re.findall(r"(?:^|\\n|\n)TIME +\[?(TRACE|DEBUG|INFO|WARN|ERROR)\b", plain(text))}
    return found


def facts(lines, case):
    out, part, command, seen, asked, certificates, more = {}, "", None, {}, {}, {}, {}

    def add(key, fields):
        key = f"{part} | {key}" if part else key
        seen[key] = n = seen.get(key, 0) + 1
        out[key + (f" #{n}" if n > 1 else "")] = fields
        return fields
    for line in lines:
        line = line.rstrip("\n")
        if m := re.match(r" {11}([oe])\| ?(.*)", line):
            if command is not None:
                which = {"o": "stdout", "e": "stderr"}[m[1]]
                command[which] = (command.get(which, "") + "\n" + plain(m[2])).strip()
            continue
        if line.startswith(" " * 11):
            continue
        text, command = line[9:], None
        # Which one it is of those that the run made.
        text = re.sub(r"(?<=certificate )[0-9a-f]{8}\b", lambda m: str(certificates.setdefault(m[0], len(certificates) + 1)), text)
        if NOISE.match(text):
            continue
        if WHERE[case] == EVENTS and (text := events.fact(plain(text), part, out, more)) is None:
            continue
        if text.startswith("=== "):
            if not re.match(r"=== (\S+ starts|(KILL|TERM|STOP|CONT|HUP) to )", text):
                part = plain(text[4:])
        elif m := re.match(r"(\S+: [A-Z]+ /\S+.*?) -> (\d+) (\{.*?\}); ([\d.]+) s; (.*)$", text):
            heads = {k: re.sub(r"^\d+$", "N", v) for k, v in json.loads(m[3]).items() if k not in HEADS}
            f = add(plain(m[1]), {"code": m[2], "took": m[4], **heads})
            try:
                f |= rings(quoted(m[5])) if "/keyring" in m[1] and m[2] == "200" and m[5] != "''" else {"body": body(quoted(m[5]))}
            except ValueError:
                f["body"] = body(quoted(m[5]))
        elif m := re.match(r"(\S+\$ .*?) => (\d+), ([\d.]+) s$", text):
            command = add(plain(m[1]), {"code": m[2], "took": m[3]})
        elif m := re.match(r"(\S+: [A-Z]+ /\S+) begins$", text):
            add(m[1], {})
        elif m := re.match(r"   comes: (.*)", text):
            at = out.setdefault(f"{part} | a stream", {"heads": "", "levels": ""})
            piece = quoted(re.sub(r"… \(\d+\)$", "", m[1]))
            if piece.startswith("HTTP/"):
                at["heads"] = ", ".join(sorted(h for h in piece.strip().split("\r\n") if h.split(":")[0] not in HEADS - {"Transfer-Encoding"}))
            elif found := levels(piece):
                at["levels"] = ", ".join(sorted({*filter(None, at["levels"].split(", ")), *(" ".join(x) for x in found)}))
            elif re.match(r"[0-9a-f]+\r\n{", piece):
                at["objects"] = "some"
        elif text.startswith("   levels seen:"):  # from `comes`
            pass
        elif m := re.match(r"   (?:\S+) -> (?:\S+): ((?:LAN|WAN) (?:query \S+?|answer of \S+?)): (.*?) \(\d+ bytes", text):
            # The first of each kind in a part; who sent it on is chance.
            pool, kind, name = m[1].split(" ", 1)[0], *m[1].split(" ", 1)[1].split(" ", 1)
            if kind == "query":
                asked[pool] = name
            out.setdefault(f"{part} | wire: {m[1]}" + (f" to {asked.get(pool)}" if kind == "answer" else ""), {"what": re.sub(r"LTime \d+", "LTime N", plain(m[2]))})
        elif m := re.match(r"(?:   )?(\w+: GET (?:/debug/pprof/|metrics)\S*(?: \{.*?\})?)\s* -> (\d+) ([^,]*?)(?: [\d.]+ s)?, (.*)", text):
            add(m[1], {"code": m[2], "type": m[3], "what": re.sub(r"[1-9]\d* (bytes|lines)", r"some \1", m[4])})
        elif m := re.match(r"   (\w*/\S*\.(?:json|log|prof|out)): (.*)", text):
            # A file of `debug`: only which names are in it, as the numbers are of the moment.
            add(plain(m[1]), {"what": "empty" if m[2].startswith("0 bytes") else "table" if "begins 'Node " in m[2] else ", ".join(sorted(set(re.findall(r"(\w+): ", m[2])))) if m[2][0] in "{[" else "some"})
        elif m := re.match(r"   (?:(\w+) )?(Gauges|PrecisionGauges|Points|Counters|Samples)(?: \(\d+\))?: (.*)", text):
            # The names, or one or two of each kind with the names of their fields
            what = json.loads(m[3]) if m[3].startswith("[") else m[3]
            add(f"{m[1] or 'kind'} {m[2]}", {"what": ", ".join(sorted({k for x in what for k in x})) if isinstance(what, list) else what})
        elif m := re.match(r"   the types: (.*)", text):
            add("the types", {"what": ", ".join(k for k, n in json.loads(m[1]).items() if n)})
        elif m := re.match(r"   RPC call (\S+) -> \S+ (\S+) (\{.*\})", text):
            asks = {k: v for k, v in json.loads(m[3]).items() if v not in ("", 0, False, None)}
            out.setdefault(f"{part} | RPC of {m[1]}: {m[2]} {asks.get('Operation')}", {"what": json.dumps(asks, sort_keys=True)})
        elif m := re.match(r"   (?:the good file again -> (\d+) (.*?); )?services (\[.*?\]), checks ([\[{].*?[\]}])(?:, DNSNodeTTL in agent/self (\S+)|; (.*))$", text):
            more = dict(re.match(r"(.*?) (\S.*)$", x).groups() if not x.startswith("debug lines") else ("debug lines", x.split()[-1]) for x in (m[6] or "").split("; ") if x)
            add("the state", {k: plain(v) for k, v in {"code": m[1], "body": m[2], "services": m[3], "checks": m[4], "node_ttl": m[5], **more}.items() if v})
        elif m := re.match(r"   (\[200.*?\]), after", text):
            add("all at once", {"codes": m[1]})
        elif m := re.match(r"(\S+: an event .*?) -> (\d+) (.*)", text):
            add(m[1], {"code": m[2], "body": body(quoted(m[3]))})
        elif m := re.match(r"   (DebugConfig of .*?):+ ?(.*)", text):
            add(m[1], dict(re.findall(r"([A-Z][\w.-]+): (.*?)(?=; [A-Z][\w.-]+: |$)", plain(m[2]))))
        elif m := re.match(r"(?:   )?(files of \w+|\w+ has ended|DebugConfig of .*?|[^:;]+?)(?:: ?| (?=exit code|has |is ))(.*)", text):
            if what := re.match(r"Meta (\{.*?\})(?:, TaggedAddresses (\{.*?\}|null))?$", m[2]):
                add(m[1], {k: json.dumps(json.loads(plain(v)), sort_keys=True) for k, v in zip(("Meta", "TaggedAddresses"), what.groups()) if v})
                continue
            add(plain(m[1]), {"what": re.sub(r"\b[1-9]\d* lines", "some lines", plain(m[2]))})
        else:
            add(plain(text.strip()), {})
    for fields in out.values() if case == "f1exec" else ():
        fields |= {"stdout": events.output(events.plain(fields["stdout"]))} if "stdout" in fields else {}
    return out


def known():
    for where in (HERE, EVENTS):
        for n, line in enumerate(open(f"{where}/unsu-known.txt", encoding="utf-8"), 1):
            if line.strip() and line[0] != "#":
                yield dict(zip(("case", "key", "field", "consul", "unsu", "why"), line.rstrip("\n").split(" @ "), strict=True)) | {"n": f"{os.path.basename(where)}/unsu-known.txt:{n}", "used": 0}


def same(field, a, b):
    return field == "took" and a != "none" and b != "none" and abs(float(a) - float(b)) <= max(NEAR, float(b) / 4)


def compare(case, lines, entries):
    """How many facts there are, and the differences that no entry covers."""
    ours, theirs, bad, total = facts(lines, case), [], [], 0
    for run in (1, 2):
        with open(f"{WHERE[case]}/logs/{case}-{run}.txt", encoding="utf-8") as f:
            theirs.append(facts(f, case))
    # What came in only one of Consul's runs is chance.
    for key in dict.fromkeys([*theirs[0], *ours]):
        if key not in ours and key not in theirs[1]:
            continue
        total += 1
        want = [t[key] for t in theirs if key in t]
        fields = ["line"] if key not in ours or not want else dict.fromkeys([*ours[key], *want[0]])
        for field in fields:
            a = ("there" if key in ours else "none") if field == "line" else ours[key].get(field, "none")
            bs = ["there" if want else "none"] if field == "line" else [w.get(field, "none") for w in want]
            if a in bs or any(same(field, a, b) for b in bs):
                continue
            hit = next((e for e in entries if re.fullmatch(e["case"], case) and re.search(e["key"], key) and re.fullmatch(e["field"], field)
                        and re.fullmatch(e["unsu"], a, re.S) and any(re.fullmatch(e["consul"], b, re.S) for b in bs)), None)
            if hit:
                hit["used"] += 1
            else:
                bad.append(f"{case}: {key}: {field}:\n      Consul {' or '.join(dict.fromkeys(bs))}\n      unsu   {a}")
    return total, bad


def self_test():
    """Consul's own logs are the same as themselves, and not once results are gone from them or wrong."""
    def found(case, change=lambda line: line):
        with open(f"{WHERE[case]}/logs/{case}-1.txt", encoding="utf-8") as f:
            lines = f.readlines()
        new = [x for line in lines if (x := change(line))]
        return len(compare(case, new, [])[1])
    for case in WHERE:
        assert found(case) == 0, case
        assert found(case, lambda l: l if "===" in l else "") > 5, f"{case} without results"
    for case, least in (("e2routes", 150), ("e3", 50), ("e2broken", 20), ("e2order", 8)):
        assert found(case, lambda l: re.sub(r" -> \d+ \{", " -> 418 {", l)) >= least, f"{case}: another status"
        assert found(case, lambda l: re.sub(r" s; .*", " s; 'x'", l)) >= least, f"{case}: another body"
    assert found("e3", lambda l: l.replace('"<K1>":4', '"<K1>":3')) >= 10, "a node without the key"
    assert found("e3", lambda l: re.sub(r"(files of .*)", r"\1 x", l)) >= 8, "a file"
    assert found("e2monitor", lambda l: l.replace("[DEBUG]", "[ERROR]")) >= 2, "a level"
    assert found("e2debug", lambda l: l.replace("=> 0", "=> 1")) >= 5, "an exit code"
    assert found("f1events", lambda l: re.sub(r"(\S\S \S\S) \S\S   NodeFilter", r"\1 zz   NodeFilter", l)) >= 30, "another node lists an event"
    assert found("f2pattern", lambda l: l.replace("refused, 500", "refused, 400")) >= 50, "another status for a pattern"
    assert found("f2pattern", lambda l: re.sub(r"('\^\S+'  +)k ", r"\1", l)) >= 10, "a pattern that does not find k"
    assert found("f2rpc", lambda l: l.replace("Internal.EventFire", "Internal.Event")) >= 20, "another method"
    assert found("f1exec", lambda l: l.replace("=> 0", "=> 1")) >= 10, "the exit code of `exec`"
    assert found("f2job", lambda l: re.sub(r"ran \d+ times", "ran 7 times", l)) >= 20, "how often a command ran"
    assert found("f1watch", lambda l: re.sub(r"script (key|event) runs", "script other runs", l)) >= 5, "another handler"
    with tempfile.TemporaryDirectory() as none, contextlib.redirect_stdout(io.StringIO()):
        assert main(none) and main(none, "e9"), "no log"
    print("compare.py: the self-test is well")


def main(where, *cases):
    entries, bad = list(known()), 0
    for case in cases or WHERE:
        path = f"{where}/{case}-1.txt"
        if case not in WHERE or not os.path.exists(path):
            print(f"{case}: no such case, or no log of it in {where}")
            bad += 1
            continue
        with open(path, encoding="utf-8") as f:
            total, wrong = compare(case, f, entries)
        wrong += [f"{e['n']}: no such difference any more: {e['why']}" for e in entries if e["case"] == case and not e["used"] and "(not in each run)" not in e["why"]]
        print("".join(f"UNKNOWN: {x}\n" for x in wrong) + f"{case}: {total} facts compared, {len(wrong)} differences that nobody knows")
        bad += len(wrong)
    for e in entries:
        if e["used"]:
            print(f"known, {e['used']} times: {e['case']}, {e['field']}: {e['why']}")
    return bad > 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1] == "--self-test" else main(*sys.argv[1:]))
