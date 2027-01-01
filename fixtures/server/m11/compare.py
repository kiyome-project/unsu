#!/usr/bin/env python3
"""Puts what unsu did in the cases of M11 beside what Consul did: compare.py DIR [CASE...], with unsu's logs in DIR as `UNSU_ALL=BINARY LOGS=DIR NAME.py RUN` leaves them.
For each check: the answer to its registration, its statuses and outputs in order, and the requests at the target. Without addresses, ports of connections and times; a time
counts by its bound. What either of Consul's two runs had is right. unsu-known.txt has the differences that are meant; one that is not in it, and an entry
without a difference, unless it says "sometimes", is an error. compare.py --self-test takes results out of Consul's own logs and wants each to be missed."""
import contextlib, fnmatch, io, os, re, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
CASES = sorted({name.rsplit("-", 1)[0] for name in os.listdir(HERE + "/logs")})


def plain(text):
    text = re.sub(r"10\.92\.\d+\.", "NET.", text)
    text = re.sub(r"""(?:'at': [\d.]+, |['"]conn['"]: \d+, )""", "", text)
    text = re.sub(r"(?<=grpc-timeout: )\d+", "N", text)
    text = re.sub(r"pipe:\[\d+\]", "pipe", text)
    # The programs name themselves, and the order of these fields means nothing (RFC 9113 section 8.3).
    text = re.sub(r"grpc-(go|unsu)/[\d.]+", "grpc-AGENT", text)
    text = re.sub(r"""(['"]:path: \S+), (['"]:authority: [^'"]+['"])""", r"\2, \1", text)
    text = re.sub(r"(?<='data': ')[0-9a-f]+", "DATA", text)
    # Whether the system gives up before the timeout of the check is chance.
    text = re.sub(r"(NET\.99:80: )connect: no route to host", r"\1i/o timeout", text)
    # What Docker puts before each part of an output (ruling M11-Q12).
    text = re.sub(r"\\x0[12](\\x00){6}(\\x[0-9a-f]{2}|\\[nrt\\']|.)", "", text)
    # A hello of TLS, which is random, or settings
    text = re.sub(r"\b([0-9a-f]{12})[0-9a-f]{80,}", r"\1...", text)
    return re.sub(r"(?<=:)(3[3-9]|[45]\d|6[0-5])\d{3}\b", "PORT", text)


def seconds(text):
    return [float(x) for x in re.findall(r"[+-]?\d+\.\d+", text)]


def read(path, case=None):
    """{section: {kind: facts}}; a kind that ends in ~ has a number and by how much it may differ, [] an order, and {} is without one."""
    out, head, block, now = {}, "", "", None

    def put(kind, fact):
        f = out.setdefault(now or "before the first", {}).setdefault(kind, [])
        if kind[-1] != "~" and fact in f[-1 if kind.endswith("[]") else 0:]:
            return
        f.append(fact)

    case = case or os.path.basename(path).rsplit("-", 1)[0]
    for line in open(path, encoding="utf-8"):
        line = plain(line.rstrip("\n"))
        if m := re.match(r" {11}\| (.*)", line):
            # Which processes there are at a moment is chance.
            if "ps -o" not in block:
                put("files {}", re.sub(r"\d+(\.\d+)?", "N", m[1]))
            continue
        if not (m := re.match(r" *\d+\.\d{3} (.*)", line)):
            continue
        text = m[1]
        # What the two write into their logs, and ask the servers, is not compared.
        if re.match(r"load |   log \w+ \[|   \| |   \w+ says: |   RPC ", text):
            continue
        if "has ended, exit code" in text:
            # Which of two is the first is chance.
            out.setdefault("the ends", {}).setdefault("line {}", []).append(text.strip())
            continue
        if m := re.match(r"== (.*)", text):
            head, now = m[1] + ": ", None
        elif (m := re.match(r"##? (.*)", text) or re.match(r"=== (.*)", text)):
            # The definition is in the script.
            name, _, answer = m[1].rpartition(" -> ")
            now = head + re.split(r" [{(:]|;|, the first run|: (?=\{|-|$)| answers ", name or m[1])[0].strip()
            if name:
                put("answer", answer)
        elif m := re.match(r"   in (\w+): (.*)", text):
            block = m[2]
            now = now if "ps -o" in block or case == "c3again" else head + block[:30]
        elif m := re.match(r" +target: (\{.*)", text):
            put("target {}", m[1])
        elif m := re.match(r" +docker: (\[.*)", text):
            # ["POST /path", HEADER...] BODY
            d = re.match(r"(\[\"[^\"]*\")(.*?)\](.*)", m[1])
            put("docker {}", f"{d[1]}] {d[3]}"), put("docker headers {}", d[2].strip(", "))
        elif m := re.match(r" +(\d+) requests at (.*)", text):
            at = seconds(m[2])
            if len(at) > 1:
                gaps = sorted(b - a for a, b in zip(at, at[1:]))
                put("between two requests ~", (gaps[len(gaps) // 2], 0.5))
        elif m := re.match(r"   sorted: (.*)", text):
            at = seconds(m[1])
            put("first run, at most ~", (at[-1], 4)), put("first run, the middle one ~", (at[len(at) // 2], 6))
        elif m := re.match(r"   second run after the first: (.*)", text):
            put("between two requests ~", (max(seconds(m[1])), 1))
        elif m := re.match(r" +[+-]\d+\.\d+ (?:\(at \S+\) )?(.*)", text):
            row = m[1]
            if g := re.search(r" ([\d.]+) s after it became critical", row):
                put("gone after ~", (float(g[1]), 31))
            row = re.sub(r"gone, '': .*", "gone", row)
            if g := re.match(r"(.*) \((\w+(?:, \d+\w+)*)\)$", row):
                row = g[1]
                put("shown with", g[2])
            if " target: " in row or row.startswith("target: "):
                put("target {}", row.split("target: ")[1])
            elif row.startswith("==="):
                put("state []", re.sub(r" after [\d.]+ s$", "", row))
            elif "other requests meanwhile" not in row:
                put("state []", row)
        elif m := re.match(r"   (\S+): before (.*); after: (.*)", text):
            put(f"{m[1]} before", m[2])
            for row in re.split(r"; (?=[+]\d+\.\d+ )", m[3]):
                put(f"{m[1]} after", row.split(" ", 1)[1])
        elif re.match(r"   requests (for|of)|   \w+: the first run|   the first answer", text):
            pass
        elif m := re.match(r"   \[answer\] and what the agent said then: (.*)", text):
            for part in m[1].split(", "):
                if part[0] != "[":
                    put("state []", part)
        elif m := re.match(r"(   \w+ itself(?: answers)?: )(.*)", text):
            # A look can come before the first result.
            new = tuple(re.findall(r"(check\.\S+\.)Output: null", m[2]))
            for part in re.split(r"; (?=check\.|service\.|[+-])", m[2]):
                if not part.startswith(new) and "answers" not in m[1] and part[0] != "+":
                    put("line {}", m[1].strip() + " " + part)
        elif m := re.match(r"   (\w+: \{.*\}) -> (.*)", text):
            put("answers {}", f"{m[1]} -> {m[2]}")
        elif m := re.match(r"   (services left on \w+): (.*)", text):
            for name in m[2].split():
                put("left {}", f"{m[1]}: {name}")
        else:
            put("line {}", re.sub(r"\d\.\d{3} s|'\d+\.\d+'", "N s", text.strip()))
    return out


NEW = re.compile(r"\w+, ''")


def same(kind, a, b):
    """Whether unsu's facts a are those of one run of Consul, b."""
    if kind[-1] == "~":
        return len(a) == len(b) and all(abs(x - y) <= by for (x, by), (y, _) in zip(a, b))
    if kind.endswith("{}"):
        return set(a) == set(b)
    if kind.endswith("[]"):
        if bool(a) != bool(b):
            return False
        # A look can come after the first result.
        a, b = (x[1:] if x and NEW.fullmatch(x[0]) else x for x in (a, b))
        short, long = sorted((a, b), key=len)
        if short == long:
            return True
        # One log can go on for longer: for another output, not for another status.
        return bool(short) and short == long[:-1] and long[-1] != "gone" and long[-1].split(",")[0] == short[-1].split(",")[0]
    return a == b


def by_chance(kind, got, wants):
    """Whether chance decided at Consul's, and unsu has nothing else than its runs, and what both of them have."""
    a, b = wants
    if kind[-1] == "~" or not a or not b or not got or same(kind, a, b) or not set(got) <= set(a + b):
        return False
    need = {x for x in a if x in b and not (kind.endswith("[]") and NEW.fullmatch(x))}
    return need <= set(got) and (not kind.endswith("[]") or got[-1] in (a[-1], b[-1]))


def restarted(kind, before, got, wants, killed):
    """Ruling M11-Q6: after a restart a check is what it was before, and then what it is at Consul's, if that has a result. After a kill the
    output can be older, or missing (Q14), but not the status. A time of a TTL check that ran out meanwhile is as at Consul's."""
    if kind.startswith("ttl-"):
        return any(same(kind + " []", got, want) for want in wants)
    status = lambda row: row.split(" ")[0]
    is_old = lambda row: row in before or killed and any(x.startswith(row[:-1]) for x in before + [status(x) + " ''" for x in before])
    for want in wants:
        want = [x for x in want if not x.endswith(" ''")] or before
        # An output that was there before the restart, and not at Consul's, is right, too.
        if got and (got[-1] == want[-1] or got[-1] in before and status(got[-1]) == status(want[-1])) and all(x == want[-1] or is_old(x) for x in got):
            return True
    return False


def differences(case, ours, theirs):
    """(section, kind, the rows that Consul alone has, those that unsu alone has), and how many facts there are."""
    out, count = [], 0
    for s in dict.fromkeys(s for log in [*theirs, ours] for s in log):
        a = ours.get(s, {})
        for kind in dict.fromkeys(k for log in [*theirs, ours] for k in log.get(s, {})):
            count += 1
            got, wants = a.get(kind, []), [t.get(s, {}).get(kind, []) for t in theirs]
            if case == "c3restart" and kind.endswith(" after"):
                if restarted(kind, a.get(kind.replace(" after", " before"), []), got, wants, s == "k1"):
                    continue
            elif any(same(kind, got, w) for w in wants) or by_chance(kind, got, wants):
                continue
            alone = lambda x, y: [str(r) for r in x if r not in y]
            want = min(wants, key=lambda w: len(alone(w, got)) + len(alone(got, w)))
            lacks, more = alone(want, got), alone(got, want)
            if not lacks and not more:
                lacks, more = [f"in this order, so often: {want}"], [f"in this order, so often: {got}"]
            out.append((s, kind, lacks, more))
    return out, count


def entries():
    """unsu-known.txt: case, section/kind, text of the rows or None, the whole line."""
    for line in open(HERE + "/unsu-known.txt", encoding="utf-8"):
        if line.strip() and line[0] != "#":
            case, what, *_ = line.split(None, 2)
            what, _, row = what.replace("_", " ").partition("=")
            yield case, what, row or None, line.strip()


def unknown(case, diffs, known, covered):
    """What of the differences no entry covers; what each entry covers goes to covered."""
    out = []
    for s, kind, lacks, more in diffs:
        left = []
        for who, row in [("Consul", x) for x in lacks] + [("unsu", x) for x in more]:
            entry = next((k for k in known if k[0] == case and fnmatch.fnmatchcase(f"{s}/{kind}", k[1]) and (k[2] is None or fnmatch.fnmatchcase(row, k[2]))), None)
            where = left if entry is None else covered.setdefault(entry, [])
            where.append(f"{s}, {kind}: {who} alone: {row[:600]}")
        out += left and ["\n   ".join(left)]
    return out


def compare(where, case, known):
    """Prints how unsu's log of the case differs, and returns in how many things that nobody knows."""
    ours, covered = read(f"{where}/{case}-1.txt"), {}
    diffs, count = differences(case, ours, [read(f"{HERE}/logs/{case}-{run}.txt") for run in (1, 2)])
    bad = unknown(case, diffs, known, covered)
    bad += [f"no facts in {where}/{case}-1.txt"] * (not ours)
    for entry in known:
        if entry[0] == case and entry in covered:
            print(f"known: {entry[3]}\n" + "".join(f"      {x}\n" for x in covered[entry]), end="")
        elif entry[0] == case:
            sometimes = " sometimes: " in entry[3]
            print(f"known: {entry[3]}\n      covers nothing" + " this time" * sometimes)
            bad += [f"covers nothing any more: {entry[3]}"] * (not sometimes)
    for text in bad:
        print(f"UNKNOWN: {text}")
    print(f"{case}: {count} facts compared, {len(bad)} differences that nobody knows")
    return len(bad)


def self_test(known):
    """Consul's own logs are the same as themselves, and not once results are gone from them or wrong."""
    def found(case, change=None):
        n = 0

        def each(line):
            nonlocal n
            new = change(line) if change else line
            n += new != line
            return new
        with tempfile.NamedTemporaryFile("w", suffix="-1.txt", encoding="utf-8") as f, open(f"{HERE}/logs/{case}-1.txt", encoding="utf-8") as log:
            f.writelines(each(line) for line in log)
            f.flush()
            # Of which case it is, is in the name.
            ours = read(f.name, case)
        bad = unknown(case, differences(case, ours, [read(f"{HERE}/logs/{case}-{run}.txt") for run in (1, 2)])[0], known, {})
        assert not change or n, f"{case}: nothing to change"
        return len(bad)
    # As unsu is: what was before, and then the result.
    kept = lambda l: l if " ttl-" in l else re.sub(r"before (.*); after: (\S+) (?:[^;]*(?=; [+])|critical ''$)", r"before \1; after: \2 \1", l)
    for case in CASES:
        assert found(case, kept if case == "c3restart" else None) == 0, case
    row = r" +\d+\.\d{3} +[+]\d+\.\d+ (?:\(at \S+\) )?"
    without = lambda pattern: lambda line: "" if re.match(pattern, line) else line
    result = row + r"\w+, (?!'')"
    for case, least in (("c1", 60), ("c1tls", 15), ("c1time", 10), ("c1docker", 7), ("c2script", 10)):
        assert (n := found(case, without(result))) >= least, f"{case} without results: {n}"
    assert found("c1docker", lambda l: re.sub(f"^({row})(passing|warning), ", r"\1critical, ", l)) >= 5
    assert found("c2gone", without(row + "gone")) >= 20
    gone = lambda l: l + "  1.000      +80.00 (at 90.00) gone, '': 80.0 s after the last change, 80.0 s after it became critical\n"
    assert found("c2gone", lambda l: gone(l) if l.endswith("+0.08 (at 10.86) critical, ''\n") or l.endswith("+0.06 (at 10.86) critical, ''\n") else l) >= 2
    assert found("c1time", without(r" +\d+\.\d{3} +(sorted|\d+ requests at|second run)")) > 0, "times"
    assert found("c3restart", lambda l: re.sub(r"(; after: [+]\S+ ).*", r"\1critical 'NEVER CAME BACK'", l)) >= 40
    assert found("c3restart", lambda l: re.sub(r"(; after: [+]\S+ ).*", r"\1critical ''", l)) >= 30
    assert found("c2off", lambda l: re.sub(r"(\} -> )[45]\d\d .*", r"\g<1>200", l)) >= 5
    with tempfile.TemporaryDirectory() as none, contextlib.redirect_stdout(io.StringIO()):
        assert main(none) and main(none, "c1x"), "no log"
    print("compare.py: the self-test is well")


def main(where, *cases):
    known, bad = list(entries()), 0
    for case in cases or CASES:
        if case in CASES and os.path.exists(f"{where}/{case}-1.txt"):
            bad += compare(where, case, known)
        else:
            bad += 1
            print(f"{case}: no such case, or no log of it in {where}")
    return bad > 0


if __name__ == "__main__":
    if sys.argv[1] == "--self-test":
        sys.exit(self_test(list(entries())))
    sys.exit(main(*sys.argv[1:]))
