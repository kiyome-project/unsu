#!/usr/bin/env python3
"""Puts what unsu did in the cases of M11 beside what Consul did: compare.py DIR [CASE...], with unsu's logs in DIR as `UNSU_ALL=BINARY LOGS=DIR NAME.py RUN` leaves them.
For each check: the answer to its registration, its statuses and outputs in order, and the requests at the target. Without addresses, ports of connections and times; a time
counts by its bound. What either of Consul's two runs had is right. unsu-known.txt has the differences that are meant; one that is not in it, and an entry
without a difference, unless it says "sometimes", is an error."""
import ast, fnmatch, json, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))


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
    # A hello of TLS, which is random, or settings
    text = re.sub(r"\b([0-9a-f]{12})[0-9a-f]{80,}", r"\1...", text)
    return re.sub(r"(?<=:)(3[3-9]|[45]\d|6[0-5])\d{3}\b", "PORT", text)


def seconds(text):
    return [float(x) for x in re.findall(r"[+-]?\d+\.\d+", text)]


def read(path):
    """{section: {kind: facts}}; a kind that ends in ~ has a number and by how much it may differ, [] an order, and {} is without one."""
    out, head, block, now = {}, "", "", None

    def put(kind, fact):
        f = out.setdefault(now or "before the first", {}).setdefault(kind, [])
        if kind[-1] != "~" and fact in f[-1 if kind.endswith("[]") else 0:]:
            return
        f.append(fact)

    case = os.path.basename(path).rsplit("-", 1)[0]
    t0 = {}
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
        elif m := re.match(r" +docker: (.*)", text):
            put("docker {}", m[1])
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
            put(f"{m[1]} before", m[2]), put(f"{m[1]} after", re.sub(r"[+]\d+\.\d+ ", "", m[3]))
        elif re.match(r"   requests (for|of)|   \w+: the first run|   the first answer", text):
            pass
        elif m := re.match(r"   \[answer\] and what the agent said then: (.*)", text):
            for part in m[1].split(", "):
                if part[0] != "[":
                    put("state []", part)
        elif m := re.match(r"(   \w+ itself(?: answers)?: )(.*)", text):
            # A look can come before the first result.
            for part in re.split(r"; (?=check\.|service\.|[+-])", m[2]):
                if "Output: null" not in part and "answers" not in m[1] and part[0] != "+":
                    put("line {}", m[1].strip() + " " + part)
        else:
            put("line {}", re.sub(r"\d\.\d{3} s|'\d+\.\d+'", "N s", text.strip()))
    return out


def same(kind, a, b):
    if kind[-1] == "~":
        return all(abs(x - y) <= by for (x, by), (y, _) in zip(a, b))
    if kind.endswith("{}"):
        return set(a) == set(b)
    if kind.endswith("[]"):
        # A look can come after the first result, and one log goes on for longer.
        first = lambda s: s[1:] if s and re.match(r"\w+, ''", s[0]) else s
        return any(x[:min(len(x), len(y))] == y[:min(len(x), len(y))] and abs(len(x) - len(y)) < 2 for x, y in ((a, b), (first(a), first(b))))
    return a == b


def main(where, *cases):
    known = [l.split(None, 3) for l in open(HERE + "/unsu-known.txt", encoding="utf-8") if l.strip() and l[0] != "#"]
    known, met, bad = [(c, s.replace("_", " "), q, t) for c, s, q, t in known], set(), 0
    for name in sorted(os.listdir(where)):
        case = name.rsplit("-", 1)[0]
        if not name.endswith(".txt") or cases and case not in cases:
            continue
        ours = read(f"{where}/{name}")
        theirs = [read(f"{HERE}/logs/{case}-{run}.txt") for run in (1, 2)]
        sections = list(dict.fromkeys(s for log in [*theirs, ours] for s in log))
        count = 0
        for s in sections:
            a = ours.get(s, {})
            for kind in dict.fromkeys(k for log in [*theirs, ours] for k in log.get(s, {})):
                wants = [t.get(s, {}).get(kind, []) for t in theirs]
                count += 1
                got = a.get(kind, [])
                # Where chance decided at Consul's, each row has to be one of its rows.
                if any(same(kind, got, w) for w in wants) or kind[-1] != "~" and got and wants[0] != wants[1] and not same(kind, *wants) and all(x in wants[0] + wants[1] for x in got):
                    continue
                entry = next((k for k in known if k[0] == case and fnmatch.fnmatch(f"{s}/{kind}", k[1])), None)
                met.add(entry)
                if not entry:
                    bad += 1
                    print(f"{case}, {s}, {kind}:")
                    for who, has, lacks in (("Consul", wants[0], got), ("unsu", got, wants[0])):
                        print("".join(f"   {who} alone: {json.dumps(x, ensure_ascii=False)[:600]}\n" for x in has if x not in lacks or kind.endswith("[]")), end="")
        print(f"{case}: {count} facts compared")
        for k in known:
            if k[0] == case and k not in met and not k[3].startswith("sometimes"):
                bad += 1
                print(f"unsu-known.txt has no difference any more: {' '.join(k)}")
    print(f"{bad} differences that nobody knows")
    return bad > 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
