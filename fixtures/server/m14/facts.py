"""How ../m13/compare.py reads the logs of events, watches and `exec`: what one line of them says, without what is chance there."""
import ast, json, re

NOISE = re.compile(r"RPC reply |leader |fired one after another|CLI\| $")
TEXT = r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\""


def plain(text):
    """Chance: indexes of events, numbers of pieces, the clock; the order of the nodes."""
    text = re.sub(r"\b\d{16,20}\b", "INDEX", text)
    text = re.sub(r"LTime(\"?:?) ?\d+", r"LTime\1 N", text)
    text = re.sub(r"Completed in [\d.]+ seconds", "Completed in T seconds", text)
    text = re.sub(r"after \d+ ms", "after T", text)
    text = re.sub(r": [\d.]+ s; (?=\w{0,6}$)", ": T s; ", text)  # a line that the log has cut there
    text = re.sub(r"/tmp/(rexec|unsu-exec-ID-)\w+", "/tmp/SCRIPT", text)
    return re.sub(r"Request body\(\d+ bytes\)", "Request body(N bytes)", text)


def literal(text):
    try:
        return ast.literal_eval(text)
    except (ValueError, SyntaxError):
        return text


def indexes(text):
    return re.sub(r'((?:Create|Modify)Index": ?|index (?:X-Consul-Index: )?)\d+', r"\1N", text)


def output(text):
    """What `exec` prints: the nodes come in any order, the lines of one in theirs."""
    lines = {}
    for line in text.splitlines():
        m = re.match(r"(?:==> |    )(\S+):", line)
        lines.setdefault(m[1] if m else "", []).append(line)
    return "\n".join("\n".join(lines[n]) for n in sorted(lines))


def fact(text, part, out, more):
    """Puts what `text` says into out[part | key]; more: {part: pieces} for what only the whole part shows. Returns None, or `text` if it is
    no such line."""
    def put(key, **fields):
        key, n = f"{part} | {key}", 1
        while key + (f" #{n}" if n > 1 else "") in out:
            n += 1
        out[key + (f" #{n}" if n > 1 else "")] = fields

    def last(key, **fields):
        out[f"{part} | {key}"] = fields
    if NOISE.match(text.strip()):
        return None
    text, begins = plain(text), not part or part.startswith("at the start: no key")
    if m := re.match(r"   key (\S+) = (b'.*?'|b\".*?\")(?:\.\.\. \((\d+) bytes\))?, session (\S+), flags (\d+), LockIndex (\d+)$", text):
        key = re.sub(r"^(.*?)/(ID|[^/]+)/", r"\1/ID/", m[1]) if m[1].count("/") > 1 else m[1]
        value, size = literal(m[2]), int(m[3] or 0)
        if o := re.match(r"(.*)/out/[0-9a-f]+$", key):
            # How the output is cut is a matter of time, and so is how many empty pieces come.
            pieces = more.setdefault((part, o[1]), {})
            pieces[m[1]] = value if not size else value[:1] * size
            whole = b"".join(pieces[k] for k in sorted(pieces))
            return last(f"output {o[1]}", what=repr(whole) if len(whole) < 3000 else f"{len(whole)} bytes", empty=str(b"" in pieces.values()), session=m[4], flags=m[5])
        # Who sees the keys every 20 ms does not see each value.
        return last(f"key {key}", value=repr(value)[:200], session=m[4], flags=m[5])
    if m := re.match(r"   session \+ (\{.*\})", text):
        put("a session", **{k: json.dumps(v) for k, v in json.loads(re.sub(r"\bN\b", "0", m[1])).items() if k not in ("ID", "CreateIndex", "ModifyIndex")})
    elif re.match(r"   session - ", text):
        put("a session ends")
    elif re.match(r"   gone: ", text):
        last("keys go")
    elif m := re.match(r"   event on the wire: (.*?), LTime N, (CC \w+), payload (\{.*\}|.*)", text):
        put("an event on the wire", name=m[1], cc=m[2], payload=m[3])
    elif m := re.match(r"   RPC (?:call )?(\S+) -> \S+ (\S+) (\{.*?\})$", text):
        try:
            asks = {k: v for k, v in json.loads(m[3]).items() if v not in ("", 0, False, None)}
        except ValueError:  # it is cut
            return None
        if m[2].split(".")[1] in ("Apply", "Renew"):
            key = re.sub(r"/ID/", "/", asks.get("DirEnt", {}).get("Key", ""))
            # Pieces: as above.
            if "/out/" not in key:
                last(f"RPC of {m[1]}: {m[2]} {asks.get('Op', '')} {key}".strip(), what=json.dumps(asks, sort_keys=True))
        elif "Event" in m[2]:
            last(f"RPC of {m[1]}: {m[2]}", what=json.dumps(asks, sort_keys=True))
    elif m := re.match(r"   its Payload: (\{.*?\})(, bytes [0-9a-f]+)?$", text):
        last("its Payload", what=m[1])
    elif m := re.match(r"   CLI\| (.*)", text):
        more[part] = more.get(part, "") + literal(m[1]) + "\n"
        last("the CLI prints", what=more[part])
    elif m := re.match(r"   (the CLI: )?exit code (-?\d+)(?:,| after) ([\d.]+) s(?:: (.*))?$", text):
        put("the CLI ends", code=m[2], took=m[3], what=output(literal(m[4] or "''")))
    elif m := re.match(r"   (\d+) ('.*'|\".*\")$", text):
        put("one of them", code=m[1], what=literal(m[2]))
    elif m := re.match(r"   the command ran (\d+) times", text):
        put("the command ran", times=m[1])
    elif m := re.match(r"   the event (.*): (\d+)$", text):
        put(f"the event {m[1]}", code=m[2])
    elif m := re.match(r"   keys left: (\[.*\])", text):
        put("keys left", what=str(sorted({re.sub(r"/out/[0-9a-f]+$", "/out/N", k) for k in literal(m[1])})))
    elif m := re.match(r"   on c2: (.*)", text):
        # Of the processes their programs alone.
        put("on c2", what=re.sub(r"(?m)^ *\d+ ", "", literal(m[1])))
    # Watches
    elif text == "   no handler runs" and begins:
        pass
    elif m := re.match(r"   ((?:script|http) \S+) runs, index (?:X-Consul-Index: )?(.*?): ('.*?'|\".*?\")(…? \(\d+ bytes\))?$", text):
        # How many changes one run has is a matter of time; which state the last one saw is not.
        # The first run comes some 5 s after the start, which is before or after the first key.
        at = out.setdefault(f"{'k/a = 1' if begins else part} | {m[1]} runs", {})
        at |= {"index": "N" if m[2].isdigit() or m[2] == "INDEX" else m[2], "last": indexes(literal(m[3]))}
        # What it gets is noted once, at a run that is a matter of time too.
        more["handler"], more["gets"] = at, out.setdefault(f"what {m[1]} gets", {})
    elif m := re.match(r"      its environment: (.*)", text):
        more["gets"]["environment"] = ", ".join(sorted(k for k in re.findall(r'"(\w+)":', m[1]) if k.startswith("CONSUL")))
    elif m := re.match(r"(?:\s*who)?le body: (.*)", text):
        more["handler"]["last"] = indexes(literal(m[1]))
    elif m := re.match(r"      its request: (\[.*\])", text):
        for line in json.loads(m[1]):
            name, _, value = line.partition(": ")
            if name not in ("Host", "Content-Length"):
                more["gets"][name.split(" ")[0]] = "N" if name == "X-Consul-Index" else value or line
    elif m := re.match(r"   (\{.*\}): validate (\d+) (.*?); reload (\d+) (.*)$", text):
        put(m[1], validate=m[2], said=literal(m[3]), reload=m[4], body=literal(m[5]))
    elif m := re.match(r"   (c[34]): (\[.*?\])(?:, its handler: (.*))?$", text):
        put(f"{m[1]} with a watch", handler=indexes(m[3] or "none"))
    # Events
    elif m := re.match(rf"   ({TEXT}) +((?:\S\S ){{2}}\S\S) +(NodeFilter .*)", text):
        put(m[1], nodes=m[2], filters=m[3])
    elif m := re.match(r"   (\?\S*): (\d+), index (\w+), (.*)", text):
        names = literal(m[4])
        # Three events came in any order and some of the others not at all.
        put(m[1], code=m[2], index=m[3], what=str(names) if len(names) < 3 or isinstance(names, str) else "the events")
    elif m := re.match(r"   (\w+): last (\S+) ID, X-Consul-Index (INDEX|1), .*: (INDEX|1); headers (\[.*\])", text):
        put(f"{m[1]}: last {m[2]}", headers=str(sorted({*literal(m[5])} - {"Content-Length", "Transfer-Encoding"})))
    elif m := re.match(r"   (list\S*, .*?): (\d+) after ([\d.]+) s, (.*)", text):
        put(m[1], code=m[2], took=m[3], what=m[4])
    elif m := re.match(r"   (\w+): (\d+ (?:events, first|of 40;))", text):
        put(m[1], what=m[2])
    elif m := re.match(r"   (\w+): (\d+ events \[.*\]|\[.*\])$", text):
        put(m[1], what=re.sub(r"', \d+\)", "', LTime)", re.sub(r"\b([fm])\d+\b", r"\1N", m[2])))
    # Patterns
    elif m := re.match(rf"   ({TEXT}) +(refused, |finds |taken by an ID: )?(.*)$", text):
        put(m[1], what=(m[2] or "") + m[3])
    elif m := re.match(r"   (-node=.*?): (running \w+);", text):
        put(m[1], what=m[2])
    elif m := re.match(r"   ([^:]+): (Internal.EventFire) \{.*\}: [\d.]+ s; header (\{.*?\}); body (.*)$", text):
        put(m[1], error=json.loads(m[3])["Error"], body=re.sub(r'"LastContact": \d+', '"LastContact": N', m[4]))
    elif m := re.match(r"   ([^:]+): Internal.EventFire [^}]*$", text):
        put(m[1], what="cut")
    else:
        return re.sub(r"(c1 lists .*), '(?!ff)[0-9a-f]{2}'\)", r"\1, '..')", text)
    return None
