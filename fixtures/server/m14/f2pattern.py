"""F2b: patterns where Go's regular expressions and those of others may differ. s1 fires at itself: `service=^sN$&tag=PATTERN`, where the service sN has one text as its only tag.
An event that did not come is fired once more, as events can be lost. Then the same in service IDs and in the names of nodes. Usage: f2pattern.py RUN"""
import json, os, sys, time, urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m13")
from ops import Lab, load, podman  # noqa: E402

RUN = sys.argv[1]
TEXTS = ["k", "K", "\u212a", "s", "\u017f", "é", "e\u0301", "5", "\u0665", "_", "-", " ", "\u00a0", "ß", "\u1e9e", "σ", "ς", "Σ", "😀", "k\nb", "kb", "", "\u2028", "x" * 60, "ı", "İ", "i"]
PATTERNS = [
    # classes
    r"^\d$", r"^\D$", r"^\w$", r"^\W$", r"^\s$", r"^\S$", r"^[[:alpha:]]$", r"^[[:digit:]]$", r"^[[:word:]]$", r"^[[:space:]]$", r"^[[:^alpha:]]$", r"^[[:Alpha:]]$", r"^[[:foo:]]$",
    r"^\pL$", r"^\p{L}$", r"^\PL$", r"^\p{^L}$", r"^\p{Letter}$", r"^\p{Lu}$", r"^\p{Greek}$", r"^\p{greek}$", r"^\p{Script=Greek}$", r"^\p{sc=Greek}$", r"^\p{Alphabetic}$", r"^\pN$", r"^\p{Nd}$", r"^\p{Any}$", r"^\p{ASCII}$", r"^\p{Emoji}$",
    # case
    r"(?i)^k$", r"(?i)^K$", "(?i)^\u212a$", r"(?i)^s$", r"(?i)^ß$", r"(?i)^σ$", r"(?i)^i$", r"(?i)^é$", r"(?i)^[a-z]$", r"(?i)^\p{Lu}$", r"(?i:k)", r"(?-i:k)",
    # any, lines, begin and end
    r"^.$", r"^..$", r"(?s)^.$", r"^k.b$", r"(?s)^k.b$", r"k$", r"(?m)k$", r"(?m)^b$", r"k\z", r"k\Z", r"\Ak", r"\bk\b", r"^\bé\b$", r"é\b", r"\Bk", r"\<k", r"\b{start}k", r"\b{k}",
    # flags and groups
    r"(?U)^x+$", r"(?x)^ k $", r"(?u)k", r"(?-u)k", r"(?R)k", r"(?)k", r"(?i-s)k", r"(?P<n>k)", r"(?<n>k)", r"(?P<n>k)(?P<n>b)", r"(?P<é>k)", r"(?P<1>k)", r"(?:k)", r"(?=k)", r"(?!k)", r"(?<=k)b", r"(?>k)", r"(?#c)k", r"()", r"(|k)", r"k||b", r"|", r"",
    # repetition
    r"x{60}", r"x{1000}", r"x{1001}", r"(x{100}){10}", r"(x{100}){11}", r"((x{10}){10}){11}", r"x{2,1}", r"x{,2}", r"x{", r"k{b", r"{", r"}", r"x**", r"x*+", r"x++", r"x{2}{3}", r"x*?", r"(?:x*)*", r"*", r"+k", r"^*", r"$k", r"(k",  r"k)",
    # escapes
    r"\C", r"\Qk.\E", r"\Qk", r"\E", r"\x4b", r"\x{4b}", r"\x{212A}", r"\u004b", r"\u{4b}", r"\U0000004b", r"\0", r"\07", r"\075", r"\1", r"\8", r"\cK", r"\a", r"\e", r"\v", r"^\h$", r"\H", r"\R", r"\X", r"\K", r"\N", r"\_", r"\-", r"\ ", r"\é", r"\k", r"\/", r"\&", r"\~", r"\#", r"\@", r"\%", "k\\", r"\z", r"\G", r"\pX", r"\p{Foo}", r"\p", r"\Q", r"\x{110000}", r"\x{}", r"\xg",
    # sets
    r"[k&&k]", r"^[k&&b]$", r"^[k--k]$", r"^[k~~b]$", r"^[[k]]$", r"^[[k]b]$", r"^[]k]$", r"^[^]k]$", r"[]", r"[^]", r"[k", r"[b-a]", r"[a-\d]", r"[\d-a]", r"^[\w-]$", r"^[-k]$", r"^[k-]$", r"^[\pL]$", r"^[^\pL]$", r"^[^k]$", r"^[\p{L}&&\p{Greek}]$", r"[\b]", r"^[\x{41}-\x{5a}]$", r"[[.k.]]", r"[[=k=]]", r"^[^\n]$", r"^[k#]$",
]
name = lambda t: {"x" * 60: "x*60", " ": "\\x20", "": "(empty)"}.get(t, ascii(t)[1:-1])


def q(s):
    return urllib.parse.quote(s, safe="")


with Lab("f2pattern", 157, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True, level="warn", files={"s.json": json.dumps({"services": [{"name": f"s{i}", "id": f"s{i}", "tags": [t]} for i, t in enumerate(TEXTS)] + [{"name": f"i{i}", "id": "id" + t} for i, t in enumerate(TEXTS)]})})
    lab.ready("s1")
    have = {s["ID"]: s["Tags"] for s in lab.get("s1", "/v1/agent/services").json().values()}
    lab.say(f"   the texts: {[name(t) for t in TEXTS]}; all are there as tags: {all(have[f's{i}'] == [t] for i, t in enumerate(TEXTS))}, as service IDs: {all('id' + t in have for t in TEXTS)}")
    n = 0

    def listed(names):
        return {e["Name"] for e in lab.get("s1", "/v1/event/list").json()} & set(names)

    def matches(filters):
        """filters: key to query; the keys whose event s1 lists. 100 at a time, as it keeps 256; each that is not there is fired again."""
        global n
        out, keys = set(), list(filters)
        for _ in range(2):
            keys = [k for k in keys if k not in out]
            for at in range(0, len(keys), 100):
                part = {}
                for k in keys[at:at + 100]:
                    n += 1
                    part[f"e{n}"] = k
                    a = lab.get("s1", f"/v1/event/fire/e{n}?{filters[k]}", method="PUT")
                    assert a.code == 200, (k, a)
                time.sleep(0.5)
                out |= {part[e] for e in listed(part)}
        return out

    good = []
    for p in PATTERNS:
        a = lab.get("s1", f"/v1/event/fire/try?node={q(p)}", method="PUT")
        if a.code == 200:
            good.append(p)
        else:
            lab.say(f"   {p!r:26} refused, {a.code} {a.text.strip()}", a.at)
    lab.say(f"=== {len(good)} are taken; which tags each finds")
    got = matches({(p, i): f"service=^s{i}$&tag={q(p)}" for p in good for i in range(len(TEXTS))})
    for p in good:
        lab.say(f"   {p!r:26} " + " ".join(name(t) for i, t in enumerate(TEXTS) if (p, i) in got))
    lab.say(f"   {n} events were sent")
    lab.say("=== the same in service IDs: `id` and the text")
    some = [r"^id\d$", r"^id\w$", r"(?i)^idk$", r"^id\pL$", r"^id.$", r"(?s)^idk.b$", r"^id[[:alpha:]]$", r"^id$"]
    for p in some:
        a = matches({p: f"service={q(p)}"})
        lab.say(f"   {p!r:20} taken by an ID: {bool(a)}")
    lab.say("=== the longest pattern, many groups")
    for text, p in (("nested groups, 200", "(" * 200 + "k" + ")" * 200), ("a set of 100 classes", "[" + r"\pL" * 100 + "]"), ("(((k{10}){10}){10}", "((k{10}){10}){10}"), ("\\pL{1000}", r"\pL{1000}"), ("(\\pL{500}|\\pN{500}){2}", r"(\pL{500}|\pN{500}){2}")):
        t = time.time()
        a = lab.get("s1", f"/v1/event/fire/try?node={q(p)}", method="PUT")
        lab.say(f"   {text}: {a.code} {a.text.strip()[:200] if a.code != 200 else ''} after {a.took * 1000:.0f} ms")

    lab.say("=== names of nodes that hold them")
    names = {f"n{i}": t for i, t in enumerate(["né", "n\u0665", "n\u212a", "n k", "n_k", "n.k", "n\nk"])}
    for i, (x, t) in enumerate(names.items()):
        lab.agent(x, 21 + i, f"-node={t}", join=[11], level="info")
    time.sleep(12)
    up = {x for x in names if podman("inspect", "-f", "{{.State.Running}}", lab.pre + x).strip() == "true"}
    lab.say(f"   members at s1: {sorted(ascii(m['Name']) for m in lab.get('s1', '/v1/agent/members').json() if m['Status'] == 1)}")
    for x, t in names.items():
        lab.say(f"   -node={ascii(t)}: running {x in up}; " + " | ".join(l[-200:] for l in lab.output(x) if x not in up and "==>" in l and "Starting" not in l and "stream" not in l or "will not be discoverable" in l and "auto_config" not in l))
    fired = {}
    for p in (r"^n\d$", r"^n\w$", r"(?i)^nk$", r"^n\pL$", r"^n.$", r"^n.k$", *("^" + t + "$" for x, t in names.items() if x in up)) * 2:
        n += 1
        fired[f"e{n}"] = p
        lab.get("s1", f"/v1/event/fire/e{n}?node={q(p)}", method="PUT")
        time.sleep(0.3)
    time.sleep(20)  # after so many events those that have just joined list new ones only some seconds later
    lists = {x: {e["Name"] for e in lab.get(x, "/v1/event/list").json()} for x in up}
    for p in dict.fromkeys(fired.values()):
        lab.say(f"   {ascii(p):14} finds {sorted(ascii(names[x]) for x in up if any(fired[e] == p for e in lists[x] & fired.keys()))}")
