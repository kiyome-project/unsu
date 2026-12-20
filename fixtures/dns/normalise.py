"""Normalises raw query.py output (stdin) to the recorded form (stdout).
Usage: normalise.py recorded|ordering
recorded: one record per input line. Keeps request_hex, response_hex (bytes of that run) and decoded,
  with these rules applied to decoded: SOA serial -> "<serial>" (clock based); IPv4 addresses of the
  compose network 10.89.0.0/16 -> "<compose-ip>"; the records of each section sorted (the server
  shuffles them, see ordering). Queries flagged "subset" (UDP answers cut to a random subset) keep only
  the record counts of answer and additional. response_hex is NOT compared between runs.
ordering: input holds N repeats per query; output is one record per query with the orderings seen (rdata
  only) or whether the order varied, see the comment in the code, and n.
"""
import json, re, sys

def mask(v):
    if isinstance(v, str):
        return "<compose-ip>" if re.fullmatch(r"10\.89\.\d+\.\d+", v) else v
    if isinstance(v, dict):
        return {k: ("<serial>" if k == "serial" else mask(x)) for k, x in v.items()}
    return v

def rec_key(r):
    return json.dumps(r, sort_keys=True)

def normalise(d):
    d = json.loads(json.dumps(d))
    for sec in ("answer", "authority", "additional"):
        for r in d[sec]:
            r["rdata"] = mask(r["rdata"])
        d[sec].sort(key=rec_key)
    return d

mode = sys.argv[1]
rows = [json.loads(l) for l in sys.stdin]
if mode == "recorded":
    for r in rows:
        if "decoded" in r:
            r["decoded"] = normalise(r["decoded"])
            if r["query"].endswith(" subset"):  # a random subset of the answers: keep only the counts
                for sec in ("answer", "additional"):
                    r["decoded"][sec] = {"count": len(r["decoded"][sec])}
        print(json.dumps(r, sort_keys=True))
else:
    by = {}
    for r in rows:
        by.setdefault(r["query"], []).append(r)
    for q, rs in by.items():
        out = {"query": q, "n": len(rs)}
        # answers of up to 3 records: every ordering seen (60 repeats cover all 6); longer or
        # mixed sections: only whether the order varied at all
        for sec in ("answer", "additional"):
            if q.endswith(" subset"):
                continue
            seen = {json.dumps([mask(x["rdata"]) for x in r["decoded"][sec]]) for r in rs}
            if all(len(r["decoded"][sec]) <= 3 for r in rs):
                out[sec + "_orderings"] = [json.loads(s) for s in sorted(seen)]
            else:
                out[sec + "_order_varies"] = len(seen) > 1
        print(json.dumps(out, sort_keys=True))
