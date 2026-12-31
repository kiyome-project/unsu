"""Normalises one recorded CLI stream (stdin to stdout). Usage: python3 -I normalise.py KIND
KIND: text (default), table (sort data rows), peers, apstate, info; and those of record-agent.sh: agent, watch, keys, maint. Rules are in docs/protocol/cli.md section 7."""
import re
import sys

kind = sys.argv[1] if len(sys.argv) > 1 else "text"
s = sys.stdin.read()

# Any kind: a forwarded RPC error repeats its prefix once or twice, by the server the agent picked.
s = re.sub(r"(rpc error making call: )+", "rpc error making call: ", s)
s = re.sub(r"(?m)^(\s*(?:CreateIndex|ModifyIndex))(\s+)\d+$", r"\1\2<index>", s)
s = re.sub(r"(to index )\d+", r"\1<index>", s)
# `snapshot decode` prints the private key of the Connect CA in clear.
s = re.sub(r'("PrivateKey":")-----BEGIN [^"]*"', r'\1<key>"', s)


if kind in ("agent", "watch"):
    s = re.sub(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-(?!0000000000)[0-9a-f]{12}", "<id>", s)  # not the pinned node IDs
    s = re.sub(r"(?m)^[0-9A-Za-z+/]{43}=$", "<key>", s)  # keygen
    s = re.sub(r"(rtt: )\d+\.\d+( ms)", r"\1<n>\2", s)
    s = re.sub(r'((?:(?:Create|Modify|Policy|Status)Index|LTime)":\s*)\d+', r"\1<n>", s)
    s = re.sub(r"(?m)(2\.1\.0 +)\d+ +\d+ *$", r"\1<n>  <n>", s)  # feature list
    s = re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ \+0000 UTC", "<time>", s)
    s = re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+Z", "<time>", s)
    s = re.sub(r"(Completed in )\d+\.\d+", r"\1<n>", s)
if kind == "watch":  # the leader has moved or the anti-entropy has not: so the text of serfHealth is not fixed
    s = re.sub(r'("Output": ").*?(",?\n)', r"\1<output>\2", s)


lines = s.split("\n")
tail = lines.pop() if lines and lines[-1] == "" else None  # keep the final newline state


if kind in ("table", "peers") and lines:
    head, rows = lines[0], sorted(lines[1:])
    if kind == "peers":  # Node ID Address State Voter RaftProtocol "Commit Index" "Trails Leader By"
        fixed = []
        for r in rows:
            c = re.match(r"(\S+\s+\S+\s+\S+\s+)(leader|follower)(\s+\S+\s+\S+\s+)\d+(\s+)(\S.*)$", r)
            fixed.append(f"{c[1]}<state>{c[3]}<index>{c[4]}<lag>" if c else r)
        rows = fixed
        head = re.sub(r"\s{2,}", "  ", head)
        rows = [re.sub(r"\s{2,}", "  ", r) for r in rows]  # padding follows the masked words
    lines = [head] + rows
elif kind == "maint":
    lines = "\n".join(lines).split("\n\n")  # blocks "Service:" and "Node:", in any order
    lines = "\n\n".join(sorted(lines, key=lambda b: b == "")).split("\n")
elif kind == "keys":
    # An error of the keyring lists the nodes as they answered: sort each block of nodes, keep the summary above it.
    i = 0
    while i < len(lines):
        j = i
        while j < len(lines) and re.match(r"^\t\* [^ ]+: ", lines[j]):
            j += 1
        if j > i:
            end = ")" if j == len(lines) or not lines[j].startswith("\t* ") else ""  # of "Unexpected response code: 500 ("
            lines[j - 1] = lines[j - 1].removesuffix(end)
            lines[i:j] = sorted(lines[i:j])
            lines[j - 1] += end
        i = max(j, i + 1)
elif kind == "apstate":
    out, voters = [], []
    for ln in lines:
        ln = re.sub(r"^(Leader:\s+).*$", r"\1<id>", ln)
        ln = re.sub(r'^(\s+(?:Last Contact|Last Term|Last Index):\s+).*$', r"\1<n>", ln)
        ln = re.sub(r"^(\s+Status:\s+)(leader|voter)$", r"\1<status>", ln)
        ln = re.sub(r'"(LastContact|StableSince)": "[^"]*"', r'"\1": "<v>"', ln)
        ln = re.sub(r'"(LastTerm|LastIndex)": \d+', r'"\1": "<n>"', ln)
        ln = re.sub(r'"Status": "(leader|voter)"', '"Status": "<status>"', ln)
        ln = re.sub(r'^(\s+"Leader": )"[^"]*"', r'\1"<id>"', ln)
        out.append(ln)
    lines = out
    # Voters: leader first in pretty and json lists; order of the rest varies. Sort the id lines in that block.
    i = 0
    while i < len(lines):
        if lines[i] == "Voters:" or lines[i].lstrip().startswith('"Voters": ['):
            j = i + 1
            while j < len(lines) and re.match(r'^\s+("?)00000000-[0-9a-f-]+\1,?$', lines[j]):
                j += 1
            blk = sorted(x.rstrip(",") for x in lines[i + 1 : j])
            sfx = [x + ("," if k < len(blk) - 1 else "") for k, x in enumerate(blk)] if lines[i] != "Voters:" else blk
            lines[i + 1 : j] = sfx
            i = j
        else:
            i += 1
elif kind == "info":
    # Only the build and consul sections are stable; mask every number elsewhere.
    sec, out = "", []
    for ln in lines:
        if re.match(r"^\w+:$", ln):
            sec = ln[:-1]
        elif sec not in ("build", "consul", "agent"):
            ln = re.sub(r"(=\s*)-?\d+(\.\d+)?$", r"\1<n>", ln)
        out.append(ln)
    lines = out

sys.stdout.write("\n".join(lines + ([] if tail is None else [""])))
