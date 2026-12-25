#!/usr/bin/env bash
# Records how Consul 2.1.1 reads a config file or -hcl fragment: repeated names and the syntax
# (docs/protocol/config.md sections 3.1 and 3.2), from the reference image used as a black box.
#   fixtures/config/hcl1/record.sh [OUTDIR]     # OUTDIR defaults to fixtures/config/hcl1/golden
# Every file cfg/NAME.{hcl,json} is one case. golden/NAME.txt holds one "## ..." part per way it is loaded:
#   validate       consul validate /base.hcl /cfg/FILE        (base.hcl holds data_dir alone)
#   agent, file    consul agent $B -config-file=/cfg/FILE
#   agent, -hcl    consul agent $B -hcl="$(cat FILE)"         (.hcl files alone, without a NUL byte)
# A directory cfg/two-NAME/ is a case of two files, given in this order: twice -config-file, twice -hcl.
# A part holds "exit CODE" and every line of stdout and stderr; or, for an agent that serves HTTP, "running", the
# DebugConfig fields of /v1/agent/self that differ from those of an agent without the file ("Key.Sub = json"),
# and the WARN and ERROR lines of its start that this agent does not log. A panic is its first line.
# Inside a list of objects (Services, Checks) the empty, zero and hidden fields are left out. Several errors of one load are sorted.
# A character that does not print is written as \xNN or \uNNNN, a byte that is not UTF-8 as \xNN.
# All agents run one after the other in one throw-away container with --network none.
# Record twice and `diff -r` the two directories. Needs podman and python3.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
OUT=${1:-$HERE/golden}
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
NAME=unsu_hcl1rec
TMP=$(mktemp -d)
cleanup() { podman rm -f -v -t 0 "$NAME" >/dev/null 2>&1 || true; rm -rf "$TMP"; }
trap cleanup EXIT
trap 'exit 130' INT TERM
mkdir -p "$OUT"
find "$OUT" -maxdepth 1 -type f -name '*.txt' -delete

podman run -d --name "$NAME" --network none --memory 4g -v "$HERE/cfg:/cfg:ro,Z" --entrypoint sleep "$IMAGE" 3600 >/dev/null
podman exec -i "$NAME" sh -s <<'S'
echo 'data_dir = "/tmp/d"' >/base.hcl
mkdir /out
start() { # start LABEL args... : run an agent until it serves HTTP or exits
    label=$1
    shift
    rm -rf /tmp/d
    consul agent -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node=n1 \
        -node-id=00000000-0000-4000-8000-0000000000a1 "$@" >"/out/$label.stdout" 2>"/out/$label.stderr" </dev/null &
    pid=$!
    i=0
    while kill -0 $pid 2>/dev/null; do
        if wget -qO "/out/$label.self" http://127.0.0.1:8500/v1/agent/self 2>/dev/null; then
            kill -9 $pid
            wait $pid 2>/dev/null
            return
        fi
        rm -f "/out/$label.self"
        i=$((i + 1))
        [ $i -lt 300 ] || { kill -9 $pid; echo "no HTTP after 30 s" >>"/out/$label.stderr"; }
        sleep 0.1
    done
    wait $pid
    echo $? >"/out/$label.code"
}
start base
for f in /cfg/*; do
    n=$(basename "$f")
    if [ -d "$f" ]; then
        consul validate /base.hcl "$f/1.hcl" "$f/2.hcl" >"/out/$n.validate.stdout" 2>"/out/$n.validate.stderr" </dev/null
        echo $? >"/out/$n.validate.code"
        start "$n.file" "-config-file=$f/1.hcl" "-config-file=$f/2.hcl"
        start "$n.arg" "-hcl=$(cat "$f/1.hcl")" "-hcl=$(cat "$f/2.hcl")"
        continue
    fi
    consul validate /base.hcl "$f" >"/out/$n.validate.stdout" 2>"/out/$n.validate.stderr" </dev/null
    echo $? >"/out/$n.validate.code"
    start "$n.file" "-config-file=$f"
    case $n in
        *.hcl) [ "$(tr -d '\000' <"$f" | wc -c)" != "$(wc -c <"$f")" ] || start "$n.arg" "-hcl=$(cat "$f")" ;;
    esac
done
exit 0
S
podman cp "$NAME:/out" "$TMP/out"

python3 -I - "$TMP/out" "$HERE/cfg" "$OUT" <<'P'
import json, pathlib, re, sys

raw, cfg, out = map(pathlib.Path, sys.argv[1:])


def prune(value):
    if isinstance(value, dict):
        # Config of a proxy has no schema: all of it is shown
        value = {k: v if k == "Config" else prune(v) for k, v in value.items()}
        return {k: v for k, v in value.items() if v not in ("", "0s", "hidden", 0, None, [], {})}
    return [prune(v) for v in value] if isinstance(value, list) else value


def flat(value, key=""):
    if isinstance(value, dict) and value:
        for k, v in value.items():
            yield from flat(v, f"{key}.{k}" if key else k)
    else:
        yield key, json.dumps(prune(value), sort_keys=True)


def read(name):
    return (raw / name).read_bytes().decode(errors="backslashreplace")


def printable(line):
    return "".join(c if c.isprintable() or c == "\t" else c.encode("unicode_escape").decode() for c in line)


def output(text):
    text = re.sub(r"(^panic: .*\n)[\s\S]*", r"\1", text)  # without the stack trace
    lines = text.removesuffix("\n").split("\n") if text else []
    # Consul prints the errors of one load in an order that changes from run to run
    errors = [i for i, line in enumerate(lines) if re.match(r"\t\* |'", line)]
    for i, line in zip(errors, sorted(lines[i] for i in errors)):
        lines[i] = line
    return lines


def config(label):
    return dict(flat(json.loads(read(f"{label}.self"))["DebugConfig"]))


def problems(label):
    text = read(f"{label}.stdout") + read(f"{label}.stderr")
    found = re.findall(r"^\S+ (\[(?:WARN|ERROR)\] .*)$", text, re.M)
    # the first start in an empty data_dir, and what fails without a network
    return [line for line in found if not re.search(r"existing server metadata|Failed to check for updates|couldn't join|Join cluster failed|agent\.proxycfg", line)]


base, known = config("base"), problems("base")
for path in sorted(cfg.iterdir()):
    lines = []
    for label, title in (("validate", "validate"), ("file", "agent, file"), ("arg", "agent, -hcl")):
        run = f"{path.name}.{label}"
        if (raw / f"{run}.code").exists():
            lines += [f"## {title}", "exit " + (raw / f"{run}.code").read_text().strip()]
            for stream in ("stdout", "stderr"):
                lines += [f"{stream}: {line}".rstrip() for line in output(read(f"{run}.{stream}"))]
        elif (raw / f"{run}.self").exists():
            got = config(run)
            lines += [f"## {title}", "running"]
            lines += [f"{k} = {got.get(k, 'absent')}" for k in sorted(base.keys() | got.keys()) if base.get(k) != got.get(k)]
            lines += [line for line in problems(run) if line not in known]
    (out / f"{path.stem}.txt").write_text("\n".join(map(printable, lines)) + "\n")
P
