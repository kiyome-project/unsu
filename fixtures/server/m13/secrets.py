"""The marks of secrets.sh. Usage: secrets.py config                       a config file with a mark in each secret that an agent without ACLs takes
                                secrets.py scenario FILE                a file of fixtures/api/scenarios where each step sends a marked token
                                secrets.py search DIR [NOT ASKED...]    ends with 1 if a mark is in a file below DIR, in any form, or if nothing was searched
                                secrets.py token                        the token that is sent
                                secrets.py --self-test"""
import base64, io, os, re, sys, tarfile

GOSSIP = "unsu-secret-mark-gossip-key-0001"  # 32 bytes
TOKENS = {n: f"unsu-secret-mark-{n}" for n in ("initial_management", "agent", "default", "replication", "agent_recovery")}
ASKED = "unsu-secret-mark-asked"


def scenario(text):
    """Every other step has the token in its path, as nobody masks a query by chance; the rest in the header."""
    steps = re.split(r"^(?=\[\[step\]\]$)", text, flags=re.M)
    for i, step in enumerate(steps[1:], 1):
        step = re.sub(r"^expect_status *=.*\n", "", step, flags=re.M).replace("anything", ASKED)
        if ASKED not in step:
            if i % 2 and (path := re.search(r'^path = "([^"]*)"$', step, re.M)):
                step = step.replace(path[0], f'path = "{path[1]}{"&" if "?" in path[1] else "?"}token={ASKED}"')
            elif "\nheaders = {" in step:
                step = step.replace("\nheaders = {", f'\nheaders = {{ "X-Consul-Token" = "{ASKED}",')
            else:
                step = step.replace("[[step]]\n", f'[[step]]\nheaders = {{ "X-Consul-Token" = "{ASKED}" }}\n')
        steps[i] = step
    return "".join(steps)


def forms(mark):
    """As in crates/unsu/tests/support/secrets.rs: itself, as hex, as numbers, and as base64 wherever it begins in what was encoded."""
    b = mark.encode()
    out = {b, b.hex().encode(), b.hex().upper().encode(), ", ".join(map(str, b)).encode()}
    for before in range(3):
        text = base64.b64encode(bytes(before) + b)[-(-before * 8 // 6):(before + len(b)) * 8 // 6]
        out |= {text, text.replace(b"+", b"-").replace(b"/", b"_")}
    return out


def files(top):
    """(name, bytes) of all files below it, and of those in its archives."""
    for here, _, names in os.walk(top):
        for n in names:
            path = os.path.join(here, n)
            data = open(path, "rb").read()
            yield path, data
            if n.endswith(".tar.gz"):
                with tarfile.open(fileobj=io.BytesIO(data)) as t:
                    yield from ((f"{path}:{m.name}", t.extractfile(m).read()) for m in t if m.isfile())


def found(data, marks):
    return sorted({m for m in marks for f in forms(m) if f in data})


def search(top, *not_asked):
    bad = n = size = 0
    for path, data in files(top):
        n, size = n + 1, size + len(data)
        # The recorder writes down what it asked, with the token.
        marks = [GOSSIP, *TOKENS.values(), *([] if os.path.relpath(path, top).split("/")[0] in not_asked else [ASKED])]
        for mark in found(data, marks):
            bad += 1
            line = next((l for l in data.split(b"\n") if found(l, [mark])), b"")
            print(f"{path}: {mark}: {line[:300]!r}")
    print(f"secrets.py: {n} files with {size >> 10} KiB below {top}, {bad} with a mark")
    return bool(bad) or not size


def self_test():
    for mark in (GOSSIP, ASKED):
        for before in range(4):
            assert found(base64.b64encode(b"x" * before + mark.encode() + b"yz"), [mark]), before
        assert found(mark.encode().hex().encode(), [mark]) and found(str(list(mark.encode())).encode(), [mark])
        assert not found(mark[:-1].encode(), [mark])
    got = scenario('headers = ["a"]\n[[step]]\nname = "a"\npath = "/x?y"\nexpect_status = 200\n[[step]]\nname = "b"\npath = "/z"\n[[step]]\npath = "/v"\nheaders = { "A" = "b" }\n[[step]]\npath = "/w"\nheaders = { "A" = "b" }\n')
    assert got.count(ASKED) == 4 and "expect_status" not in got and f"/x?y&token={ASKED}" in got and got.count("headers") == 4, got


match sys.argv[1:]:
    case ["config"]:
        print(f'log_level = "trace"\nencrypt = "{base64.b64encode(GOSSIP.encode()).decode()}"\nacl {{\n  tokens {{')
        print("\n".join(f'    {k} = "{v}"' for k, v in TOKENS.items()) + "\n  }\n}")
    case ["token"]:
        print(ASKED)
    case ["scenario", file]:
        print(scenario(open(file).read()), end="")
    case ["search", top, *not_asked]:
        sys.exit(search(top, *not_asked))
    case ["--self-test"]:
        self_test()
    case _:
        sys.exit(__doc__)
