# One-shot encryption and label probes (stdlib only, `python -I`).
# Usage: probe-oneshot.py <target ip> <own ip> <outdir> plain-target|enc-target <target node name>
# enc-target: the target agent runs with -encrypt = base64(TEST_KEY). plain-target: no key.
# Writes the named fixtures (enc-target) and <mode>-cases.txt (every case: request hex, reply hex or `none`, decoded reply).
import sys, os, socket, struct, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gossiplib as g
target, me, out, mode, NODE = sys.argv[1:6]; K = g.TEST_KEY; OTHER = b'unsu-test-key-not-a-secret-00002'
cases = open(os.path.join(out, mode + '-cases.txt'), 'w')
def note(name, req, resp, extra=''):
    cases.write('%s\n  request  %s\n  reply    %s\n%s' % (name, req.hex(), resp.hex() if resp else 'none', ('  ' + extra + '\n') if extra else ''))
def hexfile(n, b): open(os.path.join(out, n), 'w').write(b.hex() + '\n')
def ping(s):
    return bytes([0]) + g.mmap([('Node', g.raw(NODE)), ('SeqNo', g.u(s)), ('SourceAddr', g.raw(socket.inet_aton(me))), ('SourceNode', g.raw('probe')), ('SourcePort', g.u(7777))])
def dgram(pkt):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind((me, 7777)); s.settimeout(2); s.sendto(pkt, (target, 8301))
    try: r = s.recvfrom(65535)[0]
    except socket.timeout: r = None
    s.close(); return r
def stream(req):
    s = socket.create_connection((target, 8301), timeout=5); s.sendall(req); d = b''
    try:
        while True:
            x = s.recv(65536)
            if not x: break
            d += x
    except Exception as e: d += b''
    s.close(); return d
HDR = g.mmap([('Join', g.boolean(False)), ('Nodes', g.i(0)), ('UserStateLen', g.i(0))])
PP = bytes([6]) + HDR
def env(key, msg, label=b'', aad_extra=b'', version=1):  # [10][len u32][sealed]; AAD = the 5 header bytes + label (gossip.md 8.5)
    sealed_len = 1 + 12 + len(msg) + (0 if version == 1 else 16 - len(msg) % 16) + 16
    hdr = bytes([10]) + struct.pack('>I', sealed_len)
    return hdr + g.seal(key, msg, hdr + label + aad_extra, version)
def lab(l, b): return bytes([244, len(l)]) + l + b
def decode_stream_reply(d, key=None, label=b''):
    if not d: return 'no bytes'
    if d[0] == 10:
        try: d = g.unseal(key, d[5:], d[:5] + label)
        except Exception as e: return 'encrypted reply, cannot open: %s' % e
    if d[0] == 9: d = g.uncompress_msg(d)
    if d[0] == 13: return 'err: %r' % g.show(g.dec(d, 1)[0])
    if d[0] == 6:
        h, p = g.dec(d, 1); return 'pushPull header %r (%d bytes)' % (g.show(h), len(d))
    return 'type %d: %s' % (d[0], d[:40].hex())

if mode == 'enc-target':
    req = g.seal(K, ping(1), b''); resp = dgram(req)
    plain = g.unseal(K, resp, b'') if resp else None
    hexfile('encrypted-ping-request.hex', req); hexfile('encrypted-ping-ack.hex', resp)
    hexfile('encrypted-ping-ack.plain.hex', plain)
    note('enc-ping: version 1, no label, AAD empty', req, resp, 'reply version byte %d, length %d, plaintext %d, overhead %d; plain layers/msgs %r' % (resp[0], len(resp), len(plain), len(resp) - len(plain), g.show(g.decode_packet(plain))))
    req = g.seal(K, ping(2), b'', version=0); resp = dgram(req)
    note('enc-ping: version 0 (PKCS#7 padded) request', req, resp, ('reply version byte %d, length %d' % (resp[0], len(resp))) if resp else '')
    req = g.seal(K, ping(3), b'x'); note('enc-ping: sealed with AAD "x" (wrong AAD)', req, dgram(req))
    req = g.seal(OTHER, ping(4), b''); note('enc-ping: sealed with another key', req, dgram(req))
    req = ping(5); note('enc-ping: plaintext ping to an encrypted agent', req, dgram(req))
    req = lab(b'x', g.seal(K, ping(6), b'x')); note('enc-ping: label "x" on a sealed ping (AAD "x"), agent has no label', req, dgram(req))
    req = env(K, PP); resp = stream(req)
    hexfile('encrypted-pushpull-request.hex', req); hexfile('encrypted-pushpull-response.hex', resp)
    plain = g.unseal(K, resp[5:], resp[:5]); hexfile('encrypted-pushpull-response.plain.hex', plain)
    note('enc-stream: push/pull Join false, sealed, AAD = 5 header bytes', req, resp, decode_stream_reply(resp, K) + '; reply envelope length field %d, bytes after header %d' % (struct.unpack('>I', resp[1:5])[0], len(resp) - 5))
    req = bytes([10]) + env(K, PP)[1:5] + g.seal(K, PP, b'x'); req = env(K, PP)[:5] + g.seal(K, PP, b'wrong-aad')
    resp = stream(req); note('enc-stream: sealed with the wrong AAD', req, resp, decode_stream_reply(resp, K))
    req = env(OTHER, PP); resp = stream(req); note('enc-stream: sealed with another key', req, resp, decode_stream_reply(resp, K))
    resp = stream(PP); note('plain stream to an encrypted agent', PP, resp, decode_stream_reply(resp, K))
    req = lab(b'x', env(K, PP, label=b'x')); resp = stream(req); note('enc-stream: label header "x" then sealed with AAD header+"x", agent has no label', req, resp, decode_stream_reply(resp, K))
    req = env(K, g.compress_msg(PP)); resp = stream(req); note('enc-stream: sealed compress(push/pull)', req, resp, decode_stream_reply(resp, K))
else:
    req = g.seal(K, ping(1), b''); resp = dgram(req); note('enc-ping to an agent without keys', req, resp)
    req = env(K, PP); resp = stream(req); note('enc-stream to an agent without keys', req, resp, decode_stream_reply(resp, K))
    req = lab(b'x', ping(2)); resp = dgram(req); note('labelled ping "x" to an agent without a label', req, resp)
    req = lab(b'x', PP); resp = stream(req); note('labelled stream "x" to an agent without a label', req, resp, decode_stream_reply(resp))
    req = bytes([244, 0]) + ping(3); resp = dgram(req); note('label header of length 0 (datagram)', req, resp)
    req = bytes([244, 5, 120]); resp = dgram(req); note('truncated label header (datagram)', req, resp)
    req = bytes([244, 0]) + PP; resp = stream(req); note('label header of length 0 (stream)', req, resp, decode_stream_reply(resp))
    resp = stream(PP); note('control: unlabelled stream', PP, resp, decode_stream_reply(resp))
    req = ping(4); resp = dgram(req); note('control: unlabelled ping', req, resp)
