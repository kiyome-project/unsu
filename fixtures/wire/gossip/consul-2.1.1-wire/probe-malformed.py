# Malformed memberlist datagrams against a plaintext Consul 2.1.1 agent (black box; stdlib only, `python -I`).
# Usage: probe-malformed.py <target ip> <own ip> <outdir> <target node name>
# Ping cases: accepted = an ackResp comes back within 2 s. Alive cases: accepted = the node shows up in GET /v1/agent/members 2 s later.
# Each case is sent twice (suffix a, b). Writes malformed-cases.txt.
import sys, os, socket, json, time, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gossiplib as g
target, me, out, node = sys.argv[1:5]
res = open(os.path.join(out, 'malformed-cases.txt'), 'w')
src = socket.inet_aton(me)
def P(**kw):  # ping with chosen fields; None drops a field
    f = {'Node': g.raw(node), 'SeqNo': g.u(kw.get('seq', 1)), 'SourceAddr': g.raw(src), 'SourceNode': g.raw('probe'), 'SourcePort': g.u(7777)}
    for k in kw.get('drop', ()): f.pop(k)
    if 'node' in kw: f['Node'] = g.raw(kw['node'])
    return bytes([0]) + g.mmap(sorted(f.items()))
def dgram(pkt):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind((me, 7777)); s.settimeout(2); s.sendto(pkt, (target, 8301))
    try: r = s.recvfrom(65535)[0]
    except socket.timeout: r = None
    s.close(); return r
def log(case, req, verdict, extra=''):
    res.write('%s\n  request  %s\n  result   %s\n%s' % (case, req.hex(), verdict, ('  ' + extra + '\n') if extra else '')); res.flush()
pings = [('ping control (all fields)', P()),
         ('ping a1: no SourceAddr, SourcePort, SourceNode', P(drop=('SourceAddr', 'SourcePort', 'SourceNode'))),
         ('ping a2: no SourceNode', P(drop=('SourceNode',))),
         ('ping a3: no SourceAddr (SourcePort present)', P(drop=('SourceAddr',))),
         ('ping a4: no SeqNo', P(drop=('SeqNo',))),
         ('ping a5: no Node', P(drop=('Node',))),
         ('ping b1: one trailing byte 00', P() + b'\x00'),
         ('ping b2: 16 trailing bytes ff', P() + b'\xff' * 16),
         ('ping b3: trailing second ping body (no framing)', P(seq=2) + P(seq=3)[1:])]
for name, pkt in pings:
    for rep in 'ab':
        r = dgram(pkt); L, M = g.decode_packet(r) if r else ([], [])
        log('%s [%s]' % (name, rep), pkt, 'ack (%s, SeqNo %s)' % ('/'.join(L) or 'bare', M[0][1].get('SeqNo')) if M and M[0][0] == 'ackResp' else ('reply %s' % M if r else 'no reply'))
n = [0]
def A(vsn=bytes([1, 5, 2, 2, 5, 4]), meta=None, addr=None, name='x'):
    n[0] += 1; ip = '10.89.246.%d' % (50 + n[0])
    tags = {'build': '2.1.1:294ca169', 'dc': 'dc1', 'id': '00000000-0000-4000-8000-%012d' % n[0], 'role': 'node', 'segment': '', 'vsn': '2', 'vsn_max': '3', 'vsn_min': '2'}
    m = g.raw(g.tags_meta(tags)) if meta is None else meta; a = g.raw(socket.inet_aton(ip)) if addr is None else addr
    v = g.raw(vsn) if isinstance(vsn, bytes) else vsn
    return name, bytes([4]) + g.mmap([('Addr', a), ('Incarnation', g.u(1)), ('Meta', m), ('Node', g.raw(name)), ('Port', g.u(8301)), ('Vsn', v)])
def members():
    return {m['Name']: m['Status'] for m in json.load(urllib.request.urlopen('http://%s:8500/v1/agent/members' % target, timeout=5))}
alives = [('alive control', {}), ('alive c1: Vsn 5 bytes', {'vsn': bytes([1, 5, 2, 2, 5])}), ('alive c2: Vsn 7 bytes', {'vsn': bytes([1, 5, 2, 2, 5, 4, 9])}),
          ('alive c3: Vsn empty (0 bytes)', {'vsn': b''}), ('alive c4: Vsn nil (c0)', {'vsn': b'\xc0'}), ('alive c5: Vsn 3 bytes', {'vsn': bytes([1, 5, 2])}),
          ('alive d1: Meta nil (c0)', {'meta': b'\xc0'}), ('alive d2: Addr nil (c0)', {'addr': b'\xc0'}), ('alive d3: Addr 5 bytes', {'addr': g.raw(bytes([10, 89, 246, 99, 1]))})]
for name, kw in alives:
    for rep in 'ab':
        nm = 'm%d%s' % (n[0] + 1, rep); nm, pkt = A(name=nm, **kw)
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.sendto(pkt, (target, 8301)); s.close(); time.sleep(2)
        st = members().get(nm)
        log('%s [%s] node %s' % (name, rep, nm), pkt, 'accepted (member listed, Status %s)' % st if st is not None else 'not listed')

# LZW cases (gossip.md 8.4): a compress message whose literal-only stream is padded to a given size by trailing bytes after the ping body
# (trailing bytes are ignored, section 8.8). Accepted = an ackResp returns.
def lz(name, pkt):
    for rep in 'ab':
        r = dgram(pkt); L, M = g.decode_packet(r) if r else ([], [])
        log('%s [%s]' % (name, rep), pkt[:80] + b'...' if len(pkt) > 80 else pkt, 'ack' if any(k == 'ackResp' for k, _ in M) else 'no reply', 'request length %d' % len(pkt))
pad = lambda n: P() + b'\xff' * (n - len(P()))
lz('lzw control: 9-bit literals, end code', g.compress_msg(P()))
lz('lzw: no end code (257), 9-bit', bytes([9]) + g.mmap([('Algo', b'\x00'), ('Buf', g.raw(g.lzw_lit_wide(P(), eof=False)))]))
lz('lzw: 300 literals, width 10 from the 256th code', g.compress_msg_wide(pad(300)))
lz('lzw: 300 literals, width switch one code early', g.compress_msg_wide(pad(300), shift=1))
lz('lzw: 300 literals, width switch one code late', g.compress_msg_wide(pad(300), shift=-1))
lz('lzw: 1100 literals (width 11), end code', g.compress_msg_wide(pad(1100)))
lz('lzw: 5000 literals (table full at 12 bits, no clear), end code', g.compress_msg_wide(pad(5000)))
lz('lzw: 5000 literals, no end code', bytes([9]) + g.mmap([('Algo', b'\x00'), ('Buf', g.raw(g.lzw_lit_wide(pad(5000), eof=False)))]))
