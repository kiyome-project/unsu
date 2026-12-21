# M4b task 2: an encrypted pool member "probe" that records Serf datagrams (stdlib only, `python -I`).
# Usage: probe-serf.py <own ip> <server ip> <outdir> <secs>
# Joins the encrypted pool with a sealed push/pull (Join true), answers pings, logs every datagram (plain and sealed) to serf-datagrams.jsonl.
# /tmp/ctl-query makes it send hand-built Serf queries (user messages) to the server: `_serf_ping` with the ack flag at relay factor 0 and 2,
# and `_serf_list-keys` with the ack flag. Keys follow config.md 9.6 (TEST_KEY).
import sys, os, socket, struct, threading, time, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gossiplib as g

me, server, out, secs = sys.argv[1:5]; secs = float(secs); K = g.TEST_KEY; NAME = 'probe'; PORT = 8301
log = open(os.path.join(out, 'serf-datagrams.jsonl'), 'w'); lock = threading.Lock()
def rec(**kw):
    kw['t'] = round(time.time(), 3)
    with lock: log.write(json.dumps(kw) + '\n'); log.flush()
udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); udp.bind((me, PORT)); addr4 = socket.inet_aton(me)
def send(dst, plain, **kw):
    udp.sendto(g.seal(K, plain, b''), dst); rec(dir='tx', dst='%s:%d' % dst, plain=plain.hex(), **kw)
def ack_msg(s): return bytes([2]) + g.mmap([('Payload', g.raw(b'')), ('SeqNo', g.u(s))])
def i64(n): return b'\xd3' + struct.pack('>q', n)
def serf_query(ltime, qid, flags, relay, timeout_ns, name, payload):  # gossip.md 12.2 field order
    body = bytes([0x8b]) + b''.join(g.raw(k) + v for k, v in [
        ('LTime', g.u(ltime)), ('ID', g.u(qid)), ('Addr', g.raw(addr4)), ('Port', g.u(PORT)), ('SourceNode', g.raw(NAME)),
        ('Filters', b'\xc0'), ('Flags', g.u(flags)), ('RelayFactor', g.u(relay)), ('Timeout', i64(timeout_ns)), ('Name', g.raw(name)), ('Payload', g.raw(payload))])
    return bytes([8, 4]) + body

def handle(buf, src):
    try: layers, msgs = g.decode_packet(g.unseal(K, buf, b''))
    except Exception as e: rec(dir='rx', src='%s:%d' % src, sealed=buf.hex(), error=str(e)); return
    plain = g.unseal(K, buf, b'')
    rec(dir='rx', src='%s:%d' % src, sealed=buf.hex(), plain=plain.hex())
    for kind, body in msgs:
        if kind == 'ping' and body.get('Node', b'').decode() in ('', NAME):
            sa, sp = body.get('SourceAddr'), body.get('SourcePort')
            send((socket.inet_ntoa(sa), sp) if sa and sp else src, ack_msg(body['SeqNo']), note='ack')

def tcp_listener():
    ls = socket.socket(); ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); ls.bind((me, PORT)); ls.listen(8)
    while True: c, _ = ls.accept(); c.close()

def join():  # sealed push/pull, Join true, one node entry (gossip.md 8.5, 8.6, 10.10)
    tags = {'build': '2.1.1:294ca169', 'dc': 'dc1', 'id': '00000000-0000-4000-8000-000000000020', 'role': 'node', 'segment': '', 'vsn': '2', 'vsn_max': '3', 'vsn_min': '2'}
    node = g.mmap([('Addr', g.raw(addr4)), ('Incarnation', g.u(1)), ('Meta', g.raw(g.tags_meta(tags))), ('Name', g.raw(NAME)),
                   ('Port', g.u(PORT)), ('State', g.i(0)), ('Vsn', g.raw(bytes([1, 5, 2, 2, 5, 4])))])
    msg = bytes([6]) + g.mmap([('Join', g.boolean(True)), ('Nodes', g.i(1)), ('UserStateLen', g.i(0))]) + node
    hdr = bytes([10]) + struct.pack('>I', 1 + 12 + len(msg) + 16)
    s = socket.create_connection((server, PORT), timeout=5); req = hdr + g.seal(K, msg, hdr); s.sendall(req); data = b''
    try:
        while True:
            x = s.recv(65536)
            if not x: break
            data += x
    except Exception: pass
    sealed_plain = g.unseal(K, data[5:], data[:5]); plain = g.uncompress_msg(sealed_plain) if sealed_plain[0] == 9 else sealed_plain
    for n, b in (('request', req), ('response', data), ('response.opened', sealed_plain), ('response.plain', plain)):
        open(os.path.join(out, 'encrypted-pushpull-join-%s.hex' % n), 'w').write(b.hex() + '\n')
    h, p = g.dec(plain, 1)
    for _ in range(h['Nodes']): _, p = g.dec(plain, p)
    st = g.dec(plain, p + 1)[0]
    rec(event='join', state={k: v for k, v in st.items() if k in ('LTime', 'EventLTime', 'QueryLTime')})
    return st['QueryLTime']

def queries(base):
    cases = [('_serf_ping', 1, 0), ('_serf_ping', 1, 2), ('_serf_ping', 1, 2), ('_serf_ping', 1, 2), ('_serf_list-keys', 1, 0)]
    for k, (name, flags, relay) in enumerate(cases):
        lt = base + 1 + k
        send((server, PORT), serf_query(lt, 7000 + k, flags, relay, 5_000_000_000, name, b''), note='query %s flags %d relay %d' % (name, flags, relay))
        time.sleep(1.5)

threading.Thread(target=tcp_listener, daemon=True).start()
qbase = join(); done = False; end = time.time() + secs; udp.settimeout(0.2)
while time.time() < end:
    if os.path.exists('/tmp/ctl-query') and not done:
        done = True; threading.Thread(target=queries, args=(qbase,), daemon=True).start()
    try: buf, src = udp.recvfrom(65536)
    except socket.timeout: continue
    handle(buf, src)
rec(event='end')
