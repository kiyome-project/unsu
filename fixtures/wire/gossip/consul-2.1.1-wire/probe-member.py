# A hand-built pool member for the M4b task 1 captures (stdlib only, `python -I`).
# Usage: probe-member.py <own ip> <server ip> <outdir> <secs> <reachable ip> <reachable name> <unreachable ip>
# Joins the pool with a push/pull (Join true) that advertises <own ip>:8301, answers pings (empty payload) unless
# /tmp/ctl-mute exists, relays indirectPings, logs every datagram and stream it receives to gossip-datagrams.jsonl.
# /tmp/ctl-nack makes it send two indirectPings (Nack true) to the server: one for the unreachable address, one for a live member.
import sys, os, socket, struct, threading, time, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gossiplib as g

me, server, out, secs, reach_ip, reach_name, dead_ip = sys.argv[1:8]
secs = float(secs); NAME = 'probe'; PORT = 8301
log = open(os.path.join(out, 'gossip-datagrams.jsonl'), 'w'); lock = threading.Lock()
def rec(**kw):
    kw['t'] = round(time.time(), 3)
    with lock: log.write(json.dumps(kw) + '\n'); log.flush()
udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); udp.bind((me, PORT))
addr4 = socket.inet_aton(me)
waiters = {}  # SeqNo -> (threading.Event, [reply])
seq = [100]
def nextseq():
    with lock: seq[0] += 1; return seq[0]
def send(dst, pkt, **kw):
    udp.sendto(pkt, dst); rec(dir='tx', dst='%s:%d' % dst, raw=pkt.hex(), **kw)
def ping_msg(s, node):
    return bytes([0]) + g.mmap([('Node', g.raw(node)), ('SeqNo', g.u(s)), ('SourceAddr', g.raw(addr4)), ('SourceNode', g.raw(NAME)), ('SourcePort', g.u(PORT))])
def indirect_msg(s, tip, tport, tnode, nack):
    return bytes([1]) + g.mmap([('Nack', g.boolean(nack)), ('Node', g.raw(tnode)), ('Port', g.u(tport)), ('SeqNo', g.u(s)), ('SourceAddr', g.raw(addr4)),
                                ('SourceNode', g.raw(NAME)), ('SourcePort', g.u(PORT)), ('Target', g.raw(socket.inet_aton(tip)))])
def ack_msg(s): return bytes([2]) + g.mmap([('Payload', g.raw(b'')), ('SeqNo', g.u(s))])
def nack_msg(s): return bytes([11]) + g.mmap([('SeqNo', g.u(s))])
def reply_addr(body, src):
    sa, sp = body.get('SourceAddr'), body.get('SourcePort')
    return (socket.inet_ntoa(sa), sp) if sa and sp else src

def relay(body, src):  # gossip.md 10.3 "Handling an indirectPing", as a probe does it
    s = nextseq(); ev = threading.Event(); waiters[s] = (ev, [])
    send((socket.inet_ntoa(body['Target']), body['Port']), ping_msg(s, body['Node'].decode()), note='relay ping')
    if ev.wait(0.5): send(reply_addr(body, src), ack_msg(body['SeqNo']), note='relay ack')
    elif body.get('Nack'): send(reply_addr(body, src), nack_msg(body['SeqNo']), note='relay nack')
    waiters.pop(s, None)

def handle(buf, src):
    layers, msgs = g.decode_packet(buf)
    rec(dir='rx', src='%s:%d' % src, raw=buf.hex(), muted=os.path.exists('/tmp/ctl-mute'))
    for kind, body in msgs:
        if kind == 'ping' and body.get('Node', b'').decode() in ('', NAME) and not os.path.exists('/tmp/ctl-mute'):
            send(reply_addr(body, src), ack_msg(body['SeqNo']), note='ack')
        elif kind in ('ackResp', 'nackResp') and body['SeqNo'] in waiters and kind == 'ackResp':
            waiters[body['SeqNo']][0].set()
        elif kind == 'indirectPing' and not os.path.exists('/tmp/ctl-mute'):
            threading.Thread(target=relay, args=(body, src), daemon=True).start()

def tcp_listener():
    ls = socket.socket(); ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); ls.bind((me, PORT)); ls.listen(8)
    while True:
        c, a = ls.accept(); c.settimeout(1); d = b''
        try:
            while True:
                x = c.recv(65536)
                if not x: break
                d += x
        except Exception: pass
        rec(dir='rx-stream', src='%s:%d' % a, raw=d.hex()); c.close()

def join():  # gossip.md 10.10 exchange, Join true, one node entry: this probe
    tags = {'build': '2.1.1:294ca169', 'dc': 'dc1', 'id': '00000000-0000-4000-8000-0000000000%02d' % int(me.split('.')[-1]),
            'role': 'node', 'segment': '', 'vsn': '2', 'vsn_max': '3', 'vsn_min': '2'}
    node = g.mmap([('Addr', g.raw(addr4)), ('Incarnation', g.u(1)), ('Meta', g.raw(g.tags_meta(tags))), ('Name', g.raw(NAME)),
                   ('Port', g.u(PORT)), ('State', g.i(0)), ('Vsn', g.raw(bytes([1, 5, 2, 2, 5, 4])))])
    req = bytes([6]) + g.mmap([('Join', g.boolean(True)), ('Nodes', g.i(1)), ('UserStateLen', g.i(0))]) + node
    s = socket.create_connection((server, PORT), timeout=5); s.sendall(req); data = b''
    try:
        while True:
            x = s.recv(65536)
            if not x: break
            data += x
    except Exception: pass
    open(os.path.join(out, 'pushpull-join-request.hex'), 'w').write(req.hex() + '\n')
    open(os.path.join(out, 'pushpull-join-response.hex'), 'w').write(data.hex() + '\n')
    plain = g.uncompress_msg(data) if data[:1] == b'\x09' else data
    open(os.path.join(out, 'pushpull-join-response.plain.hex'), 'w').write(plain.hex() + '\n')
    rec(event='join', response_len=len(data))

def ctl():
    done = set()
    while True:
        if os.path.exists('/tmp/ctl-nack') and 'nack' not in done:
            done.add('nack')
            for ip, name, tag in ((dead_ip, 'ghost', 'unreachable'), (reach_ip, reach_name, 'reachable')):
                s = nextseq(); send((server, PORT), indirect_msg(s, ip, PORT, name, True), note='indirectPing Nack true, target %s' % tag, seq=s)
                time.sleep(2)
        time.sleep(0.1)

threading.Thread(target=tcp_listener, daemon=True).start()
join()
threading.Thread(target=ctl, daemon=True).start()
rec(event='mute-file-state', muted=False)
end = time.time() + secs; was = False
udp.settimeout(0.2)
while time.time() < end:
    m = os.path.exists('/tmp/ctl-mute')
    if m != was: rec(event='mute' if m else 'unmute'); was = m
    try: buf, src = udp.recvfrom(65536)
    except socket.timeout: continue
    handle(buf, src)
rec(event='end')
