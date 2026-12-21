# Prints the Serf messages of serf-datagrams.jsonl (stdlib only). Usage: python3 -I decode-serf.py <dir>
import sys, os, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gossiplib as g
SERF = {0: 'leave', 1: 'join', 2: 'pushPull', 3: 'userEvent', 4: 'query', 5: 'queryResponse', 9: 'relay'}
def width(b, key):  # the msgpack bytes of one map value, as written: first byte and length
    k = g.raw(key); i = b.find(k)
    if i < 0: return None
    j = g.dec(b, i + len(k))[1]; return b[i + len(k):j].hex()
def serf(b):
    t = b[0]; name = SERF.get(t, 'serf%d' % t)
    if t == 9:
        hdr, p = g.dec(b, 1); inner = b[p:]
        return {'relay': g.show(hdr), 'inner': serf(inner)}
    body, p = g.dec(b, 1); d = g.show(body)
    if t == 4: d['Timeout.msgpack'] = width(b, 'Timeout')
    if t == 3 and isinstance(body.get('Payload'), bytes) and body['Payload'][:1] in (b'\x84', b'\x85', b'\x86', b'\x87', b'\x88'):
        try: d['Payload.decoded'] = g.show(g.dec(body['Payload'])[0])
        except Exception: pass
    return {name: d}
if sys.argv[1] == '--selfcheck':  # python -I decode-serf.py --selfcheck: asserts on bytes committed in serf-run1/serf-datagrams.jsonl
    ack = bytes.fromhex('080585a5466c61677301a446726f6da773657276657231a24944cd1b58a54c54696d6502a75061796c6f6164c0')
    layers, msgs = g.decode_packet(ack); assert layers == [] and msgs[0][0] == 'user' and serf(msgs[0][1]) == {'queryResponse': {'Flags': 1, 'From': 'server1', 'ID': 7000, 'LTime': 2, 'Payload': None}}
    assert b'\xd3' + (3200000000).to_bytes(8, 'big') == bytes.fromhex('d300000000bebc2000')  # Timeout 3.2 s as int64 nanoseconds
    q = [json.loads(l) for l in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'serf-run1', 'serf-datagrams.jsonl'))]
    t = [serf(g.decode_packet(bytes.fromhex(r['plain']))[1][0][1]) for r in q if 'plain' in r and r['plain'][:2] == '08' and r['plain'][2:4] == '04']
    assert t and all(x['query']['Timeout.msgpack'] == 'd300000000bebc2000' for x in t if x['query']['Timeout'] == 3200000000)
    print('ok'); sys.exit(0)
t0 = None
for l in open(os.path.join(sys.argv[1], 'serf-datagrams.jsonl')):
    r = json.loads(l); t0 = t0 or r['t']
    if 'plain' not in r: print('%8.3f event %s' % (r['t'] - t0, {k: v for k, v in r.items() if k != 't'})); continue
    layers, msgs = g.decode_packet(bytes.fromhex(r['plain']))
    for k, b in msgs:
        if k == 'user':
            print('%8.3f %s %s %s %d bytes plain  %s' % (r['t'] - t0, r['dir'], r.get('src') or r.get('dst'), '/'.join(layers) or 'bare', len(r['plain']) // 2, json.dumps(serf(b), sort_keys=True)))
