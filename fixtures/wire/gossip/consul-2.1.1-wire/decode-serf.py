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
t0 = None
for l in open(os.path.join(sys.argv[1], 'serf-datagrams.jsonl')):
    r = json.loads(l); t0 = t0 or r['t']
    if 'plain' not in r: print('%8.3f event %s' % (r['t'] - t0, {k: v for k, v in r.items() if k != 't'})); continue
    layers, msgs = g.decode_packet(bytes.fromhex(r['plain']))
    for k, b in msgs:
        if k == 'user':
            print('%8.3f %s %s %s %d bytes plain  %s' % (r['t'] - t0, r['dir'], r.get('src') or r.get('dst'), '/'.join(layers) or 'bare', len(r['plain']) // 2, json.dumps(serf(b), sort_keys=True)))
