# Prints a summary of gossip-datagrams.jsonl and the Join push/pull files (stdlib only).
# Usage: python3 -I decode-gossip.py <dir with the capture files>
import sys, os, json, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gossiplib as g
d = sys.argv[1]
ev = {}
for l in open(os.path.join(d, 'events.txt')):
    t, n = l.split(); ev[n] = float(t)
rows = [json.loads(l) for l in open(os.path.join(d, 'gossip-datagrams.jsonl'))]
t0 = rows[0]['t']; count = collections.Counter(); first = {}
for r in rows:
    if 'raw' not in r: print('%8.3f event %s' % (r['t'] - t0, {k: v for k, v in r.items() if k != 't'})); continue
    raw = bytes.fromhex(r['raw'])
    if r['dir'] == 'rx-stream': print('%8.3f rx-stream from %s %d bytes first %s' % (r['t'] - t0, r['src'], len(raw), raw[:16].hex())); continue
    layers, msgs = g.decode_packet(raw)
    peer = r.get('src') or r.get('dst')
    print('%8.3f %s %s %s %s%s' % (r['t'] - t0, r['dir'], peer, '/'.join(layers) or 'bare', r.get('note', ''), ' muted' if r.get('muted') else ''))
    for k, b in msgs:
        print('           ', k, g.show(b) if isinstance(b, dict) and k != 'ackResp' else (g.show({x: y for x, y in b.items() if x != 'Payload'}) if k == 'ackResp' else b.hex()))
        if r['dir'] == 'rx': count[(k, '/'.join(layers) or 'bare')] += 1
print('\nreceived message counts (type, framing):')
for (k, f), n in sorted(count.items()): print('  %-14s %-28s %d' % (k, f, n))
print('\nhost events (epoch s, relative to the first row):', {k: round(v - t0, 3) for k, v in ev.items()})
