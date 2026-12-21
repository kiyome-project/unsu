import sys, time, json, subprocess
sys.path.insert(0, '/w')
from h import *
ip = sys.argv[1]
def put(k, v='v'): return J(ip, 'PUT', '/v1/kv/' + k, v)[2]
def dele(k): return J(ip, 'DELETE', '/v1/kv/' + k)[2]
def idx(path):
    s, h, v = J(ip, 'GET', path); return int(h.get('x-consul-index', 0)), s
def leader(): return J(ip, 'GET', '/v1/status/leader')[2]
def say(*a): print(ts(), *a, flush=True)
for p in ('tb1', 'tb2'):
    for k in 'abc': put(f'{p}/{k}')
say('leader', leader())
t0 = time.time()
dele('tb1/c'); say('DELETE tb1/c sent; recurse idx', idx('/v1/kv/tb1/?recurse'))
state = None; transferred = False; d2 = False
while time.time() < t0 + 26 * 60:
    now = time.time() - t0
    if not transferred and now >= 300:
        s, h, v = J(ip, 'POST', '/v1/operator/raft/transfer-leader'); say('TRANSFER at t0+%.1f' % now, s, v, 'leader now', leader()); transferred = True
    if transferred and not d2 and now >= 360:
        dele('tb2/c'); say('DELETE tb2/c sent at t0+%.1f' % now, idx('/v1/kv/tb2/?recurse')); d2 = True
    cur = (idx('/v1/kv/tb1/?recurse'), idx('/v1/kv/tb2/?recurse'))
    if cur != state:
        say('t0+%.1f' % now, 'tb1/?recurse, tb2/?recurse =', cur, 'leader', leader())
        state = cur
    time.sleep(1)
say('done')
