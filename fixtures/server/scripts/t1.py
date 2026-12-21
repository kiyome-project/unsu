import sys, time, json
sys.path.insert(0, '/w')
from h import *
ip = sys.argv[1]
def put(k, v='v'): return J(ip, 'PUT', '/v1/kv/' + k, v)[2]
def dele(k): return J(ip, 'DELETE', '/v1/kv/' + k)[2]
def idx(path): 
    s, h, v = J(ip, 'GET', path); return int(h.get('x-consul-index', 0)), s
def last_log():
    s, h, v = J(ip, 'GET', '/v1/agent/self'); r = v['Stats']['raft']; return int(r['last_log_index'])
def say(*a): print(ts(), *a, flush=True)
for p in ('tb1', 'tb2', 'tb3'):
    for k in 'abc': put(f'{p}/{k}')
say('puts done; table idx', idx('/v1/kv/tb1/?recurse'), 'last_log', last_log())
say('before delete: tb1', idx('/v1/kv/tb1/?recurse'), 'tb2', idx('/v1/kv/tb2/?recurse'), 'tb3', idx('/v1/kv/tb3/?recurse'))
t0 = time.time()
dele('tb1/c'); say('DELETE tb1/c (highest key) sent; last_log', last_log())
dele('tb2/a'); say('DELETE tb2/a (lowest key) sent; last_log', last_log())
state = None
deleted_tb3 = False
end = t0 + 19 * 60
while time.time() < end:
    now = time.time()
    if not deleted_tb3 and now - t0 >= 60:
        dele('tb3/b'); say('DELETE tb3/b (middle key) sent at t0+%.1f s; last_log' % (now - t0), last_log()); deleted_tb3 = True
    cur = (idx('/v1/kv/tb1/?recurse'), idx('/v1/kv/tb1/c'), idx('/v1/kv/tb2/?recurse'), idx('/v1/kv/tb3/?recurse'), idx('/v1/kv/tb3/'+'?keys'), idx('/v1/kv/?recurse') )
    if cur != state:
        say('t0+%.1f' % (now - t0), 'tb1/?recurse, tb1/c, tb2/?recurse, tb3/?recurse, tb3 keys, root recurse =', cur, 'last_log', last_log())
        state = cur
    time.sleep(1)
say('done')
