import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
def last(): return int(J(ip,'GET','/v1/agent/self')[2]['Stats']['raft']['last_log_index'])
def coord(m): return {'Vec':[m,0,0,0,0,0,0,0],'Error':1.5,'Adjustment':0,'Height':0.00001}
# register N real nodes once so updates are visible
NMAX=700
import http.client
def reg(i): J(ip,'PUT','/v1/catalog/register',{'Node':'cn%d'%i,'Address':'192.0.2.%d'%(i%250+1)})
for i in range(NMAX): reg(i)
say('registered',NMAX,'nodes')
time.sleep(12)  # let anti-entropy / batches settle
for rnd,N in enumerate([10,128,129,256,640,641,700]):
    time.sleep(6)
    i0=last(); t0=time.time()
    for i in range(N): J(ip,'PUT','/v1/coordinate/update',{'Node':'cn%d'%i,'Coord':coord(0.5+rnd)})
    t1=time.time(); time.sleep(7.5); i1=last()
    s,h,v=J(ip,'GET','/v1/coordinate/nodes'); applied=sum(1 for e in v if e['Node'].startswith('cn') and abs(e['Coord']['Vec'][0]-(0.5+rnd))<1e-9)
    say('N=%d sent in %.2f s: raft last_log_index +%d; coordinates now holding this round value: %d'%(N,t1-t0,i1-i0,applied))
