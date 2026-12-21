import sys, time, json, random, threading
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
J(ip,'PUT','/v1/catalog/register',{'Node':'ext9','Address':'192.0.2.99'})
def coord(m): return {'Vec':[m,0,0,0,0,0,0,0],'Error':1.5,'Adjustment':0,'Height':0.00001}
def get(node):
    s,h,v=J(ip,'GET','/v1/coordinate/node/'+node)
    return v[0]['Coord']['Vec'][0] if s==200 and v else None
lat=[]
def sample(i):
    m=0.001*(i+1)
    t0=time.time(); s,h,v=J(ip,'PUT','/v1/coordinate/update',{'Node':'ext9','Coord':coord(m)}); t1=time.time()
    while True:
        if abs((get('ext9') or 0)-m)<1e-12: break
        time.sleep(0.02)
    lat.append(time.time()-t1)
    say('manual update %d: visible %.3f s after PUT returned'%(i,time.time()-t1))
# agent sync interval observation runs in parallel
changes={}
stop=[False]
def watch():
    last={}; idx=0
    while not stop[0]:
        s,h,v=J(ip,'GET','/v1/coordinate/nodes?index=%d&wait=10s'%idx,timeout=20)
        idx=int(h.get('x-consul-index',idx)); now=time.time()
        for e in v:
            if e['Node']=='ext9': continue
            key=e['Node']; vec=tuple(e['Coord']['Vec'])
            if last.get(key)!=vec:
                if key in last: changes.setdefault(key,[]).append(now)
                last[key]=vec
th=threading.Thread(target=watch); th.start()
time.sleep(1)
for i in range(24):
    sample(i); time.sleep(random.uniform(1.0,9.0))
time.sleep(30); stop[0]=True; th.join()
say('manual latency n=%d min %.3f median %.3f max %.3f'%(len(lat),min(lat),sorted(lat)[len(lat)//2],max(lat)))
for n,ts_ in sorted(changes.items()):
    d=[round(b-a,1) for a,b in zip(ts_,ts_[1:])]
    say('agent',n,'coordinate changes seen:',len(ts_),'intervals (s):',d)
