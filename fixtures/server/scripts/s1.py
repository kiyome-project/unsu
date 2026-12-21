import sys, time, json, threading
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; node=sys.argv[2]
def say(*a): print(ts(), *a, flush=True)
# TTL validation
for ttl in ['0s','5s','9s','9.9s','10s','86400s','86401s','1h','abc','']:
    s,h,v=J(ip,'PUT','/v1/session/create',{'Node':node,'TTL':ttl} if ttl!='' else {'Node':node})
    say('create TTL=%r ->'%ttl, s, v)
    if s==200 and isinstance(v,dict): J(ip,'PUT','/v1/session/destroy/'+v['ID'])
# expiry timing
res={}
def run(tag, ttl, extra=None):
    body={'Node':node,'TTL':ttl,'LockDelay':'0s'}
    s,h,v=J(ip,'PUT','/v1/session/create',body); t1=time.time(); sid=v['ID']
    while True:
        s,h,v=J(ip,'GET','/v1/session/info/'+sid)
        if v==[]: break
        time.sleep(0.05)
    res[tag]=(ttl,time.time()-t1)
th=[]
for i in range(5): th.append(threading.Thread(target=run,args=('10s#%d'%i,'10s')))
th.append(threading.Thread(target=run,args=('20s#0','20s')))
th.append(threading.Thread(target=run,args=('30s#0','30s')))
for t in th: t.start(); time.sleep(0.37)
for t in th: t.join()
for k,v in sorted(res.items()): say('expiry', k, 'TTL', v[0], 'disappeared after %.3f s' % v[1], 'ratio %.3f'%(v[1]/float(v[0][:-1])))
