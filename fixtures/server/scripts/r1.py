import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; mode=sys.argv[2]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
def serf(n):
    s,h,v=J(ip,'GET','/v1/health/node/'+n); return [(c['Status'],c['Output']) for c in v if c['CheckID']=='serfHealth']
def present(n): return J(ip,'GET','/v1/catalog/node/'+n)[2] is not None
if mode=='check':
    t=time.time(); say('deregister c1 serfHealth ->', J(ip,'PUT','/v1/catalog/deregister',{'Node':'c1','CheckID':'serfHealth'})[:1])
    say('serfHealth now', serf('c1'))
    while not serf('c1'): time.sleep(0.1)
    say('serfHealth restored after %.1f s'%(time.time()-t), serf('c1'))
if mode=='node':
    t=time.time(); say('deregister node c1 ->', J(ip,'PUT','/v1/catalog/deregister',{'Node':'c1'})[:1]); say('present?',present('c1'))
    while not present('c1') or not serf('c1'): time.sleep(0.1)
    say('node c1 + serfHealth back after %.1f s'%(time.time()-t), serf('c1'))
    say('catalog entry', json.dumps(J(ip,'GET','/v1/catalog/node/c1')[2]['Node'],sort_keys=True))
