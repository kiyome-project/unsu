import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
def serf(n):
    s,h,v=J(ip,'GET','/v1/health/node/'+n); return [(c['Status'],c['Output']) for c in v if c['CheckID']=='serfHealth']
t=time.time(); J(ip,'PUT','/v1/catalog/deregister',{'Node':'c1','CheckID':'serfHealth'}); say('deregistered c1 serfHealth; now',serf('c1'))
time.sleep(2); t1=time.time(); s,h,v=J(ip,'POST','/v1/operator/raft/transfer-leader'); say('transfer',s,v)
while not serf('c1'): time.sleep(0.05)
say('serfHealth restored %.2f s after the transfer request, %.1f s after the deregister'%(time.time()-t1,time.time()-t))
