import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
s,h,v=J(ip,'PUT','/v1/session/create',{'Node':'s2','TTL':'10s','LockDelay':'0s'}); a=v['ID']; t0=time.time(); say('created TTL 10s; leader',J(ip,'GET','/v1/status/leader')[2])
while time.time()-t0<12: time.sleep(0.1)
s,h,v=J(ip,'POST','/v1/operator/raft/transfer-leader'); say('transfer at %.1f s'%(time.time()-t0),s,v,'new leader',J(ip,'GET','/v1/status/leader')[2])
while J(ip,'GET','/v1/session/info/'+a)[2]!=[]: time.sleep(0.05)
say('session gone %.3f s after create (%.3f s after the transfer)'%(time.time()-t0,time.time()-t0-12))
