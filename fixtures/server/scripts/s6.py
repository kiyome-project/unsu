import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
s,h,v=J(ip,'PUT','/v1/session/create',{'Node':'s2','TTL':'10s','LockDelay':'0s'}); a=v['ID']; t0=time.time(); say('created TTL 10s',a); open('/w/sid','w').write(a)
import os
while not os.path.exists('/w/restored'): time.sleep(0.05)
tr=float(open('/w/restored').read()); say('restore finished at %.1f s after create'%(tr-t0))
while J(ip,'GET','/v1/session/info/'+a)[2]!=[]: time.sleep(0.05)
say('session gone %.3f s after create; %.3f s after the restore returned'%(time.time()-t0,time.time()-tr))
