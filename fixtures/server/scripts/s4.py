import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; node=sys.argv[2]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
s,h,v=J(ip,'PUT','/v1/session/create',{'Node':node,'LockDelay':'8s'}); a=v['ID']; say('session on',node,a)
b=J(ip,'PUT','/v1/session/create',{'Node':'s2','LockDelay':'0s'})[2]['ID']
say('acquire',J(ip,'PUT','/v1/kv/node-fail/k?acquire='+a,'x')[2])
t=time.time()
while True:
    if J(ip,'GET','/v1/session/info/'+a)[2]==[]: break
    time.sleep(0.02)
tg=time.time(); say('session gone (serfHealth/leave of %s)'%node)
while time.time()-tg<30:
    if J(ip,'PUT','/v1/kv/node-fail/k?acquire='+b,'x')[2] is True: break
    time.sleep(0.1)
say('B acquired %.3f s after gone'%(time.time()-tg))
