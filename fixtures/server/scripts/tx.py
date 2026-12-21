import sys, time, json, base64
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
a=J(ip,'PUT','/v1/session/create',{'Node':'s2','LockDelay':'8s'})[2]['ID']; b=J(ip,'PUT','/v1/session/create',{'Node':'s2','LockDelay':'0s'})[2]['ID']
say('A acquire (kv)',J(ip,'PUT','/v1/kv/txd/k?acquire='+a,'x')[2])
J(ip,'PUT','/v1/session/destroy/'+a); t=time.time()
def txn(): return J(ip,'PUT','/v1/txn',[{'KV':{'Verb':'lock','Key':'txd/k','Value':base64.b64encode(b'y').decode(),'Session':b}}])
for i in range(3):
    s,h,v=txn(); say('txn lock during delay: status',s,json.dumps(v)[:200])
    time.sleep(0.5)
while True:
    s,h,v=txn()
    if s==200: break
    time.sleep(0.1)
say('txn lock succeeded %.3f s after destroy'%(time.time()-t), s)
