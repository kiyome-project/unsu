import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
def reg(status,chk='chk1'):
    b={'Node':'ext1','Address':'192.0.2.9','Checks':[{'Node':'ext1','CheckID':'serfHealth','Name':'Serf Health Status','Status':'passing'},{'Node':'ext1','CheckID':chk,'Name':chk,'Status':status}]}
    return J(ip,'PUT','/v1/catalog/register',b)
def mk(node,**kw):
    b={'Node':node}; b.update(kw); s,h,v=J(ip,'PUT','/v1/session/create',b); assert s==200,(s,v); return v['ID']
def acq(key,sid): return J(ip,'PUT','/v1/kv/%s?acquire=%s'%(key,sid),'x')[2]
def info(sid): return J(ip,'GET','/v1/session/info/'+sid)[2]
def wait_gone(sid,limit):
    t=time.time()
    while time.time()-t<limit:
        if info(sid)==[]: return time.time()
        time.sleep(0.02)
def poll_acquire(key,sid,t_ref,limit=30):
    n=0
    while time.time()-t_ref<limit:
        n+=1
        if acq(key,sid) is True: return time.time()-t_ref
        time.sleep(0.1)
def window():
    while True:
        sec=time.time()%60
        if 38<=sec<=40: return
        time.sleep(0.2)
def case(label, setup_hold, action):
    window(); reg('passing'); a=mk('ext1',Checks=['chk1'],LockDelay='8s'); b=mk('s2',LockDelay='0s'); key='ck2/'+label
    say(label,'A info',json.dumps({k:info(a)[0][k] for k in ('Node','NodeChecks','Checks')}),'; lock acquire A:',acq(key,a))
    if setup_hold:
        time.sleep(setup_hold); say(label,'after holding %.0f s: A alive?'%setup_hold, info(a)!=[])
    t=time.time(); action(); say(label,'action sent')
    tg=wait_gone(a,10); say(label,'A gone: %s'%('%.3f s after the action'%(tg-t) if tg else 'NO (still present after 10 s)'))
    if tg:
        r=poll_acquire(key,b,tg); say(label,'B (on s2, LockDelay 0) acquires %.3f s after A gone'%r if r else 'B never acquired')
    J(ip,'PUT','/v1/session/destroy/'+a); J(ip,'PUT','/v1/session/destroy/'+b)
    return tg
tg=case('warning',8,lambda: reg('warning'))
if not tg:
    # same session continues: critical next
    pass
case('critical',0,lambda: reg('critical'))
case('check-deleted',0,lambda: J(ip,'PUT','/v1/catalog/deregister',{'Node':'ext1','CheckID':'chk1'}))
case('node-deregistered',0,lambda: J(ip,'PUT','/v1/catalog/deregister',{'Node':'ext1'}))
J(ip,'PUT','/v1/catalog/deregister',{'Node':'ext1'})
say('done')
