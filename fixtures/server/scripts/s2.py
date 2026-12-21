import sys, time, json, threading
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; node=sys.argv[2]
L=[]
def say(*a): L.append((time.time(), ' '.join(str(x) for x in a)))
def mk(**kw):
    b={'Node':node}; b.update(kw)
    s,h,v=J(ip,'PUT','/v1/session/create',b); assert s==200,(s,v); return v['ID']
def acq(key,sid,val='x'): return J(ip,'PUT','/v1/kv/%s?acquire=%s'%(key,sid),val)[2]
def rel(key,sid): return J(ip,'PUT','/v1/kv/%s?release=%s'%(key,sid),'x')[2]
def info(sid): return J(ip,'GET','/v1/session/info/'+sid)[2]
def poll_acquire(tag,key,sid,t_ref,limit=90):
    # try to acquire every 100 ms until true; report delta from t_ref
    n=0; first=None
    while time.time()-t_ref<limit:
        r=acq(key,sid); n+=1
        if r is True:
            say(tag,'acquired %.3f s after reference (%d tries)'%(time.time()-t_ref,n)); return time.time()-t_ref
        time.sleep(0.1)
    say(tag,'never acquired in',limit)
# LockDelay input forms
for ld in [5, '5s', 0, 500, 1000, '120s', '1500ms']:
    s,h,v=J(ip,'PUT','/v1/session/create',{'Node':node,'LockDelay':ld}); sid=v['ID']
    say('LockDelay input',repr(ld),'-> stored',info(sid)[0]['LockDelay']); J(ip,'PUT','/v1/session/destroy/'+sid)
# default LockDelay
sid=mk(); say('default LockDelay',info(sid)[0]['LockDelay']); J(ip,'PUT','/v1/session/destroy/'+sid)
def case_release():
    a=mk(LockDelay='10s'); b=mk(LockDelay='0s')
    say('release: A acquire',acq('ld/rel',a)); say('release: B acquire while A holds',acq('ld/rel',b))
    t=time.time(); say('release: A release',rel('ld/rel',a)); r=poll_acquire('release: B acquire after A ?release','ld/rel',b,t,limit=15)
    J(ip,'PUT','/v1/session/destroy/'+a); J(ip,'PUT','/v1/session/destroy/'+b)
def case_destroy(tag,ld,behavior='release'):
    a=mk(LockDelay=ld,Behavior=behavior); b=mk(LockDelay='0s')
    key='ld/'+tag
    acq(key,a); t=time.time(); J(ip,'PUT','/v1/session/destroy/'+a)
    say(tag,'destroy of holder sent at t_ref; key now:',J(ip,'GET','/v1/kv/'+key)[2] if True else '')
    poll_acquire(tag+': B acquire after destroy (LockDelay %s)'%ld,key,b,t); J(ip,'PUT','/v1/session/destroy/'+b)
def case_ttl():
    a=mk(LockDelay='10s',TTL='10s'); b=mk(LockDelay='0s')
    acq('ld/ttl',a); t0=time.time()
    while info(a)!=[]: time.sleep(0.05)
    t_exp=time.time(); say('ttl: session expired %.3f s after acquire; (TTL 10 s)'%(t_exp-t0))
    say('ttl: key after expiry', J(ip,'GET','/v1/kv/ld/ttl')[2][0].get('Session'))
    poll_acquire('ttl: B acquire after expiry (LockDelay 10s)','ld/ttl',b,t_exp); J(ip,'PUT','/v1/session/destroy/'+b)
def case_renew():
    a=mk(TTL='10s',LockDelay='0s'); t0=time.time()
    time.sleep(12); s,h,v=J(ip,'PUT','/v1/session/renew/'+a); t_r=time.time(); say('renew at %.1f s: status'%(t_r-t0),s,'returns',len(v),'item')
    while info(a)!=[]: time.sleep(0.05)
    say('renew: gone %.3f s after create, %.3f s after the renew'%(time.time()-t0,time.time()-t_r))
def case_clamp():
    a=mk(LockDelay='120s'); b=mk(LockDelay='0s'); acq('ld/clamp',a); t=time.time(); J(ip,'PUT','/v1/session/destroy/'+a)
    poll_acquire('clamp: LockDelay 120s','ld/clamp',b,t,limit=80); J(ip,'PUT','/v1/session/destroy/'+b)
threads=[threading.Thread(target=f) for f in [case_release, lambda:case_destroy('dest10','10s'), lambda:case_destroy('del10','10s','delete'), case_ttl, case_renew, case_clamp]]
for t in threads: t.start(); time.sleep(0.25)
for t in threads: t.join()
for t,l in sorted(L): print(ts(t), l)
