import sys, time, json, threading
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
L=[]
def say(*a): print(ts(), " ".join(str(x) for x in a), flush=True)
def reg(node,status,chk='chk1',extra=None):
    b={'Node':node,'Address':'192.0.2.9','Checks':[{'Node':node,'CheckID':'serfHealth','Name':'Serf Health Status','Status':'passing'},{'Node':node,'CheckID':chk,'Name':chk,'Status':status}]}
    return J(ip,'PUT','/v1/catalog/register',b)
def mk(node,**kw):
    b={'Node':node}; b.update(kw); s,h,v=J(ip,'PUT','/v1/session/create',b); return s,v
def acq(key,sid): return J(ip,'PUT','/v1/kv/%s?acquire=%s'%(key,sid),'x')[2]
def info(sid): return J(ip,'GET','/v1/session/info/'+sid)[2]
def wait_gone(sid,limit=30):
    t=time.time()
    while time.time()-t<limit:
        if info(sid)==[]: return time.time()
        time.sleep(0.02)
def poll_acquire(key,sid,t_ref,limit=40):
    while time.time()-t_ref<limit:
        if acq(key,sid) is True: return time.time()-t_ref
        time.sleep(0.1)
# can a session be created with Checks given?
reg('ext1','passing')
s,v=mk('ext1',Checks=['chk1'],LockDelay='10s'); say('create on ext1 with Checks=[chk1]:',s,v)
s,v=mk('ext1',LockDelay='10s'); say('create on ext1 with default checks (needs serfHealth):',s,v)
s,v=mk('ext1',Checks=['nope']); say('create with unknown check:',s,v)
reg('ext1','critical'); s,v=mk('ext1',Checks=['chk1']); say('create while chk1 critical:',s,v)
reg('ext1','warning'); s,v=mk('ext1',Checks=['chk1']); say('create while chk1 warning:',s,v)
if s==200: J(ip,'PUT','/v1/session/destroy/'+v['ID'])
reg('ext1','passing')
def run(label, action):
    reg('ext1','passing'); s,v=mk('ext1',Checks=['chk1'],LockDelay='10s'); sid=v['ID']; b=mk('ext1',Checks=['chk1'],LockDelay='0s')[1]['ID']
    key='ck/'+label; say(label,'session info:',json.dumps({k:info(sid)[0][k] for k in ('NodeChecks','ServiceChecks','Checks') if k in info(sid)[0]}))
    acq(key,sid); time.sleep(0.5); t=time.time(); action(); say(label,'action done')
    tg=wait_gone(sid); say(label,'session gone %s after the action'%('%.3f s'%(tg-t) if tg else 'NEVER (30 s)'))
    if tg:
        reg('ext1','passing')
        r=poll_acquire(key,b,tg); say(label,'B acquire %s after session gone'%('%.3f s'%r if r is not None else 'never'))
    else:
        J(ip,'PUT','/v1/session/destroy/'+sid)
    J(ip,'PUT','/v1/session/destroy/'+b)
run('warning', lambda: reg('ext1','warning'))
run('critical', lambda: reg('ext1','critical'))
def dereg_check(): J(ip,'PUT','/v1/catalog/deregister',{'Node':'ext1','CheckID':'chk1'})
run('check-deleted', dereg_check)
run('node-deregistered', lambda: J(ip,'PUT','/v1/catalog/deregister',{'Node':'ext1'}))
