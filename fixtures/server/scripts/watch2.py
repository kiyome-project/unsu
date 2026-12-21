import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; node=sys.argv[2]; dur=float(sys.argv[3])
def snap():
    o={}
    try:
        s,h,v=J(ip,'GET','/v1/health/node/'+node,timeout=3); o['serf']=[(c['Status'],c['Output']) for c in v if c['CheckID']=='serfHealth']
        s,h,cn=J(ip,'GET','/v1/catalog/node/'+node,timeout=3); o['svc']=None if cn is None else sorted(cn['Services'])
        s,h,r=J(ip,'GET','/v1/operator/raft/configuration',timeout=3); o['raft']=sorted((x['Node'],x['Voter'],x['Leader']) for x in r['Servers'])
        s,h,a=J(ip,'GET','/v1/operator/autopilot/health',timeout=3)
        o['ap']=(s,a['Healthy'],a['FailureTolerance'],sorted((x['Name'],x['Healthy'],x['SerfStatus'],x['Voter'],x['Leader']) for x in a['Servers']))
    except Exception as e: o['err']=str(e)[:80]
    return o
prev=None; end=time.time()+dur
while time.time()<end:
    cur=snap()
    if cur!=prev: print(ts(),json.dumps(cur),flush=True); prev=cur
    time.sleep(0.3)
