import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; nodes=sys.argv[2].split(','); dur=float(sys.argv[3])
st={'1':'alive','3':'left','4':'failed','2':'leaving','0':'none'}
def snap():
    out={}
    try:
        s,h,m=J(ip,'GET','/v1/agent/members?segment=_all',timeout=5)
        ms={x['Name']:st.get(str(x['Status']),x['Status']) for x in m}
    except Exception as e: ms={}
    for n in nodes:
        try:
            s,h,v=J(ip,'GET','/v1/health/node/'+n,timeout=5)
            sh=[(c['Status'],c['Output']) for c in v if c['CheckID']=='serfHealth']
            s2,h2,cn=J(ip,'GET','/v1/catalog/node/'+n,timeout=5)
            svc=sorted(cn['Services'].keys()) if cn else None
        except Exception as e: sh=['err %s'%e]; svc=None
        out[n]=(ms.get(n),'catalog:'+('absent' if cn is None else 'present'),sh,svc)
    return out
prev=None; end=time.time()+dur
while time.time()<end:
    cur=snap()
    if cur!=prev:
        print(ts(),json.dumps(cur),flush=True); prev=cur
    time.sleep(0.2)
