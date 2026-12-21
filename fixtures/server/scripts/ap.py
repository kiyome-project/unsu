import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; dur=float(sys.argv[2])
def pd(x):
    if x.endswith('ms'): return float(x[:-2])
    if x.endswith('µs'): return float(x[:-2])/1000
    if x.endswith('s'): return float(x[:-1])*1000
    return -1
prev=None; end=time.time()+dur; mx={}
while time.time()<end:
    try:
        s,h,a=J(ip,'GET','/v1/operator/autopilot/health',timeout=3)
        key=(s,a['Healthy'],a['FailureTolerance'],tuple(sorted((x['Name'],x['Healthy'],x['Voter'],x['SerfStatus']) for x in a['Servers'])))
        for x in a['Servers']: mx[x['Name']]=max(mx.get(x['Name'],0),pd(x['LastContact']))
    except Exception as e: key=('err',str(e)[:50])
    if key!=prev: print(ts(),key,flush=True); prev=key
    time.sleep(0.4)
print(ts(),'max LastContact ms seen per server:',mx,flush=True)
