import sys, time, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; dur=float(sys.argv[2])
prev=None; end=time.time()+dur
while time.time()<end:
    try:
        s,h,r=J(ip,'GET','/v1/operator/raft/configuration',timeout=3)
        s2,h2,a=J(ip,'GET','/v1/operator/autopilot/health',timeout=3)
        key=(tuple(sorted((x['Node'],x['Voter']) for x in r['Servers'])), s2, a['Healthy'], a['FailureTolerance'], tuple(sorted((x['Name'],x['Healthy'],x['Voter']) for x in a['Servers'])))
    except Exception as e: key=('err',str(e)[:60])
    if key!=prev: print(ts(),key,flush=True); prev=key
    time.sleep(0.25)
