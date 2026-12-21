import sys, time, json, subprocess
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
def show(tag):
    s,h,a=J(ip,'GET','/v1/operator/autopilot/health'); print(ts(),tag,s,a['Healthy'],a['FailureTolerance'],[(x['Name'],x['Healthy'],x['StableSince'],x['LastContact'],x['LastTerm'],x['Leader']) for x in sorted(a['Servers'],key=lambda x:x['Name'])],flush=True)
    s,h,a=J(ip,'GET','/v1/operator/autopilot/state'); print('   state:',a['Healthy'],a['FailureTolerance'],a['OptimisticFailureTolerance'],a['Leader'],[(k[-2:],v['Status'],v['Healthy'],v['StableSince']) for k,v in sorted(a['Servers'].items())],flush=True)
show('baseline')
