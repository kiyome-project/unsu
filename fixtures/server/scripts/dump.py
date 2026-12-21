import sys, json
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]
for p in ['/v1/catalog/nodes','/v1/catalog/node/s1','/v1/catalog/node/c1','/v1/health/node/s1','/v1/health/node/c1','/v1/catalog/service/consul']:
    s,h,v=J(ip,'GET',p); print(p,s,h.get('x-consul-index')); print(json.dumps(v,indent=1,sort_keys=True))
