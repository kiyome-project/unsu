import sys, time
sys.path.insert(0,'/w')
from h import *
ip=sys.argv[1]; dur=float(sys.argv[2]); n=0; end=time.time()+dur
while time.time()<end:
    J(ip,'PUT','/v1/kv/load/%d'%(n%50),'x'*100); n+=1
print('puts',n,'in',dur,'s')
