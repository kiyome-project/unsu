import socket, sys, struct
def raw(b):
    if isinstance(b,str): b=b.encode()
    n=len(b); return (bytes([0xa0|n]) if n<32 else b'\xda'+struct.pack('>H',n))+b
target=sys.argv[1]
s=socket.create_connection((target,8301),timeout=5)
# {Join:false, Nodes:0, UserStateLen:0}
hdr=bytes([0x83])+raw('Join')+b'\xc2'+raw('Nodes')+b'\x00'+raw('UserStateLen')+b'\x00'
req=bytes([6])+hdr
s.sendall(req)
data=b''
try:
    while True:
        c=s.recv(65536)
        if not c: break
        data+=c
except Exception as e: pass
print('req',req.hex()); print('resp',len(data),data.hex())
