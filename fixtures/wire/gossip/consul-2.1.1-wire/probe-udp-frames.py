import socket, sys, struct, time, zlib
def raw(b):
    if isinstance(b,str): b=b.encode()
    n=len(b); return (bytes([0xa0|n]) if n<32 else b'\xda'+struct.pack('>H',n))+b
def u(n):
    return bytes([n]) if n<128 else (b'\xcd'+struct.pack('>H',n) if n<65536 else b'\xce'+struct.pack('>I',n))
def ping(seq,node,me):
    return bytes([0])+bytes([0x85])+raw('SeqNo')+u(seq)+raw('Node')+raw(node)+raw('SourceAddr')+raw(socket.inet_aton(me))+raw('SourcePort')+u(7777)+raw('SourceNode')+raw('probe')
def lzw_lit(data):
    codes=[256]+list(data)+[257]; acc=0;nb=0;out=bytearray()
    for c in codes:
        acc|=c<<nb; nb+=9
        while nb>=8: out.append(acc&255); acc>>=8; nb-=8
    if nb: out.append(acc&255)
    return bytes(out)
def compress(msg):
    return bytes([9])+bytes([0x82])+raw('Algo')+b'\x00'+raw('Buf')+raw(lzw_lit(msg))
def crc(msg): return bytes([12])+struct.pack('>I',zlib.crc32(msg))+msg
def compound(msgs): return bytes([7,len(msgs)])+b''.join(struct.pack('>H',len(m)) for m in msgs)+b''.join(msgs)
target,me,node=sys.argv[1:4]
s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.bind((me,7777)); s.settimeout(2)
def send(name,pkt):
    s.sendto(pkt,(target,8301)); got=[]
    try:
        while True:
            d,a=s.recvfrom(65535); got.append(d)
    except Exception: pass
    print(name,'req',pkt.hex()); 
    for g in got: print(name,'resp',len(g),g[:12].hex(),'...',g[-8:].hex())
    print(name,'replies',len(got))
send('bare',ping(1,node,me))
send('crc_ok',crc(ping(2,node,me)))
bad=bytearray(crc(ping(3,node,me))); bad[1]^=1
send('crc_bad',bytes(bad))
send('compound2',compound([ping(4,node,me),ping(5,node,me)]))
send('compressed',compress(ping(6,node,me)))
send('compound_in_crc_compressed',crc(compress(compound([ping(7,node,me),ping(8,node,me)]))))
send('wrongname',ping(9,'nobody',me))
