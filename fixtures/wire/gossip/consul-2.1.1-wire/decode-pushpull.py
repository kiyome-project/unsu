# Decodes pushpull-response.hex: msgpack compress wrapper, LZW (LSB, 8-bit literals), push/pull header, node list, Serf user state.
# Usage: python3 -I decode-pushpull.py pushpull-response.hex
import sys, struct, json
def lzw(data):
    clear,eof=256,257
    table=None; out=bytearray(); bits=0; nb=0; width=9; prev=None; nxt=258
    def reset():
        return {i:bytes([i]) for i in range(256)}
    table=reset(); pos=0
    acc=0
    for byte in data:
        acc|=byte<<nb; nb+=8
        while nb>=width:
            code=acc&((1<<width)-1); acc>>=width; nb-=width
            if code==clear:
                table=reset(); nxt=258; width=9; prev=None; continue
            if code==eof: return bytes(out)
            if prev is None:
                e=table[code]
            else:
                if code in table: e=table[code]
                else: e=prev+prev[:1]
                table[nxt]=prev+e[:1]; nxt+=1
                if nxt==(1<<width) and width<12: width+=1
            out+=e; prev=e
    return bytes(out)
import struct
def dec(b,i=0):
    c=b[i]
    if c<0x80: return c,i+1
    if c>=0xe0: return c-256,i+1
    if 0x80<=c<=0x8f: return mp_map(b,i+1,c&15)
    if 0x90<=c<=0x9f: return mp_arr(b,i+1,c&15)
    if 0xa0<=c<=0xbf:
        n=c&31; return rawv(b[i+1:i+1+n]),i+1+n
    if c==0xc0: return None,i+1
    if c==0xc2: return False,i+1
    if c==0xc3: return True,i+1
    if c==0xca: return struct.unpack('>f',b[i+1:i+5])[0],i+5
    if c==0xcb: return struct.unpack('>d',b[i+1:i+9])[0],i+9
    for code,fmt,n in((0xcc,'>B',1),(0xcd,'>H',2),(0xce,'>I',4),(0xcf,'>Q',8),(0xd0,'>b',1),(0xd1,'>h',2),(0xd2,'>i',4),(0xd3,'>q',8)):
        if c==code: return struct.unpack(fmt,b[i+1:i+1+n])[0],i+1+n
    if c==0xda: n=struct.unpack('>H',b[i+1:i+3])[0]; return rawv(b[i+3:i+3+n]),i+3+n
    if c==0xdb: n=struct.unpack('>I',b[i+1:i+5])[0]; return rawv(b[i+5:i+5+n]),i+5+n
    if c==0xdc: n=struct.unpack('>H',b[i+1:i+3])[0]; return mp_arr(b,i+3,n)
    if c==0xde: n=struct.unpack('>H',b[i+1:i+3])[0]; return mp_map(b,i+3,n)
    raise ValueError(hex(c))
def rawv(x):
    try: return x.decode()
    except: return 'hex:'+x.hex()
def mp_arr(b,i,n):
    r=[]
    for _ in range(n):
        v,i=dec(b,i); r.append(v)
    return r,i
def mp_map(b,i,n):
    r={}
    for _ in range(n):
        k,i=dec(b,i); v,i=dec(b,i); r[k]=v
    return r,i
d=bytes.fromhex(open(sys.argv[1]).read().strip())
assert d[0]==9
i=d.index(b'\xda'); n=int.from_bytes(d[i+1:i+3],'big'); p=lzw(d[i+3:i+3+n])
h,i=dec(p,1); print('header',h)
for _ in range(h['Nodes']):
    node,i=dec(p,i); print({k:(v if k!='Meta' else v[:20]+'...') for k,v in node.items()})
us=p[i:]; print('user state type byte',us[0])
u,j=dec(us,1)
print({k:v for k,v in u.items() if k!='Events'}); print('events slots',len(u['Events']),[e for e in u['Events'] if e])
