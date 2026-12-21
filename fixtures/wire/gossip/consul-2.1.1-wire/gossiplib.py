# Helpers for the M4b task 1 probes (stdlib only; run with `python -I`, scripts add their own directory to sys.path).
# msgpack subset, LZW (LSB, 8-bit literals), AES-GCM (pure Python, checked against a NIST vector by `python -I gossiplib.py`), packet decoder.
import os, struct, zlib

TEST_KEY = b'unsu-test-key-not-a-secret-00001'  # config.md 9.6 convention; 32 bytes

# ---- msgpack encode (what the probes send) ----
def raw(b):
    if isinstance(b, str): b = b.encode()
    n = len(b)
    if n < 32: return bytes([0xa0 | n]) + b
    if n < 65536: return b'\xda' + struct.pack('>H', n) + b
    return b'\xdb' + struct.pack('>I', n) + b
def u(n):  # unsigned, smallest form
    if n < 128: return bytes([n])
    if n < 256: return b'\xcc' + bytes([n])
    if n < 65536: return b'\xcd' + struct.pack('>H', n)
    return b'\xce' + struct.pack('>I', n)
def i(n):  # Go int: fixint below 128, else signed 16/32 bit (656 is d1 02 90 in 2.1.1 replies)
    if n < 128: return bytes([n])
    if n < 32768: return b'\xd1' + struct.pack('>h', n)
    return b'\xd2' + struct.pack('>i', n)
def boolean(v): return b'\xc3' if v else b'\xc2'
def mmap(pairs):  # pairs of (key, encoded value); caller gives alphabetical order
    assert len(pairs) < 16
    return bytes([0x80 | len(pairs)]) + b''.join(raw(k) + v for k, v in pairs)

def tags_meta(tags):  # Serf tag magic 0xff then map[string]string (gossip.md 4, 12.2)
    items = sorted(tags.items())
    return b'\xff' + bytes([0x80 | len(items)]) + b''.join(raw(k) + raw(v) for k, v in items)

# ---- msgpack decode ----
def dec(b, p=0):
    c = b[p]
    if c < 0x80: return c, p + 1
    if c >= 0xe0: return c - 256, p + 1
    if 0x80 <= c <= 0x8f: return _map(b, p + 1, c & 15)
    if 0x90 <= c <= 0x9f: return _arr(b, p + 1, c & 15)
    if 0xa0 <= c <= 0xbf:
        n = c & 31; return bytes(b[p+1:p+1+n]), p + 1 + n
    if c == 0xc0: return None, p + 1
    if c == 0xc2: return False, p + 1
    if c == 0xc3: return True, p + 1
    if c == 0xca: return struct.unpack('>f', b[p+1:p+5])[0], p + 5
    if c == 0xcb: return struct.unpack('>d', b[p+1:p+9])[0], p + 9
    for code, fmt, n in ((0xcc,'>B',1),(0xcd,'>H',2),(0xce,'>I',4),(0xcf,'>Q',8),(0xd0,'>b',1),(0xd1,'>h',2),(0xd2,'>i',4),(0xd3,'>q',8)):
        if c == code: return struct.unpack(fmt, b[p+1:p+1+n])[0], p + 1 + n
    if c == 0xda: n = struct.unpack('>H', b[p+1:p+3])[0]; return bytes(b[p+3:p+3+n]), p + 3 + n
    if c == 0xdb: n = struct.unpack('>I', b[p+1:p+5])[0]; return bytes(b[p+5:p+5+n]), p + 5 + n
    if c == 0xdc: return _arr(b, p + 3, struct.unpack('>H', b[p+1:p+3])[0])
    if c == 0xde: return _map(b, p + 3, struct.unpack('>H', b[p+1:p+3])[0])
    raise ValueError('msgpack type %#x' % c)
def _arr(b, p, n):
    r = []
    for _ in range(n):
        v, p = dec(b, p); r.append(v)
    return r, p
def _map(b, p, n):
    r = {}
    for _ in range(n):
        k, p = dec(b, p); v, p = dec(b, p)
        r[k.decode() if isinstance(k, bytes) else k] = v
    return r, p

# ---- LZW (gossip.md 8.4) ----
def lzw_lit(data):  # literal-only stream: clear, each byte as a 9-bit code, end
    acc = nb = 0; out = bytearray()
    for c in [256] + list(data) + [257]:
        acc |= c << nb; nb += 9
        while nb >= 8: out.append(acc & 255); acc >>= 8; nb -= 8
    if nb: out.append(acc & 255)
    return bytes(out)
def lzw(data):
    table = {k: bytes([k]) for k in range(256)}; out = bytearray(); width = 9; prev = None; nxt = 258; acc = nb = 0
    for byte in data:
        acc |= byte << nb; nb += 8
        while nb >= width:
            code = acc & ((1 << width) - 1); acc >>= width; nb -= width
            if code == 256: table = {k: bytes([k]) for k in range(256)}; nxt = 258; width = 9; prev = None; continue
            if code == 257: return bytes(out)
            if prev is None: e = table[code]
            else:
                e = table[code] if code in table else prev + prev[:1]
                table[nxt] = prev + e[:1]; nxt += 1
                if nxt == (1 << width) and width < 12: width += 1
            out += e; prev = e
    return bytes(out)
def compress_msg(msg):
    return bytes([9]) + mmap([('Algo', b'\x00'), ('Buf', raw(lzw_lit(msg)))])
def uncompress_msg(m):  # m starts with type byte 9
    body, _ = dec(m, 1); return lzw(body['Buf'])

def lzw_lit_wide(data, shift=0, eof=True):
    """Literal-only LZW stream with the code width a Go decoder expects (gossip.md 8.4): the decoder adds one table slot per code
    including the first after a clear, widens when that count reaches 1<<width, and stops growing at 12 bits. `shift` moves the
    switch points (test of a wrong decoder); eof=False leaves out code 257."""
    acc = nb = 0; out = bytearray(); hi = 257; width = 9
    def put(c, w):
        nonlocal acc, nb
        acc |= c << nb; nb += w
        while nb >= 8: out.append(acc & 255); acc >>= 8; nb -= 8
    put(256, 9)
    for b in data:
        put(b, width)
        hi = min(hi + 1, 4095) if width == 12 else hi + 1
        if hi + shift >= (1 << width) and width < 12: width += 1
    if eof: put(257, width)
    if nb: out.append(acc & 255)
    return bytes(out)
def compress_msg_wide(msg, **kw):
    return bytes([9]) + mmap([('Algo', b'\x00'), ('Buf', raw(lzw_lit_wide(msg, **kw)))])

# ---- AES-GCM ----
def _sbox():
    s = [0] * 256; p = q = 1
    while True:
        p = (p ^ ((p << 1) & 255) ^ (0x1b if p & 0x80 else 0)) & 255
        q ^= (q << 1) & 255; q ^= (q << 2) & 255; q ^= (q << 4) & 255
        if q & 0x80: q ^= 0x09
        rot = lambda x, n: ((x << n) | (x >> (8 - n))) & 255
        s[p] = (q ^ rot(q, 1) ^ rot(q, 2) ^ rot(q, 3) ^ rot(q, 4) ^ 0x63) & 255
        if p == 1: break
    s[0] = 0x63
    return s
SBOX = _sbox()
def _xt(a): return ((a << 1) ^ 0x1b) & 255 if a & 0x80 else a << 1
def _expand(key):
    nk = len(key) // 4; nr = nk + 6
    w = [list(key[4*k:4*k+4]) for k in range(nk)]; rc = 1
    for k in range(nk, 4 * (nr + 1)):
        t = list(w[k-1])
        if k % nk == 0:
            t = [SBOX[x] for x in t[1:] + t[:1]]; t[0] ^= rc; rc = _xt(rc)
        elif nk > 6 and k % nk == 4: t = [SBOX[x] for x in t]
        w.append([a ^ b for a, b in zip(w[k-nk], t)])
    return [sum(w[4*r:4*r+4], []) for r in range(nr + 1)]
def _enc_block(rk, blk):
    s = [a ^ b for a, b in zip(blk, rk[0])]
    for r in range(1, len(rk)):
        s = [SBOX[x] for x in s]
        s = [s[(row + 4 * ((col + row) % 4))] for col in range(4) for row in range(4)]
        if r < len(rk) - 1:
            o = []
            for c in range(4):
                a = s[4*c:4*c+4]
                o += [_xt(a[0]) ^ _xt(a[1]) ^ a[1] ^ a[2] ^ a[3], a[0] ^ _xt(a[1]) ^ _xt(a[2]) ^ a[2] ^ a[3],
                      a[0] ^ a[1] ^ _xt(a[2]) ^ _xt(a[3]) ^ a[3], _xt(a[0]) ^ a[0] ^ a[1] ^ a[2] ^ _xt(a[3])]
            s = o
        s = [a ^ b for a, b in zip(s, rk[r])]
    return bytes(s)
def _gmul(x, y):
    z = 0
    for k in range(127, -1, -1):
        if (y >> k) & 1: z ^= x
        x = (x >> 1) ^ (0xE1 << 120) if x & 1 else x >> 1
    return z
def _ghash(h, aad, ct):
    def blocks(d): return [int.from_bytes(d[k:k+16].ljust(16, b'\0'), 'big') for k in range(0, len(d), 16)]
    y = 0
    for blk in blocks(aad) + blocks(ct) + [(len(aad) * 8 << 64) | (len(ct) * 8)]: y = _gmul(y ^ blk, h)
    return y
def gcm_seal(key, nonce, pt, aad):
    rk = _expand(key); h = int.from_bytes(_enc_block(rk, bytes(16)), 'big')
    j0 = nonce + b'\0\0\0\1'; ct = bytearray()
    for k in range(0, len(pt), 16):
        ks = _enc_block(rk, nonce + struct.pack('>I', 2 + k // 16))
        ct += bytes(a ^ b for a, b in zip(pt[k:k+16], ks))
    tag = int.from_bytes(_enc_block(rk, j0), 'big') ^ _ghash(h, aad, bytes(ct))
    return bytes(ct) + tag.to_bytes(16, 'big')
def gcm_open(key, nonce, sealed, aad):
    # The tag comparison below is NOT constant-time and the cipher is pure Python: for the capture probes and tests only, never for production.
    ct, tag = sealed[:-16], sealed[-16:]
    pt = _ctr(key, nonce, ct)
    if gcm_seal(key, nonce, pt, aad)[-16:] != tag: raise ValueError('auth failed')  # re-seal and compare tags
    return pt
def _ctr(key, nonce, data):
    rk = _expand(key); out = bytearray()
    for k in range(0, len(data), 16):
        ks = _enc_block(rk, nonce + struct.pack('>I', 2 + k // 16))
        out += bytes(a ^ b for a, b in zip(data[k:k+16], ks))
    return bytes(out)
# memberlist layout (gossip.md 8.5): [version][nonce 12][ciphertext][tag 16]; version 0 pads with PKCS#7
def seal(key, pt, aad, version=1, nonce=None):
    nonce = nonce or os.urandom(12)
    if version == 0:
        n = 16 - len(pt) % 16; pt = pt + bytes([n]) * n
    return bytes([version]) + nonce + gcm_seal(key, nonce, pt, aad)
def unseal(key, buf, aad):
    pt = gcm_open(key, buf[1:13], buf[13:], aad)
    if buf[0] == 0: pt = pt[:-pt[-1]]
    return pt

# ---- packet decoder ----
NAMES = {0:'ping',1:'indirectPing',2:'ackResp',3:'suspect',4:'alive',5:'dead',6:'pushPull',7:'compound',8:'user',9:'compress',10:'encrypt',11:'nackResp',12:'hasCrc',13:'err',244:'hasLabel'}
def decode_packet(buf, keys=(), label=b''):
    """-> (layers, msgs). msgs is a list of (type name, body dict | bytes). Layers name the framing seen."""
    layers = []; msgs = []
    if buf[:1] == b'\xf4':
        n = buf[1]; layers.append('label(%d)' % n); buf = buf[2 + n:]
    if keys:
        for k in keys:
            try: v = buf[0]; buf = unseal(k, buf, label); layers.append('encrypted(v%d)' % v); break
            except Exception: pass
    top = True
    def walk(b, top):
        if not b: return
        t = b[0]
        if t == 12 and top and len(b) >= 5:
            ok = zlib.crc32(b[5:]) == struct.unpack('>I', b[1:5])[0]; layers.append('crc(%s)' % ('ok' if ok else 'BAD'))
            if ok: walk(b[5:], False)
        elif t == 7:
            n = b[1]; lens = struct.unpack('>%dH' % n, b[2:2 + 2 * n]); p = 2 + 2 * n; layers.append('compound(%d)' % n)
            for L in lens:
                if p + L > len(b): break
                walk(b[p:p + L], False); p += L
        elif t == 9: layers.append('compress'); walk(uncompress_msg(b), False)
        elif t == 8: msgs.append(('user', bytes(b[1:])))
        elif t in NAMES:
            try: msgs.append((NAMES[t], dec(b, 1)[0]))
            except Exception as e: msgs.append((NAMES[t] + '?', bytes(b[1:])))
        else: msgs.append(('type%d' % t, bytes(b[1:])))
    walk(buf, True)
    return layers, msgs
def show(v):
    if isinstance(v, bytes):
        if len(v) == 4: return '.'.join(map(str, v))
        try:
            s = v.decode()
            if s.isprintable(): return s
        except Exception: pass
        return 'hex:' + v.hex()
    if isinstance(v, dict): return {k: show(x) for k, x in v.items()}
    if isinstance(v, list): return [show(x) for x in v]
    return v

if __name__ == '__main__':  # self-check: NIST GCM test case 2 (zero key, zero IV, one zero block)
    s = gcm_seal(bytes(16), bytes(12), bytes(16), b'')
    assert s.hex() == '0388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf', s.hex()
    # AES-256: GCM specification (McGrew and Viega, 'The Galois/Counter Mode of Operation') test case 14, listed again in NIST's GCM test vectors: zero key (32 bytes), zero IV, one zero block
    s = gcm_seal(bytes(32), bytes(12), bytes(16), b'')
    assert s.hex() == 'cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919', s.hex()
    k = TEST_KEY; assert unseal(k, seal(k, b'hello', b'aad'), b'aad') == b'hello' and unseal(k, seal(k, b'hello', b'a', 0), b'a') == b'hello'
    print('ok')
