import http.client, json, time, sys
def req(ip, method, path, body=None, timeout=30):
    c = http.client.HTTPConnection(ip, 8500, timeout=timeout)
    t0 = time.time()
    c.request(method, path, body=body)
    r = c.getresponse()
    data = r.read()
    t1 = time.time()
    h = {k.lower(): v for k, v in r.getheaders()}
    c.close()
    return r.status, h, data, t0, t1
def J(ip, method, path, body=None, **kw):
    s, h, d, t0, t1 = req(ip, method, path, json.dumps(body) if isinstance(body,(dict,list)) else body, **kw)
    try: v = json.loads(d)
    except Exception: v = d.decode(errors='replace')
    return s, h, v
def ts(t=None): return time.strftime('%H:%M:%S', time.gmtime(t or time.time())) + ('%.3f' % ((t or time.time()) % 1))[1:]
