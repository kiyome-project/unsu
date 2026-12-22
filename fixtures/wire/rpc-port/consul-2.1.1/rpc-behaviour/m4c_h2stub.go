// m4c_h2stub (M4c-2b2 task 31, item x; docs/protocol/rpc.md section 9.18) is the 0x08 half of the server stub of
// m4c_probe.py: m4c_probe.py stub reads the first byte 0x08 and pipes the rest of the connection here, so this sees
// plain HTTP/2 (prior knowledge). It answers /subscribe.StateChangeSubscription/Subscribe trailers-only with
// grpc-status 12 and grpc-message "unknown method", and relays every other call to UPSTREAM's 0x08 unchanged.
// Every call is logged with its path, :authority and, for Subscribe, the request message (as Go-quoted bytes).
// Go standard library only. usage: m4c_h2stub LISTEN UPSTREAM   (e.g. 127.0.0.1:8432 10.89.238.11:8300)
package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"sync/atomic"
	"time"
)

const subscribe = "/subscribe.StateChangeSubscription/Subscribe"

func log(f string, a ...any) {
	fmt.Printf("%s %s\n", time.Now().UTC().Format("15:04:05.000"), fmt.Sprintf(f, a...))
}

func main() {
	listen, upstream := os.Args[1], os.Args[2]
	var h2 http.Protocols
	h2.SetUnencryptedHTTP2(true)
	proxy := &httputil.ReverseProxy{
		Rewrite:       func(r *httputil.ProxyRequest) { r.Out.URL.Scheme, r.Out.URL.Host = "http", upstream },
		FlushInterval: -1,
		Transport: &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, n, a string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, n, a)
			if err == nil {
				_, err = c.Write([]byte{0x08})
			}
			return c, err
		}},
	}
	var n atomic.Int64
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := n.Add(1)
		if r.URL.Path != subscribe {
			log("call %d %s %s authority %q: relayed", id, r.Method, r.URL.Path, r.Host)
			proxy.ServeHTTP(w, r)
			log("call %d: relay ended", id)
			return
		}
		var msg []byte
		pre := make([]byte, 5)
		if _, err := io.ReadFull(r.Body, pre); err == nil {
			msg = make([]byte, binary.BigEndian.Uint32(pre[1:]))
			io.ReadFull(r.Body, msg)
		}
		log("call %d %s %s authority %q content-type %q grpc-timeout %q te %q message %d bytes %q", id, r.Method, r.URL.Path,
			r.Host, r.Header.Get("Content-Type"), r.Header.Get("Grpc-Timeout"), r.Header.Get("Te"), len(msg), msg)
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Grpc-Status", "12")
		w.Header().Set("Grpc-Message", "unknown method")
		w.WriteHeader(http.StatusOK) // no body: the HEADERS frame carries END_STREAM (trailers-only)
		log("call %d: answered grpc-status 12 unknown method", id)
	})
	srv := &http.Server{Addr: listen, Handler: handler, Protocols: &h2,
		ConnState: func(c net.Conn, s http.ConnState) { log("conn %s %s", c.RemoteAddr(), s) }}
	log("h2 stub on %s, upstream %s, Subscribe refused", listen, upstream)
	if err := srv.ListenAndServe(); err != nil {
		log("serve: %v", err)
		os.Exit(1)
	}
}
