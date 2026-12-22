// m4c_h2dec decodes a tapproxy.py log of a 0x08 (internal gRPC) connection: HTTP/2 frames per direction,
// header blocks through HPACK, gRPC messages with a generic protobuf field dump. It uses the hpack package
// that the Go tree vendors (golang.org/x/net/http2/hpack, BSD-3-Clause), copied into ./hpack by m4c-probes.sh.
// usage: go run . TAPLOG
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"m4c/hpack"
)

var names = map[byte]string{0: "DATA", 1: "HEADERS", 2: "PRIORITY", 3: "RST_STREAM", 4: "SETTINGS", 5: "PUSH_PROMISE",
	6: "PING", 7: "GOAWAY", 8: "WINDOW_UPDATE", 9: "CONTINUATION"}

func protoDump(b []byte) string {
	var out []string
	for len(b) > 0 {
		key, n := binary.Uvarint(b)
		if n <= 0 {
			return strings.Join(out, " ") + " (bad varint)"
		}
		b = b[n:]
		field, wire := key>>3, key&7
		switch wire {
		case 0:
			v, m := binary.Uvarint(b)
			b = b[m:]
			out = append(out, fmt.Sprintf("field %d varint %d", field, v))
		case 2:
			l, m := binary.Uvarint(b)
			b = b[m:]
			out = append(out, fmt.Sprintf("field %d bytes %q", field, b[:l]))
			b = b[l:]
		default:
			return strings.Join(out, " ") + fmt.Sprintf(" (wire type %d not decoded)", wire)
		}
	}
	return strings.Join(out, "; ")
}

func main() {
	f, err := os.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	stream := map[string][]byte{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	for sc.Scan() {
		p := strings.Fields(sc.Text())
		if len(p) == 3 {
			b, _ := hex.DecodeString(p[2])
			stream[p[1]] = append(stream[p[1]], b...)
		}
	}
	for _, dir := range []string{"c2s", "s2c"} {
		b := stream[dir]
		if dir == "c2s" {
			fmt.Printf("c2s first byte %02x, preface %q\n", b[0], b[1:25])
			b = b[25:]
		}
		dec := hpack.NewDecoder(4096, nil)
		var block []byte
		for len(b) >= 9 {
			l := int(b[0])<<16 | int(b[1])<<8 | int(b[2])
			typ, flags, sid := b[3], b[4], binary.BigEndian.Uint32(b[5:9])&0x7fffffff
			if len(b) < 9+l {
				fmt.Printf("%s truncated frame\n", dir)
				break
			}
			pay := b[9 : 9+l]
			fmt.Printf("%s %s stream %d flags %#02x len %d raw %x\n", dir, names[typ], sid, flags, l, b[:9+l])
			b = b[9+l:]
			switch typ {
			case 0:
				if flags&8 != 0 {
					pay = pay[1 : len(pay)-int(pay[0])]
				}
				for len(pay) >= 5 {
					ml := int(binary.BigEndian.Uint32(pay[1:5]))
					msg := pay[5 : 5+ml]
					fmt.Printf("    gRPC message compressed=%d len %d bytes %x: %s\n", pay[0], ml, msg, protoDump(msg))
					pay = pay[5+ml:]
				}
			case 1, 9:
				if typ == 1 {
					if flags&8 != 0 {
						pay = pay[1 : len(pay)-int(pay[0])]
					}
					if flags&0x20 != 0 {
						pay = pay[5:]
					}
				}
				block = append(block, pay...)
				if flags&4 != 0 {
					hf, err := dec.DecodeFull(block)
					if err != nil {
						fmt.Printf("    hpack error %v\n", err)
					}
					for _, h := range hf {
						fmt.Printf("    %s: %s\n", h.Name, h.Value)
					}
					block = nil
				}
			}
		}
	}
}
