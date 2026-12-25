#!/bin/sh
# Runs inside the image without a network: which http_config keys `consul validate` knows, and which types they take.
try() { # HCL text
    printf 'data_dir = "/tmp/x"\nserver = true\n%s\n' "$1" >/tmp/t.hcl
    out=$(consul validate /tmp/t.hcl 2>&1 | grep -v '^20.*WARN\|^bootstrap' | tr '\n' ' ')
    echo "  $1: $(echo "$out" | cut -c1-260)"
}
for k in block_endpoints allow_write_http_from response_headers; do
    try "http_config { $k = [\"a\"] }"
    try "http_config { $k = \"a\" }"
    try "http_config { $k = 1 }"
    try "http_config { $k { \"A\" = \"b\" } }"
done
try 'http_config { allow_write_http_from = ["192.0.2.0/24"] }'
try 'http_config { allow_write_http_from = "192.0.2.0/24" }'
try 'http_config { response_headers { "A" = 1, "B" = true } }'
try 'http_config { response_headers { "A" = ["b"] } }'
for k in use_cache max_header_bytes read_timeout read_header_timeout write_timeout idle_timeout max_request_body_size max_body_size; do
    try "http_config { $k = true }"
    try "http_config { $k = 5 }"
    try "http_config { $k = \"5s\" }"
    try "http_config { $k = \"x\" }"
done
for v in 0s 500ms 999ms 1s -1s 9s; do
    for k in read_timeout read_header_timeout write_timeout idle_timeout; do try "http_config { $k = \"$v\" }"; done
done
for k in http_max_request_body_size http_max_body_size max_request_body_size http_max_req_len; do try "limits { $k = 5 }"; done
try 'max_request_body_size = 5'
try 'http_max_request_body_size = 5'
try 'http_config { nope = 1 }'
