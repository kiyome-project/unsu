# Test data

Copied from this repository's `fixtures/` at commit `45c803d`, recorded by unsu's protocol
team from a Consul 2.1.1 reference cluster.

- `rpc-port/`: the 9 connections of `fixtures/wire/rpc-port/consul-2.1.1/` (`plain/` and
  `tls/`, `*.c2s` and `*.s2c`) and its `PROVENANCE` (image digest, capture date). The
  connection list and frame counts are in `docs/protocol/rpc.md` §8.5.
- `m3/`: `conns/000` of `fixtures/wire/rpc/consul-2.1.1/` and its `PROVENANCE`: a client
  agent's yamux session (22 requests, `rpc.md` §2).

The TLS connections are ciphertext. Their keys were generated at run time by `consul tls`
and deleted; no key material is in this directory.
