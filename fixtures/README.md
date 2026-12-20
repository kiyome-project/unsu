# Fixtures

## RPC capture

`fixtures/wire/capture.sh` records the server RPC traffic (TCP 8300) of one Consul 2.1.1 client
agent into `fixtures/wire/rpc/consul-2.1.1/`. Client agents take no server RPC address from
their configuration: they learn it from LAN gossip. The public agent configuration reference
documents no key that advertises the RPC address apart from the gossip address
(<https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/address>,
checked for v2.1.x and the v1.12.x to v1.20.x archives; `advertise_addrs` is not documented,
so it is not used).

Mechanism: before the client agent starts, `fixtures/wire/capture/rpc.nft` is loaded into the
client container's network namespace. It rewrites the destination of the client's TCP
connections to `server:8300` to the recording proxy (`xtask wire-capture`), which connects on
to the server. Consul's configuration is unchanged and gossip stays direct, so the client
learns and uses the server's real address. The rule is plain Linux netfilter; no Consul
behaviour beyond "clients dial the server's advertised address on port 8300" is assumed.

Provenance: each run writes `fixtures/wire/rpc/consul-2.1.1/PROVENANCE`, which records the capture
date, the Consul image digest and `consul version`, the dev image digest (the proxy) and the podman
version. The documentation check above was done on 2026-12-20 against the v2.1.x (latest) pages and
the v1.12.x, v1.14.x, v1.16.x and v1.20.x archives of the agent configuration reference.

The capture holds the client agent's own background RPC interleaved with
the workload in `workload.log`, and bytes, sizes and indexes differ between runs. Consumers must
not expect byte-identical captures; decode them, do not compare them.

Also tested and rejected: setting the server's `advertise_addr` (same docs page) to the proxy,
with the proxy forwarding gossip (TCP and UDP 8301) unrecorded. It works, but the server then
dials its own advertised address, so its own connections are recorded among the client's.
