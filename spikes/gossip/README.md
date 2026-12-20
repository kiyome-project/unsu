# Spike: Consul gossip join (ADR-0004)

A copy of ronin's in-house memberlist/Serf prototype (`spikes/gossip-memberlist` at ronin commit fc89c6f), with the Go interop node and the `memberlist` crate comparison removed. The default Serf tags are Consul's client set (`fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json`: `build dc id role segment vsn vsn_max vsn_min`, `id` generated, no `port`). The node name is `client1`, the LAN port 8301. Spike code, outside the workspace and the gates.

## Run

```sh
spikes/gossip/run.sh        # needs podman; HOLD=35 seconds the member must stay alive
```

The script builds and unit-tests the node in the dev image, creates the private network `unsu-m5-gossip` (no published ports), starts `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c...8e04` as a one-node server and the Rust node in a second container, and asks the **server** (`/v1/agent/members`, `/v1/catalog/nodes` via `podman exec`). Round 1 is plaintext, round 2 uses a key from `consul keygen` (`-encrypt` on the server, `--key` on the node). A trap removes both containers and the network on every exit path.

## Results (2026-12-20, Consul 2.1.1)

| Check | Plaintext | Encrypted |
|---|---|---|
| Server lists `client1` with `Status` 1 (alive) and exactly the fixture's tags (plus generated `id`) | PASS | PASS |
| `client1` registered in `/v1/catalog/nodes` (`Meta consul-version 2.1.1`, `TaggedAddresses` null) | PASS | PASS |
| Still alive after 35 s | PASS | PASS |

Findings:

- The server registered the node from gossip alone: the log shows `member joined, marking health alive: member=client1` right after `EventMemberJoin`. The Rust node ran no RPC, no agent anti-entropy and no HTTP, so a client needs nothing but Serf membership to appear in the catalog. Its `serfHealth` check is the server's own bookkeeping. The check list and node services were not inspected.
- The node accepts the server's tags (`role=consul`, `wan_join_port`, ...) from push/pull, and probes and acks over UDP in both modes.
- Not covered: WAN pool with server tags, keyring queries, coordinates, user events (ADR-0004 spike list, later work).
