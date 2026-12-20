# ADR-0011: Transparent-proxy traffic redirection

- Status: Proposed (decide in Phase 4)
- Date: 2026-12-20
- Spec: [06-agent.md](../spec/06-agent.md) (TP-001), [12-decisions.md](../spec/12-decisions.md)

## Context

Transparent proxy redirects a workload's inbound and outbound traffic to its Envoy sidecar. Consul's `redirect-traffic` command and consul-k8s' init container write iptables rules (documented in `protocol/connect.md`). Many current distributions run iptables on the nftables backend (`iptables-nft`).

## Decision

Write the same rules as Consul by calling the `iptables` binary (and `ip6tables`) through `unsu-sys`, so behaviour, rule names and coexistence with other tools match. Native nftables via netlink is reconsidered if the system tests show problems with `iptables-nft`.

## Consequences

- The host needs `iptables`, as with Consul.
- System tests run in privileged network namespaces (DEV-007).

## Alternatives considered

- Native nftables rules via netlink: no external binary, but different rules than Consul writes, which breaks tools that inspect or clean them up.
- eBPF redirection: different behaviour and kernel requirements.
