//! Consul's dispatch table for the server RPC port (ADR-0015, `rpc.md` §1, §8.1, §8.4).

use kiyome_rpc::{Action, DispatchTable};

/// What a routed connection is served as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// A yamux session of msgpack-RPC streams (`0x04`, ALPN `consul/rpc-multi`).
    Rpc,
    /// A snapshot save or restore (`0x05`, ALPN `consul/rpc-snapshot`; `rpc.md` §6).
    Snapshot,
    /// A save or restore that a server relays to its leader ([`FORWARDED_SNAPSHOT_BYTE`]).
    ForwardedSnapshot,
    /// Internal gRPC (`0x08`, ALPN `consul/rpc-grpc`; `rpc.md` §8.2, ruling M4c-Q138).
    Grpc,
    /// The unsu Raft stream ([`RAFT_BYTE`]).
    Raft,
}

/// The unsu Raft stream's type byte (ADR-0015).
pub const RAFT_BYTE: u8 = 0x55;

/// The type byte of a snapshot connection from another unsu server (ADR-0015, ruling M4d-Q118):
/// the [`TARGET_LEN`](crate::TARGET_LEN) bytes of a [`Target`](crate::Target), then as `0x05`, but
/// with the archive's length between the reply and the archive of a save (ruling M5-Q78).
pub const FORWARDED_SNAPSHOT_BYTE: u8 = 0x56;

// rpc.md §1: Consul's type bytes.
const RPC_RAFT: u8 = 0x01;
const RPC_TLS: u8 = 0x03;
const RPC_MULTIPLEX_V2: u8 = 0x04;
const RPC_SNAPSHOT: u8 = 0x05;
const RPC_TLS_INSECURE: u8 = 0x07;
const RPC_GRPC: u8 = 0x08;
const RPC_RAFT_FORWARDING: u8 = 0x09;
/// ADR-0015: a TLS handshake record starts native TLS.
const NATIVE_TLS: u8 = 0x16;

// rpc.md §8.4: the ALPN names of native TLS.
const ALPN_RPC_MULTI: &str = "consul/rpc-multi";
const ALPN_RPC_SNAPSHOT: &str = "consul/rpc-snapshot";
const ALPN_RPC_GRPC: &str = "consul/rpc-grpc";
const ALPN_RAFT: &str = "consul/raft";
const ALPN_RAFT_FORWARDING: &str = "consul/raft-forwarding";

/// ADR-0015: Go Raft on type byte `0x01` (WIRE-005).
pub const GO_RAFT_REASON_0X01: &str = "Raft from a Consul (Go) server (type byte 0x01): unsu \
    servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)";
/// ADR-0015: Go Raft forwarding on type byte `0x09` (WIRE-005).
pub const GO_RAFT_REASON_0X09: &str = "Raft from a Consul (Go) server (type byte 0x09): unsu \
    servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)";
/// ADR-0015: Go Raft on ALPN `consul/raft` (WIRE-005).
pub const GO_RAFT_REASON_ALPN_RAFT: &str = "Raft from a Consul (Go) server (ALPN consul/raft): \
    unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers \
    (WIRE-005)";
/// ADR-0015: Go Raft forwarding on ALPN `consul/raft-forwarding` (WIRE-005).
pub const GO_RAFT_REASON_ALPN_FORWARDING: &str = "Raft from a Consul (Go) server (ALPN \
    consul/raft-forwarding): unsu servers run openraft on type byte 0x55 and cannot share a Raft \
    group with Go servers (WIRE-005)";

/// ADR-0015: `0x07` is closed until auto-encrypt is built.
const NO_AUTO_ENCRYPT: &str = "auto-encrypt is not built";

/// The table of ADR-0015. Every other byte, ALPN name and EOF closes with the byte in the
/// report; an ALPN name not listed fails the handshake with alert 120. ADR-0015 leaves
/// `consul/rpc-single`, `consul/rpc-gossip` and `consul/wan-gossip/*` out until WAN federation,
/// so they get alert 120 too, where Consul negotiates them (`rpc.md` §8.4).
#[must_use]
pub fn dispatch_table() -> DispatchTable<Route> {
    let mut t = DispatchTable::new()
        .byte(RPC_TLS, Action::Tls)
        .byte(RPC_TLS_INSECURE, Action::Refuse(NO_AUTO_ENCRYPT))
        .inner(RPC_TLS, Action::Tls)
        .inner(RPC_TLS_INSECURE, Action::Tls)
        // An inner 0x16 is TLS-in-TLS through `native_tls` already (ADR-0015).
        .native_tls(NATIVE_TLS)
        .alpn(ALPN_RPC_MULTI, Action::Serve(Route::Rpc))
        .alpn(ALPN_RPC_SNAPSHOT, Action::Serve(Route::Snapshot))
        .alpn(ALPN_RPC_GRPC, Action::Serve(Route::Grpc))
        .alpn(ALPN_RAFT, Action::Refuse(GO_RAFT_REASON_ALPN_RAFT))
        .alpn(
            ALPN_RAFT_FORWARDING,
            Action::Refuse(GO_RAFT_REASON_ALPN_FORWARDING),
        )
        // rpc.md §8.1: with verify_incoming, 0x07 is the one plain byte still accepted. Inert
        // while 0x07 is refused (checked first); it takes effect once auto-encrypt serves 0x07.
        .plain_allowed_when_tls_required(RPC_TLS_INSECURE);
    // Inside 0x03 these act as their plain bytes (rpc.md §8.3, §8.4).
    for (b, action) in [
        (RPC_MULTIPLEX_V2, Action::Serve(Route::Rpc)),
        (RAFT_BYTE, Action::Serve(Route::Raft)),
        (RPC_SNAPSHOT, Action::Serve(Route::Snapshot)),
        (
            FORWARDED_SNAPSHOT_BYTE,
            Action::Serve(Route::ForwardedSnapshot),
        ),
        (RPC_GRPC, Action::Serve(Route::Grpc)),
        (RPC_RAFT, Action::Refuse(GO_RAFT_REASON_0X01)),
        (RPC_RAFT_FORWARDING, Action::Refuse(GO_RAFT_REASON_0X09)),
    ] {
        t = t.byte(b, action).inner(b, action);
    }
    t
}
