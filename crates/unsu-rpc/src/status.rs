//! The `Status.Leader` and `Status.Peers` reply bodies (`rpc.md` §5.1, §9.3; ruling M4c-Q27).

use serde::Serialize;

/// The leader's RPC address as a msgpack string; the empty string when there is no leader
/// (`rpc.md` §9.3).
#[must_use]
pub fn status_leader_reply(addr: Option<&str>) -> Vec<u8> {
    encode(&addr.unwrap_or_default())
}

/// The voters' RPC addresses as a msgpack array, in exactly the order given: not sorted, the
/// leader not moved (`rpc.md` §9.15, ruling M4c-Q27).
#[must_use]
pub fn status_peers_reply(addrs: &[String]) -> Vec<u8> {
    encode(&addrs)
}

/// Strings and arrays of strings always have a msgpack form, so encoding cannot fail.
fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    kiyome_codec::to_vec_with(value, kiyome_codec::Options::consul()).unwrap_or_default()
}
