//! Whom a call is for that a server forwards to its leader (ruling M4d-Q118, ADR-0015): on `0x04`
//! a suffix of the method name, on [`FORWARDED_SNAPSHOT_BYTE`](crate::FORWARDED_SNAPSHOT_BYTE)
//! the first bytes.

use std::fmt;

use crate::raft::GROUP_LEN;

/// The length of a [`Target`] as bytes; as text it is twice as long.
pub const TARGET_LEN: usize = 32;

/// The Raft group of the server that forwards, and the node ID of the leader it forwards to. As
/// text, 64 lower-case hex digits, the group first. It is no authentication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    /// The sender's group ID; zeros while it knows none.
    pub group: [u8; GROUP_LEN],
    /// The leader's node ID.
    pub node: u128,
}

impl Target {
    /// The bytes of [`from_bytes`](Self::from_bytes).
    #[must_use]
    pub fn to_bytes(self) -> [u8; TARGET_LEN] {
        let mut b = [0; TARGET_LEN];
        let (group, node) = b.split_at_mut(GROUP_LEN);
        group.copy_from_slice(&self.group);
        node.copy_from_slice(&self.node.to_be_bytes());
        b
    }

    /// The target in `b`: the group, then the node ID, both big-endian.
    #[must_use]
    pub fn from_bytes(b: [u8; TARGET_LEN]) -> Self {
        let both = b.as_chunks::<GROUP_LEN>().0;
        let half = |i| both.get(i).copied().unwrap_or_default();
        Self {
            group: half(0),
            node: u128::from_be_bytes(half(1)),
        }
    }

    /// The target that `text` names; `None` for anything but 64 lower-case hex digits.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let (group, node) = text.split_at_checked(TARGET_LEN)?;
        let id = |hex| u128::from_str_radix(hex, 16).ok();
        let target = Self {
            group: id(group)?.to_be_bytes(),
            node: id(node)?,
        };
        // The round trip refuses upper case, a sign and any other length.
        (target.to_string() == text).then_some(target)
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let group = u128::from_be_bytes(self.group);
        write!(f, "{group:032x}{:032x}", self.node)
    }
}
