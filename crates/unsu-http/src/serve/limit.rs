//! The connections one client may hold open (http-api.md §9.8; ruling M5-Q13).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};

use crate::ConnInfo;

/// The open connections of each client, over all listeners.
#[derive(Clone, Default)]
pub(super) struct Open(Arc<Mutex<HashMap<IpAddr, u32>>>);

/// One counted connection, until it is dropped.
pub(super) struct Slot {
    open: Open,
    client: IpAddr,
}

impl Open {
    /// A slot for `conn`; `None` when its client has `max` already. 0 is no limit.
    pub(super) fn take(&self, conn: &ConnInfo, max: u32) -> Option<Slot> {
        let client = conn.client().ip();
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let count = open.entry(client).or_default();
        if max > 0 && *count >= max {
            return None;
        }
        *count += 1;
        Some(Slot {
            open: self.clone(),
            client,
        })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut open = self.open.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = open.get_mut(&self.client) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.client);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-001
    #[test]
    fn mapped_and_plain_ipv4_are_one_client() {
        let conn = |client: &str| {
            ConnInfo::new(client.parse().unwrap(), "127.0.0.1:8500".parse().unwrap())
        };
        let open = Open::default();
        let (mapped, plain) = (conn("[::ffff:127.0.0.1]:1"), conn("127.0.0.1:2"));
        let first = open.take(&mapped, 2).unwrap();
        let second = open.take(&plain, 2).unwrap();
        assert!(open.take(&mapped, 2).is_none() && open.take(&plain, 2).is_none());
        let other = open.take(&conn("127.0.0.2:1"), 2).unwrap();
        drop(first);
        let third = open.take(&plain, 2).unwrap();
        assert!(open.take(&mapped, 2).is_none());
        // http-api.md §9.8.
        assert!(open.take(&mapped, 0).is_some());
        // An address without a connection takes no memory.
        drop((second, other, third));
        assert!(open.0.lock().unwrap().is_empty());
    }
}
