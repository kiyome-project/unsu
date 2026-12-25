//! The connections that one client and all together may hold open (http-api.md §9.8; rulings
//! M5-Q13, M5-Q39).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};

use super::ConnLimits;
use crate::ConnInfo;

/// The open connections, over all listeners.
#[derive(Clone, Default)]
pub(super) struct Open(Arc<Mutex<Counts>>);

#[derive(Default)]
struct Counts {
    of: HashMap<IpAddr, u32>,
    all: u64,
}

/// One counted connection, until it is dropped.
pub(super) struct Slot {
    open: Open,
    client: IpAddr,
}

/// Who has as many as allowed.
#[derive(Debug, PartialEq)]
pub(super) enum Full {
    Client,
    All,
}

impl Open {
    /// A slot for `conn`.
    ///
    /// # Errors
    /// Its client, or all together, have as many as `limits` allows.
    pub(super) fn take(&self, conn: &ConnInfo, limits: ConnLimits) -> Result<Slot, Full> {
        let client = conn.client().ip();
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let count = open.of.get(&client).copied().unwrap_or_default();
        if limits.per_client > 0 && count >= limits.per_client {
            return Err(Full::Client);
        }
        if open.all >= limits.all {
            return Err(Full::All);
        }
        open.of.insert(client, count + 1);
        open.all += 1;
        Ok(Slot {
            open: self.clone(),
            client,
        })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut open = self.open.0.lock().unwrap_or_else(PoisonError::into_inner);
        open.all -= 1;
        if let Some(count) = open.of.get_mut(&self.client) {
            *count -= 1;
            if *count == 0 {
                open.of.remove(&self.client);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn conn(client: &str) -> ConnInfo {
        ConnInfo::new(client.parse().unwrap(), "127.0.0.1:8500".parse().unwrap())
    }

    fn limits(per_client: u32, all: u64) -> ConnLimits {
        ConnLimits {
            per_client,
            all,
            handshake: Duration::ZERO,
        }
    }

    // req: API-001
    #[test]
    fn mapped_and_plain_ipv4_are_one_client() {
        let open = Open::default();
        let (mapped, plain) = (conn("[::ffff:127.0.0.1]:1"), conn("127.0.0.1:2"));
        let two = limits(2, 9);
        let first = open.take(&mapped, two).unwrap();
        let second = open.take(&plain, two).unwrap();
        assert_eq!(open.take(&mapped, two).err(), Some(Full::Client));
        assert_eq!(open.take(&plain, two).err(), Some(Full::Client));
        let other = open.take(&conn("127.0.0.2:1"), two).unwrap();
        drop(first);
        let third = open.take(&plain, two).unwrap();
        assert_eq!(open.take(&mapped, two).err(), Some(Full::Client));
        // http-api.md §9.8.
        assert!(open.take(&mapped, limits(0, 9)).is_ok());
        // An address without a connection takes no memory.
        drop((second, other, third));
        assert!(open.0.lock().unwrap().of.is_empty());
    }

    // req: ARC-6, API-001
    #[test]
    fn all_clients_together_have_a_limit() {
        // ruling: M5-Q39.
        let open = Open::default();
        for _ in 0..2 {
            let slots = ["10.0.0.1:1", "10.0.0.2:1", "10.0.0.3:1"]
                .map(|client| open.take(&conn(client), limits(1, 3)).unwrap());
            let fourth = conn("10.0.0.4:1");
            assert_eq!(open.take(&fourth, limits(0, 3)).err(), Some(Full::All));
            // One that has as many as it may hears of that.
            let first = conn("10.0.0.1:2");
            assert_eq!(open.take(&first, limits(1, 3)).err(), Some(Full::Client));
            assert_eq!(open.0.lock().unwrap().of.len(), 3);
            drop(slots);
        }
    }
}
