//! The connections that one client and all together may hold open (http-api.md §9.8; rulings
//! M5-Q13, M5-Q39, M6-Q21).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};

/// The open connections, over all listeners of a service. Clones share it.
#[derive(Clone, Default)]
pub struct Conns(Arc<Mutex<Counts>>);

#[derive(Default)]
struct Counts {
    of: HashMap<IpAddr, u32>,
    all: u64,
}

/// One counted connection, until it is dropped.
pub struct Conn {
    conns: Conns,
    client: IpAddr,
}

/// Who has as many as allowed.
#[derive(Debug, PartialEq, Eq)]
pub enum Full {
    /// The client.
    Client,
    /// All clients together.
    All,
}

impl Conns {
    /// Counts a connection of `client`, whose IPv4-mapped address is its IPv4 address. A
    /// `per_client` of 0 is no limit.
    ///
    /// # Errors
    /// The client has `per_client` connections, or all together have `all`.
    pub fn take(&self, client: IpAddr, per_client: u32, all: u64) -> Result<Conn, Full> {
        let client = client.to_canonical();
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let count = open.of.get(&client).copied().unwrap_or_default();
        if per_client > 0 && count >= per_client {
            return Err(Full::Client);
        }
        if open.all >= all {
            return Err(Full::All);
        }
        open.of.insert(client, count + 1);
        open.all += 1;
        Ok(Conn {
            conns: self.clone(),
            client,
        })
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        let mut open = self.conns.0.lock().unwrap_or_else(PoisonError::into_inner);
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
    use super::*;

    fn ip(client: &str) -> IpAddr {
        client.parse().unwrap()
    }

    // req: API-001
    #[test]
    fn mapped_and_plain_ipv4_are_one_client() {
        let conns = Conns::default();
        let (mapped, plain) = (ip("::ffff:127.0.0.1"), ip("127.0.0.1"));
        let first = conns.take(mapped, 2, 9).unwrap();
        let second = conns.take(plain, 2, 9).unwrap();
        assert_eq!(conns.take(mapped, 2, 9).err(), Some(Full::Client));
        assert_eq!(conns.take(plain, 2, 9).err(), Some(Full::Client));
        let other = conns.take(ip("127.0.0.2"), 2, 9).unwrap();
        drop(first);
        let third = conns.take(plain, 2, 9).unwrap();
        assert_eq!(conns.take(mapped, 2, 9).err(), Some(Full::Client));
        // http-api.md §9.8.
        assert!(conns.take(mapped, 0, 9).is_ok());
        // An address without a connection takes no memory.
        drop((second, other, third));
        assert!(conns.0.lock().unwrap().of.is_empty());
    }

    // req: ARC-6, API-001
    #[test]
    fn all_clients_together_have_a_limit() {
        // ruling: M5-Q39.
        let conns = Conns::default();
        for _ in 0..2 {
            let held = ["10.0.0.1", "10.0.0.2", "10.0.0.3"]
                .map(|client| conns.take(ip(client), 1, 3).unwrap());
            assert_eq!(conns.take(ip("10.0.0.4"), 0, 3).err(), Some(Full::All));
            // One that has as many as it may hears of that.
            let first = conns.take(ip("10.0.0.1"), 1, 3);
            assert_eq!(first.err(), Some(Full::Client));
            assert_eq!(conns.0.lock().unwrap().of.len(), 3);
            drop(held);
        }
    }
}
