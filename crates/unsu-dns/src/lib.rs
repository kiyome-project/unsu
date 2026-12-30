//! DNS server; see `docs/spec/03-architecture.md` section 2.

mod answer;
mod find;
#[cfg(any(fuzzing, test))]
pub mod fuzzing;
mod kept;
mod lookup;
mod packet;
mod recurse;
mod serve;

#[cfg(test)]
extern crate self as unsu_dns; // as `common` names it
#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;
#[cfg(test)]
use common::recording;
#[cfg(test)]
mod replay;

pub use find::Dns;
pub use lookup::BadDomain;
pub use serve::DnsServer;
