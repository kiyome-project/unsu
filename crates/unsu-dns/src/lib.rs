//! DNS server; see `docs/spec/03-architecture.md` section 2.

mod answer;
mod find;
mod lookup;
mod packet;

#[cfg(test)]
#[path = "../tests/common/recording.rs"]
mod recording;

pub use find::Dns;
pub use lookup::BadDomain;
