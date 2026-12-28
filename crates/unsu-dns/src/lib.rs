//! DNS server; see `docs/spec/03-architecture.md` section 2.

// Until the lookups and the listeners use them.
#[cfg_attr(not(test), expect(dead_code))]
mod answer;
#[cfg_attr(not(test), expect(dead_code))]
mod lookup;
#[cfg_attr(not(test), expect(dead_code))]
mod packet;

#[cfg(test)]
#[path = "../tests/common/recording.rs"]
mod recording;

pub use lookup::BadDomain;
