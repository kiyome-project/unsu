//! The agent: its way to the servers, its local state and anti-entropy; see
//! `docs/spec/03-architecture.md` section 2.

mod alias;
mod cache;
mod client;
mod dial;
mod events;
mod exec;
mod files;
mod local;
mod look;
mod node;
mod plan;
mod rows;
mod sched;
mod servers;
mod store;
mod stream;
#[cfg(test)]
#[path = "../../unsu-server/tests/support/mod.rs"]
mod support;
mod sync;
mod upstream;
mod watch;

pub use cache::{Ask, Cache, Control, Figures, Health, Hit, Seen};
pub use client::{Client, Failed, NO_ADDRESSES};
pub use events::{
    Event, Events, List, PAYLOAD_MAX, TooLong, Unclear, check_filters, decode, encode,
};
pub use exec::Exec;
pub use files::check_files;
pub use local::{
    Change, Check, Local, Now, Refusal, SIZE_MAX, Saved, Scripts, Service, Source, Target,
};
pub use node::{ClientNode, ClientOptions};
pub use plan::{Op, Own, Remote, Unread, plan};
pub use sched::Ended;
pub use servers::{Choice, Group, choose};
pub use store::{ChangeError, RedbStore, StopsAt, Store, StoreError, Unstored, change};
pub use sync::Agent;
pub use unsu_config::{CheckDefinition, Definition, InFile};
pub use upstream::Upstream;
pub use watch::{Handler, Watched, Watches, check_watches};
