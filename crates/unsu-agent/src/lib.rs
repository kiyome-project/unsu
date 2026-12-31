//! The agent: its way to the servers, its local state and anti-entropy; see
//! `docs/spec/03-architecture.md` section 2.

mod cache;
mod client;
mod dial;
mod files;
mod local;
mod node;
mod plan;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the views of M12 Task 6 use it")
)]
mod rows;
mod servers;
mod store;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the views of M12 Task 6 use it")
)]
mod stream;
#[cfg(test)]
#[path = "../../unsu-server/tests/support/mod.rs"]
mod support;
mod sync;
mod upstream;

pub use cache::{Ask, Cache, Control, Figures, Hit};
pub use client::{Client, Failed, NO_ADDRESSES};
pub use files::check_files;
pub use local::{Change, Check, Local, Now, Refusal, SIZE_MAX, Saved, Service, Source, Target};
pub use node::{ClientNode, ClientOptions};
pub use plan::{Op, Own, Remote, Unread, plan};
pub use servers::{Choice, Group, choose};
pub use store::{ChangeError, RedbStore, StopsAt, Store, StoreError, Unstored, change};
pub use sync::Agent;
pub use unsu_config::{CheckDefinition, Definition, InFile};
pub use upstream::Upstream;
