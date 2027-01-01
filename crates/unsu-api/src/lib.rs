//! Rust API client; see `docs/spec/03-architecture.md` section 2.
//!
//! One [`Client`] talks to one agent over HTTP. It sends each request once: [`Error`] says whether
//! a write that failed may have been done all the same.

mod agent;
mod catalog;
mod client;
mod error;
mod event;
mod kv;
mod lock;
mod operator;
mod proxy;
mod session;
mod settings;
mod snapshot;
pub mod watch;

pub use agent::{AgentConfig, AgentPage, AgentSelf, Monitor, check_service_id};
pub use client::{Client, Query};
pub use error::{Error, escape, go_escapes, os_text, printable};
pub use event::EventFilters;
pub use kv::{KvDelete, KvPut, check_key};
pub use lock::{Held, LockError, LockFailure, LockOptions, Lost, acquire};
pub use operator::{
    AutopilotConfig, AutopilotServer, AutopilotState, FeatureGate, FeatureGateSet, KeyChange,
    KeyRing, RaftPeer, ServiceUsage,
};
pub use session::NewSession;
pub use settings::{Secret, Settings};
