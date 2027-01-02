//! CLI subcommands; see `docs/spec/03-architecture.md` section 2.
//!
//! A command is a file with a struct of its flags and arguments that implements `command::Run`, and
//! one line in the tree of `command.rs`.

mod agent_ops;
mod catalog;
mod child;
pub mod command;
mod debug;
mod decode;
mod event;
mod exec;
mod feature;
pub mod flags;
pub mod global;
mod info;
mod inspect;
pub mod io;
mod keyring;
mod kv;
mod lock;
mod members;
mod monitor;
mod operator;
mod rtt;
mod services;
mod snapshot;
pub mod table;
mod usage;
mod validate;
mod version;
mod watch;

pub use command::run;
pub use io::{Exit, Io};
