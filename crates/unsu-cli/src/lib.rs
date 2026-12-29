//! CLI subcommands; see `docs/spec/03-architecture.md` section 2.
//!
//! A command is a file with a struct of its flags and arguments that implements `command::Run`, and
//! one line in the tree of `command.rs`.

mod catalog;
mod child;
pub mod command;
pub mod flags;
pub mod global;
mod info;
mod inspect;
pub mod io;
mod kv;
mod lock;
mod members;
mod operator;
mod services;
mod snapshot;
pub mod table;
mod validate;
mod version;

pub use command::run;
pub use io::{Exit, Io};
