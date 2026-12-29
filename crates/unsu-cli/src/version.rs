//! `unsu version`.

use crate::command::Run;
use crate::global::Env;
use crate::io::{Exit, Io, Stop};

/// Consul API version this build is compatible with (spec README baseline, OQ-03).
const CONSUL_COMPAT_VERSION: &str = "2.1.1";

#[derive(clap::Args)]
pub(crate) struct Version {}

impl Run for Version {
    #[expect(clippy::unused_async_trait_impl, reason = "it asks no agent")]
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let text = format!(
            "unsu v{}\nCompatible with Consul {CONSUL_COMPAT_VERSION}\n",
            env!("CARGO_PKG_VERSION")
        );
        io.out(text.as_bytes())?;
        Ok(Exit::Ok)
    }
}
