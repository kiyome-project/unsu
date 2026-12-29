//! `unsu version`.

use unsu_api::escape;

use crate::command::Run;
use crate::global::Env;
use crate::io::{Exit, Io, Stop};

/// Consul API version this build is compatible with (spec README baseline, OQ-03).
const CONSUL_COMPAT_VERSION: &str = "2.1.1";

#[derive(clap::Args)]
pub(crate) struct Version {
    /// pretty or json
    #[arg(long, value_name = "FORMAT", default_value = "pretty")]
    format: String,
}

impl Run for Version {
    #[expect(clippy::unused_async_trait_impl, reason = "it asks no agent")]
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let unsu = env!("CARGO_PKG_VERSION");
        let text = match self.format.as_str() {
            "pretty" | "" => {
                format!("unsu v{unsu}\nCompatible with Consul {CONSUL_COMPAT_VERSION}\n")
            }
            // ruling: M7-Q29. The build as in `/v1/agent/self`; the rest as recorded.
            "json" => format!(
                r#"{{
   "Version": "{CONSUL_COMPAT_VERSION}",
   "Revision": "{:.8}",
   "Prerelease": "",
   "BuildDate": "0001-01-01T00:00:00Z",
   "RPC": {{
      "Default": 2,
      "Min": 2,
      "Max": 3
   }},
   "UnsuVersion": "{unsu}"
}}
"#,
                option_env!("UNSU_REVISION")
                    .filter(|r| !r.is_empty())
                    .unwrap_or("00000000")
            ),
            other => return Err(Stop::Failed(format!("Unknown format: {}", escape(other)))),
        };
        io.out(text.as_bytes())?;
        Ok(Exit::Ok)
    }
}

#[cfg(test)]
mod tests {
    use crate::command::tests::{golden, unsu};
    use crate::io::Exit;

    // req: CLI-001, CLI-003 (cli.md §5.2; ruling M7-Q29)
    #[test]
    fn formats() {
        let version = env!("CARGO_PKG_VERSION");
        let pretty = format!("unsu v{version}\nCompatible with Consul 2.1.1\n");
        for args in [
            &["version"][..],
            &["version", "-format="],
            &["version", "-format", "pretty"],
        ] {
            assert_eq!(unsu(args), (Exit::Ok, pretty.clone(), String::new()));
        }
        let (exit, out, err) = unsu(&["version", "-format=json"]);
        assert_eq!((exit, &*err), (Exit::Ok, ""));
        // The recorded one, but for the build and unsu's own field.
        let own = format!(",\n   \"UnsuVersion\": \"{version}\"\n}}\n");
        let want = golden("version-json.stdout")
            .replace("294ca169", "00000000")
            .replace("2026-11-30T11:31:51Z", "0001-01-01T00:00:00Z")
            .replace("\n}\n", &own);
        assert_eq!(out, want);
        let want = (
            Exit::Error,
            String::new(),
            golden("version-bad-format.stderr"),
        );
        assert_eq!(unsu(&["version", "-format=bogus"]), want);
    }
}
