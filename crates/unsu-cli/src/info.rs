//! `unsu info` (cli.md §6.9; ruling M7-Q30).

use std::ffi::OsString;
use std::fmt::Write as _;

use unsu_api::escape;

use crate::command::Run;
use crate::global::{Env, Short};
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
pub(crate) struct Info {
    #[command(flatten)]
    short: Short,
    // shortcut: not looked at, as `members` does it; what Consul does with one was not recorded.
    #[arg(hide = true)]
    _ignored: Vec<OsString>,
}

impl Run for Info {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.short.client(env, io)?;
        let agent = client.agent_self().await;
        let agent = agent.map_err(|e| Stop::Failed(format!("Error querying agent: {e}")))?;
        if agent.stats.is_empty() {
            // unsu text: whatever answered is no agent.
            let why = "Error querying agent: the answer has no figures";
            return Err(Stop::Failed(why.to_owned()));
        }
        let mut text = String::new();
        for (section, figures) in &agent.stats {
            let _ = writeln!(text, "{}:", escape(section));
            for (name, value) in figures {
                let _ = writeln!(text, "\t{} = {}", escape(name), escape(value));
            }
        }
        io.out(text.as_bytes())?;
        Ok(Exit::Ok)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, json};

    use crate::command::tests::{asked, golden};
    use crate::io::Exit;

    // req: CLI-001, CLI-003
    #[test]
    fn the_recorded_figures() {
        let text = golden("info.stdout");
        let mut stats = Map::new();
        for line in text.lines() {
            if let Some((name, value)) = line.split_once(" = ") {
                let section = stats.values_mut().last().expect("a section");
                section[name.trim()] = json!(value);
            } else {
                stats.insert(line.trim_end_matches(':').to_owned(), json!({}));
            }
        }
        let body = json!({"Config": {}, "Stats": stats}).to_string();
        let (got, line) = asked(&["info"], 200, &body);
        assert_eq!(got, (Exit::Ok, text, String::new()));
        assert_eq!(line, "GET /v1/agent/self HTTP/1.1");
        let odd = json!({"Stats": {"a": {"b": "\u{1b}\n"}}});
        let (got, _) = asked(&["info"], 200, &odd.to_string());
        assert_eq!(got.1, "a:\n\tb = \\x1b\\n\n");
        for body in ["{}", "{\"Stats\": null}", "{\"Stats\": {}}"] {
            let (got, _) = asked(&["info"], 200, body);
            let want = "Error querying agent: the answer has no figures\n";
            assert_eq!(got, (Exit::Error, String::new(), want.to_owned()));
        }
        let (got, _) = asked(&["info"], 403, "no");
        let want = "Error querying agent: Unexpected response code: 403 (no)\n";
        assert_eq!(got, (Exit::Error, String::new(), want.to_owned()));
    }
}
