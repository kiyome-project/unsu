//! `unsu keyring` (`agent-operations.md` §8.2, §8.3; `fixtures/cli/agent/keyring-*`).

use std::ffi::OsString;
use std::fmt::Write as _;

use clap::ArgAction;
use clap::builder::{StringValueParser, TypedValueParser as _};
use unsu_api::{KeyChange, Secret, escape};
use unsu_structs::go::quote;

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Env, Short};
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "A rotation, with all nodes alive at each step: -install the new key, look with -list that all \
                  nodes have it, -use it, look with -list-primary, -remove the old one. Every user of this host \
                  can read a command line, and so the key. All pools of the agent are changed.\n\
                  Exit code 1: some node refused, failed or did not answer. One that did not answer may still \
                  do it."
)]
pub(crate) struct Keyring {
    #[command(flatten)]
    short: Short,
    /// Add this key at all nodes
    #[arg(long, value_name = "KEY", value_parser = StringValueParser::new().map(Secret::new))]
    install: Option<Secret>,
    /// Encrypt with this key, which all nodes must have
    #[arg(long = "use", value_name = "KEY", value_parser = StringValueParser::new().map(Secret::new))]
    use_key: Option<Secret>,
    /// Remove this key, which no node may encrypt with any more
    #[arg(long, value_name = "KEY", value_parser = StringValueParser::new().map(Secret::new))]
    remove: Option<Secret>,
    /// Show the keys, and how many nodes have each
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    list: bool,
    /// Show the keys that are encrypted with, and by how many nodes
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    list_primary: bool,
    /// Ask the LAN pool of the agent alone; for -list and -list-primary
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    local_only: bool,
    /// Have so many other nodes pass on each answer as well, 0 to 5
    #[arg(long, value_name = "NUMBER", default_value = "0", value_parser = number,
          allow_negative_numbers = true)]
    relay_factor: i64,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

fn number(text: &str) -> Result<i64, String> {
    text.parse()
        .map_err(|_| format!("strconv.ParseInt: parsing {}: invalid syntax", quote(text)))
}

impl Run for Keyring {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let changes = [
            (KeyChange::Install, self.install.as_ref()),
            (KeyChange::Use, self.use_key.as_ref()),
            (KeyChange::Remove, self.remove.as_ref()),
        ];
        let mut changes = changes
            .into_iter()
            .filter_map(|(change, key)| Some((change, key.filter(|k| !k.is_empty())?)));
        let change = changes.next();
        let actions = [
            change.is_some(),
            changes.next().is_some(),
            self.list,
            self.list_primary,
        ];
        let actions = actions.into_iter().filter(|is| *is).count();
        if actions > 1 {
            return Err(Stop::Failed("Only a single action is allowed".to_owned()));
        }
        if actions == 0 || !self.arguments.is_empty() {
            // unsu text
            let why = "One of -list, -list-primary, -install, -use and -remove must be given, and nothing \
                       else.\n\nUsage: unsu keyring [options]";
            return Err(Stop::Failed(why.to_owned()));
        }
        let relay = u8::try_from(self.relay_factor).ok().filter(|n| *n <= 5);
        let relay = relay.ok_or_else(|| {
            let why = "Error parsing relay factor: Relay factor must be in range: [0, 5]";
            Stop::Failed(why.to_owned())
        })?;
        if self.local_only && change.is_some() {
            let why = "Error validating local-only: local-only can only be set for list requests";
            return Err(Stop::Failed(why.to_owned()));
        }
        let client = self.short.client(env, io)?;
        let doing = match change {
            Some((KeyChange::Install, _)) => "Installing new gossip encryption key",
            Some((KeyChange::Use, _)) => "Changing primary gossip encryption key",
            Some((KeyChange::Remove, _)) => "Removing gossip encryption key",
            None if self.list => "Gathering installed encryption keys",
            None => "Gathering installed primary encryption keys",
        };
        io.out(format!("==> {doing}...\n").as_bytes())?;
        io.flush()?;
        if let Some((change, key)) = change {
            let done = client.keyring_change(change, key, relay).await;
            done.map_err(|e| Stop::write("error", &e))?;
            return Ok(Exit::Ok);
        }
        let rings = client.keyring(self.local_only, relay).await;
        // As recorded, without the parameter that Consul does not have.
        let plain = |e: String| e.replace("partial=&", "").replace("?partial=", "");
        let rings = rings.map_err(|e| Stop::Failed(format!("error: {}", plain(e.to_string()))))?;
        let (mut text, mut errors) = (String::new(), Vec::new());
        for ring in &rings {
            let keys = if self.list {
                &ring.keys
            } else {
                &ring.primary_keys
            };
            if !keys.is_empty() || ring.errors.is_empty() {
                let pool = if ring.wan {
                    "WAN".to_owned()
                } else {
                    format!("{} (LAN)", escape(&ring.datacenter))
                };
                let _ = writeln!(text, "\n{pool}:");
            }
            for (key, nodes) in keys {
                let _ = writeln!(text, "  {} [{nodes}/{}]", escape(key), ring.num_nodes);
            }
            errors.extend(ring.errors.iter().map(|e| format!("error: {e}")));
            // ruling: M13-Q6; unsu text
            errors.extend(
                ring.silent
                    .iter()
                    .map(|n| format!("error: no answer from {n}")),
            );
        }
        io.out(text.as_bytes())?;
        for error in &errors {
            io.err(error);
        }
        Ok(if errors.is_empty() {
            Exit::Ok
        } else {
            Exit::Error
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::command::tests::{agent_case, asked};
    use crate::io::Exit;

    const K1: &str = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=";
    const K2: &str = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDI=";

    /// What the recorded server answers: `keys` everywhere, the last one primary.
    fn rings(path: &str, keys: &[&str]) -> String {
        let ring = |wan: bool, n: u64| {
            let all: serde_json::Map<_, _> = keys
                .iter()
                .map(|k| ((*k).to_owned(), Value::from(n)))
                .collect();
            let primary = keys.last().expect("a key");
            json!({"WAN": wan, "Datacenter": "unsu-ref", "Segment": "", "Keys": all,
                "PrimaryKeys": {*primary: n}, "NumNodes": n})
        };
        let all = [ring(true, 3), ring(false, 4)];
        let local = usize::from(path.contains("local-only=true"));
        json!(all[local..]).to_string()
    }

    // req: CLI-001, CLI-003
    #[test]
    fn the_recorded_cases() {
        for (case, keys) in [
            ("keyring-list", &[K1][..]),
            ("keyring-list-after", &[K2]),
            ("keyring-list-local-only", &[K1]),
            ("keyring-list-primary", &[K1]),
            ("keyring-list-primary-after", &[K1, K2]),
            ("keyring-list-relay", &[K1]),
            ("keyring-list-two", &[K1, K2]),
            ("keyring-install", &[K1]),
            ("keyring-install-again", &[K1]),
            ("keyring-use", &[K1]),
            ("keyring-remove", &[K1]),
            ("keyring-remove-again", &[K1]),
            ("keyring-local-only-install", &[K1]),
            ("keyring-relay-factor", &[K1]),
            ("keyring-relay-factor-negative", &[K1]),
            ("keyring-two-actions", &[K1]),
            ("gone-keyring-install", &[K1]),
            ("gone-keyring-list", &[K1]),
            ("gone-keyring-list-primary", &[K1]),
            ("gone-keyring-remove", &[K1]),
            ("gone-keyring-use", &[K1]),
        ] {
            let change = ["install", "use", "remove"];
            let changes = change.iter().any(|c| case.contains(c));
            let (got, want) = agent_case(case, move |path| {
                (
                    200,
                    if changes {
                        String::new()
                    } else {
                        rings(path, keys)
                    },
                )
            });
            assert_eq!(got, want, "{case}");
        }
        // What was refused is shown as it came.
        for case in [
            "keyring-install-no-base64",
            "keyring-install-short",
            "keyring-off-list",
            "keyring-off-list-primary",
            "keyring-off-local-only",
            "keyring-remove-primary",
            "keyring-use-unknown",
        ] {
            let (_, want) = agent_case(case, |_| (200, "[]".to_owned()));
            let body = want
                .2
                .trim_start_matches("error: Unexpected response code: 500 (");
            let body = body
                .trim_end()
                .strip_suffix(')')
                .expect("a bracket")
                .to_owned();
            let (got, want) = agent_case(case, move |_| (500, body.clone()));
            assert_eq!(got, want, "{case}");
        }
        // The help is unsu's own.
        for case in ["keyring-none", "keyring-argument"] {
            let (got, want) = agent_case(case, |_| (200, String::new()));
            assert_eq!((got.0, &got.1), (want.0, &want.1), "{case}");
            assert!(
                got.2.ends_with("Usage: unsu keyring [options]\n"),
                "{}",
                got.2
            );
        }
    }

    // req: CLI-001 (ruling M13-Q6)
    #[test]
    fn what_is_known_is_shown() {
        let body = json!([
            {"WAN": true, "Datacenter": "dc1", "Keys": {}, "PrimaryKeys": null, "NumNodes": 2,
             "Errors": ["WAN error: no"], "Silent": []},
            {"WAN": false, "Datacenter": "dc1", "Keys": {K1: 2, K2: 2}, "PrimaryKeys": {K1: 2}, "NumNodes": 3,
             "Errors": ["dc1 (LAN) error: 2/3 nodes reported success"], "Silent": ["c1\u{1b}"]}
        ]);
        let (got, line) = asked(
            &["keyring", "-list-primary", "-local-only"],
            200,
            &body.to_string(),
        );
        let out = format!(
            "==> Gathering installed primary encryption keys...\n\ndc1 (LAN):\n  {K1} [2/3]\n"
        );
        let err = "error: WAN error: no\nerror: dc1 (LAN) error: 2/3 nodes reported success\n\
                   error: no answer from c1\\x1b\n";
        assert_eq!(got, (Exit::Error, out, err.to_owned()));
        // ruling: M13-Q10
        let want = "GET /v1/operator/keyring?local-only=true&partial= HTTP/1.1";
        assert_eq!(line, want);
    }

    // req: CLI-001, SEC-004
    #[test]
    fn each_change_has_its_method_and_no_text_has_the_key() {
        for (flag, method) in [("-install", "POST"), ("-use", "PUT"), ("-remove", "DELETE")] {
            for (status, code) in [(200, Exit::Ok), (429, Exit::Error)] {
                let (got, line) = asked(&["keyring", "-relay-factor=2", flag, K1], status, "");
                assert_eq!(got.0, code);
                assert!(!format!("{got:?}").contains(K1), "{got:?}");
                assert_eq!(
                    line,
                    format!("{method} /v1/operator/keyring?relay-factor=2 HTTP/1.1")
                );
            }
        }
        let (got, _) = asked(&["keyring", "-list", "-relay-factor=x"], 200, "[]");
        assert!(got.2.contains("parsing \"x\": invalid syntax"), "{}", got.2);
    }
}
