//! `unsu operator feature` (`agent-operations.md` §11.2; `fixtures/cli/agent/feature-*`).

use std::ffi::OsString;

use unsu_api::{Error, FeatureGate};
use unsu_structs::go::quote;

use crate::command::Run;
use crate::global::{Connection, Env};
use crate::io::{DONE, Exit, Io, Stop, go_json};
use crate::operator::number;
use crate::table::columns;

#[derive(clap::Args)]
pub(crate) struct List {
    #[command(flatten)]
    connection: Connection,
    #[command(flatten)]
    output: Output,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
pub(crate) struct Get {
    #[command(flatten)]
    connection: Connection,
    #[command(flatten)]
    output: Output,
    #[arg(value_name = "NAME")]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(
    after_help = "The value is enabled or disabled; true and false do too. Flags may also stand behind it.\n\
                  unsu keeps the gates for Consul agents in the cluster, and does nothing by them itself. \
                  First update all servers: a gate is set only if they all can apply it."
)]
pub(crate) struct Set {
    #[command(flatten)]
    connection: Connection,
    /// Set it only if this is still the policy index that `list` shows; 0 is like no such flag
    #[arg(long, value_name = "INDEX", value_parser = number)]
    cas: Option<u64>,
    #[command(flatten)]
    output: Output,
    #[arg(value_names = ["NAME", "VALUE"])]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
struct Output {
    /// pretty or json
    #[arg(long, value_name = "FORMAT", default_value = "pretty")]
    format: String,
}

impl Output {
    fn check(&self) -> Result<(), Stop> {
        if matches!(&*self.format, "pretty" | "json") {
            return Ok(());
        }
        Err(Stop::Failed(format!(
            "unknown format {} (expected pretty or json)",
            quote(&self.format)
        )))
    }

    fn of(&self, gates: &[FeatureGate]) -> Result<Vec<u8>, Stop> {
        if self.format == "json" {
            return go_json(&gates, b"  ");
        }
        let head = [
            "Name",
            "Stage",
            "Desired",
            "Effective",
            "Eligible",
            "Source",
            "Reason",
            "Min Version",
            "Policy Index",
            "Status Index",
        ];
        let mut rows = vec![head.map(str::to_owned).to_vec()];
        rows.extend(gates.iter().map(|g| {
            vec![
                g.name.clone(),
                g.stage.clone(),
                g.desired_enabled.to_string(),
                g.effective_enabled.to_string(),
                g.eligible.to_string(),
                g.source.clone(),
                g.reason.clone(),
                g.min_version.clone(),
                g.policy_index.to_string(),
                g.status_index.to_string(),
            ]
        }));
        Ok(columns(&rows).into_bytes())
    }
}

/// The arguments as text, or `why` if there are not `N`.
fn exactly<const N: usize>(given: Vec<OsString>, why: &str) -> Result<[String; N], Stop> {
    let given: Result<Vec<_>, _> = given.into_iter().map(OsString::into_string).collect();
    let given = given
        .ok()
        .and_then(|given| <[String; N]>::try_from(given).ok());
    given.ok_or_else(|| Stop::Failed(why.to_owned()))
}

impl Run for List {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let why = "This command takes no positional arguments";
        let [] = exactly(self.arguments, why)?;
        self.output.check()?;
        let client = self.connection.client(env, io)?;
        let gates = client.feature_gates(&self.connection.query()).await;
        let gates =
            gates.map_err(|e| Stop::Failed(format!("Error querying feature gates: {e}")))?;
        io.out(&self.output.of(&gates)?)?;
        Ok(Exit::Ok)
    }
}

impl Run for Get {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let [name] = exactly(self.arguments, "Exactly one feature name is required")?;
        self.output.check()?;
        let client = self.connection.client(env, io)?;
        let gate = client.feature_gate(&name, &self.connection.query()).await;
        let gate = gate.map_err(|e| {
            let hint = match e {
                Error::Status { code: 404, .. } | Error::Settings(_) => "",
                _ => {
                    "\nIf this is a new cluster, the feature-gate policy may not be initialized yet. \
                     Wait for the leader to complete reconciliation and retry."
                }
            };
            Stop::Failed(format!("Error querying feature gate: {e}{hint}"))
        })?;
        io.out(&self.output.of(&[gate])?)?;
        Ok(Exit::Ok)
    }
}

impl Run for Set {
    const FLAGS_ANYWHERE: bool = true;

    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let why = "A feature name and enabled|disabled value are required";
        let [name, value] = exactly(self.arguments, why)?;
        let enabled = match &*value {
            "enabled" | "true" => true,
            "disabled" | "false" => false,
            _ => {
                let value = quote(&value);
                return Err(Stop::Failed(format!(
                    "Invalid enabled value {value}: expected enabled, disabled, true, or false"
                )));
            }
        };
        self.output.check()?;
        let client = self.connection.client(env, io)?;
        let dc = self.connection.query().dc;
        let cas = self.cas.unwrap_or_default();
        let done = client.feature_gate_set(&name, enabled, cas, dc.as_deref());
        let done = done.await;
        let done = done.map_err(|e| Stop::write("Error updating feature gate", &e))?;
        if !done.applied {
            return Err(Stop::Failed(format!(
                "Feature gate was not updated because policy index {cas} did not match"
            )));
        }
        let text = self.output.of(&[done.feature])?;
        let text = String::from_utf8_lossy(&text);
        io.written(text.trim_end_matches('\n'), DONE);
        Ok(Exit::Ok)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::command::tests::{agent_case, asked};
    use crate::io::Exit;

    fn gate(name: &str, set: Option<bool>) -> Value {
        let description = if name == "localized-dns" {
            "Add inline virtual DNS and egress recursor DNS listeners to connect-proxy sidecars"
        } else {
            "Compose API Gateway HTTPRoutes with upstream routing policy"
        };
        let (source, reason) = match set {
            None => ("registry-default", "default-disabled"),
            Some(true) => ("operator", "operator-enabled"),
            Some(false) => ("operator", "operator-disabled"),
        };
        let mut gate = json!({"Source": source, "Reason": reason, "Name": name,
                              "Description": description});
        for (key, text) in [
            ("Owner", "proxycfg"),
            ("Stage", "experimental"),
            ("BeforeMinimumVersion", "disabled"),
            ("MinVersion", "2.1.0"),
        ] {
            gate[key] = text.into();
        }
        for key in ["DesiredEnabled", "EffectiveEnabled"] {
            gate[key] = set.unwrap_or_default().into();
        }
        for key in ["PolicyIndex", "StatusIndex"] {
            gate[key] = 77.into();
        }
        gate["Eligible"] = true.into();
        gate["DefaultEnabled"] = false.into();
        gate
    }

    // req: CLI-001, CLI-003
    #[test]
    fn the_recorded_cases() {
        let unknown = "rpc error making call: unknown feature gate \"nope\"";
        let list = |set| {
            json!([
                gate("api-gateway-upstream-routing", None),
                gate("localized-dns", set)
            ])
        };
        let set =
            |applied: bool, to| json!({"Applied": applied, "Feature": gate("localized-dns", to)});
        for (case, status, body) in [
            ("feature-list", 200, list(None)),
            ("feature-list-json", 200, list(None)),
            ("feature-list-after", 200, list(Some(false))),
            ("feature-list-argument", 200, Value::Null),
            ("feature-list-bad-format", 200, Value::Null),
            (
                "feature-list-other-datacenter",
                500,
                "rpc error making call: No path to datacenter".into(),
            ),
            ("feature-get", 200, gate("localized-dns", None)),
            ("feature-get-json-before", 200, gate("localized-dns", None)),
            ("feature-get-json", 200, Value::Null),
            ("feature-get-after", 200, gate("localized-dns", Some(true))),
            ("feature-get-none", 200, Value::Null),
            ("feature-get-unknown", 404, unknown.into()),
            ("feature-set", 200, set(true, Some(true))),
            ("feature-set-same", 200, set(true, Some(true))),
            ("feature-set-true-json", 200, set(true, Some(true))),
            ("feature-set-false", 200, set(true, Some(false))),
            ("feature-set-cas-stale", 200, set(false, Some(true))),
            ("feature-set-bad-value", 200, Value::Null),
            ("feature-set-none", 200, Value::Null),
            ("feature-set-no-value", 200, Value::Null),
            ("feature-set-unknown", 404, unknown.into()),
            ("gone-operator-feature-list", 0, Value::Null),
            ("gone-operator-feature-get-x", 0, Value::Null),
            ("gone-operator-feature-set-x-enabled", 0, Value::Null),
        ] {
            let body = match body {
                Value::String(text) => text,
                body => body.to_string(),
            };
            let (mut got, want) = agent_case(case, move |_| (status, body.clone()));
            got.1 = got.1.replace("77", "<n>");
            // The recorder put `<n>` in place of the numbers, and of the blanks behind them.
            let plain = |text: &str| {
                let lines = text
                    .lines()
                    .map(|l| l.replace("<n>            <n>", "<n>  <n>"));
                lines.collect::<Vec<_>>()
            };
            assert_eq!(plain(&got.1), plain(&want.1), "{case}");
            assert_eq!((got.0, got.2), (want.0, want.2), "{case}");
        }
    }

    // req: CLI-001
    #[test]
    fn a_set_sends_what_was_given() {
        let body = json!({"Applied": true, "Feature": gate("localized-dns", Some(true))});
        let line = |args: &[&str]| {
            let args = [&["operator", "feature", "set"], args].concat();
            let ((exit, _, err), line) = asked(&args, 200, &body.to_string());
            assert_eq!((exit, &*err), (Exit::Ok, ""), "{args:?}");
            line
        };
        let want = "PUT /v1/operator/feature/localized-dns?cas=5 HTTP/1.1";
        for args in [
            &["-cas=5", "localized-dns", "enabled"][..],
            &["localized-dns", "-cas", "5", "enabled"],
            &["localized-dns", "enabled", "-cas=5", "-format=json"],
        ] {
            assert_eq!(line(args), want, "{args:?}");
        }
        let plain = "PUT /v1/operator/feature/localized-dns HTTP/1.1";
        for args in [
            &["localized-dns", "true"][..],
            &["localized-dns", "true", "-cas=0"],
        ] {
            assert_eq!(line(args), plain);
        }
        // Behind `--` there are no flags.
        let args = [
            "operator",
            "feature",
            "set",
            "--",
            "localized-dns",
            "true",
            "-cas=5",
        ];
        let ((exit, _, _), line) = asked(&args, 200, "");
        assert_eq!((exit, &*line), (Exit::Error, ""));
    }
}
