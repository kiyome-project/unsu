//! `unsu members` (cli.md §6.1; ruling M7-Q21).

use std::cmp::Reverse;
use std::ffi::OsString;
use std::net::IpAddr;

use clap::ArgAction;
use regex::Regex;
use unsu_structs::AgentMember;

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Env, Short, enterprise};
use crate::io::{Exit, Io, Stop};
use crate::table::columns;

#[derive(clap::Args)]
pub(crate) struct Members {
    #[command(flatten)]
    short: Short,
    /// Show all tags of each member
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    detailed: bool,
    /// Only the members that this expression lets through, as `Name == "s1"`; the agent reads it
    #[arg(long, value_name = "EXPRESSION")]
    filter: Option<String>,
    #[arg(long, hide = true)]
    partition: Option<String>,
    #[arg(long, hide = true)]
    segment: Option<String>,
    /// Only the members in whose status this regular expression is found; the status is alive,
    /// leaving, left or failed
    #[arg(long, value_name = "REGEXP")]
    status: Option<String>,
    /// The servers of all datacenters that this one knows; a client agent knows none
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    wan: bool,
    // Consul does not look at them (cli.md §4).
    #[arg(hide = true)]
    _ignored: Vec<OsString>,
}

impl Run for Members {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        enterprise("partition", self.partition.as_deref())?;
        // `_all` is the default of Consul (ruling M7-Q8).
        enterprise("segment", self.segment.as_deref().filter(|s| *s != "_all"))?;
        let status = self.status.unwrap_or_default();
        let status = Regex::new(&status).map_err(|e| {
            let why = regexp_error(&status, &e);
            Stop::Failed(format!("Failed to compile status regexp: {why}"))
        })?;
        let filter = self.filter.as_deref().filter(|f| !f.is_empty());
        let client = self.short.client(env, io)?;
        let mut all = client
            .agent_members(self.wan, None, filter)
            .await
            .map_err(|e| Stop::Failed(format!("Error retrieving members: {e}")))?;
        all.retain(|m| status.is_match(&status_text(m.status)));
        if all.is_empty() {
            return Ok(Exit::NoMatch);
        }
        // `fixtures/cli/more/f11-tables.txt`
        all.sort_by(|a, b| (Reverse(is_server(a)), &a.name).cmp(&(Reverse(is_server(b)), &b.name)));
        let head: &[&str] = if self.detailed {
            &["Node", "Address", "Status", "Tags"]
        } else {
            &[
                "Node",
                "Address",
                "Status",
                "Type",
                "Build",
                "Protocol",
                "DC",
                "Partition",
                "Segment",
            ]
        };
        let row = if self.detailed { detailed } else { short };
        let mut rows = vec![head.iter().map(|h| (*h).to_owned()).collect()];
        rows.extend(all.iter().map(row));
        io.out(columns(&rows).as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// `e` in Go's words where they were recorded, else in those of the parser, in one line.
fn regexp_error(regexp: &str, e: &regex::Error) -> String {
    let text = e.to_string();
    let last = text.lines().last().unwrap_or_default();
    let why = match last.trim_start_matches("error: ") {
        "unclosed group" => "missing closing )",
        why => why,
    };
    format!("error parsing regexp: {why}: `{regexp}`")
}

/// gossip.md §13.1
fn status_text(status: i64) -> String {
    let known = match status {
        0 => "none",
        1 => "alive",
        2 => "leaving",
        3 => "left",
        4 => "failed",
        // unsu text
        other => return format!("unknown({other})"),
    };
    known.to_owned()
}

fn tag<'a>(m: &'a AgentMember, name: &str) -> &'a str {
    let tags = m.tags.as_ref();
    tags.and_then(|t| t.get(name)).map_or("", String::as_str)
}

fn is_server(m: &AgentMember) -> bool {
    tag(m, "role") == "consul"
}

fn segment(m: &AgentMember) -> &str {
    match tag(m, "segment") {
        _ if is_server(m) => "<all>",
        "" => "<default>",
        segment => segment,
    }
}

/// An empty tag is that of a version without partitions.
fn partition(m: &AgentMember) -> &str {
    match tag(m, "ap") {
        "" => "default",
        partition => partition,
    }
}

fn address(m: &AgentMember) -> String {
    match m.addr.parse::<IpAddr>() {
        Ok(IpAddr::V6(ip)) => format!("[{ip}]:{}", m.port),
        _ => format!("{}:{}", m.addr, m.port),
    }
}

fn short(m: &AgentMember) -> Vec<String> {
    let kind = match tag(m, "role") {
        "consul" => "server",
        "node" => "client",
        _ => "unknown",
    };
    // `2.1.1:294ca169`
    let build = tag(m, "build").split(':').next().unwrap_or_default();
    vec![
        m.name.clone(),
        address(m),
        status_text(m.status),
        kind.to_owned(),
        build.to_owned(),
        m.protocol_cur.to_string(),
        tag(m, "dc").to_owned(),
        partition(m).to_owned(),
        segment(m).to_owned(),
    ]
}

fn detailed(m: &AgentMember) -> Vec<String> {
    let own = [("ap", partition(m)), ("segment", segment(m))];
    let tags = m
        .tags
        .iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), v.as_str()));
    let mut tags: Vec<_> = tags
        .filter(|(name, _)| !matches!(*name, "ap" | "segment"))
        .chain(own)
        .collect();
    tags.sort_unstable();
    let tags: Vec<String> = tags.iter().map(|(k, v)| format!("{k}={v}")).collect();
    vec![
        m.name.clone(),
        address(m),
        status_text(m.status),
        tags.join(","),
    ]
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::command::tests::{asked, golden};
    use crate::io::Exit;

    /// A member as the agent gives it.
    fn member(name: &str, address: &str, status: i64, tags: &Value) -> Value {
        let (addr, port) = address.rsplit_once(':').expect("a port");
        let port: u16 = port.parse().expect("a port");
        json!({
            "Name": name, "Addr": addr, "Port": port, "Status": status, "Tags": tags,
            "ProtocolMin": 1, "ProtocolMax": 5, "ProtocolCur": 2,
            "DelegateMin": 2, "DelegateMax": 5, "DelegateCur": 4,
        })
    }

    /// The members of `members-detailed`, in another order. The agent gives no `ap`, and an empty
    /// `segment` (`fixtures/wire/gossip/`).
    fn recorded() -> String {
        let table = golden("members-detailed.stdout");
        let rows = table.lines().rev().map(|line| {
            let [name, address, _, tags] = line.split_whitespace().collect::<Vec<_>>()[..] else {
                panic!("{line}");
            };
            let tags = tags.split(',').filter_map(|t| t.split_once('='));
            let tags = tags.filter(|(k, _)| *k != "ap");
            let tags =
                tags.map(|(k, v)| (k.to_owned(), json!(if k == "segment" { "" } else { v })));
            member(name, address, 1, &Value::Object(tags.collect()))
        });
        // Without the head, which is the last one now.
        Value::Array(rows.take(4).collect()).to_string()
    }

    fn ok(out: &str) -> (Exit, String, String) {
        (Exit::Ok, out.to_owned(), String::new())
    }

    // req: CLI-001, CLI-003
    #[test]
    fn recorded_tables() {
        // The recorded rows are sorted by name; `f11-tables.txt` has the servers first.
        let servers_first = |text: String| {
            let mut lines: Vec<&str> = text.lines().collect();
            let client = lines.remove(1);
            lines.push(client);
            lines.join("\n") + "\n"
        };
        for (args, case) in [
            (&["members"][..], "members"),
            (&["members", "-detailed"], "members-detailed"),
            (&["members", "-status=alive"], "members-status-alive"),
            // It does not look at an argument (cli.md §4).
            (&["members", "-segment=_all", "x"], "members"),
        ] {
            let (got, _) = asked(args, 200, &recorded());
            assert_eq!(got, ok(&servers_first(golden(&format!("{case}.stdout")))));
        }
    }

    // req: CLI-001, CLI-003 (`fixtures/cli/more/f11-tables.txt`)
    #[test]
    fn order_and_odd_members() {
        let tags = |role: &str| json!({"role": role, "dc": "m7", "build": "2.1.1:294ca169"});
        let all = json!([
            member("alpha", "127.0.0.62:8301", 4, &tags("node")),
            member("sb", "::1:8301", 1, &tags("consul")),
            member("Mid", "127.0.0.63:8301", 3, &tags("node")),
            member("sa", "127.0.0.52:8301", 2, &tags("consul")),
            member("odd\u{1b}[2J", "127.0.0.1:1", 9, &Value::Null),
        ]);
        let all = all.to_string();
        let (got, _) = asked(&["members"], 200, &all);
        let want = "\
Node        Address          Status      Type     Build  Protocol  DC  Partition  Segment
sa          127.0.0.52:8301  leaving     server   2.1.1  2         m7  default    <all>
sb          [::1]:8301       alive       server   2.1.1  2         m7  default    <all>
Mid         127.0.0.63:8301  left        client   2.1.1  2         m7  default    <default>
alpha       127.0.0.62:8301  failed      client   2.1.1  2         m7  default    <default>
odd\\x1b[2J  127.0.0.1:1      unknown(9)  unknown         2             default    <default>
";
        assert_eq!(got, ok(want));
        let names = |status: &str| {
            let (got, _) = asked(&["members", status], 200, &all);
            let names = got.1.lines().skip(1).filter_map(|l| l.split(' ').next());
            (got.0, names.collect::<Vec<_>>().join(" "))
        };
        // Searched, not anchored.
        assert_eq!(names("-status=ail"), (Exit::Ok, "alpha".to_owned()));
        let two = "Mid alpha".to_owned();
        assert_eq!(names("-status=left|failed"), (Exit::Ok, two));
        assert_eq!(names("-status=").1.split(' ').count(), 5);
        for none in ["-status=^ail", "-status=ALIVE", "-status=nothing"] {
            assert_eq!(names(none), (Exit::NoMatch, String::new()));
        }
    }

    // req: CLI-001
    #[test]
    fn what_is_asked() {
        for (args, want) in [
            (&["members"][..], "GET /v1/agent/members HTTP/1.1"),
            (&["members", "-wan"], "GET /v1/agent/members?wan=1 HTTP/1.1"),
            (
                &["members", "-filter=Name == a"],
                "GET /v1/agent/members?filter=Name+%3D%3D+a HTTP/1.1",
            ),
        ] {
            // Silence and 2, as recorded in `members-wan`.
            let (got, line) = asked(args, 200, "null");
            assert_eq!(got, (Exit::NoMatch, String::new(), String::new()));
            assert_eq!(line, want);
        }
        let (got, _) = asked(&["members"], 500, "no");
        let want = "Error retrieving members: Unexpected response code: 500 (no)\n";
        assert_eq!(got, (Exit::Error, String::new(), want.to_owned()));
        // Before anything is asked.
        for (status, want) in [
            ("-status=(", "missing closing ): `(`"),
            ("-status=a**{", "`a**{`"),
        ] {
            let (got, line) = asked(&["members", status], 200, "null");
            assert_eq!((got.0, &*line), (Exit::Error, ""));
            let start = "Failed to compile status regexp: error parsing regexp: ";
            assert!(
                got.2.starts_with(start) && got.2.trim_end().ends_with(want),
                "{}",
                got.2
            );
        }
    }
}
