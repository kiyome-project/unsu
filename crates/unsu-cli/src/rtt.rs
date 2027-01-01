//! `unsu rtt` (agent-operations.md §2): the distance of gossip.md §15.2 between two coordinates.

use std::ffi::OsString;

use clap::ArgAction;
use unsu_api::{Query, escape};
use unsu_structs::CoordinateCoordinate;

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Env, Short};
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "NODE is a name as `members` shows it, or with -wan as `members -wan` does: \
                  NAME.DATACENTER. Without a second one it is the agent that answers. It is an estimate \
                  from the coordinates that the agents keep: nothing is measured now."
)]
pub(crate) struct Rtt {
    #[command(flatten)]
    short: Short,
    /// Between servers, also of other datacenters, by their coordinates in the WAN pool
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    wan: bool,
    #[arg(value_name = "NODE")]
    nodes: Vec<OsString>,
}

impl Run for Rtt {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let names = self.nodes.iter().map(|n| n.to_string_lossy().into_owned());
        let mut names: Vec<_> = names.collect();
        if !(1..=2).contains(&names.len()) {
            // The second line is unsu text.
            let why = "One or two node names must be specified\n\n\
                       Usage: unsu rtt [options] NODE [NODE]";
            return Err(Stop::Failed(why.to_owned()));
        }
        // A datacenter has no dot in its name, a node can have one.
        let split = |name: &str| {
            let parts = name.rsplit_once('.');
            parts.map(|(node, dc)| (node.to_owned(), dc.to_owned()))
        };
        if self.wan && names.iter().any(|n| split(n).is_none()) {
            let why = "Node names must be specified as <node name>.<datacenter> with -wan";
            return Err(Stop::Failed(why.to_owned()));
        }
        let client = self.short.client(env, io)?;
        if names.len() == 1 {
            let agent = client.agent_self().await;
            let agent =
                agent.map_err(|e| Stop::Failed(format!("Unable to look up agent info: {e}")))?;
            let config = agent.config;
            names.push(if self.wan {
                format!("{}.{}", config.node_name, config.datacenter)
            } else {
                config.node_name
            });
        }
        let failed = |e| Stop::Failed(format!("Error getting coordinates: {e}"));
        let find = |name: &String, all: &[unsu_structs::Coordinate], node: &str| {
            let found = all.iter().find(|c| c.node == node);
            let found = found.and_then(|c| c.coord.as_deref().cloned());
            found.ok_or_else(|| name.clone())
        };
        let found: Result<Vec<_>, String> = if self.wan {
            let all = client.coordinate_datacenters().await.map_err(failed)?;
            let found = names.iter().map(|name| {
                let (node, dc) = split(name).ok_or_else(|| name.clone())?;
                let of = all.iter().filter(|d| d.datacenter == dc);
                let of: Vec<_> = of
                    .flat_map(|d| d.coordinates.iter().flatten().cloned())
                    .collect();
                find(name, &of, &node)
            });
            // `rtt-wan-one-client`: the first one is named, also if the second has none.
            let found: Result<Vec<_>, String> = found.collect();
            found.map_err(|_| names.first().cloned().unwrap_or_default())
        } else {
            let all = client
                .coordinate_nodes(&Query::default())
                .await
                .map_err(failed)?;
            names.iter().map(|name| find(name, &all, name)).collect()
        };
        let found = found.map_err(|name| {
            let name = escape(&name);
            Stop::Failed(format!("Could not find a coordinate for node \"{name}\""))
        })?;
        let ([a, b], [from, to]) = (&*found, &*names) else {
            return Ok(Exit::Error);
        };
        let Some(nanos) = distance(a, b) else {
            // unsu text
            let why = "The coordinates of the two nodes do not fit together";
            return Err(Stop::Failed(why.to_owned()));
        };
        let (from, to) = (escape(from), escape(to));
        let pool = if self.wan { "WAN" } else { "LAN" };
        // The recorder masked the number: its three decimals are unsu's.
        let (whole, rest) = (nanos / 1_000_000, nanos % 1_000_000 / 1000);
        let line = format!(
            "Estimated {from} <-> {to} rtt: {whole}.{rest:03} ms (using {pool} coordinates)\n"
        );
        io.out(line.as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// The nanoseconds between `a` and `b` (gossip.md §15.2); `None` if they have not the same number of
/// dimensions. Any agent can write a coordinate, so the numbers may be of any size.
fn distance(a: &CoordinateCoordinate, b: &CoordinateCoordinate) -> Option<u64> {
    let (x, y) = (a.vec.as_deref()?, b.vec.as_deref()?);
    if x.len() != y.len() {
        return None;
    }
    let apart = x
        .iter()
        .zip(y)
        .fold(0.0_f64, |sum, (x, y)| sum.hypot(x - y));
    let raw = apart + a.height + b.height;
    let adjusted = raw + a.adjustment + b.adjustment;
    let seconds = if adjusted > 0.0 { adjusted } else { raw };
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "it ends at the limits, and NaN is 0"
    )]
    let nanos = (seconds * 1e9) as u64;
    Some(nanos)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::command::tests::{agent_case, asked, unsu};

    fn at(vec: &[f64], adjustment: f64, height: f64) -> CoordinateCoordinate {
        CoordinateCoordinate {
            adjustment,
            error: 0.1,
            height,
            vec: Some(vec.to_vec()),
        }
    }

    // req: CLI-001 (gossip.md §15.2)
    #[test]
    fn the_distance() {
        let (a, b) = (at(&[0.003, 0.0], 0.0, 0.001), at(&[0.0, 0.004], 0.0, 0.002));
        assert_eq!(distance(&a, &b), Some(8_000_000));
        let near = at(&[0.0, 0.004], -0.001, 0.002);
        assert_eq!(distance(&a, &near), Some(7_000_000));
        // An adjustment never makes it nothing.
        let far = at(&[0.0, 0.004], -0.009, 0.002);
        assert_eq!(distance(&a, &far), Some(8_000_000));
        assert_eq!(distance(&a, &at(&[0.0], 0.0, 0.0)), None);
        assert_eq!(distance(&a, &CoordinateCoordinate::default()), None);
    }

    // req: CLI-001 (M13 plan, Task 3)
    #[test]
    fn rtt_of_huge_coordinates_is_no_nan() {
        let huge = at(&[f64::MAX, -f64::MAX], f64::MAX, f64::MAX);
        let low = at(&[-f64::MAX, f64::MAX], -f64::MAX, -f64::MAX);
        for (a, b) in [(&huge, &huge), (&huge, &low), (&low, &low)] {
            assert!(distance(a, b).is_some());
        }
        let coord =
            json!({"Vec": [1e308, -1e308], "Error": 1, "Adjustment": 1e308, "Height": 1e308});
        let all = json!([{"Node": "a", "Coord": coord}]).to_string();
        let ((exit, out, err), line) = asked(&["rtt", "a", "a"], 200, &all);
        let want = "Estimated a <-> a rtt: 18446744073709.551 ms (using LAN coordinates)\n";
        assert_eq!((exit, &*out, &*err), (Exit::Ok, want, ""));
        assert_eq!(line, "GET /v1/coordinate/nodes HTTP/1.1");
    }

    /// What the cluster of the recording answered, as far as `rtt` looks at it.
    fn agent(path: &str) -> Value {
        let coord = |node: &str| {
            json!({"Node": node, "Segment": "",
                   "Coord": {"Vec": [0.0], "Error": 1.5, "Adjustment": 0.0, "Height": 0.0003}})
        };
        let servers = ["server-1", "server-2", "server-3"].map(coord);
        match path {
            "/v1/agent/self" => {
                json!({"Config": {"NodeName": "client-1", "Datacenter": "unsu-ref"}})
            }
            "/v1/coordinate/nodes" => {
                json!([coord("client-1"), servers[0], servers[1], servers[2]])
            }
            "/v1/coordinate/datacenters" => {
                json!([{"Datacenter": "unsu-ref", "AreaID": "wan", "Coordinates": servers}])
            }
            _ => panic!("{path}"),
        }
    }

    // req: CLI-001, CLI-002, CLI-003
    #[test]
    fn as_recorded() {
        for case in [
            "rtt-none",
            "rtt-one",
            "rtt-same",
            "rtt-three",
            "rtt-two",
            "rtt-unknown",
            "rtt-unknown-second",
            "rtt-wan",
            "rtt-wan-no-datacenter",
            "rtt-wan-one-client",
            "rtt-wan-unknown",
            "gone-rtt-x",
            "gone-rtt-x-y",
            "gone-rtt-wan-x.a-y.b",
        ] {
            let (mut got, mut want) = agent_case(case, |path| (200, agent(path).to_string()));
            got.1 = got.1.replace("0.600 ms", "<n> ms");
            if matches!(case, "rtt-none" | "rtt-three") {
                // Help is unsu's own text (CLI-004).
                for err in [&mut got.2, &mut want.2] {
                    let usage = err.find("\n\nUsage: ").expect("a usage");
                    err.truncate(usage);
                }
            }
            assert_eq!(got, want, "{case}");
        }
        // Nobody answers for two that do not fit together.
        let all = r#"[{"Node":"a","Coord":{"Vec":[1]}},{"Node":"b","Coord":{"Vec":[]}}]"#;
        let (got, _) = asked(&["rtt", "a", "b"], 200, all);
        let why = "The coordinates of the two nodes do not fit together\n";
        assert_eq!(got, (Exit::Error, String::new(), why.to_owned()));
        assert_eq!(unsu(&["rtt", "", "b"]).0, Exit::Error);
    }
}
