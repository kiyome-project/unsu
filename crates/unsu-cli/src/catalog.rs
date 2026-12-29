//! `unsu catalog` (cli.md §6.2; ruling M7-Q21).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ffi::OsString;
use std::fmt::Display;

use clap::ArgAction;
use unsu_api::{Query, escape};
use unsu_structs::Node;

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Connection, Env, enterprise};
use crate::io::{Exit, Io, Stop};
use crate::table::columns;

#[derive(clap::Args)]
pub(crate) struct Datacenters {
    #[command(flatten)]
    connection: Connection,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
pub(crate) struct Nodes {
    #[command(flatten)]
    connection: Connection,
    /// Show the whole ID, the tagged addresses and the metadata
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    detailed: bool,
    /// Only the nodes that this expression lets through, as `Node == "n1"`; the agent reads it
    #[arg(long, value_name = "EXPRESSION")]
    filter: Option<String>,
    /// The nodes nearest to this one first, by round trip time; `_agent` is the agent that is asked
    #[arg(long, value_name = "NODE")]
    near: Option<String>,
    /// Only nodes with this metadata; repeatable
    #[arg(long, value_name = "KEY=VALUE")]
    node_meta: Vec<String>,
    #[arg(long, hide = true)]
    partition: Option<String>,
    /// Only nodes with an instance of this service
    #[arg(long, value_name = "NAME")]
    service: Option<String>,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
pub(crate) struct Services {
    #[command(flatten)]
    connection: Connection,
    #[arg(long, hide = true)]
    namespace: Option<String>,
    /// Only the services of this node
    #[arg(long, value_name = "ID_OR_NAME")]
    node: Option<String>,
    /// Only services on nodes with this metadata; repeatable
    #[arg(long, value_name = "KEY=VALUE")]
    node_meta: Vec<String>,
    #[arg(long, hide = true)]
    partition: Option<String>,
    /// Show the tags that the instances of each service have, all together
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    tags: bool,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

impl Run for Datacenters {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        no_arguments(&self.arguments)?;
        let client = self.connection.client(env, io)?;
        let all = client.catalog_datacenters(&self.connection.query()).await;
        for name in all.map_err(|e| listing("datacenters", &e))? {
            io.out(format!("{}\n", escape(&name)).as_bytes())?;
        }
        Ok(Exit::Ok)
    }
}

impl Run for Nodes {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        enterprise("partition", self.partition.as_deref())?;
        no_arguments(&self.arguments)?;
        let given = |text: Option<String>| text.filter(|t| !t.is_empty());
        let query = Query {
            near: given(self.near),
            filter: given(self.filter),
            node_meta: pairs(&self.node_meta)?,
            ..self.connection.query()
        };
        let client = self.connection.client(env, io)?;
        let failed = |e| listing("nodes", &e);
        let all = if let Some(service) = given(self.service) {
            let all = client.catalog_service(&service, &query).await;
            let mut seen = HashSet::new();
            all.map_err(failed)?
                .into_iter()
                // A node can have many instances. A service from a cluster peer has a node of its own.
                .filter(|s| seen.insert((s.node.clone(), s.peer_name.clone())))
                .map(|s| Node {
                    node: s.node,
                    id: s.id,
                    address: s.address,
                    datacenter: s.datacenter,
                    tagged_addresses: s.tagged_addresses,
                    meta: s.node_meta,
                    ..Node::default()
                })
                .collect()
        } else {
            client.catalog_nodes(&query).await.map_err(failed)?
        };
        if all.is_empty() {
            io.err("No nodes match the given query - try expanding your search.");
            return Ok(Exit::Ok);
        }
        let mut head = vec!["Node", "ID", "Address", "DC"];
        if self.detailed {
            head.extend(["TaggedAddresses", "Meta"]);
        }
        let mut rows = vec![head.into_iter().map(str::to_owned).collect()];
        rows.extend(all.into_iter().map(|n| {
            if self.detailed {
                let (tagged, meta) = (listed(n.tagged_addresses), listed(n.meta));
                vec![n.node, n.id, n.address, n.datacenter, tagged, meta]
            } else {
                let id = n.id.chars().take(8).collect();
                vec![n.node, id, n.address, n.datacenter]
            }
        }));
        io.out(columns(&rows).as_bytes())?;
        Ok(Exit::Ok)
    }
}

impl Run for Services {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        enterprise("namespace", self.namespace.as_deref())?;
        enterprise("partition", self.partition.as_deref())?;
        no_arguments(&self.arguments)?;
        let query = Query {
            node_meta: pairs(&self.node_meta)?,
            ..self.connection.query()
        };
        let client = self.connection.client(env, io)?;
        // By name, each with the tags of all its instances.
        let mut all = BTreeMap::<String, BTreeSet<String>>::new();
        if let Some(node) = self.node.filter(|n| !n.is_empty()) {
            let found = client.catalog_node(&node, &query).await;
            let found = found.map_err(|e| listing("services for node", &e))?;
            let found = found.and_then(|n| n.services).unwrap_or_default();
            for service in found.into_values().flatten() {
                let tags = service.tags.unwrap_or_default();
                all.entry(service.service).or_default().extend(tags);
            }
        } else {
            let found = client.catalog_services(&query).await;
            let found = found.map_err(|e| listing("services", &e))?;
            for (name, tags) in found.unwrap_or_default() {
                all.entry(name).or_default().extend(tags);
            }
        }
        if all.is_empty() {
            io.err("No services match the given query - try expanding your search.");
            return Ok(Exit::Ok);
        }
        // `catalog-services-tags`: without a single tag there is no second column.
        let tags = self.tags && all.values().any(|tags| !tags.is_empty());
        let rows: Vec<_> = all
            .into_iter()
            .map(|(name, of_name)| {
                if tags {
                    let of_name: Vec<String> = of_name.into_iter().collect();
                    // `f11-tables.txt`: six blanks between these columns, `columns` gives two.
                    vec![format!("{name}    "), of_name.join(",")]
                } else {
                    vec![name]
                }
            })
            .collect();
        io.out(columns(&rows).as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// cli.md §4.1
fn listing(what: &str, e: &impl Display) -> Stop {
    Stop::Failed(format!("Error listing {what}: {e}"))
}

/// cli.md §4
/// Refuses arguments that no command would look at.
pub(crate) fn no_arguments(given: &[OsString]) -> Result<(), Stop> {
    match given.len() {
        0 => Ok(()),
        n => Err(Stop::Failed(format!(
            "Too many arguments (expected 0, got {n})"
        ))),
    }
}

/// The values of `-node-meta`.
fn pairs(given: &[String]) -> Result<Vec<(String, String)>, Stop> {
    let given = given.iter().filter(|text| !text.is_empty());
    let pair = |text: &String| match text.split_once('=') {
        Some((key, value)) => Ok((key.to_owned(), value.to_owned())),
        // unsu text
        None => Err(Stop::Failed(format!("-node-meta needs KEY=VALUE: {text}"))),
    };
    given.map(pair).collect()
}

/// `a=1, b=2`, by name.
fn listed(map: Option<impl IntoIterator<Item = (String, String)>>) -> String {
    let map: BTreeMap<_, _> = map.into_iter().flatten().collect();
    let all: Vec<String> = map.iter().map(|(k, v)| format!("{k}={v}")).collect();
    all.join(", ")
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::command::tests::{asked, golden};
    use crate::io::Exit;

    fn ok(out: &str) -> (Exit, String, String) {
        (Exit::Ok, out.to_owned(), String::new())
    }

    /// `a=1, b=2` as an object.
    fn pairs(text: &str) -> Value {
        let pairs = text.split(", ").filter_map(|p| p.split_once('='));
        Value::Object(pairs.map(|(k, v)| (k.to_owned(), json!(v))).collect())
    }

    /// The nodes of `catalog-nodes-detailed`, each with a further field `extra`.
    fn recorded(meta: &str, extra: &Value) -> Value {
        let table = golden("catalog-nodes-detailed.stdout");
        let rows = table.lines().skip(1).map(|line| {
            let cells: Vec<_> = line.split("  ").filter(|c| !c.is_empty()).collect();
            let [node, id, address, dc, tagged, of_node] = cells[..] else {
                panic!("{line}");
            };
            let mut node = json!({
                "Node": node, "ID": id, "Address": address, "Datacenter": dc,
                "TaggedAddresses": pairs(tagged),
            });
            node[meta] = pairs(of_node);
            node["ServiceTags"] = extra.clone();
            node
        });
        Value::Array(rows.collect())
    }

    // req: CLI-001, CLI-003
    #[test]
    fn nodes() {
        let all = recorded("Meta", &Value::Null).to_string();
        for (args, case, want) in [
            (&["catalog", "nodes"][..], "catalog-nodes", ""),
            (
                &["catalog", "nodes", "-detailed"],
                "catalog-nodes-detailed",
                "",
            ),
            (
                &[
                    "catalog",
                    "nodes",
                    "-near=_agent",
                    "-node-meta=a=b",
                    "-node-meta",
                    "c=d=e",
                ],
                "catalog-nodes-near",
                "?near=_agent&node-meta=a%3Ab&node-meta=c%3Ad%3De",
            ),
            (
                &[
                    "catalog",
                    "nodes",
                    "-filter=Node == a",
                    "-datacenter=d",
                    "-stale",
                ],
                "catalog-nodes",
                "?dc=d&filter=Node+%3D%3D+a&stale=",
            ),
        ] {
            let (got, line) = asked(args, 200, &all);
            assert_eq!(got, ok(&golden(&format!("{case}.stdout"))));
            assert_eq!(line, format!("GET /v1/catalog/nodes{want} HTTP/1.1"));
        }
        for (args, body) in [
            (&["catalog", "nodes"][..], "[]"),
            (&["catalog", "nodes", "-service=nosvc"], "null"),
        ] {
            let (got, _) = asked(args, 200, body);
            let want = golden("catalog-nodes-nomatch.stderr");
            assert_eq!(got, (Exit::Ok, String::new(), want));
        }
    }

    // req: CLI-001, CLI-003
    #[test]
    fn nodes_of_a_service() {
        // Two instances on each node are one row (unsu's choice).
        let mut all = recorded("NodeMeta", &json!(["a"]));
        let more = recorded("NodeMeta", &json!(["b"]));
        let (Some(rows), Some(more)) = (all.as_array_mut(), more.as_array()) else {
            panic!("lists");
        };
        rows.extend(more.clone());
        let all = all.to_string();
        for case in ["catalog-nodes", "catalog-nodes-detailed"] {
            let detailed = format!("-detailed={}", case.ends_with("detailed"));
            let args = ["catalog", "nodes", &detailed, "-service=a/b"];
            let (got, line) = asked(&args, 200, &all);
            assert_eq!(got, ok(&golden(&format!("{case}.stdout"))));
            assert_eq!(line, "GET /v1/catalog/service/a%2Fb HTTP/1.1");
        }
    }

    // req: CLI-001
    #[test]
    fn odd_nodes() {
        let all = json!([
            {"Node": "a\u{1b}", "ID": "1234", "Address": "x", "Datacenter": "d"},
            {"Node": "b", "ID": "ä\u{20ac}345678-0000", "Address": "y", "Datacenter": "d",
             "TaggedAddresses": {"wan": "2", "lan": "1"}, "Meta": {}},
        ]);
        let all = all.to_string();
        let want = "Node   ID        Address  DC\na\\x1b  1234      x        d\nb      ä\u{20ac}345678  y        d\n";
        assert_eq!(asked(&["catalog", "nodes"], 200, &all).0, ok(want));
        let (got, _) = asked(&["catalog", "nodes", "-detailed"], 200, &all);
        let last = got.1.lines().last().unwrap_or_default();
        assert!(last.contains("  lan=1, wan=2  "), "{last}");
        // Consul has no text for this.
        let (got, _) = asked(&["catalog", "nodes", "-node-meta=a"], 200, "[]");
        assert_eq!(got.0, Exit::Error);
    }

    // req: CLI-001, CLI-003
    #[test]
    fn services() {
        let plain = json!({"consul": []}).to_string();
        let tagged = json!({"web": ["b", "a", "b"], "consul": [], "fweb": ["f"]}).to_string();
        for (args, body, case) in [
            (&["catalog", "services"][..], &plain, "catalog-services"),
            (
                &["catalog", "services", "-tags"],
                &plain,
                "catalog-services-tags",
            ),
            (
                &["catalog", "services", "-tags"],
                &tagged,
                "catalog-services-after-register",
            ),
        ] {
            let (got, line) = asked(args, 200, body);
            assert_eq!(got, ok(&golden(&format!("{case}.stdout"))), "{case}");
            assert_eq!(line, "GET /v1/catalog/services HTTP/1.1");
        }
        let (got, _) = asked(&["catalog", "services"], 200, &tagged);
        assert_eq!(got, ok("consul\nfweb\nweb\n"));

        // `f11-tables.txt`, at `alpha`: the tags of all instances together
        let of_node = json!({"Node": {"Node": "alpha"}, "Services": {
            "z2": {"Service": "zz", "Tags": ["b", "2"]}, "z1": {"Service": "zz", "Tags": ["a"]},
            "aa": {"Service": "aa", "Tags": ["2"]}, "m": {"Service": "Mm", "Tags": ["x", "2"]},
        }});
        let args = ["catalog", "services", "-node=alpha", "-tags"];
        let (got, line) = asked(&args, 200, &of_node.to_string());
        assert_eq!(got, ok("Mm      2,x\naa      2\nzz      2,a,b\n"));
        assert_eq!(line, "GET /v1/catalog/node/alpha HTTP/1.1");

        let want = golden("catalog-services-unknown-node.stderr");
        for (args, body) in [
            (&["catalog", "services", "-node=nope"][..], "null"),
            (&["catalog", "services"], "{}"),
        ] {
            let got = asked(args, 200, body).0;
            assert_eq!(got, (Exit::Ok, String::new(), want.clone()));
        }
    }

    // req: CLI-001 (cli.md §4 and §4.1)
    #[test]
    fn datacenters_and_errors() {
        let (got, line) = asked(&["catalog", "datacenters"], 200, "[\"b\", \"a\"]");
        assert_eq!(got, ok("b\na\n"));
        assert_eq!(line, "GET /v1/catalog/datacenters HTTP/1.1");
        for (args, start) in [
            (&["datacenters"][..], "Error listing datacenters: "),
            (&["nodes"], "Error listing nodes: "),
            (&["nodes", "-service=a"], "Error listing nodes: "),
            (&["services"], "Error listing services: "),
            (
                &["services", "-node=a"],
                "Error listing services for node: ",
            ),
        ] {
            let args = [&["catalog"], args].concat();
            let want = format!("{start}Unexpected response code: 500 (no)\n");
            let got = asked(&args, 500, "no").0;
            assert_eq!(got, (Exit::Error, String::new(), want));
            let (got, line) = asked(&[&args[..], &["x"]].concat(), 200, "[]");
            let want = "Too many arguments (expected 0, got 1)\n";
            assert_eq!(got, (Exit::Error, String::new(), want.to_owned()));
            assert_eq!(line, "");
        }
    }
}
