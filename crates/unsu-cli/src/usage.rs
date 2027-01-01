//! `unsu operator usage instances` (`agent-operations.md` §11.1; `fixtures/cli/agent/usage-*`).

use std::ffi::OsString;
use std::fmt::Write as _;

use unsu_api::{ServiceUsage, escape};

use crate::catalog::no_arguments;
use crate::command::Run;
use crate::global::{Connection, Env};
use crate::io::{Exit, Io, Stop};
use crate::table::spaced;

#[derive(clap::Args)]
#[command(
    after_help = "Billable is what Consul Enterprise counts for its licence; unsu needs none."
)]
pub(crate) struct Instances {
    #[command(flatten)]
    connection: Connection,
    /// Show each datacenter that the servers know, and the sum
    #[arg(long)]
    all_datacenters: bool,
    /// Show only the services and the nodes; not with -connect
    #[arg(long)]
    billable: bool,
    /// Show only what belongs to Connect; not with -billable
    #[arg(long)]
    connect: bool,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

impl Run for Instances {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        no_arguments(&self.arguments)?;
        if self.billable && self.connect {
            let why = "Cannot specify both -billable and -connect flags";
            return Err(Stop::Failed(why.to_owned()));
        }
        let client = self.connection.client(env, io)?;
        let query = self.connection.query();
        let found = client.operator_usage(self.all_datacenters, &query).await;
        let found =
            found.map_err(|e| Stop::Failed(format!("Error fetching usage information: {e}")))?;
        let all: Vec<_> = found.into_iter().collect();
        let mut text = String::new();
        if !self.connect {
            text.push_str(&services(&all, self.all_datacenters));
            text.push_str("\n\n");
        }
        if !self.billable {
            text.push_str(&connect(&all, self.all_datacenters));
        }
        io.out(text.as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// A datacenter and what it has.
type Of = (String, ServiceUsage);

fn row<const N: usize>(cells: [&str; N]) -> Vec<String> {
    cells.map(str::to_owned).to_vec()
}

/// The tables of the services and of the nodes.
fn services(all: &[Of], each: bool) -> String {
    let sum = |of: fn(&ServiceUsage) -> i64| {
        let sum: i64 = all.iter().map(|(_, u)| of(u)).fold(0, i64::saturating_add);
        sum.to_string()
    };
    let billable = sum(|u| u.billable_service_instances);
    let mut text = format!("Billable Service Instances Total: {billable}\n");
    for (dc, u) in all {
        let (dc, n) = (escape(dc), u.billable_service_instances);
        let _ = writeln!(text, "{dc} Billable Service Instances: {n}");
    }
    let mut rows = vec![row(["Datacenter", "Services", "Service instances"])];
    rows.extend(all.iter().map(|(dc, u)| {
        let n = u.billable_service_instances.to_string();
        vec![dc.clone(), u.services.to_string(), n]
    }));
    if each {
        rows.push(row(["", "", ""]));
        rows.push(row(["Total", &sum(|u| u.services), &billable]));
    } else {
        without_datacenter(&mut rows);
    }
    let _ = write!(text, "\nBillable Services\n{}", spaced(&rows, 6));

    // The blanks behind `Count` are recorded.
    let mut rows = vec![row(["Datacenter", "Count", "", ""])];
    rows.extend(all.iter().map(|(dc, u)| row([dc, &u.nodes.to_string()])));
    rows.push(row(["", ""]));
    rows.push(row(["Total", &sum(|u| u.nodes)]));
    let _ = write!(text, "\n\nNodes\n{}", spaced(&rows, 6));
    text
}

fn connect(all: &[Of], each: bool) -> String {
    let mut rows = vec![row(["Datacenter", "Type", "Service instances"])];
    let mut sum = 0_i64;
    for (dc, u) in all {
        for (kind, n) in &u.connect_service_instances {
            sum = sum.saturating_add(*n);
            rows.push(row([dc, kind, &n.to_string()]));
        }
    }
    if each {
        rows.push(row(["", "", ""]));
        rows.push(row(["Total", "", &sum.to_string()]));
    } else {
        without_datacenter(&mut rows);
    }
    format!("Connect Services\n{}", spaced(&rows, 6))
}

fn without_datacenter(rows: &mut [Vec<String>]) {
    for row in rows {
        row.remove(0);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use crate::command::tests::{agent_case, asked};
    use crate::io::Exit;

    /// What the recorded server had: every kind of the mesh unused.
    fn recorded_usage() -> String {
        let mesh: Map<_, _> = [
            "terminating-gateway",
            "mesh-gateway",
            "ingress-gateway",
            "inference-gateway",
            "connect-proxy",
            "connect-native",
            "api-gateway",
        ]
        .into_iter()
        .map(|kind| (kind.to_owned(), Value::from(0)))
        .collect();
        let one = json!({"Nodes": 5, "BillableServiceInstances": 1,
            "ConnectServiceInstances": mesh, "ServiceInstances": 4, "Services": 2});
        json!({"KnownLeader": true, "Index": 9, "Usage": {"unsu-ref": one}}).to_string()
    }

    // req: CLI-001, CLI-003
    #[test]
    fn the_recorded_cases() {
        for case in [
            "usage-instances",
            "usage-instances-all",
            "usage-instances-billable",
            "usage-instances-connect",
            "usage-instances-both",
            "usage-instances-argument",
            "usage-instances-other-datacenter",
            "gone-operator-usage-instances",
        ] {
            let (got, want) = agent_case(case, |_| (200, recorded_usage()));
            assert_eq!(got, want, "{case}");
        }
    }

    // req: CLI-001
    #[test]
    fn many_datacenters_are_added_up() {
        let body = r#"{"Usage":{"b\u001b":{"Services":1,"BillableServiceInstances":2,"Nodes":3,
            "ConnectServiceInstances":{"connect-proxy":4}},"a":{"Services":10,
            "BillableServiceInstances":20,"Nodes":30,"ConnectServiceInstances":null}}}"#;
        let args = ["operator", "usage", "instances", "-all-datacenters"];
        let ((exit, out, err), line) = asked(&args, 200, body);
        assert_eq!((exit, &*err), (Exit::Ok, ""));
        assert_eq!(line, "GET /v1/operator/usage?global= HTTP/1.1");
        assert!(!out.contains('\u{1b}'), "{out}");
        let totals: Vec<Vec<_>> = out
            .lines()
            .filter(|l| l.contains("Total"))
            .map(|l| l.split_whitespace().skip_while(|w| !w.starts_with("Total")))
            .map(Iterator::collect)
            .collect();
        let want = [
            &["Total:", "22"][..],
            &["Total", "11", "22"],
            &["Total", "33"],
            &["Total", "4"],
        ];
        assert_eq!(totals, want);
    }
}
