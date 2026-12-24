//! WIRE-005 both ways, against Consul 2.1.1 (`devenv/compose.yaml`, profile `mixed`): Go and unsu
//! servers can share a LAN pool, but never a Raft group. Run through `NETWORK=unsu_mixed
//! IP=10.89.253.50 ./dev cargo nextest run -p unsu --run-ignored only --offline --test-threads 1
//! -E 'binary(mixed)'`: on the internal network, one test at a time, and once per `up`, as the
//! unsu leader names a Go server once per term. A rerun needs `./dev compose --profile mixed
//! down -v`, then `up -d`.
//!
//! A join merges two pools, not two servers. So the Go server of the first test leaves its own
//! pool before it joins the other, and the unsu server of the second is a cluster of its own.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::indexing_slicing
)] // test-only crate

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use kiyome_rpc::{Pool, PoolConfig, Preamble, TokioNet};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde::de::DeserializeOwned;
use serde_json::Value;
use unsu_rpc::GO_RAFT_REASON_0X01;
use unsu_structs::{DCSpecificRequest, IndexedNodes, RaftConfigurationResponse};

/// `mixed-go-1` to `-3`.
const GO: [&str; 3] = ["10.89.253.11", "10.89.253.12", "10.89.253.13"];
/// `mixed-unsu-1` to `-3`.
const UNSU: [&str; 3] = ["10.89.253.21", "10.89.253.22", "10.89.253.23"];
/// The test container.
const LOCAL: &str = "10.89.253.50";
/// Where the unsu servers of the profile keep their data and logs.
const STATE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/mixed");
/// The most anything here is waited for.
const BOUND: Duration = Duration::from_secs(60);
/// How long the two kinds are watched together: a Go leader promotes a healthy server after 10 s,
/// and its member reconcile comes every 60 s (rpc.md §9.17).
const WATCH: Duration = Duration::from_secs(60);

/// The servers of a Raft configuration by node ID, and whether each is a voter.
type Raft = BTreeMap<String, bool>;

fn until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + BOUND;
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(Instant::now() < end, "not within {BOUND:?}: {what}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Runs `check` again and again for [`WATCH`]; it panics at the first sight of a fault.
fn watch(mut check: impl FnMut()) {
    let end = Instant::now() + WATCH;
    while Instant::now() < end {
        check();
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// The HTTP API of the Go server at `host` (http-api.md §4); `None` for any answer but a 200.
/// A leave answers after up to 14 s (config.md §9.9).
fn http(method: &str, host: &str, path: &str) -> Option<String> {
    let out = Command::new("curl")
        .args(["-sf", "--max-time", "30", "-X", method])
        .arg(format!("http://{host}:8500/v1/{path}"))
        .output()
        .unwrap();
    out.status
        .success()
        .then(|| String::from_utf8(out.stdout).unwrap())
}

fn get(host: &str, path: &str) -> Option<Value> {
    serde_json::from_str(&http("GET", host, path)?).ok()
}

/// The LAN members at the Go server `host` by name, with their Serf status (gossip.md §13.1).
fn members(host: &str) -> Option<BTreeMap<String, u64>> {
    let list = get(host, "agent/members")?;
    let member = |m: &Value| Some((m["Name"].as_str()?.to_owned(), m["Status"].as_u64()?));
    list.as_array()?.iter().map(member).collect()
}

fn go_raft(host: &str) -> Option<Raft> {
    let c = get(host, "operator/raft/configuration")?;
    let server = |s: &Value| Some((s["ID"].as_str()?.to_owned(), s["Voter"].as_bool()?));
    c["Servers"].as_array()?.iter().map(server).collect()
}

/// Calls `method` on the unsu server at `host` itself, not on its leader.
fn rpc<T: DeserializeOwned>(host: &str, method: &str) -> Option<T> {
    let body = kiyome_codec::to_vec(&DCSpecificRequest {
        allow_stale: true,
        ..DCSpecificRequest::default()
    });
    // rpc.md §1
    let preamble = Preamble {
        tls: None,
        byte: 0x04,
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let pool = Pool::new(TokioNet, PoolConfig::new(preamble));
    let reply = rt.block_on(pool.call(&format!("{host}:8300"), method, &body.unwrap()));
    Some(kiyome_codec::from_slice(&reply.ok()?).unwrap())
}

fn unsu_leader(host: &str) -> Option<String> {
    rpc(host, "Status.Leader").filter(|l: &String| !l.is_empty())
}

fn unsu_raft(host: &str) -> Option<Raft> {
    let c: RaftConfigurationResponse = rpc(host, "Operator.RaftGetConfiguration")?;
    let servers = c.servers?.into_iter();
    Some(servers.map(|s| (s.id, s.voter)).collect())
}

/// The names in the catalog of the unsu server at `host`.
fn unsu_nodes(host: &str) -> Option<BTreeSet<String>> {
    let n: IndexedNodes = rpc(host, "Catalog.ListNodes")?;
    Some(n.nodes?.into_iter().map(|n| n.node).collect())
}

/// `<kind>-1` to `-3`.
fn names(kind: &str) -> BTreeSet<String> {
    (1..=3).map(|i| format!("mixed-{kind}-{i}")).collect()
}

/// The node ID of `mixed-go-<i>` (`compose.yaml`).
fn go_id(i: usize) -> String {
    format!("00000000-0000-4000-8000-00000000004{i}")
}

/// The configuration in which only `ids` are, all as voters.
fn voters(ids: impl IntoIterator<Item = String>) -> Raft {
    ids.into_iter().map(|id| (id, true)).collect()
}

/// Forms the Go cluster, or completes it; its leader. No unsu server may be in its pool.
fn go_cluster() -> String {
    for host in GO {
        let seen = until("a Go server", || members(host));
        assert!(
            seen.iter()
                .all(|(n, status)| names("go").contains(n) || *status == 3),
            "the pools are mixed: {seen:?}; start over with `down -v` and `up -d`"
        );
    }
    for host in &GO[1..] {
        http("PUT", GO[0], &format!("agent/join/{host}")).expect("a join of two Go servers");
    }
    until("three Go voters", || {
        go_raft(GO[0]).filter(|r| *r == voters((1..=3).map(go_id)))
    });
    go_leader(GO[0]).expect("a Go leader")
}

fn go_leader(host: &str) -> Option<String> {
    let l = get(host, "status/leader")?;
    l.as_str().filter(|l| !l.is_empty()).map(str::to_owned)
}

/// Makes `mixed-go-3` leave its pool and waits until it runs again, alone (`compose.yaml`).
fn isolate_go_3() {
    http("PUT", GO[2], "agent/leave").expect("a leave of mixed-go-3");
    until("mixed-go-3 alone", || {
        members(GO[2]).filter(|m| *m == BTreeMap::from([("mixed-go-3".to_owned(), 1)]))
    });
}

fn log(dir: &Path) -> String {
    fs::read_to_string(dir.join("log")).unwrap()
}

/// The Raft group ID in the file of the server that keeps its data in `dir`, once it has one.
fn group(dir: &Path) -> Option<String> {
    fs::read_to_string(dir.join("data/raft/group")).ok()
}

// req: WIRE-005
#[test]
#[ignore = "needs the mixed profile"]
fn go_server_joining_unsu_is_rejected_with_the_reason() {
    let dirs = [1, 2, 3].map(|i| PathBuf::from(format!("{STATE}/mixed-unsu-{i}")));
    let leader = until("an unsu leader", || unsu_leader(UNSU[0]));
    let leader = UNSU
        .iter()
        .position(|h| leader == format!("{h}:8300"))
        .unwrap();
    let raft = until("three unsu voters", || {
        unsu_raft(UNSU[leader]).filter(|r| r.len() == 3 && r.values().all(|v| *v))
    });
    until("the unsu catalog", || {
        unsu_nodes(UNSU[leader]).filter(|n| *n == names("unsu"))
    });
    let groups = || dirs.each_ref().map(|d| group(d));
    let before = until("one group ID in three files", || {
        Some(groups()).filter(|g| g[0].is_some() && g.iter().all(|id| *id == g[0]))
    });

    go_cluster();
    isolate_go_3();
    // ruling: M4d-Q10
    let reason = "not adding Consul (Go) server mixed-go-3: unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)";
    let said = || log(&dirs[leader]).matches(reason).count();
    assert_eq!(said(), 0, "one run per `up`");
    http("PUT", GO[2], &format!("agent/join/{}", UNSU[0])).expect("a join of the unsu pool");
    until("the reason in the leader's log", || {
        (said() > 0).then_some(())
    });
    let mut pool = names("unsu");
    pool.insert("mixed-go-3".into());
    let mixed: BTreeMap<_, _> = pool.into_iter().map(|n| (n, 1)).collect();
    until("one LAN pool", || members(GO[2]).filter(|m| *m == mixed));
    watch(|| {
        for host in UNSU {
            assert_eq!(unsu_raft(host).expect("an unsu server"), raft, "{host}");
            let nodes = unsu_nodes(host).expect("an unsu server");
            assert_eq!(nodes, names("unsu"), "{host}");
        }
        // Without this the rest could hold because the Go server was gone.
        assert_eq!(members(GO[2]).expect("mixed-go-3"), mixed);
    });
    assert_eq!(groups(), before);
    assert_eq!(said(), 1, "once per member and term");

    isolate_go_3();
    go_cluster();
}

/// An `unsu agent` of this test and its directory, killed when it goes out of scope.
struct Lone(Child, PathBuf);

impl Drop for Lone {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        if std::thread::panicking() {
            eprintln!("{}", log(&self.1));
        }
    }
}

impl Lone {
    /// A cluster of one at [`LOCAL`] that keeps its data and its log in `dir`; waits until it leads.
    fn start(dir: &Path, args: &[&str]) -> Self {
        let log = fs::File::options()
            .create(true)
            .append(true)
            .open(dir.join("log"));
        let child = Command::new(assert_cmd::cargo::cargo_bin("unsu"))
            .args(["agent", "-server", "-bootstrap", "-datacenter=mixed"])
            .args(["-node=mixed-unsu-lone", &format!("-bind={LOCAL}")])
            .arg(format!("-data-dir={}/data", dir.display()))
            .args(args)
            .stdin(Stdio::null())
            .stderr(log.unwrap())
            .spawn()
            .unwrap();
        let lone = Self(child, dir.to_owned());
        until("the unsu server leads", || {
            unsu_leader(LOCAL).filter(|l| *l == format!("{LOCAL}:8300"))
        });
        lone
    }

    /// Ends it with SIGTERM; the exit code.
    fn stop(mut self) -> Option<i32> {
        kill(Pid::from_raw(self.0.id().cast_signed()), Signal::SIGTERM).unwrap();
        until("the end of the unsu server", || self.0.try_wait().unwrap()).code()
    }
}

// req: WIRE-005
#[test]
#[ignore = "needs the mixed profile"]
fn unsu_server_cannot_enter_a_go_raft_group() {
    let leader = go_cluster();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    // Its group is there before it meets a Go server.
    let lone = Lone::start(dir, &[]);
    let id = fs::read_to_string(dir.join("data/node-id")).unwrap();
    let raft = until("the only voter", || unsu_raft(LOCAL));
    assert_eq!(raft, voters([id.clone()]));
    let before = group(dir);
    assert!(before.is_some());
    assert_eq!(lone.stop(), Some(1)); // config.md §9.9: without a leave

    let join = format!("-retry-join={}", GO[0]);
    let lone = Lone::start(dir, &["-hcl=leave_on_terminate = true", &join]);
    let warned = |text: &str| {
        let log = log(dir);
        let warned = log
            .lines()
            .filter(|l| l.contains(" WARN ") && l.contains(text));
        warned.map(str::to_owned).collect::<Vec<_>>()
    };
    until("the reason in its log", || {
        warned(GO_RAFT_REASON_0X01)
            .pop()
            .filter(|l| GO.iter().any(|host| l.contains(&format!(" peer={host}:"))))
    });
    // ruling: M4d-Q36. rpc.md §8.7: a non-voter at once, and never promoted.
    let mut theirs = voters((1..=3).map(go_id));
    theirs.insert(id, false);
    until("a non-voter of the Go cluster", || {
        go_raft(GO[0]).filter(|r| *r == theirs)
    });
    watch(|| {
        for host in GO {
            assert_eq!(go_leader(host).as_ref(), Some(&leader), "{host}");
        }
        assert_eq!(go_raft(GO[0]).expect("a Go leader"), theirs);
        assert_eq!(unsu_raft(LOCAL).expect("the unsu server"), raft);
        assert_eq!(unsu_leader(LOCAL), Some(format!("{LOCAL}:8300")));
    });
    assert_eq!(group(dir), before);
    // The Go leader tried all the time.
    let refused = warned("Raft from a Consul (Go) server");
    assert_eq!(refused.len(), 1, "{refused:?}");

    assert_eq!(lone.stop(), Some(0), "{}", log(dir));
    until("only Go servers in the Go cluster", || {
        go_raft(GO[0]).filter(|r| *r == voters((1..=3).map(go_id)))
    });
    let left = members(GO[0]).unwrap();
    assert_eq!(left["mixed-unsu-lone"], 3, "{left:?}");
}

// req: DEV-003
#[test]
fn the_mixed_profile_runs_unsu_in_the_pinned_image() {
    let lock = include_str!("../../../devenv/image.lock");
    let pin = |key: &str| {
        let line = lock.lines().find_map(|l| l.strip_prefix(key)).unwrap();
        line.trim_matches([' ', '=', '"'])
    };
    let image = format!("image: {}@{} ", pin("image"), pin("digest"));
    assert!(include_str!("../../../devenv/compose.yaml").contains(&image));
}
