//! WIRE-005 both ways, against Consul 2.1.1 (`devenv/compose.yaml`, profile `mixed`): Go and unsu
//! servers can share a LAN pool, but never a Raft group. Run through `NETWORK=unsu_mixed
//! IP=10.89.253.50 ./dev cargo nextest run -p unsu --run-ignored only --offline --test-threads 1
//! -E 'binary(mixed)'`: on the internal network, one test at a time, and once per `up`, as the
//! unsu leader names a Go server once per term. A rerun needs `./dev compose --profile mixed
//! down -v`, then `up -d`.
//!
//! A join merges two pools, not two servers. So the Go server of the first test is a new one that
//! is alone, and the unsu server of the second is a cluster of its own.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::indexing_slicing
)] // test-only crate

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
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

/// What a server answered, or why it did not.
type Answer<T> = Result<T, String>;

/// Asks until the answer is one that is wanted; that answer.
fn until<T: Debug>(
    what: &str,
    mut ask: impl FnMut() -> Answer<T>,
    wanted: impl Fn(&T) -> bool,
) -> T {
    let end = Instant::now() + BOUND;
    loop {
        match ask() {
            Ok(v) if wanted(&v) => return v,
            last => assert!(
                Instant::now() < end,
                "not within {BOUND:?}: {what}; the last answer: {last:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Runs `check` on each of `hosts` again and again for [`WATCH`]. It panics at the first sight of
/// a fault; a call that fails is one when it is the third in a row on that server.
fn watch(hosts: &[&str], mut check: impl FnMut(&str) -> Answer<()>) {
    let end = Instant::now() + WATCH;
    let mut failed = BTreeMap::new();
    // Not over while a server owes an answer.
    while Instant::now() < end || !failed.is_empty() {
        for host in hosts {
            if let Err(e) = check(host) {
                let n = failed.entry(host).or_insert(0);
                *n += 1;
                assert!(*n < 3, "{host}: no answer three times in a row: {e}");
            } else {
                failed.remove(host);
            }
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// The HTTP API of the Go server at `host` (http-api.md §4); an error for any answer but a 200.
fn http(method: &str, host: &str, path: &str) -> Answer<String> {
    // A leave answers after up to 14 s (config.md §9.9).
    let limit = if method == "GET" { "10" } else { "30" };
    let out = Command::new("curl")
        .args(["-sS", "--fail-with-body", "--max-time", limit, "-X", method])
        .arg(format!("http://{host}:8500/v1/{path}"))
        .output()
        .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    if out.status.success() {
        return Ok(text);
    }
    let e = String::from_utf8_lossy(&out.stderr);
    Err(format!("{method} {path} at {host}: {} {text}", e.trim()))
}

fn get<T: DeserializeOwned>(host: &str, path: &str) -> Answer<T> {
    let text = http("GET", host, path)?;
    Ok(serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path} at {host}: {e}: {text}")))
}

/// The LAN members at the Go server `host` by name, with their Serf status (gossip.md §13.1).
fn members(host: &str) -> Answer<BTreeMap<String, u64>> {
    let list: Vec<Value> = get(host, "agent/members")?;
    let member = |m: &Value| (text(&m["Name"]), m["Status"].as_u64().unwrap());
    Ok(list.iter().map(member).collect())
}

fn text(v: &Value) -> String {
    v.as_str().unwrap().to_owned()
}

fn go_raft(host: &str) -> Answer<Raft> {
    let c: Value = get(host, "operator/raft/configuration")?;
    let server = |s: &Value| (text(&s["ID"]), s["Voter"].as_bool().unwrap());
    Ok(c["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .map(server)
        .collect())
}

/// The address of the leader that `host` knows; empty without one.
fn go_leader(host: &str) -> Answer<String> {
    get(host, "status/leader")
}

/// Calls `method` on the unsu server at `host` itself, not on its leader.
fn rpc<T: DeserializeOwned>(host: &str, method: &str) -> Answer<T> {
    let body = kiyome_codec::to_vec(&DCSpecificRequest {
        allow_stale: true,
        ..DCSpecificRequest::default()
    });
    // rpc.md §1
    let preamble = Preamble {
        tls: None,
        byte: 0x04,
    };
    let (rt, addr) = (
        tokio::runtime::Runtime::new().unwrap(),
        format!("{host}:8300"),
    );
    let pool = Pool::new(TokioNet, PoolConfig::new(preamble));
    let reply = rt.block_on(async {
        let call = pool.call(&addr, method, body.as_ref().unwrap());
        tokio::time::timeout(Duration::from_secs(10), call).await
    });
    let failed = |e: String| format!("{method} at {host}: {e}");
    let reply = reply
        .map_err(|e| failed(e.to_string()))?
        .map_err(|e| failed(e.to_string()))?;
    Ok(kiyome_codec::from_slice(&reply).unwrap())
}

/// As [`go_leader`].
fn unsu_leader(host: &str) -> Answer<String> {
    rpc(host, "Status.Leader")
}

fn unsu_raft(host: &str) -> Answer<Raft> {
    let c: RaftConfigurationResponse = rpc(host, "Operator.RaftGetConfiguration")?;
    let servers = c.servers.unwrap_or_default().into_iter();
    Ok(servers.map(|s| (s.id, s.voter)).collect())
}

/// The names in the catalog of the unsu server at `host`, and the index of their last change.
fn unsu_catalog(host: &str) -> Answer<(BTreeSet<String>, u64)> {
    let n: IndexedNodes = rpc(host, "Catalog.ListNodes")?;
    let nodes = n.nodes.unwrap_or_default().into_iter();
    Ok((nodes.map(|n| n.node).collect(), n.index))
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

/// Forms the Go cluster; its leader. No unsu server may be in its pool.
fn go_cluster() -> String {
    for host in GO {
        let seen = until("a Go server", || members(host), |_| true);
        assert!(
            seen.iter()
                .all(|(n, status)| names("go").contains(n) || *status == 3),
            "the pools are mixed: {seen:?}; start over with `down -v` and `up -d`"
        );
    }
    for host in &GO[1..] {
        http("PUT", GO[0], &format!("agent/join/{host}")).unwrap();
    }
    let all = voters((1..=3).map(go_id));
    until("three Go voters", || go_raft(GO[0]), |r| *r == all);
    let leader = until("a Go leader", || go_leader(GO[0]), |l| !l.is_empty());
    for host in &GO[1..] {
        until("the same Go leader", || go_leader(host), |l| *l == leader);
    }
    leader
}

/// Waits until `mixed-go-3` is alone in its pool, as after an `up` or a leave (`compose.yaml`).
fn go_3_alone() {
    let only = BTreeMap::from([("mixed-go-3".to_owned(), 1)]);
    let what = "mixed-go-3 alone (one run per `up`)";
    until(what, || members(GO[2]), |m| *m == only);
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
    let leader = until("an unsu leader", || unsu_leader(UNSU[0]), |l| !l.is_empty());
    let leader = UNSU
        .iter()
        .position(|h| leader == format!("{h}:8300"))
        .unwrap();
    let raft = until(
        "three unsu voters",
        || unsu_raft(UNSU[leader]),
        |r| r.len() == 3 && r.values().all(|v| *v),
    );
    let catalog = until(
        "the unsu catalog",
        || unsu_catalog(UNSU[leader]),
        |c| c.0 == names("unsu"),
    );
    for host in UNSU {
        until("the same Raft", || unsu_raft(host), |r| *r == raft);
        until("the same catalog", || unsu_catalog(host), |c| *c == catalog);
    }
    let groups = || dirs.each_ref().map(|d| group(d));
    let group = until(
        "one group ID in three files",
        || Ok(groups()),
        |g| g[0].is_some() && g.iter().all(|id| *id == g[0]),
    );
    let added = || {
        let line = "added server to the Raft configuration";
        dirs.each_ref().map(|d| log(d).matches(line).count())
    };
    let added_before = added();

    // A new server, which looks for a Raft group with `bootstrap_expect` (server.md §3).
    go_3_alone();
    // ruling: M4d-Q10
    let reason = "not adding Consul (Go) server mixed-go-3: unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)";
    let said = || log(&dirs[leader]).matches(reason).count();
    assert_eq!(said(), 0, "one run per `up`");
    http("PUT", GO[2], &format!("agent/join/{}", UNSU[0])).unwrap();
    until("the reason in the leader's log", || Ok(said()), |n| *n == 1);
    let mut pool = names("unsu");
    pool.insert("mixed-go-3".into());
    let mixed: BTreeMap<_, _> = pool.into_iter().map(|n| (n, 1)).collect();
    until("one LAN pool", || members(GO[2]), |m| *m == mixed);
    let hosts = [UNSU[0], UNSU[1], UNSU[2], GO[2]];
    watch(&hosts, |host| {
        if host == GO[2] {
            // Without this the rest could hold because the Go server was gone.
            assert_eq!(members(host)?, mixed);
            // It has formed no group of its own over the unsu servers either.
            let peers: Vec<String> = get(host, "status/peers")?;
            assert_eq!(peers, [""; 0], "Raft peers of mixed-go-3");
            assert_eq!(go_leader(host)?, "", "the leader of mixed-go-3");
        } else {
            assert_eq!(unsu_raft(host)?, raft, "{host}");
            // The index shows a node that came and went between two looks.
            assert_eq!(unsu_catalog(host)?, catalog, "{host}");
        }
        Ok(())
    });
    assert_eq!(groups(), group);
    assert_eq!(added(), added_before, "a server came into the unsu group");
    assert_eq!(said(), 1, "once per member and term");

    http("PUT", GO[2], "agent/leave").unwrap();
    go_3_alone();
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
        let own = format!("{LOCAL}:8300");
        until("its own leader", || unsu_leader(LOCAL), |l| *l == own);
        lone
    }

    /// Ends it with SIGTERM; the exit code.
    fn stop(mut self) -> Option<i32> {
        kill(Pid::from_raw(self.0.id().cast_signed()), Signal::SIGTERM).unwrap();
        let end = until(
            "the end of the unsu server",
            || Ok(self.0.try_wait().unwrap()),
            Option::is_some,
        );
        end.unwrap().code()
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
    let raft = voters([id.clone()]);
    until("the only voter", || unsu_raft(LOCAL), |r| *r == raft);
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
    until(
        "the reason in its log",
        || Ok(warned(GO_RAFT_REASON_0X01)),
        |lines| {
            let of = |l: &String, host| l.contains(&format!(" peer={host}:"));
            lines.iter().any(|l| GO.iter().any(|host| of(l, host)))
        },
    );
    // ruling: M4d-Q36. rpc.md §8.7: a non-voter at once, and never promoted.
    let mut theirs = voters((1..=3).map(go_id));
    theirs.insert(id, false);
    until(
        "a non-voter of the Go cluster",
        || go_raft(GO[0]),
        |r| *r == theirs,
    );
    watch(&[GO[0], GO[1], GO[2], LOCAL], |host| {
        if host == LOCAL {
            assert_eq!(unsu_raft(host)?, raft);
            assert_eq!(unsu_leader(host)?, format!("{LOCAL}:8300"));
        } else {
            assert_eq!(go_leader(host)?, leader, "{host}");
            assert_eq!(go_raft(host)?, theirs, "{host}");
        }
        Ok(())
    });
    assert_eq!(group(dir), before);
    // The Go leader tried all the time.
    let refused = warned("Raft from a Consul (Go) server");
    assert_eq!(refused.len(), 1, "{refused:?}");

    assert_eq!(lone.stop(), Some(0), "{}", log(dir));
    theirs.retain(|_, voter| *voter);
    until(
        "only Go servers in the Go cluster",
        || go_raft(GO[0]),
        |r| *r == theirs,
    );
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
    // `./dev image build` pins an image that only this machine has.
    if pin("image").starts_with("localhost/") {
        return;
    }
    let image = format!("image: {}@{} ", pin("image"), pin("digest"));
    assert!(
        include_str!("../../../devenv/compose.yaml").contains(&image),
        "devenv/image.lock has changed: in devenv/compose.yaml, the line `image:` of mixed-unsu-1 must be `{image}# devenv/image.lock`"
    );
}
