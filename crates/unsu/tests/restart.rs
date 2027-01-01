//! `kill -9` of the binary at random moments under load: what it answered with 200 is there after the
//! next start, at the agent and in the catalog.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stdout
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
mod support;
#[path = "support/targets.rs"]
mod targets;

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, command, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};
use targets::Targets;

/// How long the agent collects the states of checks (ruling M9-Q7).
const COLLECTED: Duration = Duration::from_secs(1);

/// A round with a slower request says nothing about the states of checks: their commit can have waited
/// as long.
const SLOW: Duration = Duration::from_secs(1);

/// How long a check keeps its status at least, so that most are on the disk before the next.
const KEPT: Duration = Duration::from_millis(1_500);

/// The beats of a TTL check, and the status that each makes.
const BEATS: [(&str, &str); 3] = [
    ("pass", "passing"),
    ("warn", "warning"),
    ("fail", "critical"),
];

const WRITERS: u64 = 4;
/// The services of each.
const IDS: u64 = 3;

/// splitmix64
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

/// A service as its writer knows it.
#[derive(Clone, Debug)]
struct Noted {
    port: u64,
    /// The status of its check that is on the disk for certain, then each later one and its time.
    first: String,
    later: Vec<(&'static str, Instant)>,
}

impl Noted {
    fn new(port: u64, status: &str) -> Self {
        let first = status.to_owned();
        let later = Vec::new();
        Self { port, first, later }
    }
}

/// By ID; none for one that was deregistered.
type Notes = BTreeMap<String, Option<Noted>>;

/// The port of each service and the status of its check.
type Shown = BTreeMap<String, (u64, String)>;

/// The status and the body, or nothing from an agent that is gone.
fn send(addr: &str, method: &str, path: &str, body: &str) -> Option<(u16, Vec<u8>)> {
    let body = (!body.is_empty()).then_some(body.as_bytes());
    let url = format!("http://{addr}{path}");
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    answer.ok().map(|a| (a.status, a.body))
}

fn get(agent: &Agent, path: &str) -> Value {
    let (status, body) = send(&agent.http_addr(), "GET", path, "").unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(status, 200, "{path}: {text}");
    serde_json::from_slice(&body).unwrap()
}

/// Changes the services `<of>-0` to `<of>-2` until there is no answer. The notes of what was answered,
/// and what the last request would have made.
fn writer(
    addr: &str,
    of: u64,
    mut random: Random,
    mut notes: Notes,
    slowest: &AtomicU64,
) -> (Notes, Notes) {
    loop {
        let n = random.below(IDS);
        let id = format!("w{of}-{n}");
        let old = notes.get(&id).cloned().flatten();
        // One is left alone but for its beats: a registration would store the state of its check too.
        let what = random.below(if n == 0 { 512 } else { 8 });
        let (path, body, new) = match (old, what) {
            (Some(_), 0) => (format!("service/deregister/{id}"), String::new(), None),
            (Some(mut new), 1..=5 | 8..) => {
                let of = |status: &str| BEATS.iter().position(|(_, s)| *s == status).unwrap();
                let mut beat = of(new.later.last().map_or(&*new.first, |(status, _)| status));
                let is_new = |(_, since): &(_, Instant)| since.elapsed() < KEPT;
                if !new.later.last().is_some_and(is_new) {
                    beat = (beat + 1 + usize::from(random.below(2) == 0)) % BEATS.len();
                    new.later.push((BEATS[beat].1, Instant::now()));
                }
                let path = format!("check/{}/service:{id}", BEATS[beat].0);
                (path, String::new(), Some(new))
            }
            (old, _) => {
                let port = 1 + random.below(60_000);
                let new = match old {
                    Some(old) => Noted { port, ..old },
                    None => Noted::new(port, "critical"),
                };
                let body = json!({"Name": id, "Port": port, "Check": {"TTL": "10h"}});
                ("service/register".to_owned(), body.to_string(), Some(new))
            }
        };
        let start = Instant::now();
        let answer = send(addr, "PUT", &format!("/v1/agent/{path}"), &body);
        let took = u64::try_from(start.elapsed().as_millis()).unwrap();
        slowest.fetch_max(took, Ordering::SeqCst);
        match answer {
            Some((status, text)) => {
                assert_eq!(status, 200, "{path}: {}", String::from_utf8_lossy(&text));
                notes.insert(id, new);
            }
            None => return (notes, BTreeMap::from([(id, new)])),
        }
    }
}

fn shown(agent: &Agent) -> Shown {
    let (services, checks) = (
        get(agent, "/v1/agent/services"),
        get(agent, "/v1/agent/checks"),
    );
    let services = services.as_object().unwrap().iter();
    let services = services.map(|(id, s)| {
        let status = checks[format!("service:{id}")]["Status"].as_str();
        let status = status.unwrap_or("no check").to_owned();
        (id.clone(), (s["Port"].as_u64().unwrap(), status))
    });
    let shown: Shown = services.collect();
    assert_eq!(checks.as_object().unwrap().len(), shown.len(), "{checks}");
    shown
}

/// What the catalog of `server` has of the node, but for what the leader writes. The checks are read
/// after the services, so one can be of a service that has just come: that fits no agent.
fn catalog(server: &Agent, node: &str) -> Shown {
    let services = get(server, &format!("/v1/catalog/node/{node}"))["Services"].clone();
    let checks = get(server, &format!("/v1/health/node/{node}"));
    let mut status = BTreeMap::new();
    for check in checks.as_array().unwrap() {
        let id = check["ServiceID"].as_str().unwrap().to_owned();
        let of = check["Status"].as_str().unwrap().to_owned();
        assert!(status.insert(id, of).is_none(), "twice: {checks}");
    }
    // `null` before a client has joined for the first time.
    let services = services.as_object().into_iter().flatten();
    let mut all: Shown = services
        .map(|(id, s)| {
            let status = status.remove(id).unwrap_or_else(|| "no check".to_owned());
            (id.clone(), (s["Port"].as_u64().unwrap(), status))
        })
        .collect();
    all.remove("consul");
    status.remove("");
    all.extend(status.into_iter().map(|(id, status)| (id, (0, status))));
    all
}

/// Whether `seen` is what was `noted`, when states of checks from before `stored` are on the disk, or
/// only the first without it.
fn holds(noted: Option<&Noted>, seen: Option<&(u64, String)>, stored: Option<Instant>) -> bool {
    match (noted, seen) {
        (None, None) => true,
        (Some(noted), Some((port, status))) => {
            let is_stored = |(_, at): &(_, Instant)| stored.is_some_and(|stored| *at <= stored);
            let is_seen = |(later, _): &(&str, _)| later == status;
            // The last one that is stored, or one after it.
            let same = match noted.later.iter().rposition(is_stored) {
                Some(last) => noted.later[last..].iter().any(is_seen),
                None => noted.first == *status || noted.later.iter().any(is_seen),
            };
            *port == noted.port && same
        }
        _ => false,
    }
}

/// What the catalog has and what the agent has, where they differ.
fn differences(catalog: &Shown, agent: &Shown) -> Vec<String> {
    let ids: BTreeSet<_> = catalog.keys().chain(agent.keys()).collect();
    ids.into_iter()
        .map(|id| (id, catalog.get(id), agent.get(id)))
        .filter(|(_, catalog, agent)| catalog != agent)
        .map(|(id, catalog, agent)| format!("{id}: catalog {catalog:?}, agent {agent:?}"))
        .collect()
}

/// A seed, and the numbers from it; `UNSU_SEED` has that of a run that failed.
fn random() -> (u64, Random) {
    let seed = std::env::var("UNSU_SEED").map(|s| s.parse().unwrap());
    let seed = seed.unwrap_or_else(|_| RandomState::new().hash_one(0));
    (seed, Random(seed))
}

/// Two sets of config files, and a link that goes from one to the other at once.
struct Sets(PathBuf);

impl Sets {
    fn new(dir: &Path) -> Self {
        let sets = Self(dir.to_owned());
        for n in 0..2 {
            let dir = dir.join(format!("set-{n}"));
            std::fs::create_dir(&dir).unwrap();
            for (id, port) in Self::services(n) {
                let service = json!({"name": id, "port": port, "check": {"ttl": "10h"}});
                let text = json!({"service": service}).to_string();
                std::fs::write(dir.join(format!("{id}.json")), text).unwrap();
            }
        }
        sets.take(0);
        sets
    }

    /// The services of the set `n` and their ports: one is another in each, one the same, one in it alone.
    fn services(n: u64) -> BTreeMap<String, u64> {
        let own = format!("f-only-{n}");
        [("f-both", 1 + n), ("f-same", 7), (&own, 8)]
            .map(|(id, port)| (id.to_owned(), port))
            .into()
    }

    fn link(&self) -> PathBuf {
        self.0.join("conf")
    }

    fn take(&self, n: u64) {
        let new = self.0.join("new");
        std::os::unix::fs::symlink(format!("set-{n}"), &new).unwrap();
        std::fs::rename(new, self.link()).unwrap();
    }

    fn taken(&self) -> u64 {
        u64::from(std::fs::read_link(self.link()).unwrap() == Path::new("set-1"))
    }

    fn reload_until(&self, dead: &AtomicBool, addr: &str) {
        let n = self.reload(addr);
        assert!(dead.load(Ordering::SeqCst), "no answer from a living agent");
        println!("{n} reloads");
    }

    /// Reloads from one set to the other until there is no answer; after each the services are those of the
    /// new one. Returns how many were answered.
    fn reload(&self, addr: &str) -> u32 {
        for n in 0.. {
            let set = 1 - self.taken();
            self.take(set);
            let Some((status, text)) = send(addr, "PUT", "/v1/agent/reload", "") else {
                return n;
            };
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&text));
            let Some((_, all)) = send(addr, "GET", "/v1/agent/services", "") else {
                return n + 1;
            };
            let all: Value = serde_json::from_slice(&all).unwrap();
            let all = all.as_object().unwrap().iter();
            let all = all.map(|(id, s)| (id, s["Port"].as_u64().unwrap()));
            assert_eq!(Self::among(all), Self::services(set));
        }
        unreachable!()
    }

    /// The services of a file among `all`.
    fn among<'a>(all: impl Iterator<Item = (&'a String, u64)>) -> BTreeMap<String, u64> {
        let own = all.filter(|(id, _)| id.starts_with("f-"));
        own.map(|(id, port)| (id.clone(), port)).collect()
    }
}

/// Kills the agent of `node` with `args` `rounds` times and starts it again; `server` has its catalog if
/// it is a client, and with `sets` it reloads all the time. The times on the machine differ with the same seed.
fn kills(
    rounds: u32,
    node: &str,
    server: Option<&Agent>,
    args: &[&str],
    tmp: &Path,
    sets: Option<&Sets>,
) {
    let (seed, mut random) = random();
    let mut notes: Vec<Notes> = (0..WRITERS).map(|_| Notes::new()).collect();
    let mut agent = Agent::start(args, tmp);
    for round in 0..rounds {
        let moment = Duration::from_millis(random.below(4_000));
        let what = format!("seed {seed}, round {round}, killed after {moment:?}");
        println!("{what}");
        let (addr, dead) = (agent.http_addr(), AtomicBool::new(false));
        let slowest = AtomicU64::new(0);
        let mut killed = Instant::now();
        let ended: Vec<_> = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .zip(notes.drain(..))
                .map(|(of, notes)| {
                    let (random, addr, dead) = (Random(random.below(u64::MAX)), &addr, &dead);
                    let slowest = &slowest;
                    scope.spawn(move || {
                        let ended = writer(addr, of, random, notes, slowest);
                        assert!(dead.load(Ordering::SeqCst), "no answer from a living agent");
                        ended
                    })
                })
                .collect();
            let reloads = sets.map(|s| scope.spawn(|| s.reload_until(&dead, &addr)));
            std::thread::sleep(moment);
            assert!(
                agent.exited().is_none(),
                "{what}: ended by itself: {}",
                agent.log()
            );
            dead.store(true, Ordering::SeqCst);
            killed = Instant::now();
            agent.signal(Signal::SIGKILL);
            agent.child.wait().unwrap();
            if let Some(reloads) = reloads {
                reloads.join().expect(&what);
            }
            let ended = writers.into_iter().map(|w| w.join().expect(&what));
            ended.collect()
        });

        // The commit of the states waits as long as a request does for those before it, and then for the
        // disk. So the bound follows the machine.
        let slowest = Duration::from_millis(slowest.into_inner());
        let stored =
            (slowest <= SLOW).then(|| killed.checked_sub(COLLECTED + 2 * slowest).unwrap());
        if stored.is_none() {
            println!("{what}: slowest request {slowest:?}, so no check of the last states");
        }
        // On the same ports: with another address it would be a second agent of this name for as long
        // as the others take the first for alive, and give up.
        agent = Agent::spawn(agent.ports, args, tmp);
        wait_until("the start", BOUND, || {
            agent.has_started() || agent.exited().is_some()
        });
        assert!(agent.exited().is_none(), "{what}: {}", agent.log());
        let found = shown(&agent);
        if let Some(sets) = sets {
            let of_files = Sets::among(found.iter().map(|(id, (port, _))| (id, *port)));
            assert_eq!(of_files, Sets::services(sets.taken()), "{what}");
        }
        for (of, (answered, last)) in ended.into_iter().enumerate() {
            for id in (0..IDS).map(|n| format!("w{of}-{n}")) {
                let known = answered.get(&id).and_then(Option::as_ref);
                let found = found.get(&id);
                // One that was never answered is there whole or not at all.
                let ok = holds(known, found, stored)
                    || last
                        .get(&id)
                        .is_some_and(|n| holds(n.as_ref(), found, stored));
                let ages = known.into_iter().flat_map(|n| &n.later);
                let ages = ages.map(|(status, at)| (status, killed.saturating_duration_since(*at)));
                let ages: Vec<_> = ages.collect();
                let what = format!("{what}, slowest request {slowest:?}");
                assert!(
                    ok,
                    "{what}: {id} is {found:?}, not {known:?} ({ages:?} before) or {last:?}"
                );
            }
        }
        // From the disk, so it stays.
        notes = (0..WRITERS)
            .map(|of| {
                let own = found
                    .iter()
                    .filter(|(id, _)| id.starts_with(&format!("w{of}-")));
                own.map(|(id, (port, status))| (id.clone(), Some(Noted::new(*port, status))))
                    .collect()
            })
            .collect();
        let of = server.unwrap_or(&agent);
        let start = Instant::now();
        loop {
            // Without a leader yet it has no answer.
            let leader = send(&of.http_addr(), "GET", "/v1/status/leader", "");
            let differ = if leader.is_some_and(|(_, l)| l.len() > 2) {
                differences(&catalog(of, node), &found)
            } else {
                vec!["no leader".to_owned()]
            };
            if differ.is_empty() {
                break;
            }
            assert!(start.elapsed() < BOUND, "{what}: {differ:#?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// How long the script of a check takes, and that it goes on for after a `kill -9` of the agent at most
/// (ruling M11-Q11).
const SCRIPT: Duration = Duration::from_secs(2);

/// One run of the script: the agent that started it, its start and its end.
type Run = (String, f64, Option<f64>);

/// The runs that are in `log`, of each agent together.
fn script_runs(log: &Path) -> Vec<Run> {
    let mut runs = BTreeMap::<String, Run>::new();
    for line in std::fs::read_to_string(log).unwrap_or_default().lines() {
        let [what, agent, pid, at] = line.split(' ').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        let (key, at) = (format!("{agent}/{pid}"), at.parse().unwrap());
        if what == "start" {
            let old = runs.insert(key, (agent.to_owned(), at, None));
            assert!(old.is_none(), "{line}");
        } else {
            runs.get_mut(&key).unwrap().2 = Some(at);
        }
    }
    let mut runs: Vec<_> = runs.into_values().collect();
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    runs
}

/// The status of each check of the client, but for that of its gossip.
fn of_checks(checks: &Value) -> BTreeMap<String, String> {
    let all = checks.as_array().into_iter().flatten();
    let all = all.chain(checks.as_object().into_iter().flat_map(|o| o.values()));
    let text = |c: &Value, key: &str| c[key].as_str().unwrap().to_owned();
    let all = all.map(|c| (text(c, "CheckID"), text(c, "Status")));
    all.filter(|(id, _)| id != "serfHealth").collect()
}

/// Looks at the catalog of the server at `addr` until the number of looks that it returns is dropped, and
/// notes each state of the checks there that is not `want`, and each look without an answer.
fn watch(
    addr: String,
    want: BTreeMap<String, String>,
    wrong: Arc<Mutex<Vec<String>>>,
) -> Arc<AtomicU64> {
    let looks = Arc::<AtomicU64>::default();
    let count = Arc::clone(&looks);
    std::thread::spawn(move || {
        while Arc::strong_count(&count) > 1 {
            let answer = send(&addr, "GET", "/v1/health/node/c1", "");
            let found = answer.map(|(status, body)| {
                (status, serde_json::from_slice(&body).map(|c| of_checks(&c)))
            });
            if !matches!(&found, Some((200, Ok(found))) if *found == want) {
                wrong.lock().unwrap().push(format!("{found:?}"));
            }
            count.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    looks
}

/// Kills a client agent with a check of every type `rounds` times and starts it again.
fn kills_with_checks(rounds: u32) {
    let (seed, mut random) = random();
    let dir = tempfile::tempdir().unwrap();
    let targets = Targets::start(Ipv4Addr::LOCALHOST.into());
    let log = dir.path().join("script.log");
    let server = Agent::start(&["-dev"], dir.path());

    let file = dir.path().join("checks.json");
    // $PPID is another one once the agent is dead.
    let script = format!(
        "P=$PPID; say() {{ echo $1 $P $$ $(date +%s.%N) >> \"$0\"; }}; say start; sleep {}; say end",
        SCRIPT.as_secs()
    );
    let args = json!(["sh", "-c", script, log]);
    let script = json!({"CheckID": "script", "Name": "script", "Args": args, "Interval": "1s"});
    let of_file = json!({
        "enable_script_checks": true,
        "service": {"name": "file", "checks": [script]},
    });
    std::fs::write(&file, of_file.to_string()).unwrap();
    let args = [
        "-node=c1",
        "-retry-interval=1s",
        &format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        &format!("-data-dir={}", dir.path().join("c1").display()),
        &format!("-config-file={}", file.display()),
    ];
    let of_client = |ports| {
        let mut cmd = command(ports, &args, dir.path());
        cmd.env("DOCKER_HOST", targets.docker_host());
        cmd
    };
    let mut agent = Agent::start_as(of_client);
    let put = |agent: &Agent, path: &str, body: &str| {
        let (status, text) = send(&agent.http_addr(), "PUT", path, body).unwrap();
        assert_eq!(status, 200, "{path}: {}", String::from_utf8_lossy(&text));
    };

    let mut checks = targets.checks();
    checks.push(json!({"CheckID": "ttl", "Name": "ttl", "TTL": "10h"}));
    checks.push(json!({"CheckID": "alias", "Name": "alias", "AliasService": "file"}));
    let web = json!({"Name": "web", "Checks": checks});
    // One that is critical all the time, so that a state is no mere default.
    let down = json!({"CheckID": "down", "Name": "down", "Args": ["sh", "-c", "exit 2"], "Interval": "1s"});
    let bad = json!({"Name": "bad", "Checks": [down]});
    for body in [web, bad] {
        put(&agent, "/v1/agent/service/register", &body.to_string());
    }
    put(&agent, "/v1/agent/check/pass/ttl", "");
    let ids = [
        "http", "tcp", "udp", "grpc", "h2ping", "docker", "ttl", "alias", "script",
    ];
    let mut want: BTreeMap<_, _> = ids.map(|id| (id.to_owned(), "passing".to_owned())).into();
    want.insert("down".to_owned(), "critical".to_owned());
    let in_catalog = || of_checks(&get(&server, "/v1/health/node/c1"));
    wait_until("all checks", BOUND, || in_catalog() == want);

    let wrong = Arc::<Mutex<Vec<String>>>::default();
    let looks = watch(server.http_addr(), want.clone(), Arc::clone(&wrong));
    for round in 0..rounds {
        if round == 0 {
            // One that runs, whatever the seed.
            let runs = || script_runs(&log).iter().any(|run| run.2.is_none());
            wait_until("a script", BOUND, runs);
        }
        // Every fourth does not come to its start.
        let moment = Duration::from_millis(match random.below(4) {
            0 if round > 0 => random.below(300),
            _ => {
                wait_until("the start", BOUND, || {
                    agent.has_started() || agent.exited().is_some()
                });
                let status = of_checks(&get(&agent, "/v1/agent/checks"));
                assert_eq!(status, want, "seed {seed}, before round {round}");
                if round == 0 { 0 } else { random.below(4_000) }
            }
        });
        let what = format!("seed {seed}, round {round}, killed after {moment:?}");
        println!("{what}");
        std::thread::sleep(moment);
        assert!(agent.exited().is_none(), "{what}: {}", agent.log());
        agent.signal(Signal::SIGKILL);
        agent.child.wait().unwrap();
        agent = Agent::run(of_client(agent.ports), agent.ports);
        let before = looks.load(Ordering::SeqCst);
        // The second of them began after the kill.
        wait_until("looks", BOUND, || looks.load(Ordering::SeqCst) > before + 1);
        assert_eq!(*wrong.lock().unwrap(), [""; 0], "{what}");
    }

    // They all go on.
    let (before, runs) = (targets.asked(), script_runs(&log).len());
    assert_eq!(before.len(), 6, "{before:?}");
    wait_until("a run of each", BOUND, || {
        let more = targets.asked().iter().all(|(id, n)| *n > before[id] + 1);
        more && script_runs(&log).len() > runs + 1
    });
    assert_eq!(*wrong.lock().unwrap(), [""; 0], "seed {seed}");
    drop(looks);
    agent.signal(Signal::SIGKILL);
    agent.child.wait().unwrap();

    // Each script came to its end, and of one agent there was one at a time.
    let all_ended = || script_runs(&log).iter().all(|run| run.2.is_some());
    wait_until("the end of the scripts", BOUND, all_ended);
    let runs = script_runs(&log);
    for pair in runs.windows(2) {
        let same = pair[0].0 == pair[1].0;
        assert!(!same || pair[0].2.unwrap() <= pair[1].1, "{pair:?}");
    }
}

fn kills_of_a_client(rounds: u32) {
    let dir = tempfile::tempdir().unwrap();
    let server = Agent::start(&["-dev"], dir.path());
    let args = [
        "-node=c1",
        "-retry-interval=1s",
        &format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        &format!("-data-dir={}", dir.path().join("c1").display()),
    ];
    kills(rounds, "c1", Some(&server), &args, dir.path(), None);
}

fn kills_in_a_reload(rounds: u32) {
    let dir = tempfile::tempdir().unwrap();
    let server = Agent::start(&["-dev"], dir.path());
    let sets = Sets::new(dir.path());
    let args = [
        "-node=c1",
        "-retry-interval=1s",
        &format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        &format!("-data-dir={}", dir.path().join("c1").display()),
        &format!("-config-dir={}", sets.link().display()),
    ];
    kills(rounds, "c1", Some(&server), &args, dir.path(), Some(&sets));
}

fn kills_of_a_server(rounds: u32) {
    let dir = tempfile::tempdir().unwrap();
    let args = [
        "-server",
        "-bootstrap-expect=1",
        &format!("-data-dir={}", dir.path().join("n1").display()),
    ];
    kills(rounds, "n1", None, &args, dir.path(), None);
}

// req: AGT-003, AE-001 (rulings M9-Q6 and M9-Q7)
#[test]
fn a_client_agent_that_is_killed_keeps_what_it_answered() {
    kills_of_a_client(10);
}

// req: AGT-003, AE-001 (rulings M9-Q6 and M9-Q7)
#[test]
fn a_server_that_is_killed_keeps_what_it_answered() {
    kills_of_a_server(5);
}

// req: AGT-003, CHK-001 (rulings M11-Q6, M11-Q11 and M11-Q14)
#[test]
fn no_kill_turns_a_check_critical() {
    kills_with_checks(10);
}

// req: AGT-003 (rulings M13-Q1 and M13-Q2)
#[test]
fn kill_in_a_reload() {
    kills_in_a_reload(5);
}

// req: AGT-003
#[test]
#[ignore = "takes some 15 minutes: the job `restart` of the nightly run"]
fn two_hundred_kills_of_a_client_agent() {
    kills_of_a_client(200);
}

// req: AGT-003
#[test]
#[ignore = "takes some minutes: the job `restart` of the nightly run"]
fn fifty_kills_of_a_server() {
    kills_of_a_server(50);
}

// req: AGT-003, CHK-001
#[test]
#[ignore = "takes some minutes: the job `restart` of the nightly run"]
fn two_hundred_kills_with_checks() {
    kills_with_checks(200);
}

// req: AGT-003 (rulings M13-Q1 and M13-Q2)
#[test]
#[ignore = "takes some 15 minutes: the job `restart` of the nightly run"]
fn two_hundred_kills_in_a_reload() {
    kills_in_a_reload(200);
}
