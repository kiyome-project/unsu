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

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};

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

/// Kills the agent of `node` with `args` `rounds` times and starts it again; `server` has its catalog if
/// it is a client. `UNSU_SEED` gives the seed of a round that failed; the times on the machine differ.
fn kills(rounds: u32, node: &str, server: Option<&Agent>, args: &[&str], tmp: &Path) {
    let seed = std::env::var("UNSU_SEED").map(|s| s.parse().unwrap());
    let seed = seed.unwrap_or_else(|_| RandomState::new().hash_one(0));
    let mut random = Random(seed);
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

fn kills_of_a_client(rounds: u32) {
    let dir = tempfile::tempdir().unwrap();
    let server = Agent::start(&["-dev"], dir.path());
    let args = [
        "-node=c1",
        "-retry-interval=1s",
        &format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        &format!("-data-dir={}", dir.path().join("c1").display()),
    ];
    kills(rounds, "c1", Some(&server), &args, dir.path());
}

fn kills_of_a_server(rounds: u32) {
    let dir = tempfile::tempdir().unwrap();
    let args = [
        "-server",
        "-bootstrap-expect=1",
        &format!("-data-dir={}", dir.path().join("n1").display()),
    ];
    kills(rounds, "n1", None, &args, dir.path());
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
