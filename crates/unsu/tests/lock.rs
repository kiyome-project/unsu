//! The lock and the semaphore of `unsu-api` against real servers: the requests and the keys are
//! those that Consul's client was recorded with, one keeps the other out, and holders never overlap
//! while a leader dies.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use serde_json::Value;
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use unsu_api::{Client, Held, LockFailure, LockOptions, Settings, acquire};

const S: Duration = Duration::from_secs(1);
const GRACE: Duration = Duration::from_secs(5);

fn client(addr: &str) -> Client {
    let address = addr.to_owned();
    let settings = Settings {
        address,
        ..Settings::default()
    };
    Client::new(settings).unwrap()
}

fn options(prefix: &str, limit: u32) -> LockOptions {
    LockOptions {
        prefix: prefix.to_owned(),
        limit,
        name: Some("mine".to_owned()),
        timeout: None,
        monitor_retry: 3,
        grace: GRACE,
        datacenter: None,
        unanswered: CancellationToken::new(),
    }
}

/// The status and the body of the answer to `METHOD PATH`.
fn send(addr: &str, method: &str, path: &str, body: &[u8]) -> (u16, String) {
    let url = format!("http://{addr}{path}");
    let body = (!body.is_empty()).then_some(body);
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    let answer = answer.unwrap();
    (answer.status, String::from_utf8(answer.body).unwrap())
}

fn json(addr: &str, path: &str) -> Vec<Value> {
    let (status, body) = send(addr, "GET", path, b"");
    if status == 404 {
        return Vec::new();
    }
    serde_json::from_str(&body).unwrap()
}

/// An agent with a leader that has registered it, so that it can have sessions.
fn alone(tmp: &Path) -> Agent {
    let agent = Agent::start(&["-dev"], tmp);
    let addr = agent.http_addr();
    wait_until("its check", BOUND, || {
        !json(&addr, "/v1/health/node/n1").is_empty()
    });
    agent
}

/// Passes each connection on to `to` and keeps what it asked: the request line and the body.
fn logging(to: String) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let lines = Arc::<Mutex<Vec<String>>>::default();
    let all = Arc::clone(&lines);
    std::thread::spawn(move || {
        for from in listener.incoming() {
            let (mut from, all, to) = (from.unwrap(), Arc::clone(&all), to.clone());
            std::thread::spawn(move || {
                let mut to = TcpStream::connect(to).unwrap();
                let mut answers = to.try_clone().unwrap();
                let mut back = from.try_clone().unwrap();
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut answers, &mut back);
                    let _ = back.shutdown(std::net::Shutdown::Both);
                });
                // One request for each connection, with a body that comes at once or behind it.
                let (mut got, mut buf) = (Vec::new(), [0; 4096]);
                while let Ok(n @ 1..) = from.read(&mut buf) {
                    got.extend(&buf[..n]);
                    to.write_all(&buf[..n]).unwrap();
                    let text = String::from_utf8_lossy(&got).to_lowercase();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let length = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "));
                    if body.len() >= length.map_or(0, |l| l.parse().unwrap()) {
                        let text = String::from_utf8_lossy(&got).into_owned();
                        let line = text.split(" HTTP/1.1").next().unwrap();
                        let body = text.split_once("\r\n\r\n").unwrap().1;
                        all.lock().unwrap().push(format!("{line} {body}"));
                        got.clear();
                    }
                }
            });
        }
    });
    (addr, lines)
}

/// The section `head` of a recording.
fn recorded(file: &str, head: &str) -> Vec<String> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/more/");
    let text = std::fs::read_to_string(format!("{dir}{file}")).unwrap();
    let mut sections = text.split("\n## ");
    let head = format!("{head}\n");
    let found = sections.find_map(|s| s.trim_start_matches("## ").strip_prefix(&head));
    let lines = found.expect(&head).lines();
    lines.filter(|l| !l.is_empty()).map(str::to_owned).collect()
}

/// The method, the path and the body of a recorded request, with `id` for the session.
fn parts(line: &str, id: &str) -> Option<(String, String, String)> {
    let (asked, _) = line.split_once(" -> ")?;
    let (asked, body) = asked.split_once(" body='").unwrap_or((asked, "'"));
    let (method, path) = asked.split_once(' ')?;
    let at = path.find("<id-").map(|i| &path[i..i + 6]);
    let path = at.map_or(path.to_owned(), |mask| path.replace(mask, id));
    let mut body = body
        .trim_end_matches('\'')
        .replace("\\n", "")
        .replace("\\'", "'");
    if let Some(i) = body.find("<id-") {
        let mask = body[i..i + 6].to_owned();
        body = body.replace(&mask, id);
    }
    Some((method.to_owned(), path, body))
}

/// The path and its query in order, without an index that differs from run to run.
fn shape(path: &str) -> (String, BTreeSet<String>) {
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let query = query
        .split('&')
        .map(|part| match part.strip_prefix("cas=") {
            Some(n) if n != "0" => "cas=<n>".to_owned(),
            _ => part.to_owned(),
        });
    (path.to_owned(), query.collect())
}

// req: LOCK-001 (`fixtures/cli/more/f1-names.txt`)
#[tokio::test(flavor = "multi_thread")]
async fn it_writes_what_consul_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path());
    let (addr, lines) = logging(agent.http_addr());
    let c = client(&addr);
    let all = recorded_prefixes();
    for (limit, want) in [(1, &all[0]), (2, &all[1])] {
        lines.lock().unwrap().clear();
        let held = acquire(&c, options("p", limit), CancellationToken::new()).await;
        let mut held = held.unwrap();
        let id = held.session().to_owned();
        // Long enough for one renewal, which the recording leaves out.
        let lost = timeout(6 * S, held.lost()).await;
        assert!(lost.is_err(), "{lost:?}");
        assert!(held.release().await.unwrap());
        let mut writes = lines.lock().unwrap().clone();
        let before = writes.len();
        writes.retain(|l| *l != format!("PUT /v1/session/renew/{id} "));
        assert_eq!(before - writes.len(), 1);
        // Who is no leader any more must not say that it is held.
        let is_watch = |l: &String| l.starts_with("GET") && l.contains("consistent");
        assert!(writes.iter().any(is_watch), "{writes:?}");
        let writes = writes.iter().filter(|l| !l.starts_with("GET"));
        let got: Vec<_> = writes
            .map(|l| l.splitn(3, ' ').map(str::to_owned).collect::<Vec<_>>())
            .map(|l| (l[0].clone(), shape(&l[1]), l[2].trim_end().to_owned()))
            .collect();
        let want: Vec<_> = want
            .iter()
            .filter_map(|l| parts(l, &id))
            .filter(|(method, ..)| method != "GET")
            .map(|(method, path, body)| {
                (
                    method,
                    shape(&path),
                    body.replace("Consul lock for 'sleep 0.5' at 'p'", "mine"),
                )
            })
            .collect();
        assert_eq!(got, want);
        assert_eq!(json(&addr, "/v1/kv/?recurse"), Vec::<Value>::new());
        assert_eq!(json(&addr, "/v1/session/list"), Vec::<Value>::new());
    }
}

/// The requests of `consul lock` at the prefix `p`: the lock, then the semaphore of two.
fn recorded_prefixes() -> [Vec<String>; 2] {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/more/");
    let text = std::fs::read_to_string(format!("{dir}f1-names.txt")).unwrap();
    let all = text
        .split("\n## ")
        .filter_map(|s| s.strip_prefix("prefix 'p': requests\n"));
    let mut all = all.map(|s| s.lines().map(str::to_owned).collect());
    [all.next().unwrap(), all.next().unwrap()]
}

// req: LOCK-001 (`fixtures/cli/more/f1-lock.txt`, `f1-semaphore.txt`)
#[tokio::test(flavor = "multi_thread")]
async fn the_keys_and_sessions_are_as_recorded() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path());
    let addr = agent.http_addr();
    let c = client(&addr);
    for (prefix, limit, file, section) in [
        ("one", 1, "f1-lock.txt", "held"),
        ("sem", 2, "f1-semaphore.txt", "one holds"),
    ] {
        let held = acquire(&c, options(prefix, limit), CancellationToken::new()).await;
        let held = held.unwrap();
        let tidy = |line: &str| {
            let line = line.replace("<n>", "9").replace("<id-1>", held.session());
            // The value stands there as text within quotes, unescaped.
            let line = line
                .replace("\"{\"", "{\"")
                .replace("}\", \"Create", "}, \"Create");
            let mut value: Value = serde_json::from_str(&line).expect(&line);
            for name in ["CreateIndex", "ModifyIndex"] {
                value[name] = Value::from(9);
            }
            value
        };
        let (mut keys, mut sessions) = (Vec::new(), Vec::new());
        for line in recorded(file, section) {
            match line.strip_prefix("session ") {
                Some(line) => {
                    let mut session = tidy(line);
                    session["Name"] = "mine".into();
                    session["Node"] = "n1".into();
                    sessions.push(session);
                }
                None => keys.push(tidy(&line)),
            }
        }
        let mut got = json(&addr, &format!("/v1/kv/{prefix}?recurse"));
        for entry in &mut got {
            entry["CreateIndex"] = 9.into();
            entry["ModifyIndex"] = 9.into();
            if entry["Key"] == "sem/.lock" {
                let raw = send(&addr, "GET", "/v1/kv/sem/.lock?raw", b"").1;
                let want = format!(
                    "{{\"Limit\":2,\"Holders\":{{\"{}\":true}}}}",
                    held.session()
                );
                assert_eq!(raw, want);
                entry["Value"] = serde_json::from_str(&raw).unwrap();
            }
        }
        assert_eq!(got, keys);
        let mut got = json(&addr, "/v1/session/list");
        for session in &mut got {
            session["CreateIndex"] = 9.into();
            session["ModifyIndex"] = 9.into();
        }
        assert_eq!(got, sessions);
        assert!(held.release().await.unwrap());
    }
}

/// Sends the recorded requests that write, and gives the session's ID. `others` stay in a semaphore
/// that this one leaves.
fn replay(addr: &str, lines: &[String], id: Option<String>, others: &str) -> String {
    let mut id = id.unwrap_or_default();
    for line in lines {
        let Some((method, path, body)) = parts(line, &id) else {
            continue;
        };
        if method == "GET" {
            continue;
        }
        let body = body.replace("{}", &format!("{{{others}}}"));
        let lock = json(addr, "/v1/kv/p/.lock");
        let at = lock
            .first()
            .map_or(0, |e| e["ModifyIndex"].as_u64().unwrap());
        let path = path.replace("<n>", &at.to_string());
        let (status, body) = send(addr, &method, &path, body.as_bytes());
        assert_eq!(status, 200, "{line}: {body}");
        if path.ends_with("create") {
            let created: Value = serde_json::from_str(&body).unwrap();
            created["ID"].as_str().unwrap().clone_into(&mut id);
        } else {
            assert_eq!(body.trim(), "true", "{line}");
        }
    }
    id
}

// req: LOCK-001 (`fixtures/cli/more/f1-names.txt`)
#[tokio::test(flavor = "multi_thread")]
async fn it_and_a_holder_in_consuls_form_keep_each_other_out() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path());
    let addr = agent.http_addr();
    let c = client(&addr);
    for (i, all) in recorded_prefixes().iter().enumerate() {
        let limit = u32::try_from(i).unwrap() + 1;
        let held = all.iter().position(|l| l == "-- while held").unwrap();
        let (first, end) = all.split_at(held);
        let id = replay(&addr, first, None, "");
        // The second place of a semaphore is ours.
        let ours = if limit == 2 {
            Some(get(&c, limit).await)
        } else {
            None
        };
        let o = LockOptions {
            timeout: Some(2 * S),
            ..options("p", limit)
        };
        let began = Instant::now();
        let e = acquire(&c, o, CancellationToken::new()).await;
        let e = e.err().expect("no place");
        assert_eq!((e.failure, &e.left), (LockFailure::TimedOut, &None), "{e}");
        assert!(began.elapsed() < 10 * S, "{:?}", began.elapsed());
        assert_eq!(json(&addr, "/v1/session/list").len(), i + 1);
        // The other goes while one of ours waits.
        let others = ours.as_ref().map(|o| format!("\"{}\":true", o.session()));
        let (a, others) = (addr.clone(), others.unwrap_or_default());
        // Its last `DELETE` is refused if ours was faster.
        let end = end
            .iter()
            .filter(|l| !l.starts_with("DELETE /v1/kv/p/.lock"));
        let end: Vec<_> = end.cloned().collect();
        let went = tokio::task::spawn_blocking(move || {
            std::thread::sleep(S);
            replay(&a, &end, Some(id), &others);
        });
        let next = get(&c, limit).await;
        went.await.unwrap();
        if let Some(ours) = ours {
            // The keys are still used, so they stay.
            assert!(!ours.release().await.unwrap());
        } else {
            // Its form gets no lock that ours has.
            let body = send(&addr, "PUT", "/v1/session/create", b"{}").1;
            let other: Value = serde_json::from_str(&body).unwrap();
            let id = other["ID"].as_str().unwrap();
            let path = format!("/v1/kv/p/.lock?acquire={id}&flags=3304740253564472344");
            assert_eq!(send(&addr, "PUT", &path, b"").1.trim(), "false");
            send(&addr, "PUT", &format!("/v1/session/destroy/{id}"), b"");
        }
        assert!(next.release().await.unwrap());
        assert_eq!(json(&addr, "/v1/kv/?recurse"), Vec::<Value>::new());
        assert_eq!(json(&addr, "/v1/session/list"), Vec::<Value>::new());
    }
}

async fn get(c: &Client, limit: u32) -> Held<'_> {
    let held = acquire(c, options("p", limit), CancellationToken::new()).await;
    held.unwrap()
}

// req: LOCK-001 (cli.md §6.5.1, §6.5.2)
#[tokio::test(flavor = "multi_thread")]
async fn what_cannot_be_taken_leaves_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path());
    let addr = agent.http_addr();
    let c = client(&addr);
    let held = get(&c, 2).await;
    send(&addr, "PUT", "/v1/kv/foreign/.lock?flags=7", b"x");
    let before = json(&addr, "/v1/kv/?recurse");
    for (prefix, limit, why) in [
        ("p", 3, "semaphore limit conflict (lock: 2, local: 3)"),
        ("p", 1, "Existing key does not match lock use"),
        ("foreign", 1, "Existing key does not match lock use"),
        ("foreign", 2, "Existing key does not match semaphore use"),
    ] {
        let e = acquire(&c, options(prefix, limit), CancellationToken::new()).await;
        let e = e.err().expect(why);
        assert_eq!(
            (e.failure, &*e.why, e.left),
            (LockFailure::Failed, why, None)
        );
        assert_eq!(json(&addr, "/v1/kv/?recurse"), before);
        assert_eq!(json(&addr, "/v1/session/list").len(), 1);
    }
    // One that is stopped while it waits
    let more = get(&c, 2).await;
    let stop = CancellationToken::new();
    let (e, ()) = tokio::join!(acquire(&c, options("p", 2), stop.clone()), async {
        sleep(S).await;
        stop.cancel();
    });
    let e = e.err().expect("stopped");
    assert_eq!((e.failure, e.left), (LockFailure::Stopped, None));
    assert_eq!(json(&addr, "/v1/session/list").len(), 2);
    assert!(!more.release().await.unwrap());
    assert!(held.release().await.unwrap());
    // Only the foreign key
    assert_eq!(json(&addr, "/v1/kv/?recurse").len(), 1);
    assert_eq!(json(&addr, "/v1/session/list"), Vec::<Value>::new());
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(flavor = "multi_thread")]
async fn a_lock_that_is_lost_leaves_a_time_of_grace() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path());
    let addr = agent.http_addr();
    let c = client(&addr);
    let mut held = get(&c, 1).await;
    let path = format!("/v1/session/destroy/{}", held.session());
    send(&addr, "PUT", &path, b"");
    let since = Instant::now();
    let lost = held.lost().await;
    assert!(since.elapsed() < S, "{lost:?}");
    lost.deadline().await;
    let took = since.elapsed();
    assert!(took > S * 49 / 10 && took < 7 * S, "{took:?}");
    let _ = held.release().await;
}

/// The arguments of server `i` of three that joins `others`.
fn args(i: usize, others: &[&Agent], dir: &Path) -> Vec<String> {
    let mut args = vec![
        "-server".to_owned(),
        "-bootstrap-expect=3".to_owned(),
        "-hcl=performance { raft_multiplier = 1 }".to_owned(),
        format!("-node=s{i}"),
        format!("-data-dir={}", dir.join(format!("data{i}")).display()),
    ];
    let join = |a: &&Agent| format!("-retry-join=127.0.0.1:{}", a.ports[1]);
    args.extend(others.iter().map(join));
    args
}

fn strs(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

/// Which of `all` leads by its own word.
fn leader(all: &[Option<Agent>]) -> Option<usize> {
    all.iter().position(|a| {
        a.as_ref().is_some_and(|a| {
            let url = format!("http://{}/v1/agent/self", a.http_addr());
            let answer = HttpTransport::default().send("GET", &url, &BTreeMap::new(), None);
            let text = answer.map(|a| String::from_utf8(a.body).unwrap());
            text.is_ok_and(|t| t.replace(' ', "").contains("\"leader\":\"true\""))
        })
    })
}

// req: LOCK-001
#[tokio::test(flavor = "multi_thread")]
async fn holders_never_overlap_while_leaders_die() {
    const ROUNDS: u32 = 100;
    let tmp = tempfile::tempdir().unwrap();
    let mut servers: Vec<Option<Agent>> = Vec::new();
    for i in 0..3 {
        let others: Vec<_> = servers.iter().flatten().collect();
        let args = args(i, &others, tmp.path());
        servers.push(Some(Agent::start(&strs(&args), tmp.path())));
    }
    let addrs: Vec<_> = servers.iter().flatten().map(Agent::http_addr).collect();
    let is_up = || {
        (0..3).all(|i| {
            let url = format!("http://{}/v1/health/node/s{i}?stale", addrs[i]);
            let answer = HttpTransport::default().send("GET", &url, &BTreeMap::new(), None);
            answer.is_ok_and(|a| a.status == 200 && a.body.len() > 10)
        })
    };
    let end = Instant::now() + BOUND;
    while !is_up() {
        let logs: Vec<_> = servers.iter().flatten().map(Agent::log).collect();
        assert!(Instant::now() < end, "{}", logs.join("\n"));
        sleep(S / 10).await;
    }
    // (rounds, holders now), for the lock and for the semaphore of two.
    let counts: Arc<[(AtomicU32, AtomicU32); 2]> = Arc::default();
    let (lost, over) = (Arc::<AtomicU32>::default(), Arc::<AtomicBool>::default());
    // While a server dies, whoever holds it goes on until it is lost.
    let stay = Arc::<AtomicBool>::default();
    let mut workers = Vec::new();
    for i in 0..8_usize {
        let (addr, counts) = (addrs[i % 3].clone(), Arc::clone(&counts));
        let (lost, over, stay) = (Arc::clone(&lost), Arc::clone(&over), Arc::clone(&stay));
        workers.push(tokio::spawn(async move {
            let (c, which) = (client(&addr), i / 4);
            let limit = u32::try_from(which).unwrap() + 1;
            let (rounds, now) = &counts[which];
            while !over.load(SeqCst) {
                let held = acquire(
                    &c,
                    options(["lock", "semaphore"][which], limit),
                    CancellationToken::new(),
                );
                let Ok(mut held) = held.await else {
                    sleep(S / 5).await;
                    continue;
                };
                let others = now.fetch_add(1, SeqCst);
                assert!(others < limit, "{others} hold it already");
                rounds.fetch_add(1, SeqCst);
                let works = async {
                    sleep(Duration::from_millis(20 + 40 * i as u64)).await;
                    while stay.load(SeqCst) {
                        sleep(S / 20).await;
                    }
                };
                let end = tokio::select! {
                    end = held.lost() => Some(end),
                    () = works => None,
                };
                if let Some(end) = end {
                    lost.fetch_add(1, SeqCst);
                    end.deadline().await;
                }
                now.fetch_sub(1, SeqCst);
                let _ = held.release().await;
            }
        }));
    }
    let done = |n: u32| counts.iter().all(|(rounds, _)| rounds.load(SeqCst) >= n);
    let end = Instant::now() + 5 * BOUND;
    for kill in [20, 40, 60, 80, ROUNDS] {
        while !done(kill) {
            assert!(Instant::now() < end, "{counts:?}");
            // A worker has ended only if it saw two.
            assert!(workers.iter().all(|w| !w.is_finished()));
            sleep(S / 20).await;
        }
        if kill == ROUNDS {
            break;
        }
        // It comes back with its data, as the others are the majority.
        stay.store(true, SeqCst);
        sleep(S).await;
        let dead = loop {
            if let Some(i) = leader(&servers) {
                break i;
            }
            sleep(S / 10).await;
        };
        let ports = servers[dead].take().unwrap().ports;
        sleep(6 * S).await;
        let others: Vec<_> = servers.iter().flatten().collect();
        let args = args(dead, &others, tmp.path());
        servers[dead] = Some(Agent::spawn(ports, &strs(&args), tmp.path()));
        sleep(6 * S).await;
        stay.store(false, SeqCst);
    }
    over.store(true, SeqCst);
    for worker in workers {
        worker.await.unwrap();
    }
    #[allow(clippy::print_stderr)] // the figures of the run
    {
        eprintln!("rounds of the lock and the semaphore: {counts:?}, lost: {lost:?}");
    }
}
