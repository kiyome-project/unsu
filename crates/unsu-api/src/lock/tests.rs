//! Against a cluster in memory with paused time, so that every order of events can be had. It is as
//! strict as the protocol allows: a session ends [`TTL`] after its last renewal, not twice that.
//! The same against real servers: `crates/unsu/tests/lock.rs`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use kiyome_gotypes::Bytes;
use tokio::sync::Notify;

use super::*;

const S: Duration = Duration::from_secs(1);
const GRACE: Duration = Duration::from_secs(5);

struct Session {
    ends: Instant,
    is_delete: bool,
}

#[derive(Default)]
struct State {
    index: u64,
    created: u64,
    keys: BTreeMap<String, DirEntry>,
    sessions: BTreeMap<String, Session>,
    /// Until when nobody can take a key.
    delays: BTreeMap<String, Instant>,
    delay: Duration,
}

impl State {
    fn end(&mut self, id: &str) {
        let Some(session) = self.sessions.remove(id) else {
            return;
        };
        self.index += 1;
        let held: Vec<_> = self.keys.values().filter(|e| e.session == id).collect();
        for key in held.into_iter().map(|e| e.key.clone()).collect::<Vec<_>>() {
            self.delays.insert(key.clone(), Instant::now() + self.delay);
            if session.is_delete {
                self.keys.remove(&key);
            } else if let Some(e) = self.keys.get_mut(&key) {
                e.session = String::new();
                e.modify_index = self.index;
            }
        }
    }

    /// Ends the sessions whose time is over.
    fn expire(&mut self) {
        let now = Instant::now();
        let over = self.sessions.iter().filter(|(_, s)| s.ends <= now);
        for id in over.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            self.end(&id);
        }
    }

    fn put(&mut self, key: &str, value: &[u8], how: &KvPut) -> Result<bool, Error> {
        let old = self.keys.get(key).cloned().unwrap_or_default();
        if how.cas.is_some_and(|cas| cas != old.modify_index) {
            return Ok(false);
        }
        let mut session = old.session.clone();
        if let Some(id) = &how.acquire {
            if !self.sessions.contains_key(id) {
                return Err(broken(&format!("invalid session \"{id}\"")));
            }
            let is_delayed = self.delays.get(key).is_some_and(|d| *d > Instant::now());
            if is_delayed || !(session.is_empty() || session == *id) {
                return Ok(false);
            }
            session.clone_from(id);
        }
        if let Some(id) = &how.release {
            if session.is_empty() || session != *id {
                return Ok(false);
            }
            session = String::new();
        }
        self.index += 1;
        let entry = DirEntry {
            key: key.to_owned(),
            flags: how.flags,
            value: (!value.is_empty()).then(|| Bytes(value.to_vec())),
            session,
            modify_index: self.index,
            ..old
        };
        self.keys.insert(key.to_owned(), entry);
        Ok(true)
    }

    fn delete(&mut self, key: &str, cas: Option<u64>) -> bool {
        let Some(found) = self.keys.get(key) else {
            return true;
        };
        if cas.is_some_and(|cas| cas != found.modify_index) {
            return false;
        }
        self.index += 1;
        self.keys.remove(key);
        true
    }
}

fn broken(why: &str) -> Error {
    let body = why.to_owned();
    let (code, index) = (500, None);
    Error::Status { code, body, index }
}

#[derive(Default)]
struct World {
    state: Mutex<State>,
    changed: Notify,
}

impl World {
    fn with<T>(&self, work: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.state.lock().unwrap();
        let before = state.index;
        state.expire();
        let done = work(&mut state);
        if state.index != before {
            self.changed.notify_waiters();
        }
        done
    }
}

/// What happens to a request.
#[derive(Clone, Copy, Debug)]
enum Fault {
    None,
    /// Nobody listens.
    Refused,
    /// A 500 that did nothing.
    Broken,
    /// It is lost, and no answer comes.
    Hangs,
    /// It is done, and the connection breaks before the answer.
    Lost,
    /// It is done so much later, and no answer comes.
    Late(Duration),
    /// It is done after this time, and answered after as long again.
    Slow(Duration),
}

type Script = Box<dyn FnMut(&str) -> Fault + Send>;

/// An agent, and the line of each request that it got.
#[derive(Clone)]
struct Sim {
    world: Arc<World>,
    began: Instant,
    /// What the host slept, in milliseconds.
    slept: Arc<AtomicU64>,
    script: Arc<Mutex<Script>>,
    lines: Arc<Mutex<Vec<String>>>,
}

impl Sim {
    fn new(world: &Arc<World>, script: impl FnMut(&str) -> Fault + Send + 'static) -> Self {
        Self {
            world: Arc::clone(world),
            began: Instant::now(),
            slept: Arc::default(),
            script: Arc::new(Mutex::new(Box::new(script))),
            lines: Arc::default(),
        }
    }

    fn sound(world: &Arc<World>) -> Self {
        Self::new(world, |_| Fault::None)
    }

    fn script(&self, script: impl FnMut(&str) -> Fault + Send + 'static) {
        *self.script.lock().unwrap() = Box::new(script);
    }

    async fn ask<T: Send + 'static>(
        &self,
        line: String,
        work: impl FnOnce(&mut State) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let fault = (*self.script.lock().unwrap())(&line);
        self.lines.lock().unwrap().push(line);
        let world = Arc::clone(&self.world);
        // A little, so that no loop runs without time.
        sleep(Duration::from_millis(1)).await;
        match fault {
            Fault::None => world.with(work),
            Fault::Refused => Err(Error::Connect("connection refused".to_owned())),
            Fault::Broken => Err(broken("broken")),
            Fault::Hangs => std::future::pending().await,
            Fault::Lost => {
                let _ = world.with(work);
                Err(Error::Lost("EOF".to_owned()))
            }
            Fault::Late(after) => {
                tokio::spawn(async move {
                    sleep(after).await;
                    let _ = world.with(work);
                });
                std::future::pending().await
            }
            Fault::Slow(half) => {
                let work = tokio::spawn(async move {
                    sleep(half).await;
                    world.with(work)
                });
                let done = work.await.unwrap();
                sleep(half).await;
                done
            }
        }
    }

    fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

impl Agent for Sim {
    fn now(&self) -> Duration {
        self.began.elapsed() + Duration::from_millis(self.slept.load(SeqCst))
    }

    async fn create(&self, session: &NewSession) -> Result<String, Error> {
        assert_eq!(session.ttl, "15s");
        let is_delete = session.behavior.as_deref() == Some("delete");
        self.ask("create".to_owned(), move |state| {
            state.created += 1;
            let id = format!("s-{}", state.created);
            let ends = Instant::now() + TTL;
            state
                .sessions
                .insert(id.clone(), Session { ends, is_delete });
            Ok(id)
        })
        .await
    }

    async fn renew(&self, id: &str) -> Result<bool, Error> {
        let (line, id) = (format!("renew {id}"), id.to_owned());
        self.ask(line, move |state| {
            let found = state.sessions.get_mut(&id);
            Ok(found.map(|s| s.ends = Instant::now() + TTL).is_some())
        })
        .await
    }

    async fn destroy(&self, id: &str) -> Result<(), Error> {
        let (line, id) = (format!("destroy {id}"), id.to_owned());
        self.ask(line, move |state| {
            state.end(&id);
            Ok(())
        })
        .await
    }

    async fn read(&self, key: &str, recurse: bool, query: Query) -> Read {
        let (index, wait) = query.wait.unwrap_or_default();
        let end = Instant::now() + wait;
        let mut line = Some(format!("read {key}"));
        loop {
            let key = key.to_owned();
            let look = move |state: &mut State| {
                let is_asked = |k: &str| k == key || recurse && k.starts_with(&key);
                let all = state.keys.values().filter(|e| is_asked(&e.key));
                let all: Vec<_> = all.cloned().collect();
                let at = all.iter().map(|e| e.modify_index).max();
                Ok((at.filter(|_| !recurse).unwrap_or(state.index).max(1), all))
            };
            let changed = self.world.changed.notified();
            let found = match line.take() {
                Some(line) => self.ask(line, look).await?,
                None => self.world.with(look)?,
            };
            if index == 0 || found.0 != index || Instant::now() >= end {
                return Ok(found);
            }
            // Sessions end without a request.
            let _ = timeout(S / 10, changed).await;
        }
    }

    async fn put(&self, key: &str, value: Vec<u8>, how: KvPut) -> Result<bool, Error> {
        let (line, key) = (format!("put {key}"), key.to_owned());
        self.ask(line, move |state| state.put(&key, &value, &how))
            .await
    }

    async fn delete(&self, key: &str, cas: Option<u64>) -> Result<bool, Error> {
        let (line, key) = (format!("delete {key}"), key.to_owned());
        self.ask(line, move |state| Ok(state.delete(&key, cas)))
            .await
    }
}

fn options(limit: u32) -> LockOptions {
    LockOptions {
        prefix: "p".to_owned(),
        limit,
        name: None,
        timeout: None,
        monitor_retry: 3,
        grace: GRACE,
        datacenter: None,
        unanswered: CancellationToken::new(),
    }
}

// req: LOCK-001: a wait that gets nowhere is not silent, and goes on.
#[tokio::test(start_paused = true)]
async fn writes_without_an_answer_are_told() {
    for limit in [1, 2] {
        let world = Arc::<World>::default();
        let agent = Sim::sound(&world);
        let began = Instant::now();
        // Those of the first 90 s.
        agent.script(move |line| {
            let is_lost = line.starts_with("put") && began.elapsed() < 90 * S;
            if is_lost { Fault::Hangs } else { Fault::None }
        });
        let options = options(limit);
        let told = options.unanswered.clone();
        let took = async {
            told.cancelled().await;
            began.elapsed()
        };
        let taking = Hold::acquire(agent, &options, CancellationToken::new());
        let (held, told) = tokio::join!(taking, took);
        assert!(told >= 60 * S && told < 80 * S, "{limit}: {told:?}");
        assert!(began.elapsed() >= 90 * S);
        assert!(held.unwrap().release().await.unwrap());
    }
}

async fn take(agent: &Sim, limit: u32) -> Result<Hold<Sim>, LockError> {
    Hold::acquire(agent.clone(), &options(limit), CancellationToken::new()).await
}

/// `took` is `want`, or up to a third of a second more.
fn assert_took(took: Duration, want: Duration) {
    let late = Duration::from_millis(330);
    assert!(took >= want && took < want + late, "{took:?}, not {want:?}");
}

/// Nothing is left, neither a key nor a session.
fn assert_clean(world: &World) {
    world.with(|state| {
        assert_eq!(state.keys.keys().collect::<Vec<_>>(), Vec::<&String>::new());
        assert!(state.sessions.is_empty());
    });
}

/// Loses the lock while `script` is on; when that was after the last good renewal had been sent, and
/// the end of the time that is safe.
async fn lose(limit: u32, retry: u32, fault: Fault, on: &'static str) -> (Duration, Duration) {
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let mut held = take(&agent, limit).await.unwrap();
    held.monitor_retry = retry;
    // Into the time after the first renewal.
    assert!(timeout(6 * S, held.lost()).await.is_err());
    agent.script(move |line| {
        if line.starts_with(on) {
            fault
        } else {
            Fault::None
        }
    });
    let (_, end) = timeout(60 * S, held.lost()).await.expect("not lost");
    let sent = held.clock.sent;
    assert!(end <= sent + TTL);
    (agent.now().saturating_sub(sent), end.saturating_sub(sent))
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(start_paused = true)]
async fn the_clock_runs_from_the_last_good_renewal() {
    for limit in [1, 2] {
        // Whatever the watch may still try, and though it reads that all is well.
        for (fault, on) in [
            (Fault::Hangs, "renew"),
            (Fault::Broken, "renew"),
            (Fault::Refused, "renew"),
            (Fault::Lost, "renew"),
            // An agent that hangs altogether.
            (Fault::Hangs, ""),
            (Fault::Refused, ""),
        ] {
            let (lost, end) = lose(limit, 99, fault, on).await;
            assert_took(lost, 10 * S);
            assert_took(end, 15 * S);
        }
    }
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(start_paused = true)]
async fn a_slow_renewal_counts_from_its_sending() {
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let mut held = take(&agent, 1).await.unwrap();
    agent.script(|line| {
        if line.starts_with("renew") {
            Fault::Slow(S)
        } else {
            Fault::None
        }
    });
    assert!(timeout(7 * S + S / 2, held.lost()).await.is_err());
    assert_took(agent.now().saturating_sub(held.clock.sent), 2 * S + S / 2);
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(start_paused = true)]
async fn a_renewal_that_hangs_leaves_time_for_another() {
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let mut held = take(&agent, 1).await.unwrap();
    let mut renewals = 0;
    agent.script(move |line| {
        renewals += u32::from(line.starts_with("renew"));
        // Every other one
        if line.starts_with("renew") && renewals % 2 == 1 {
            Fault::Hangs
        } else {
            Fault::None
        }
    });
    let lost = timeout(120 * S, held.lost()).await;
    assert!(lost.is_err(), "{lost:?}");
}

// req: LOCK-001 (cli.md §6.5.4)
#[tokio::test(start_paused = true)]
async fn the_watch_survives_as_many_failures_as_it_may() {
    for limit in [1, 2] {
        for (retry, secs) in [(0, 0), (3, 3)] {
            let world = Arc::default();
            let agent = Sim::sound(&world);
            let mut held = take(&agent, limit).await.unwrap();
            held.monitor_retry = retry;
            assert!(timeout(6 * S, held.lost()).await.is_err());
            // An outage that is a little shorter.
            let end = agent.now() + S * retry;
            let clock = agent.clone();
            agent.script(move |line| {
                if line.starts_with("read") && clock.now() < end {
                    Fault::Broken
                } else {
                    Fault::None
                }
            });
            assert!(timeout(30 * S, held.lost()).await.is_err());
            // One without an end.
            let since = agent.now();
            agent.script(|line| {
                if line.starts_with("read") {
                    Fault::Broken
                } else {
                    Fault::None
                }
            });
            let (why, end) = timeout(60 * S, held.lost()).await.expect("not lost");
            assert_eq!(
                why,
                "failed to read lock: Unexpected response code: 500 (broken)"
            );
            let took = agent.now().saturating_sub(since);
            // The read that waits when it begins may have a while to go.
            assert!(
                took >= secs * S && took <= secs * S + WATCH + S / 3,
                "{took:?}"
            );
            assert_eq!(end, agent.now() + GRACE);
        }
    }
}

// req: LOCK-001 (cli.md §6.5.5)
#[tokio::test(start_paused = true)]
async fn what_somebody_does_to_the_keys_is_seen_at_once() {
    type Do = fn(&mut State);
    let all: [(u32, bool, Do); 8] = [
        (1, true, |s| s.end("s-1")),
        (1, true, |s| assert!(s.delete("p/.lock", None))),
        (1, true, |s| {
            let release = Some("s-1".to_owned());
            let how = KvPut {
                release,
                ..KvPut::default()
            };
            assert!(s.put("p/.lock", b"", &how).unwrap());
        }),
        (1, false, |s| {
            // Only written over: the session has it still.
            assert!(s.put("p/.lock", b"x", &KvPut::default()).unwrap());
        }),
        (2, true, |s| s.end("s-1")),
        (2, true, |s| assert!(s.delete("p/.lock", None))),
        (2, true, |s| assert!(s.delete("p/s-1", None))),
        (2, true, |s| {
            let how = KvPut {
                flags: SEMAPHORE_FLAGS,
                ..KvPut::default()
            };
            let value = br#"{"Limit":2,"Holders":{"x":true}}"#;
            assert!(s.put("p/.lock", value, &how).unwrap());
        }),
    ];
    for (i, (limit, is_lost, what)) in all.into_iter().enumerate() {
        let world = Arc::<World>::default();
        let agent = Sim::sound(&world);
        let mut held = take(&agent, limit).await.unwrap();
        assert!(timeout(7 * S, held.lost()).await.is_err());
        world.with(what);
        let lost = timeout(S / 2, held.lost()).await;
        assert_eq!(lost.is_ok(), is_lost, "{i}");
    }
}

// req: LOCK-001 (cli.md §6.5.3, §6.5.5): a change that means nothing does not hide the next one.
#[tokio::test(start_paused = true)]
async fn the_second_of_two_changes_is_seen_at_once() {
    let world = Arc::<World>::default();
    let mut held = take(&Sim::sound(&world), 1).await.unwrap();
    let next = Sim::sound(&world);
    let changes = async {
        sleep(2 * S).await;
        let how = KvPut {
            flags: LOCK_FLAGS,
            ..KvPut::default()
        };
        world.with(|s| assert!(s.put("p/.lock", b"x", &how).unwrap()));
        sleep(S / 10).await;
        world.with(|s| s.end("s-1"));
        Instant::now()
    };
    let lost = async {
        held.lost().await;
        Instant::now()
    };
    let taken = async {
        take(&next, 1).await.unwrap();
        Instant::now()
    };
    let (ended, lost, taken) = tokio::join!(changes, lost, taken);
    for (what, at) in [("lost", lost), ("taken", taken)] {
        let took = at.duration_since(ended);
        assert!(took < S / 2, "{what} after {took:?}");
    }
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(start_paused = true)]
async fn a_host_that_has_slept_has_lost_its_lock() {
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let mut held = take(&agent, 1).await.unwrap();
    // It falls asleep while a renewal is under way, whose answer is there when it wakes up.
    agent.script(|line| {
        if line.starts_with("renew") {
            Fault::Slow(S / 10)
        } else {
            Fault::None
        }
    });
    let until_renewal = 5 * S + S / 10;
    assert!(timeout(until_renewal, held.lost()).await.is_err());
    agent.slept.fetch_add(3_600_000, SeqCst);
    let woke = Instant::now();
    let (why, end) = timeout(S, held.lost()).await.expect("not lost");
    assert!(
        why.ends_with("the host slept or the process was stopped"),
        "{why}"
    );
    assert!(end < agent.now(), "no time is left");
    assert!(woke.elapsed() <= TICK);
    // And while nothing at all is under way.
    let mut held = take(&Sim::sound(&Arc::default()), 1).await.unwrap();
    let slept = Arc::clone(&held.agent.slept);
    tokio::spawn(async move {
        sleep(2 * S).await;
        slept.fetch_add(20_000, SeqCst);
    });
    let began = Instant::now();
    held.lost().await;
    assert_took(began.elapsed(), 2 * S);
}

// req: LOCK-001 (cli.md §6.5.3)
#[tokio::test(start_paused = true)]
async fn nothing_is_left_of_a_lock_that_was_given_back() {
    for limit in [1, 2] {
        let world = Arc::default();
        let agent = Sim::sound(&world);
        let held = take(&agent, limit).await.unwrap();
        assert!(held.release().await.unwrap());
        assert_clean(&world);
        let own: &[&str] = if limit == 1 {
            &[
                "create",
                "read p/.lock",
                "put p/.lock",
                "put p/.lock",
                "read p/.lock",
                "delete p/.lock",
                "destroy s-1",
            ]
        } else {
            &[
                "create",
                "read p/",
                "put p/s-1",
                "read p/",
                "put p/.lock",
                "read p/.lock",
                "put p/.lock",
                "delete p/s-1",
                "read p/",
                "delete p/.lock",
                "destroy s-1",
            ]
        };
        assert_eq!(agent.lines(), own);
    }
}

// req: LOCK-001 (ruling M7-Q31)
#[tokio::test(start_paused = true)]
async fn keys_of_another_use_are_refused_and_stay() {
    let conflict = "semaphore limit conflict (lock: 3, local: 2)";
    let (lock, semaphore) = (
        "Existing key does not match lock use",
        "Existing key does not match semaphore use",
    );
    // cli.md §6.5.1 and §6.5.2
    for (limit, flags, value, want) in [
        (1, 0, "v", lock),
        (1, SEMAPHORE_FLAGS, r#"{"Limit":2,"Holders":{}}"#, lock),
        (2, 0, "v", semaphore),
        (2, LOCK_FLAGS, "", semaphore),
        (2, SEMAPHORE_FLAGS, r#"{"Limit":3,"Holders":{}}"#, conflict),
        (
            2,
            SEMAPHORE_FLAGS,
            "junk",
            "lock decoding failed: the value is no semaphore",
        ),
    ] {
        let world = Arc::<World>::default();
        let agent = Sim::sound(&world);
        let how = KvPut {
            flags,
            ..KvPut::default()
        };
        assert!(
            world
                .with(|s| s.put("p/.lock", value.as_bytes(), &how))
                .unwrap()
        );
        let Err(e) = take(&agent, limit).await else {
            panic!("{want}");
        };
        assert_eq!((e.failure, e.why.as_str()), (LockFailure::Failed, want));
        assert_eq!(e.left, None);
        // Not one write but for the session.
        assert!(agent.lines().iter().all(|l| !l.starts_with("put")));
        world.with(|s| {
            assert_eq!(s.keys.len(), 1);
            assert_eq!(s.keys["p/.lock"].modify_index, 1);
            assert!(s.sessions.is_empty());
        });
    }
    // Free ones, in forms that Consul reads too.
    for (limit, flags, value) in [
        (1, LOCK_FLAGS, "v"),
        (2, SEMAPHORE_FLAGS, ""),
        (
            2,
            SEMAPHORE_FLAGS,
            r#"{ "x": 1, "Holders": null, "Limit": 2 }"#,
        ),
        (
            2,
            SEMAPHORE_FLAGS,
            r#"{"Limit":2,"Holders":{"dead1":true,"dead2":true}}"#,
        ),
        // Not even the right letters: no key of that name is touched.
        (
            2,
            SEMAPHORE_FLAGS,
            r#"{"Limit":2,"Holders":{"":true,"a/b":true}}"#,
        ),
    ] {
        let world = Arc::<World>::default();
        let how = KvPut {
            flags,
            ..KvPut::default()
        };
        let other = KvPut::default();
        world.with(|s| {
            assert!(s.put("p/.lock", value.as_bytes(), &how).unwrap());
            // Of nobody, though it looks like one that waits.
            assert!(s.put("p/dead1", b"", &how).unwrap());
            assert!(s.put("p/other", b"", &other).unwrap());
            assert!(s.put("p2/other", b"", &other).unwrap());
        });
        let agent = Sim::sound(&world);
        let held = take(&agent, limit).await.unwrap();
        let odd = ["put p/", "put p/a/b"];
        assert!(!agent.lines().iter().any(|l| odd.contains(&l.as_str())));
        if limit == 2 {
            let value = world.with(|s| s.keys["p/.lock"].value.clone()).unwrap();
            assert_eq!(value.0, br#"{"Limit":2,"Holders":{"s-1":true}}"#);
        }
        assert!(held.release().await.unwrap());
        world.with(|s| {
            let left: Vec<_> = s.keys.keys().map(String::as_str).collect();
            assert_eq!(left, ["p/dead1", "p/other", "p2/other"]);
        });
    }
}

// req: LOCK-001 (cli.md §6.5)
#[tokio::test(start_paused = true)]
async fn options_that_cannot_be_used() {
    for (prefix, limit, want) in [
        ("p", 0, "Lock holder limit must be positive"),
        ("", 2, "missing prefix"),
        ("/", 2, "missing prefix"),
        ("a//b", 1, "Invalid key."),
        ("a/../b", 2, "Invalid key."),
        ("//a", 1, "Invalid key."),
    ] {
        let agent = Sim::sound(&Arc::default());
        let prefix = prefix.to_owned();
        let o = LockOptions {
            prefix,
            ..options(limit)
        };
        let held = Hold::acquire(agent.clone(), &o, CancellationToken::new()).await;
        let e = held.err().expect(want);
        assert_eq!(e.failure, LockFailure::Options);
        assert!(e.to_string().starts_with(want), "{e}");
        assert_eq!(agent.lines(), Vec::<String>::new());
    }
    // cli.md §6.5.1, "Prefix"
    for (prefix, key) in [
        ("", ".lock"),
        ("/", ".lock"),
        ("/p", "p/.lock"),
        ("p//", "p/.lock"),
        ("p/q", "p/q/.lock"),
    ] {
        let prefix = prefix.to_owned();
        let place = Place::new(&LockOptions {
            prefix,
            ..options(1)
        })
        .unwrap();
        assert_eq!(place.lock(), key);
    }
}

// req: LOCK-001
#[tokio::test(start_paused = true)]
async fn an_answer_that_is_lost_while_it_takes_the_lock() {
    for limit in [1, 2] {
        // Each write, and whether it was done.
        for on in ["put p/.lock", "put p/s-1"] {
            for fault in [
                Fault::Lost,
                Fault::Hangs,
                Fault::Late(S),
                // After the write was given up and is on its way again.
                Fault::Late(STEP + S / 2),
            ] {
                let world = Arc::default();
                let mut first = true;
                let agent = Sim::new(&world, move |line| {
                    if line == on && std::mem::take(&mut first) {
                        fault
                    } else {
                        Fault::None
                    }
                });
                let mut held = take(&agent, limit).await.expect("held");
                assert_eq!(world.with(|s| s.sessions.len()), 1);
                assert!(timeout(20 * S, held.lost()).await.is_err());
                assert!(held.release().await.unwrap());
                assert_clean(&world);
            }
        }
    }
}

// req: LOCK-001
#[tokio::test(start_paused = true)]
async fn after_an_error_nothing_is_left() {
    for limit in [1, 2] {
        // Whatever request fails for good, up to the first two of each kind.
        for (on, nth) in [
            ("read", 0),
            ("read", 1),
            ("put p/s-1", 0),
            ("put p/.lock", 0),
        ] {
            for fault in [Fault::Broken, Fault::Refused] {
                let world = Arc::default();
                let mut seen = 0;
                let agent = Sim::new(&world, move |line| {
                    let is_it = line.starts_with(on);
                    seen += usize::from(is_it);
                    if is_it && seen == nth + 1 {
                        fault
                    } else {
                        Fault::None
                    }
                });
                match take(&agent, limit).await {
                    Ok(held) => {
                        // It came too late for the way in.
                        agent.script(|_| Fault::None);
                        assert!(held.release().await.unwrap());
                    }
                    Err(e) => {
                        assert_eq!((e.failure, &e.left), (LockFailure::Failed, &None), "{e}");
                    }
                }
                assert_clean(&world);
            }
        }
    }
    // The session itself, whose ID did not come back.
    for (fault, left) in [
        (Fault::Broken, None),
        (Fault::Refused, None),
        (Fault::Lost, Some("a session")),
        (Fault::Hangs, Some("a session")),
    ] {
        let agent = Sim::new(&Arc::default(), move |_| fault);
        let e = take(&agent, 1).await.err().expect("an error");
        assert_eq!(e.left.as_deref(), left);
        assert_eq!(e.to_string().contains("may still be there"), left.is_some());
        assert_eq!(agent.lines(), ["create"]);
    }
}

// req: LOCK-001
#[tokio::test(start_paused = true)]
async fn it_says_what_may_be_left() {
    for (fault, on, secs, is_left) in [
        // The session goes in any case.
        (Fault::Broken, "put", 0, false),
        (Fault::Hangs, "put", 10, false),
        (Fault::Broken, "destroy", 10, true),
        (Fault::Hangs, "destroy", 10, true),
        // Nobody is there: no need to wait.
        (Fault::Refused, "", 0, true),
        (Fault::Hangs, "", 20, true),
    ] {
        for limit in [1, 2] {
            let world = Arc::default();
            let agent = Sim::sound(&world);
            let held = take(&agent, limit).await.unwrap();
            agent.script(move |line| {
                if line.starts_with(on) {
                    fault
                } else {
                    Fault::None
                }
            });
            let began = Instant::now();
            let e = held.release().await.expect_err("an error");
            assert_took(began.elapsed(), secs * S);
            assert_eq!(e.left.as_deref(), is_left.then_some("the session s-1"));
            assert!(e.why.starts_with("failed to release lock: "), "{e}");
            // The last case takes longer than the TTL.
            assert_eq!(
                world.with(|s| s.sessions.len()),
                usize::from(is_left && secs < 15)
            );
        }
    }
    // A failure that passes does not stop it.
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let held = take(&agent, 1).await.unwrap();
    let mut left = 4;
    agent.script(move |line| {
        if line.starts_with("destroy") && left > 0 {
            left -= 1;
            Fault::Broken
        } else {
            Fault::None
        }
    });
    assert!(held.release().await.unwrap());
    assert_clean(&world);
}

// req: LOCK-001 (cli.md §6.5.4, §6.5.6)
#[tokio::test(start_paused = true)]
async fn a_wait_ends_with_its_time_or_a_stop() {
    for limit in [1, 2] {
        let world = Arc::default();
        let mut holders = Vec::new();
        for _ in 0..limit {
            holders.push(take(&Sim::sound(&world), limit).await.unwrap());
        }
        for agent in &holders {
            // They hold on.
            let agent = agent.agent.clone();
            tokio::spawn(async move {
                loop {
                    for id in ["s-1", "s-2"] {
                        let _ = agent.renew(id).await;
                    }
                    sleep(S).await;
                }
            });
        }
        let before = world.with(|s| (s.keys.len(), s.sessions.len()));
        for hangs in [false, true] {
            for secs in [2, 40] {
                let agent = Sim::sound(&world);
                if hangs {
                    // An agent that does not answer cannot hold it up (Consul: `f2-fail`).
                    agent.script(|line| {
                        if line.starts_with("read") {
                            Fault::Hangs
                        } else {
                            Fault::None
                        }
                    });
                }
                let began = Instant::now();
                let o = LockOptions {
                    timeout: Some(secs * S),
                    ..options(limit)
                };
                let held = Hold::acquire(agent, &o, CancellationToken::new()).await;
                let e = held.err().expect("an error");
                if hangs && secs == 40 {
                    assert_eq!(e.failure, LockFailure::Failed, "{e}");
                    // The wait of 15 s, what the server may add to it, and 10 s
                    assert_took(began.elapsed(), Duration::from_millis(25_937));
                } else {
                    assert_eq!(e.failure, LockFailure::TimedOut, "{e}");
                    // The clean-up of a semaphore reads too.
                    let more = if hangs && limit == 2 {
                        STEP
                    } else {
                        Duration::ZERO
                    };
                    assert!(
                        began.elapsed() < secs * S + more + S,
                        "{:?}",
                        began.elapsed()
                    );
                }
                assert_eq!(e.left, None);
                sleep(S).await;
                assert_eq!(world.with(|s| s.sessions.len()), before.1);
            }
        }
        let token = CancellationToken::new();
        let stop = token.clone();
        tokio::spawn(async move {
            sleep(20 * S).await;
            stop.cancel();
        });
        let began = Instant::now();
        let held = Hold::acquire(Sim::sound(&world), &options(limit), token).await;
        let e = held.err().expect("an error");
        assert_eq!((e.failure, e.left), (LockFailure::Stopped, None));
        assert_took(began.elapsed(), 20 * S);
        assert_eq!(world.with(|s| (s.keys.len(), s.sessions.len())), before);
    }
    // One that comes while the lock is being taken: it is given back.
    for limit in [1, 2] {
        let world = Arc::default();
        let token = CancellationToken::new();
        let stop = token.clone();
        let agent = Sim::new(&world, move |line| {
            if line == "put p/.lock" {
                stop.cancel();
            }
            Fault::None
        });
        let held = Hold::acquire(agent, &options(limit), token).await;
        let e = held.err().expect("an error");
        assert_eq!((e.failure, e.left), (LockFailure::Stopped, None));
        assert_clean(&world);
    }
}

// req: LOCK-001 (cli.md §6.5.3; server.md §6.3)
#[tokio::test(start_paused = true)]
async fn the_next_one_comes_in_after_a_holder_that_died() {
    for limit in [1, 2] {
        let world = Arc::<World>::default();
        world.with(|s| s.delay = 15 * S);
        let mut dead = Vec::new();
        for _ in 0..limit {
            dead.push(take(&Sim::sound(&world), limit).await.unwrap());
        }
        drop(dead);
        let began = Instant::now();
        let agent = Sim::sound(&world);
        let held = take(&agent, limit).await.unwrap();
        // The TTL and the delay; it asks once a second then.
        let took = began.elapsed();
        assert!(took >= 29 * S && took < 32 * S, "{took:?}");
        let puts = agent
            .lines()
            .iter()
            .filter(|l| l.starts_with("put"))
            .count();
        assert!(puts < 18 * limit as usize, "{puts}");
        assert!(held.release().await.unwrap());
        assert_clean(&world);
    }
}

// req: LOCK-001
#[tokio::test(start_paused = true)]
async fn it_does_not_begin_with_a_clock_that_has_nearly_run_out() {
    // The renewals fail from the start, and the lock comes free late.
    for (free, is_held) in [(3 * S, true), (6 * S, true), (13 * S, false)] {
        let world = Arc::default();
        let first = take(&Sim::sound(&world), 1).await.unwrap();
        tokio::spawn(async move {
            sleep(free).await;
            first.release().await.unwrap();
        });
        let agent = Sim::new(&world, |line| {
            if line.starts_with("renew") {
                Fault::Broken
            } else {
                Fault::None
            }
        });
        assert_eq!(take(&agent, 1).await.is_ok(), is_held);
    }
}

/// Numbers that look random (xorshift).
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }

    /// Mostly nothing, or an outage of some seconds.
    fn fault(&mut self) -> Fault {
        let some = Duration::from_millis(100 + self.roll(12_000));
        match self.roll(12) {
            0 => Fault::Refused,
            1 => Fault::Broken,
            2 => Fault::Hangs,
            3 => Fault::Lost,
            4 => Fault::Late(some),
            5 => Fault::Slow(some / 8),
            _ => Fault::None,
        }
    }
}

/// Takes the lock again and again behind an agent that fails now and then, and counts who works.
async fn work(world: Arc<World>, limit: u32, seed: u64, at_work: Arc<AtomicU64>) -> u64 {
    let mut dice = Dice(seed);
    dice.roll(1);
    let mut faults = Dice(seed ^ 0x5555_5555);
    let (mut fault, mut changes) = (Fault::None, Instant::now());
    let agent = Sim::new(&world, move |_| {
        if Instant::now() >= changes {
            fault = faults.fault();
            changes = Instant::now() + Duration::from_millis(faults.roll(20_000));
        }
        fault
    });
    let end = Instant::now() + 300 * S;
    let mut rounds = 0;
    while Instant::now() < end {
        let timeout_at = (dice.roll(3) == 0).then(|| dice.roll(30) * 1000);
        let o = LockOptions {
            timeout: timeout_at.map(Duration::from_millis),
            monitor_retry: u32::try_from(dice.roll(20)).unwrap(),
            ..options(limit)
        };
        let held = Hold::acquire(agent.clone(), &o, CancellationToken::new()).await;
        let Ok(mut held) = held else {
            sleep(Duration::from_millis(dice.roll(3_000))).await;
            continue;
        };
        rounds += 1;
        let others = at_work.fetch_add(1, SeqCst);
        assert!(
            others < u64::from(limit),
            "seed {seed}: {others} at work already"
        );
        let works = Duration::from_millis(dice.roll(20_000));
        if let Ok((_, end)) = timeout(works, held.lost()).await {
            // As long as it may.
            until(|| agent.now(), end).await;
        }
        at_work.fetch_sub(1, SeqCst);
        let _ = held.release().await;
    }
    rounds
}

// req: LOCK-001
#[tokio::test(start_paused = true)]
async fn holders_never_overlap_whatever_fails() {
    let mut rounds = 0;
    for seed in 1..=80_u64 {
        let limit = 1 + u32::try_from(seed % 3).unwrap();
        let world = Arc::<World>::default();
        world.with(|s| s.delay = 15 * S * u32::from(seed % 2 == 0));
        let at_work = Arc::<AtomicU64>::default();
        let all: Vec<_> = (0..4)
            .map(|i| {
                let (world, at_work) = (Arc::clone(&world), Arc::clone(&at_work));
                tokio::spawn(work(world, limit, seed * 1_000_003 + i, at_work))
            })
            .collect();
        // With every other seed sessions also end while they are renewed, as when the check of their
        // node fails.
        let deaths = tokio::spawn({
            let world = Arc::clone(&world);
            async move {
                let mut dice = Dice(seed * 7919);
                if seed % 2 == 1 {
                    return;
                }
                loop {
                    sleep(Duration::from_millis(dice.roll(60_000))).await;
                    world.with(|state| {
                        let ids: Vec<_> = state.sessions.keys().cloned().collect();
                        if !ids.is_empty() {
                            state.end(&ids[usize::try_from(dice.roll(ids.len() as u64)).unwrap()]);
                        }
                    });
                }
            }
        });
        for one in all {
            rounds += one.await.unwrap();
        }
        deaths.abort();
    }
    // It is no proof if hardly anybody gets in.
    assert!(rounds > 1600, "{rounds}");
}

// req: LOCK-001 (ruling M7-Q31)
#[tokio::test(start_paused = true)]
async fn a_release_leaves_a_key_that_became_of_another_use() {
    for limit in [1, 2] {
        let world = Arc::<World>::default();
        let held = take(&Sim::sound(&world), limit).await.unwrap();
        world.with(|s| {
            s.delete("p/.lock", None);
            s.put("p/.lock", b"mine", &KvPut::default()).unwrap();
        });
        assert!(!held.release().await.unwrap());
        world.with(|s| {
            assert_eq!(s.keys["p/.lock"].value.as_ref().unwrap().0, b"mine");
            assert_eq!(s.keys.len(), 1);
        });
    }
}

// req: LOCK-001 (ruling M7-Q31)
#[tokio::test(start_paused = true)]
async fn a_release_leaves_a_value_that_it_does_not_understand() {
    for value in [r#"{"Limit":3,"Holders":{"x":true}}"#, "junk"] {
        let world = Arc::<World>::default();
        let held = take(&Sim::sound(&world), 2).await.unwrap();
        let how = KvPut {
            flags: SEMAPHORE_FLAGS,
            ..KvPut::default()
        };
        world.with(|s| assert!(s.put("p/.lock", value.as_bytes(), &how).unwrap()));
        assert!(!held.release().await.unwrap());
        world.with(|s| {
            let stays = s.keys["p/.lock"].value.as_ref().unwrap();
            assert_eq!(stays.0, value.as_bytes());
        });
    }
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(start_paused = true)]
async fn a_renewal_at_the_last_moment_is_enough() {
    let world = Arc::default();
    let first = take(&Sim::sound(&world), 1).await.unwrap();
    tokio::spawn(async move {
        sleep(8 * S).await;
        first.release().await.unwrap();
    });
    let began = Instant::now();
    let agent = Sim::new(&world, move |line| {
        if !line.starts_with("renew") {
            Fault::None
        } else if began.elapsed() < 8 * S {
            Fault::Hangs
        } else {
            Fault::Slow(S / 2)
        }
    });
    let held = take(&agent, 1).await.unwrap();
    assert!(agent.now().saturating_sub(held.clock.sent) <= S + S / 10);
}

// req: LOCK-001 (ruling M7-Q32)
#[tokio::test(start_paused = true)]
async fn the_time_of_grace_leaves_room_for_renewals() {
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let with = |grace| LockOptions {
        grace,
        ..options(1)
    };
    let token = CancellationToken::new;
    let e = Hold::acquire(agent.clone(), &with(8 * S), token()).await;
    assert_eq!(e.err().unwrap().failure, LockFailure::Options);
    assert_eq!(agent.lines(), Vec::<String>::new());
    let held = Hold::acquire(agent, &with(MAX_GRACE), token()).await;
    let lost = timeout(120 * S, held.unwrap().lost()).await;
    assert!(lost.is_err(), "{lost:?}");
}

// req: LOCK-001 (cli.md §6.5.3; http-api.md §3.4.1)
#[tokio::test(start_paused = true)]
async fn a_wait_does_not_ask_all_the_time() {
    for limit in [1, 2] {
        let world = Arc::default();
        let mut held = Vec::new();
        for _ in 0..limit {
            held.push(take(&Sim::sound(&world), limit).await.unwrap());
        }
        let agent = Sim::sound(&world);
        let o = LockOptions {
            timeout: Some(61 * S),
            ..options(limit)
        };
        let waits = Hold::acquire(agent.clone(), &o, CancellationToken::new());
        let mut others = held.iter_mut().map(Hold::lost);
        let e = tokio::select! {
            e = waits => e.err().unwrap(),
            _ = others.next().unwrap() => panic!("lost"),
            _ = async { others.next().unwrap().await }, if limit == 2 => panic!("lost"),
        };
        assert_eq!(e.failure, LockFailure::TimedOut);
        let reads = agent
            .lines()
            .iter()
            .filter(|l| l.starts_with("read"))
            .count();
        assert!((4..10).contains(&reads), "{reads}");
    }
    // Forward, the same, and back after a restore
    assert_eq!([next(5, 7), next(5, 5), next(5, 3)], [7, 5, 0]);
}

// req: LOCK-001
#[tokio::test(start_paused = true)]
async fn a_write_that_was_never_sent_ends_it() {
    let world = Arc::default();
    let agent = Sim::new(&world, |line| {
        if line == "put p/.lock" {
            Fault::Refused
        } else {
            Fault::None
        }
    });
    let e = take(&agent, 2).await.err().unwrap();
    assert_eq!((e.failure, e.left), (LockFailure::Failed, None));
    assert_clean(&world);
}

// req: LOCK-001 (cli.md §6.5.4)
#[tokio::test(start_paused = true)]
async fn a_watch_that_hangs_counts_as_failed() {
    let world = Arc::default();
    let agent = Sim::sound(&world);
    let mut held = take(&agent, 1).await.unwrap();
    held.monitor_retry = 0;
    // Its first read has an index to wait on then.
    assert!(timeout(S, held.lost()).await.is_err());
    agent.script(|line| match line {
        "read p/.lock" => Fault::Hangs,
        _ => Fault::None,
    });
    let since = agent.now();
    held.lost().await;
    // The wait of 5 s, what the server may add to it, and 3 s
    let limit = Duration::from_millis(8_312);
    assert_took(agent.now().saturating_sub(since), limit);
}
