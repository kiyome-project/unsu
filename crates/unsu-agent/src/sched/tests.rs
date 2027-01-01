use kiyome_testkit::{SeededRng, SeqIdGen};
use serde_json::json;
use tokio::time::sleep;
use unsu_checks::{Answer, End, Fixed, Probe, Ran, Status};

use super::*;
use crate::local::Kind;
use crate::local::tests::{ALL, at, check, own};
use crate::sync::tests::TestClock;
use crate::{Definition, Local, Now, Saved, Source};

const S: Duration = Duration::from_secs(1);

/// The checks of an agent and their scheduler, without the rest.
struct Rig {
    local: Local,
    scheduler: Scheduler,
    ended: mpsc::Receiver<Ended>,
    fixed: Arc<Fixed>,
    env: Env,
}

impl Rig {
    /// With so many places; each run answers as `script` says.
    fn new(
        places: usize,
        scripts: Scripts,
        script: impl FnMut(&Plan) -> Answer + Send + 'static,
    ) -> Self {
        let env = Env::new(
            Arc::new(TestClock(tokio::time::Instant::now())),
            Arc::new(SeededRng::new(1)),
            Arc::new(SeqIdGen::default()),
        );
        let fixed = Arc::new(Fixed::new(env.clone(), script));
        // Nobody takes the results: more than any test but the last has.
        let (to, ended) = mpsc::channel(100_000);
        let runs = (Arc::clone(&fixed) as Arc<dyn Runs>, Places::new(places));
        Self {
            local: Local::default(),
            scheduler: Scheduler::new(runs, scripts, env.clone(), to),
            ended,
            fixed,
            env,
        }
    }

    fn now(&self) -> Now {
        Now::of(&**self.env.clock())
    }

    fn put(&mut self, def: Definition) {
        let now = self.now();
        let change = self.local.register(def, false, Source::Api, ALL, now);
        self.scheduler.follow(&change.unwrap(), false);
    }

    fn remove(&mut self, check: &str) {
        let change = self.local.deregister_check(check).unwrap();
        self.scheduler.follow(&change, false);
    }

    /// The runs of what asks `name`.
    fn runs(&self, name: &str) -> Vec<Ran> {
        let mut runs = self.fixed.runs();
        runs.retain(|r| match &r.plan.probe {
            Probe::Udp { addr } => addr == name,
            Probe::Script { args } => args[0] == name,
            _ => false,
        });
        runs
    }
}

/// A check `id` that asks `name` every `interval` seconds.
fn udp(id: &str, name: &str, interval: u64) -> Definition {
    let interval = format!("{interval}s");
    own(id, "", json!({"UDP": name, "Interval": interval}))
}

fn script(id: &str, name: &str) -> Definition {
    own(id, "", json!({"ScriptArgs": [name], "Interval": "2s"}))
}

fn passes(after: Duration) -> Answer {
    let state = State {
        status: Status::Passing,
        output: String::new(),
    };
    Answer::After(after, state)
}

/// Whether `runs` began before `end`, evenly spread from 0 on.
fn is_spread(runs: &[Ran], end: Duration) -> bool {
    let in_part = |i: u32| {
        let part = end * i / 10..end * (i + 1) / 10;
        runs.iter().filter(|r| part.contains(&r.began)).count()
    };
    let parts: Vec<_> = (0..10).map(in_part).collect();
    parts.iter().sum::<usize>() == runs.len() && parts.iter().all(|n| *n >= runs.len() / 20)
}

// req: CHK-001 (checks.md §2)
#[tokio::test(start_paused = true)]
async fn runs_at_the_recorded_times() {
    let mut rig = Rig::new(1024, ALL, |_| passes(S * 3 / 2));
    for i in 0..1000 {
        rig.put(udp(&format!("c{i}"), "x", 60));
    }
    sleep(S * 60).await;
    let first = rig.runs("x");
    assert_eq!(first.len(), 1000);
    assert!(is_spread(&first, S * 60));

    // The interval counts from the end of a run.
    rig.put(udp("slow", "slow", 2));
    sleep(S * 40).await;
    let runs = rig.runs("slow");
    assert!(runs.len() >= 10);
    for pair in runs.windows(2) {
        assert_eq!(pair[1].began, pair[0].began + S * 7 / 2);
        assert_eq!(pair[0].end, End::Gave(pair[0].began + S * 3 / 2));
    }
}

// req: AGT-003 (ruling M11-Q6)
#[tokio::test(start_paused = true)]
async fn after_a_start_the_first_run_is_within_ten_seconds() {
    let mut rig = Rig::new(1024, ALL, |_| passes(Duration::ZERO));
    for i in 0..500 {
        for (name, interval) in [("slow", 600), ("fast", 5)] {
            let def = udp(&format!("{name}{i}"), name, interval);
            let done = (rig.local).register(def, false, Source::File, ALL, at(0));
            done.unwrap();
        }
    }
    rig.scheduler.follow(&rig.local.all_checks(), true);
    sleep(S * 10).await;
    let slow = rig.runs("slow");
    assert_eq!(slow.len(), 500);
    assert!(is_spread(&slow, S * 10));
    let fast = rig.runs("fast");
    assert_eq!(fast.iter().filter(|r| r.began < S * 5).count(), 500);
}

// req: CHK-001 (ruling M11-Q9)
#[tokio::test(start_paused = true)]
async fn sent_again_every_five_seconds_it_still_runs() {
    let mut rig = Rig::new(8, ALL, |_| passes(Duration::ZERO));
    for _ in 0..20 {
        rig.put(udp("c", "x", 10));
        sleep(S * 5).await;
    }
    assert!((9..=10).contains(&rig.runs("x").len()));
    // With another target it begins anew, and nobody asks the old one.
    let now = rig.now().monotonic;
    rig.put(udp("c", "y", 10));
    sleep(S * 100).await;
    assert!(rig.runs("x").iter().all(|r| r.began <= now));
    let runs = rig.runs("y").len();
    assert!((9..=10).contains(&runs));
    rig.remove("c");
    sleep(S * 100).await;
    assert_eq!(rig.runs("y").len(), runs);
}

// req: CHK-001 (rulings M11-Q4 and M11-Q5)
#[tokio::test(start_paused = true)]
async fn a_script_ends_before_its_successor_begins() {
    // Sent again, or taken away and registered anew.
    for is_gone in [false, true] {
        let mut rig = Rig::new(8, ALL, |plan| {
            let is_long = matches!(&plan.probe, Probe::Script { args } if args[0] == "long");
            passes(if is_long { S * 30 } else { Duration::ZERO })
        });
        rig.put(script("c", "long"));
        sleep(S * 2).await;
        for i in 0..10 {
            if is_gone {
                rig.remove("c");
                sleep(S / 10).await;
            }
            rig.put(script("c", &format!("s{i}")));
            sleep(S).await;
        }
        sleep(S * 60).await;
        let first = rig.runs("long");
        assert_eq!(first.len(), 1);
        let ended = first[0].began + S * 30;
        assert_eq!(first[0].end, End::Gave(ended));
        for i in 0..9 {
            assert_eq!(rig.runs(&format!("s{i}")).len(), 0);
        }
        let next = rig.runs("s9");
        assert_eq!(next[0].began, ended);
        assert!(next.len() > 10);
        // Nothing is kept of one that has ended.
        rig.remove("c");
        sleep(S).await;
        rig.scheduler.follow(&Change::default(), false);
        assert!(rig.scheduler.left.is_empty() && rig.scheduler.tasks.is_empty());
    }
}

// req: CHK-001 (ruling M11-Q4)
#[tokio::test(start_paused = true)]
async fn a_run_of_the_network_ends_with_its_check() {
    let mut rig = Rig::new(1, ALL, |_| Answer::Never);
    rig.put(udp("c", "x", 2));
    sleep(S * 5).await;
    let now = rig.now().monotonic;
    rig.put(udp("c", "y", 2));
    sleep(S * 5).await;
    assert_eq!(rig.runs("x")[0].end, End::Dropped(now));
    // Its place is free again.
    assert_eq!(rig.runs("y").len(), 1);
    let now = rig.now().monotonic;
    rig.scheduler.stop();
    sleep(S).await;
    assert_eq!(rig.runs("y")[0].end, End::Dropped(now));
}

// req: CHK-001, SEC-005 (ruling M11-Q10)
#[tokio::test(start_paused = true)]
async fn a_stored_script_waits_for_its_key() {
    let mut old = Local::default();
    let passing = json!({"ScriptArgs": ["s"], "Interval": "2s", "Status": "passing"});
    for (def, source) in [
        (own("api", "", passing.clone()), Source::Api),
        (own("file", "", passing), Source::File),
        (udp("net", "n", 2), Source::Api),
    ] {
        old.register(def, false, source, ALL, at(0)).unwrap();
    }
    for (remote, local, may) in [
        (false, false, [false, false]),
        (false, true, [false, true]),
        (true, false, [true, true]),
        (true, true, [true, true]),
    ] {
        let scripts = Scripts { remote, local };
        for (id, may) in ["api", "file"].into_iter().zip(may) {
            let mut rig = Rig::new(8, scripts, |_| passes(Duration::ZERO));
            let checks = [id, "net"].map(|id| old.check(id).unwrap().clone());
            rig.local = Local::restore(Saved {
                checks: checks.into(),
                ..Saved::default()
            });
            let (change, count) = rig.local.hold_scripts(scripts);
            let held = usize::from(!may);
            assert_eq!((count, change.checks.len()), (held, held));
            rig.scheduler.follow(&rig.local.all_checks(), true);
            sleep(S * 10).await;
            assert_eq!(rig.runs("s").is_empty(), !may, "{id} {remote} {local}");
            assert!(!rig.runs("n").is_empty());
            let check = rig.local.check(id).unwrap();
            let is_passing = check.status() == Status::Passing;
            let is_told = check.output().contains("'enable_script_checks'");
            assert_eq!((is_passing, is_told), (may, !may));
        }
    }
}

// req: CHK-001 (ruling M11-Q13; checks.md §2)
#[tokio::test(start_paused = true)]
async fn hanging_checks_hold_up_nobody_and_the_log_says_it_once() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let to = file.reopen().unwrap();
    let log = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(to))
        .finish();
    let _log = tracing::subscriber::set_default(log);
    let log = || std::fs::read_to_string(file.path()).unwrap();
    let mut rig = Rig::new(1024, ALL, |plan| match &plan.probe {
        Probe::Udp { addr } if addr == "hangs" => Answer::Never,
        _ => passes(Duration::ZERO),
    });
    for i in 0..1023 {
        rig.put(udp(&format!("h{i}"), "hangs", 1));
    }
    rig.put(udp("well", "well", 1));
    sleep(S * 30).await;
    assert_eq!(rig.runs("hangs").len(), 1023);
    assert!(rig.runs("well").len() >= 29);
    assert_eq!(log(), "");
    // Now not all of them get a place, but a script has one of its own.
    for i in 0..5 {
        rig.put(udp(&format!("g{i}"), "hangs", 1));
    }
    rig.put(script("s", "s"));
    sleep(S * 30).await;
    assert!(rig.runs("s").len() >= 14);
    let id = "i".repeat(4_000);
    rig.put(own(&id, "", json!({"UDP": "x", "Interval": "100ms"})));
    let text = log();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert!(
        lines[0].contains("wait longer than their interval"),
        "{text}"
    );
    assert!(lines[1].contains("check has interval below minimum"));
    assert!(lines[1].contains("minimum_interval=\"1s\"") && lines[1].len() < 800);
    // A minute later once more, for one that waits then.
    sleep(S * 60).await;
    rig.put(udp("late", "hangs", 1));
    sleep(S * 3).await;
    assert_eq!(log().lines().count(), 3, "{}", log());
}

// req: CHK-001
#[tokio::test(start_paused = true)]
async fn a_slow_agent_holds_up_the_runs() {
    let mut rig = Rig::new(8, ALL, |_| passes(Duration::ZERO));
    let (to, ended) = mpsc::channel(RESULTS);
    let runs = (Arc::clone(&rig.fixed) as Arc<dyn Runs>, Places::new(8));
    rig.scheduler = Scheduler::new(runs, ALL, rig.env.clone(), to);
    rig.ended = ended;
    rig.put(check("ttl", ""));
    rig.put(udp("c", "x", 1));
    // Twice the same is once.
    rig.scheduler.follow(&rig.local.all_checks(), false);
    assert_eq!(rig.scheduler.tasks.len(), 1);
    sleep(S * 5_000).await;
    assert_eq!(rig.runs("x").len(), RESULTS + 1);
    let ended = rig.ended.recv().await.unwrap();
    let Kind::Run(run) = &rig.local.check("c").unwrap().kind else {
        panic!();
    };
    assert_eq!((&*ended.key, ended.generation), ("c", run.generation));
}
