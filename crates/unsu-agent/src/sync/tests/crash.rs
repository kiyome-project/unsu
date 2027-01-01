//! An agent that is killed before and after every commit, with every type of check (AGT-003).

use serde_json::json;
use unsu_checks::State;
use unsu_structs::CheckType;

use super::*;
use crate::local::tests::{def_of, types};
use crate::{RedbStore, StopsAt};

/// What is on the disk: the services, and the status of each check.
#[derive(Clone, Default)]
struct Disk {
    services: BTreeSet<String>,
    checks: BTreeMap<String, Status>,
    commits: usize,
}

/// The store `to`, which notes what each commit says.
struct Noted {
    to: RedbStore,
    disk: Arc<StdMutex<Disk>>,
}

impl Store for Noted {
    fn load(&self, now: Now) -> Result<Saved, StoreError> {
        self.to.load(now)
    }

    fn commit(&self, change: &Change, synced: bool) -> Result<(), StoreError> {
        self.to.commit(change, synced)?;
        let disk = &mut *self.disk.lock().unwrap();
        disk.commits += 1;
        for (id, service) in &change.services {
            match service {
                Some(_) => disk.services.insert(id.clone()),
                None => disk.services.remove(id),
            };
        }
        for (id, check) in &change.checks {
            match check {
                Some(check) => disk.checks.insert(id.clone(), check.status()),
                None => disk.checks.remove(id),
            };
        }
        Ok(())
    }
}

/// The checks are told apart by their interval, as a plan has no name.
fn every(number: usize) -> String {
    format!("{}ms", 5_000 + number)
}

fn called(id: &str, json: serde_json::Value) -> CheckType {
    CheckType {
        check_id: id.to_owned(),
        name: id.to_owned(),
        ..def_of(json)
    }
}

fn with(name: &str, checks: Vec<CheckType>) -> ServiceDefinition {
    ServiceDefinition {
        checks: Some(checks),
        ..service("", name, &[])
    }
}

/// A service with one check that fails for too long.
fn fails(name: &str) -> ServiceDefinition {
    let json = json!({
        "TCP": "h:1", "Interval": every(90), "DeregisterCriticalServiceAfter": "1m"
    });
    with(name, vec![called(&format!("{name}-bad"), json)])
}

/// What is in the config files: a service with a check that passes and a TTL check, and one that fails.
fn files() -> Vec<Definition> {
    let run = json!({"HTTP": "http://h", "Interval": every(80)});
    let ttl = json!({"TTL": "10h"});
    let file = with("file", vec![called("f-http", run), called("f-ttl", ttl)]);
    vec![file.into(), fails("file2").into()]
}

/// One of each type: its place in [`types`] is its number.
fn of_each_type() -> ServiceDefinition {
    let mut checks = vec![called("ttl", json!({"TTL": "10h"}))];
    for (number, (id, mut json)) in types().into_iter().enumerate() {
        if id == "alias" {
            json["AliasService"] = "db".into();
        } else {
            json["Interval"] = every(number).into();
        }
        if id == "udp" {
            json["FailuresBeforeCritical"] = 4.into();
        }
        checks.push(called(id, json));
    }
    with("web", checks)
}

const KEYS: &str = "enable_script_checks = true\ncheck_update_interval = \"10s\"";

/// The answers of the targets until the agent is killed: that of TCP fails from its third run to its
/// fifth, that of UDP for two, which is fewer than count, and that of HTTP says something else each time.
fn answers() -> impl FnMut(&Plan) -> Answer + Send + 'static {
    let mut runs = BTreeMap::<u128, usize>::new();
    move |plan| {
        let number = plan.interval.as_millis() - 5_000;
        let run = runs.entry(number).or_default();
        *run += 1;
        let fails = match number {
            1 => (3..=5).contains(run),
            2 => (3..=4).contains(run),
            90 => true,
            _ => false,
        };
        let status = if fails {
            Status::Critical
        } else {
            Status::Passing
        };
        let mut output = String::new();
        if number == 0 {
            output = run.to_string();
        }
        Answer::After(S / 10, State { status, output })
    }
}

/// What happens until the kill. Nobody gets an answer from an agent that was killed, so the first step
/// that fails is the last.
async fn sequence<S>(set: &Set<S>) -> Result<(), ChangeError> {
    let agent = &set.agent;
    agent.update_check("f-ttl", Status::Passing, "").await?;
    let db = service("", "db", &[]).into();
    agent.register(db, false).await?;
    let ttl = own("d", "db", json!({"TTL": "10h"}));
    agent.register(ttl, false).await?;
    agent.update_check("d", Status::Passing, "").await?;
    agent.register(of_each_type().into(), false).await?;
    agent.register(fails("api").into(), false).await?;
    agent.update_check("ttl", Status::Passing, "").await?;
    sleep(S * 45).await;
    // Of another type: what it had stays until the first result (ruling M11-Q2).
    let other = own("grpc", "web", json!({"TCP": "h:2", "Interval": every(3)}));
    agent.register(other, false).await?;
    // For another service: that one gets the status (ruling M11-Q22).
    let moved = own("tcp", "file", json!({"TCP": "h:2", "Interval": every(4)}));
    agent.register(moved, false).await?;
    assert_eq!(statuses(set)["tcp"], Status::Passing);
    agent.update_check("d", Status::Warning, "").await?;
    // And the two that fail go.
    sleep(S * 70).await;
    agent.deregister("web").await
}

fn statuses<S>(set: &Set<S>) -> BTreeMap<String, Status> {
    let local = set.agent.local();
    let all = local.checks().map(|(id, c)| (id.clone(), c.status()));
    all.collect()
}

fn in_catalog(stub: &Stub) -> BTreeMap<String, Status> {
    let status = |c: &HealthCheck| Status::parse(&c.status).unwrap();
    stub.at(|c| {
        let all = c.checks.iter().map(|(id, c)| (id.clone(), status(c)));
        all.collect()
    })
}

/// Kills an agent at the commit `at`, or `after` it, and starts it again. How many commits there were, if
/// it came to the end.
async fn kill(at: usize, after: bool) -> Option<usize> {
    let what = format!("commit {at}, after it: {after}");
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::<StdMutex<Disk>>::default();
    let open = || Noted {
        to: RedbStore::open(dir.path()).unwrap(),
        disk: Arc::clone(&disk),
    };
    let stub = Stub::default();
    let store = StopsAt::new(open(), at, after);
    let mut ended = None;
    // The start has a commit, too.
    if let Ok(set) = start(stub.clone(), store, KEYS, files(), answers()).await {
        let done = sequence(&set).await;
        // So that the commits of the states are tried, too.
        sleep(S * 2).await;
        if done.is_ok() {
            let ids: Vec<_> = statuses(&set).into_keys().collect();
            assert_eq!(ids, ["d", "f-http", "f-ttl", "tcp"]);
            assert_eq!(in_catalog(&stub), statuses(&set));
            ended = Some(disk.lock().unwrap().commits);
        }
        set.agent.shutdown().await;
    }
    let was = disk.lock().unwrap().clone();

    // Nothing has a result for 20 s, and all pass then.
    let passes = |_: &Plan| {
        let state = State {
            status: Status::Passing,
            output: String::new(),
        };
        Answer::After(S * 20, state)
    };
    let set = start(stub.clone(), open(), KEYS, files(), passes).await;
    let set = set.ok().unwrap();
    let mut want = was.checks;
    // Those of the files are there in any case, also one that was critical for too long.
    for id in ["f-http", "f-ttl", "file2-bad"] {
        want.entry(id.to_owned()).or_insert(Status::Critical);
    }
    // An alias says what it sees now.
    let seen = want.get("d").copied();
    if let Some(alias) = want.get_mut("alias") {
        *alias = seen.unwrap();
    }
    assert_eq!(statuses(&set), want, "{what}");
    let mut services = was.services;
    services.extend(["file", "file2"].map(str::to_owned));
    let local = set.agent.local();
    let found: BTreeSet<_> = local.services().map(|(id, _)| id.clone()).collect();
    assert_eq!(found, services, "{what}");
    sleep(S * 15).await;
    assert_eq!(statuses(&set), want, "{what}");
    assert_eq!(in_catalog(&stub), want, "{what}");
    // The first result counts at once.
    sleep(S * 20).await;
    for (id, status) in &mut want {
        if !["d", "ttl", "f-ttl", "alias"].contains(&&**id) {
            *status = Status::Passing;
        }
    }
    assert_eq!(statuses(&set), want, "{what}");
    assert_eq!(in_catalog(&stub), want, "{what}");
    set.agent.shutdown().await;
    ended
}

// req: AGT-003 (rulings M11-Q6, M11-Q14 and M9-Q7)
#[tokio::test(start_paused = true)]
async fn no_restart_turns_a_check_critical() {
    let commits = kill(usize::MAX, false).await.unwrap();
    assert!(commits > 20, "{commits}");
    for at in 1..=commits {
        for after in [false, true] {
            kill(at, after).await;
        }
    }
}

// req: CHK-001, AGT-003 (checks.md §10, agent.md §6)
#[tokio::test(start_paused = true)]
async fn a_service_of_a_file_is_back_after_its_removal() {
    let dir = tempfile::tempdir().unwrap();
    let open = || RedbStore::open(dir.path()).unwrap();
    let stub = Stub::default();
    let has = |set: &Set<_>| ["api", "file2"].map(|id| set.agent.local().service(id).is_some());
    let there = || stub.at(|c| ["api", "file2"].map(|id| c.services.contains_key(id)));

    let set = start(stub.clone(), open(), KEYS, files(), answers()).await;
    let set = set.ok().unwrap();
    set.put(fails("api")).await;
    sleep(S * 50).await;
    assert_eq!((has(&set), there()), ([true; 2], [true; 2]));
    sleep(S * 60).await;
    assert_eq!((has(&set), there()), ([false; 2], [false; 2]));
    set.agent.shutdown().await;
    drop(set);

    // It went as by a request, and after that a file has its service back.
    let set = start(stub.clone(), open(), KEYS, files(), answers()).await;
    let set = set.ok().unwrap();
    sleep(S * 50).await;
    assert_eq!((has(&set), there()), ([false, true], [false, true]));
    // It still fails, and its time began anew.
    sleep(S * 60).await;
    assert_eq!((has(&set), there()), ([false; 2], [false; 2]));
}
