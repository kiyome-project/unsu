use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use redb::StorageBackend;
use serde_json::{Value, json};
use tempfile::TempDir;
use unsu_structs::go::Opaque;
use unsu_structs::{CheckType, ServiceDefinition, ServicePort};

use super::*;
use crate::local::tests::{ALL, at, check, own, put, service, ttl, types};
use crate::{CheckDefinition, Definition, Scripts, Target};

/// A disk that can be full.
#[derive(Debug)]
pub(super) struct Disk {
    file: FileBackend,
    full: Arc<AtomicBool>,
}

impl Disk {
    pub(super) fn open(path: &Path, full: Arc<AtomicBool>) -> Result<Database, DatabaseError> {
        let file = File::options().read(true).write(true).open(path)?;
        let file = FileBackend::new(file)?;
        builder().create_with_backend(Self { file, full })
    }

    fn check(&self) -> Result<(), io::Error> {
        if self.full.load(Ordering::SeqCst) {
            return Err(ErrorKind::StorageFull.into());
        }
        Ok(())
    }
}

impl StorageBackend for Disk {
    fn len(&self) -> Result<u64, io::Error> {
        self.file.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), io::Error> {
        self.file.read(offset, out)
    }
    fn set_len(&self, len: u64) -> Result<(), io::Error> {
        self.check()?;
        self.file.set_len(len)
    }
    fn sync_data(&self) -> Result<(), io::Error> {
        self.file.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), io::Error> {
        self.check()?;
        self.file.write(offset, data)
    }
}

fn path(dir: &TempDir) -> PathBuf {
    dir.path().join("agent/state.redb")
}

fn load(dir: &TempDir, now: Now) -> Result<Local, StoreError> {
    let store = RedbStore::open(dir.path())?;
    store.load(now).map(Local::restore)
}

/// All of `l` that has to survive, in a form that can be compared.
fn all(l: &Local) -> BTreeMap<String, String> {
    let services = l.services().map(|(key, s)| {
        let service = l.sent_service(key);
        (
            format!("s {key}"),
            format!("{service:?} {}", s.token.expose()),
        )
    });
    let checks = l.checks().map(|(key, c)| {
        let check = l.sent_check(key, "n");
        let rest = (c.token.expose(), c.source, c.expires, c.ttl(), &c.def);
        (format!("c {key}"), format!("{check:?} {rest:?}"))
    });
    services.chain(checks).collect()
}

/// Services and checks with all that can be in one, committed in one change each.
fn filled(store: &dyn Store) -> Local {
    let mut l = Local::default();
    let commit = |change: Result<Change, Refusal>| {
        store.commit(&change.unwrap(), true).unwrap();
    };
    let ports = [("a", 80, true), ("b", 81, false)];
    let ports = ports.map(|(name, port, default)| ServicePort {
        name: name.into(),
        port,
        default,
    });
    let mut web = ServiceDefinition {
        tags: Some(vec!["a".into()]),
        meta: Some([("k".to_owned(), "é\n".to_owned())].into_iter().collect()),
        address: "192.0.2.1".into(),
        ports: Some(ports.into()),
        token: "secret-of-web".into(),
        ..service("Web/1", "web", &["c1", "C2"])
    };
    let proxy = web.proxy.get_or_insert_default();
    let config = [("x".to_owned(), Opaque::Array(vec![Opaque::Nil]))];
    proxy.config = Some(config.into_iter().collect());
    commit(put(&mut l, web));
    commit(put(&mut l, service("", "plain", &[])));
    let own = CheckDefinition {
        service_id: String::new(),
        token: "secret-of-check".into(),
        check: CheckType {
            name: "alone".into(),
            notes: "n".into(),
            ..ttl("alone")
        },
    };
    commit(put(&mut l, Definition::Check(Box::new(own))));
    commit(put(&mut l, check("on-web", "web/1")));
    commit(l.set_status("c1", Status::Passing, "fine", at(3)));
    commit(l.set_status("on-web", Status::Warning, "slow", at(4)));
    commit(l.maintenance(Target::Node, Some("why"), true));
    commit(l.maintenance(Target::Service("plain"), None, true));
    l
}

// req: AGT-003, SEC-004
#[test]
fn what_went_in_comes_out() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::open(dir.path()).unwrap();
    assert!(all(&Local::restore(store.load(at(0)).unwrap())).is_empty());
    let mut l = filled(&store);
    assert_eq!(all(&Local::restore(store.load(at(5)).unwrap())), all(&l));
    drop(store);
    assert_eq!(all(&load(&dir, at(5)).unwrap()), all(&l));
    // Its state goes on from there, and what is removed stays so.
    let store = RedbStore::open(dir.path()).unwrap();
    store.commit(&l.deregister("web/1").unwrap(), true).unwrap();
    let off = l.maintenance(Target::Node, None, false);
    store.commit(&off.unwrap(), true).unwrap();
    drop(store);
    let left = load(&dir, at(5)).unwrap();
    assert_eq!(all(&left), all(&l));
    assert_eq!((left.services().count(), left.checks().count()), (1, 2));

    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&path(&dir)), 0o600);
    assert_eq!(mode(&dir.path().join("agent")), 0o700);
    let names = fs::read_dir(dir.path().join("agent")).unwrap();
    assert_eq!(names.count(), 1);
    // Made tight again.
    fs::set_permissions(path(&dir), Permissions::from_mode(0o644)).unwrap();
    load(&dir, at(5)).unwrap();
    assert_eq!(mode(&path(&dir)), 0o600);
}

// req: AGT-003 (ruling M11-Q6)
#[test]
fn the_checks_of_files_have_their_last_state() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::open(dir.path()).unwrap();
    let mut l = Local::default();
    // First over the API, then in a file.
    let change = put(&mut l, service("", "web", &["c"])).unwrap();
    store.commit(&change, true).unwrap();
    let web = || Definition::from(service("", "web", &["c"]));
    let file = |l: &mut Local, def, now| {
        l.register(def, true, Source::File, Scripts::default(), now)
            .unwrap()
    };
    store.commit(&file(&mut l, web(), at(0)), true).unwrap();
    store
        .commit(&file(&mut l, check("n", ""), at(0)), true)
        .unwrap();
    for id in ["C", "N"] {
        let beat = l.set_status(id, Status::Warning, "w", at(9)).unwrap();
        store.commit(&beat, false).unwrap();
    }
    let saved = store.load(at(9)).unwrap();
    assert!(saved.checks.is_empty() && saved.services.is_empty());
    assert_eq!(saved.last.keys().collect::<Vec<_>>(), ["c", "n"]);
    drop(store);

    // Its TTL began at 9 s.
    for (now, state) in [(38, (Status::Warning, "w")), (39, (Status::Critical, ""))] {
        let mut l = load(&dir, at(now)).unwrap();
        assert!(all(&l).is_empty());
        file(&mut l, web(), at(now));
        file(&mut l, check("n", ""), at(now));
        for id in ["c", "n"] {
            let c = l.check(id).unwrap();
            assert_eq!((c.status(), c.output()), state);
        }
    }
    // For another service now, it is another check.
    let mut l = load(&dir, at(9)).unwrap();
    file(&mut l, service("", "db", &["c"]).into(), at(9));
    assert_eq!(l.check("c").unwrap().status(), Status::Critical);
}

// req: AGT-003, CHK-001 (ruling M11-Q6)
#[test]
fn every_type_comes_back() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::open(dir.path()).unwrap();
    let mut l = Local::default();
    for (name, json) in types() {
        let ways = [(Source::Api, "api"), (Source::File, "file")];
        for (source, way) in ways {
            let mut json = json.clone();
            json["Status"] = "warning".into();
            let def = own(&format!("{name}-{way}"), "", json);
            let change = l.register(def, false, source, ALL, at(0)).unwrap();
            store.commit(&change, true).unwrap();
        }
    }
    drop(store);
    // However long the agent was away.
    let restored = load(&dir, at(1_000_000)).unwrap();
    let mut want = all(&l);
    want.retain(|key, _| key.ends_with("-api"));
    assert_eq!((want.len(), all(&restored)), (8, want));
    // Each has a runner of its own.
    let number = |c: &Check| match &c.kind {
        Kind::Run(run) => run.generation,
        _ => 0,
    };
    let numbers: BTreeSet<_> = restored.checks().map(|(_, c)| number(c)).collect();
    assert_eq!(numbers.len(), 8);
    assert_eq!(l.size() - restored.size(), {
        let of_files = l.checks().filter(|(key, _)| key.ends_with("-file"));
        of_files.map(|(_, c)| l.check_size(c)).sum::<usize>()
    });
    let mut l = restored;
    for (name, json) in types() {
        let id = format!("{name}-file");
        l.register(own(&id, "", json), false, Source::File, ALL, at(1_000_000))
            .unwrap();
        assert_eq!(l.check(&id).unwrap().status(), Status::Warning, "{id}");
    }
}

/// A definition with something in each field.
fn any_check() -> impl Strategy<Value = CheckType> {
    let empty = serde_json::to_value(CheckType::default()).unwrap();
    let fields: Vec<_> = empty.as_object().unwrap().clone().into_iter().collect();
    let count = fields.len();
    let words = proptest::collection::vec("[a-zé\n]{0,3}", count);
    (words, proptest::collection::vec(any::<i64>(), count)).prop_map(move |(words, numbers)| {
        let of = |(i, (key, empty)): (usize, &(String, Value))| {
            let (word, number) = (&words[i], numbers[i]);
            let value = match (&**key, empty) {
                ("Header", _) => json!({ "h": [word], "i": [] }),
                ("ScriptArgs", _) => json!([word, ""]),
                (_, Value::String(_)) => json!(word),
                (_, Value::Bool(_)) => json!(number % 2 == 0),
                (_, Value::Number(_)) => json!(number),
                (key, _) => panic!("{key} is new"),
            };
            (key.clone(), value)
        };
        let all = fields.iter().enumerate().map(of).collect();
        serde_json::from_value(Value::Object(all)).unwrap()
    })
}

proptest! {
    // req: AGT-003
    #[test]
    fn a_definition_is_stored_whole(check in any_check()) {
        // One that is taken, whatever else it has.
        let check = CheckType {
            tcp: "h:1".into(),
            interval: 1,
            ttl: 0,
            failures_before_warning: 0,
            failures_before_critical: 0,
            output_max_size: check.output_max_size.saturating_abs(),
            status: "passing".into(),
            name: "n".into(),
            ..check
        };
        let mut l = Local::default();
        let def = Definition::Check(Box::new(CheckDefinition {
            service_id: String::new(),
            token: "t".into(),
            check: check.clone(),
        }));
        l.register(def, false, Source::Api, ALL, at(0)).unwrap();
        let c = l.checks().next().unwrap().1;
        let row = RedbStore::check_row(c).unwrap();
        let back = RedbStore::check(&row, at(0)).unwrap().1.unwrap();
        let whole = CheckType {
            check_id: back.id,
            name: back.name,
            notes: back.notes,
            ..CheckType::clone(&back.def)
        };
        prop_assert_eq!(whole.check_id.is_empty(), false);
        prop_assert_eq!(CheckType { check_id: check.check_id.clone(), ..whole }, check);
    }
}

// req: AGT-003
#[test]
fn a_store_of_m9_is_read() {
    // Written by b7531c32: `filled`, then a check `of-file` with a beat at 4 s.
    let mut old = Vec::new();
    let file = &include_bytes!("m9.redb.gz")[..];
    let mut file = flate2::read::GzDecoder::new(file);
    std::io::Read::read_to_end(&mut file, &mut old).unwrap();
    let dir = TempDir::new().unwrap();
    drop(RedbStore::open(dir.path()).unwrap());
    fs::write(path(&dir), old).unwrap();
    let mut l = load(&dir, at(5)).unwrap();
    // From now on an older unsu refuses it, and this one does not (ruling M11-Q17).
    let db = Database::open(path(&dir)).unwrap();
    let version = db.begin_read().unwrap().open_table(META).unwrap();
    assert_eq!(version.get("version").unwrap().unwrap().value(), 2);
    drop((version, db));
    assert_eq!(all(&load(&dir, at(5)).unwrap()), all(&l));

    let dir = TempDir::new().unwrap();
    let new = filled(&RedbStore::open(dir.path()).unwrap());
    assert_eq!(all(&l), all(&new));
    let def = own("of-file", "", json!({"HTTP": "h", "Interval": "1s"}));
    l.register(def, false, Source::File, ALL, at(5)).unwrap();
    let c = l.check("of-file").unwrap();
    assert_eq!((c.status(), c.output()), (Status::Warning, "w"));
}

/// The text of the error of a start on `dir`.
fn refusal(dir: &TempDir) -> StoreError {
    load(dir, at(5)).err().expect("the start is refused")
}

// req: AGT-003
#[test]
fn a_damaged_store_refuses_the_start() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::open(dir.path()).unwrap();
    filled(&store);
    // Another one has it.
    let locked = refusal(&dir);
    assert!(matches!(locked, StoreError::Locked { .. }), "{locked}");
    drop(store);
    let good = fs::read(path(&dir)).unwrap();
    let mut texts = vec![locked.to_string()];

    // Cut.
    for len in [
        0,
        1,
        100,
        4096,
        good.len() / 2,
        good.len() - 4096,
        good.len() - 1,
    ] {
        fs::write(path(&dir), &good[..len]).unwrap();
        let e = refusal(&dir);
        assert!(matches!(e, StoreError::Damaged { .. }), "{len}: {e}");
        texts.push(e.to_string());
    }
    fs::write(path(&dir), b"no store at all").unwrap();
    assert!(matches!(refusal(&dir), StoreError::Damaged { .. }));

    // A later version.
    fs::write(path(&dir), &good).unwrap();
    let db = builder().open(path(&dir)).unwrap();
    let tx = db.begin_write().unwrap();
    let mut meta = tx.open_table(META).unwrap();
    meta.insert("version", VERSION + 1).unwrap();
    drop(meta);
    tx.commit().unwrap();
    drop(db);
    let newer = refusal(&dir);
    assert!(
        matches!(newer, StoreError::Newer { version: 3, .. }),
        "{newer}"
    );
    texts.push(newer.to_string());

    // Not to be read by this user: here a directory.
    fs::remove_file(path(&dir)).unwrap();
    fs::create_dir(path(&dir)).unwrap();
    let e = refusal(&dir);
    assert!(matches!(e, StoreError::Io { .. }), "{e}");
    texts.push(e.to_string());

    let file = path(&dir).display().to_string();
    for text in &texts {
        assert!(
            text.contains(&file) && !text.contains("secret-of"),
            "{text}"
        );
    }
    assert!(texts[1].contains("move it away"), "{}", texts[1]);
}

/// Changes one byte after the other of the store in `dir`. Each start is refused, or has one of `good`.
fn change_each_byte(dir: &TempDir, good: &[BTreeMap<String, String>]) {
    let file = fs::read(path(dir)).unwrap();
    let used = file.iter().rposition(|b| *b != 0).unwrap() + 1;
    let mut refused = 0;
    // The whole header, then steps.
    for place in (0..400).chain((400..used).step_by(97)) {
        let mut bad = file.clone();
        bad[place] ^= 0x41;
        fs::write(path(dir), &bad).unwrap();
        match load(dir, at(5)) {
            Ok(l) => assert!(good.contains(&all(&l)), "byte {place}"),
            Err(_) => refused += 1,
        }
    }
    assert!(refused > 10, "{refused}");
    fs::write(path(dir), file).unwrap();
}

// req: AGT-003
#[test]
fn a_changed_byte_never_loses_an_entry_unnoticed() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::open(dir.path()).unwrap();
    let mut l = filled(&store);
    let before = all(&l);
    drop(store);
    change_each_byte(&dir, std::slice::from_ref(&before));

    // A beat that is not synced can be taken back, and nothing else.
    let store = RedbStore::open(dir.path()).unwrap();
    let beat = l.set_status("alone", Status::Passing, "beat", at(4));
    store.commit(&beat.unwrap(), false).unwrap();
    drop(store);
    change_each_byte(&dir, &[before, all(&l)]);
}

// req: AGT-003
#[test]
fn an_entry_that_is_none_refuses_the_start() {
    for (table, key) in [(SERVICES, "x"), (CHECKS, "x")] {
        for good in [false, true] {
            let dir = TempDir::new().unwrap();
            let store = RedbStore::open(dir.path()).unwrap();
            filled(&store);
            drop(store);
            let db = builder().open(path(&dir)).unwrap();
            let tx = db.begin_write().unwrap();
            let mut t = tx.open_table(table).unwrap();
            // A row under the key of another one, or no row.
            let first = t.first().unwrap().map(|(_, row)| row.value().to_vec());
            let row = if good { first.unwrap() } else { vec![0xc1] };
            t.insert(key, &*row).unwrap();
            drop(t);
            tx.commit().unwrap();
            drop(db);
            let e = refusal(&dir);
            assert!(matches!(e, StoreError::Damaged { .. }), "{e}");
        }
    }
}

// req: AGT-003
#[test]
fn a_start_that_was_killed_leaves_no_trace() {
    let dir = TempDir::new().unwrap();
    drop(RedbStore::open(dir.path()).unwrap());
    fs::remove_file(path(&dir)).unwrap();
    // Before the new file had its name.
    let tmp = path(&dir).with_extension("new");
    fs::write(&tmp, b"half").unwrap();
    let held = File::open(&tmp).unwrap();
    held.lock().unwrap();
    // Another agent is making it.
    assert!(matches!(refusal(&dir), StoreError::Locked { .. }));
    drop(held);
    let l = load(&dir, at(0)).unwrap();
    assert!(all(&l).is_empty() && !tmp.exists());
}

// req: AGT-003
#[tokio::test]
async fn a_full_disk_leaves_all_as_it_was() {
    let dir = TempDir::new().unwrap();
    let mut store = RedbStore::open(dir.path()).unwrap();
    let mut l = filled(&store);
    let full = Arc::new(AtomicBool::new(false));
    store.full = Some(Arc::clone(&full));
    *store.db.lock().unwrap() = None;
    let store: Arc<dyn Store> = Arc::new(store);
    let mut unstored = Unstored::default();
    let new = |l: &mut Local| put(l, service("new", "new", &["new"]));

    let before = all(&l);
    full.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        let e = change(&store, &mut l, &mut unstored, new)
            .await
            .err()
            .unwrap();
        let ChangeError::Store(e @ StoreError::Io { .. }) = e else {
            panic!("{e}");
        };
        assert!(e.to_string().contains("state.redb"), "{e}");
        assert_eq!(all(&l), before);
    }
    // There is room again, without a restart.
    full.store(false, Ordering::SeqCst);
    assert_eq!(all(&Local::restore(store.load(at(5)).unwrap())), before);
    let done = change(&store, &mut l, &mut unstored, new).await;
    assert!(done.unwrap().services.contains_key("new"));
    assert_eq!(all(&Local::restore(store.load(at(5)).unwrap())), all(&l));

    let refused = |l: &mut Local| l.deregister("nope");
    let e = change(&store, &mut l, &mut unstored, refused)
        .await
        .err()
        .unwrap();
    assert!(matches!(e, ChangeError::Refused(_)));
}

// req: AGT-003
#[tokio::test]
async fn a_store_that_stops_does_so_before_or_after_its_commit() {
    for after in [false, true] {
        let dir = TempDir::new().unwrap();
        let store = RedbStore::open(dir.path()).unwrap();
        let store: Arc<dyn Store> = Arc::new(StopsAt::new(store, 2, after));
        let (mut l, mut unstored) = (Local::default(), Unstored::default());
        for (name, works) in [("a", true), ("b", false), ("c", false)] {
            let made = change(&store, &mut l, &mut unstored, |l| {
                put(l, service("", name, &[]))
            })
            .await;
            assert_eq!(made.is_ok(), works);
        }
        // Without a change nothing is committed.
        let nothing = change(&store, &mut l, &mut unstored, |l| {
            l.maintenance(Target::Node, None, false)
        });
        assert!(nothing.await.unwrap().is_empty());
        assert_eq!(l.services().count(), 1);
        assert!(unstored.services.contains("b") && unstored.services.contains("c"));
        drop(store);
        let l = load(&dir, at(0)).unwrap();
        let there: Vec<_> = l.services().map(|(key, _)| &**key).collect();
        assert_eq!(there, if after { vec!["a", "b"] } else { vec!["a"] });
    }
}

// req: AGT-003
#[test]
fn ten_times_the_services_load_in_some_ten_times_the_time() {
    // With a step for each pair of them it would be a hundred times. Neither of the two is measured
    // alone, as the host can have other work.
    let times = || loads_in(10_000).as_secs_f64() / loads_in(1_000).as_secs_f64();
    let times: Vec<_> = std::iter::repeat_with(times).take(3).collect();
    assert!(times.iter().any(|t| *t < 30.0), "{times:?}");
}

/// How long a store with `count` services, each with a check, takes to load.
fn loads_in(count: usize) -> Duration {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::open(dir.path()).unwrap();
    let mut l = Local::default();
    put(&mut l, service("", "service", &["check"])).unwrap();
    let (first, of_first) = (l.service("service").unwrap(), l.check("check").unwrap());
    let mut all = Change::default();
    for i in 0..count {
        let (mut s, mut c) = (first.clone(), of_first.clone());
        s.service.id = format!("service-{i}");
        c.id = format!("check-{i}");
        c.service = Some(s.service.id.clone());
        all.services.insert(s.service.id.clone(), Some(Arc::new(s)));
        all.checks.insert(c.id.clone(), Some(Arc::new(c)));
    }
    store.commit(&all, true).unwrap();
    drop(store);
    let start = Instant::now();
    let l = load(&dir, at(0)).unwrap();
    let took = start.elapsed();
    assert_eq!((l.services().count(), l.checks().count()), (count, count));
    took
}

/// A store whose commits are on the disk and fail all the same, while `fails`.
struct Unsure(RedbStore, AtomicBool);

impl Store for Unsure {
    fn load(&self, now: Now) -> Result<Saved, StoreError> {
        self.0.load(now)
    }

    fn commit(&self, change: &Change, synced: bool) -> Result<(), StoreError> {
        self.0.commit(change, synced)?;
        if self.1.load(Ordering::SeqCst) {
            return Err(StoreError::Stopped);
        }
        Ok(())
    }
}

// req: AGT-003
#[tokio::test]
async fn a_refused_change_that_the_disk_has_is_taken_back() {
    let dir = TempDir::new().unwrap();
    let redb = RedbStore::open(dir.path()).unwrap();
    let unsure = Arc::new(Unsure(redb, AtomicBool::new(false)));
    let store: Arc<dyn Store> = Arc::<Unsure>::clone(&unsure);
    let (mut l, mut unstored) = (Local::default(), Unstored::default());
    let web = |l: &mut Local| put(l, service("", "web", &["c"]));
    change(&store, &mut l, &mut unstored, web).await.unwrap();
    unsure.1.store(true, Ordering::SeqCst);
    let gone = change(&store, &mut l, &mut unstored, |l| l.deregister("web"));
    assert!(gone.await.is_err() && l.service("web").is_some());
    // The answer was that it is still there.
    unsure.1.store(false, Ordering::SeqCst);
    assert_eq!(unstored.store(&store, &l).await.unwrap().len(), 1);
    assert!(unstored.is_empty());
    assert_eq!(all(&Local::restore(store.load(at(0)).unwrap())), all(&l));
}
