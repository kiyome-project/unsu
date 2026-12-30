//! The Raft state machine over `unsu-fsm` (RFT-003, FSM-2, FSM-3, ARC-7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::case_sensitive_file_extension_comparisons,
    clippy::result_large_err,
    clippy::unused_async_trait_impl
)] // test-only

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{ErrorKind, SeekFrom};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_core::{Clock, Sleep};
use kiyome_raft::durable;
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::openraft::error::{Infallible, InstallSnapshotError, RPCError, RaftError};
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, ClientWriteResponse, InstallSnapshotRequest,
    InstallSnapshotResponse, VoteRequest, VoteResponse,
};
use kiyome_raft::openraft::storage::RaftStateMachine as _;
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Config, Entry, EntryPayload, LogId, Membership, Raft,
    RaftMetrics, RaftSnapshotBuilder as _, Snapshot, SnapshotPolicy, StorageError,
};
use kiyome_snapshot::Limits;
use kiyome_testkit::FakeClock;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};
use tokio::sync::{Notify, oneshot};
use unsu_fsm::{
    Applied, DEFAULT_RESTORE_LIMITS, Fsm, NO_RESTORE_LIMITS, RestoreLimits, SnapshotError,
    prepare_restore,
};
use unsu_server::raft::{
    APPLY_RESTORE_LIMITS, Committed, ConsulArchive, HaltCell, LogEntry, MAX_ENTRY, Machine,
    MachineError, RESTORE_ARCHIVE_CEILING, RESTORE_PART, SnapshotBuf, SnapshotWriter, TypeConfig,
    UNSU_RAFT_FRAME,
};
use unsu_state::KvRead as _;
use unsu_state::Table;
use unsu_structs::{
    DirEntry, KVSRequest, NodeService, RegisterRequest, Session, SessionRequest, TxnKVOp, TxnOp,
    TxnRequest, TxnResponse,
};

/// The stamped time of the session entries, in Unix nanoseconds.
const T: u64 = 1_800_000_000_000_000_000;
const SECOND: u64 = 1_000_000_000;
/// The first server's ID as `snapshot.md` §2 shows it.
const NODE_1: u128 = 0x0000_0000_0000_4000_8000_0000_0000_0001;
const NODE_2: u128 = 0x0000_0000_0000_4000_8000_0000_0000_0002;

/// A clock that counts the reads of its wall time.
#[derive(Debug, Default)]
struct CountingClock {
    inner: FakeClock,
    reads: AtomicUsize,
}

impl Clock for CountingClock {
    fn now(&self) -> jiff::Timestamp {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.now()
    }
    fn monotonic(&self) -> Duration {
        self.inner.monotonic()
    }
    fn sleep(&self, d: Duration) -> Sleep {
        self.inner.sleep(d)
    }
}

fn enc<T: Serialize>(v: &T) -> Vec<u8> {
    kiyome_codec::to_vec_with(v, Options::consul()).unwrap()
}

/// A Consul Raft entry: the type byte, then the msgpack body.
fn raw(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut e = vec![kind];
    e.extend_from_slice(body);
    e
}

fn log_id(index: u64) -> LogId<u128> {
    LogId::new(CommittedLeaderId::new(1, NODE_1), index)
}

fn fsm(index: u64, now: u64, entry: Vec<u8>) -> Entry<TypeConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(LogEntry::Fsm {
            now_unix_nanos: now,
            entry,
        }),
    }
}

fn blank(index: u64) -> Entry<TypeConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Blank,
    }
}

fn voters() -> Membership<u128, BasicNode> {
    Membership::new(
        vec![BTreeSet::from([NODE_1, NODE_2])],
        BTreeMap::from([
            (NODE_1, BasicNode::new("10.89.231.10:8300")),
            (NODE_2, BasicNode::new("10.89.231.11:8300")),
        ]),
    )
}

fn membership(index: u64) -> Entry<TypeConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Membership(voters()),
    }
}

fn kv_set(index: u64, key: &str) -> Entry<TypeConfig> {
    let body = enc(&KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(unsu_structs::go::Bytes(b"v".to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    });
    fsm(index, 0, raw(2, &body))
}

fn kv_txn(index: u64, verb: &str, key: &str, value: Option<Vec<u8>>) -> Entry<TypeConfig> {
    let op = TxnOp {
        kv: Some(Box::new(TxnKVOp {
            verb: verb.into(),
            dir_ent: DirEntry {
                key: key.into(),
                value: value.map(unsu_structs::go::Bytes),
                ..DirEntry::default()
            },
        })),
        ..TxnOp::default()
    };
    let body = enc(&TxnRequest {
        ops: Some(vec![op]),
        ..TxnRequest::default()
    });
    fsm(index, 0, raw(8, &body))
}

/// Register a node, create a session with `LockDelay` 10 s, acquire `k`,
/// destroy the session; all stamped at `T`, from log index 1.
fn session_entries() -> Vec<Entry<TypeConfig>> {
    let session = |op: &str| {
        raw(
            3,
            &enc(&SessionRequest {
                op: op.into(),
                session: Session {
                    id: "s1".into(),
                    node: "n1".into(),
                    lock_delay: 10_000_000_000,
                    ..Session::default()
                },
                ..SessionRequest::default()
            }),
        )
    };
    let register = raw(
        0,
        &enc(&RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            ..RegisterRequest::default()
        }),
    );
    let lock = raw(
        2,
        &enc(&KVSRequest {
            op: "lock".into(),
            dir_ent: DirEntry {
                key: "k".into(),
                session: "s1".into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        }),
    );
    vec![
        fsm(1, T, register),
        fsm(2, T, session("create")),
        fsm(3, T, lock),
        fsm(4, T, session("destroy")),
    ]
}

fn open(dir: &Path, clock: Arc<dyn Clock>) -> Machine {
    Machine::open(dir, DEFAULT_RESTORE_LIMITS, HaltCell::default(), clock).unwrap()
}

fn clock() -> Arc<FakeClock> {
    Arc::new(FakeClock::default())
}

fn pairs(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn snapshot_bytes(snap: Snapshot<TypeConfig>) -> Vec<u8> {
    snap.snapshot.into_inner().unwrap()
}

// req: RFT-003
#[test]
fn frame_and_entry_caps() {
    // ruling: M4c-Q29, M4c-Q18
    assert_eq!(UNSU_RAFT_FRAME, 4 << 20);
    assert_eq!(MAX_ENTRY, (4 << 20) - (64 << 10));
}

// req: TXN-001, ARC-6
#[tokio::test]
async fn nobody_reads_the_results_of_a_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    // openraft applies 64 entries at once at a start, up to 300 on a follower, and holds their
    // answers until the last has applied.
    let mut entries = vec![kv_txn(1, "set", "k/a", Some(vec![b'v'; 1 << 20]))];
    entries.extend((2..=64).map(|i| kv_txn(i, "get-tree", "k/", None)));
    let held = |out: Vec<Committed>| -> Vec<usize> {
        let results = out.into_iter().map(|c| match c.applied {
            Applied::Txn(TxnResponse {
                results,
                errors: None,
            }) => results,
            other => panic!("{other:?}"),
        });
        let value = |r: unsu_structs::TxnResult| r.kv.and_then(|kv| kv.value);
        let len = |r| value(r).map_or(0, |v| v.0.len());
        results
            .map(|r| r.into_iter().flatten().map(len).sum())
            .collect()
    };
    assert_eq!(held(m.apply(entries).await.unwrap()), [0; 64]);

    // Callers of a leader that still has entries to apply from before they came.
    let batch = |from: u64| (from..from + 4).map(|i| kv_txn(i, "get-tree", "k/", None));
    let (first, second) = (m.await_results(66), m.await_results(67));
    let out = m.apply(batch(65).collect::<Vec<_>>()).await.unwrap();
    assert_eq!(held(out), [0, 0, 1 << 20, 1 << 20]);
    drop(first);
    let out = m.apply(batch(69).collect::<Vec<_>>()).await.unwrap();
    assert_eq!(held(out), [1 << 20; 4]);
    drop(second);
    let out = m.apply(batch(73).collect::<Vec<_>>()).await.unwrap();
    assert_eq!(held(out), [0; 4]);
}

// req: RFT-003
#[tokio::test]
async fn applied_index_counts_non_fsm_entries() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), blank(2), kv_set(3, "a")])
        .await
        .unwrap();
    assert_eq!(m.applied().unwrap().index, 3);
    assert_eq!(m.store_index(), 3);
    // ruling: M4c-Q64: an entry that takes no store index answers the one at the time.
    let out = m.apply(vec![blank(4)]).await.unwrap();
    assert_eq!(
        out,
        vec![Committed {
            applied: Applied::None,
            index: 3
        }]
    );
    assert_eq!(m.applied().unwrap().index, 4);
    assert_eq!(m.store_index(), 3);
    let out = m.apply(vec![kv_set(5, "b")]).await.unwrap();
    assert_eq!(
        out,
        vec![Committed {
            applied: Applied::Bool(true),
            index: 5
        }]
    );
    assert_eq!(m.store_index(), 5);
    let (applied, stored) = m.applied_state().await.unwrap();
    assert_eq!(applied, Some(log_id(5)));
    assert_eq!(stored.log_id(), &Some(log_id(1)));
}

// req: FSM-2
#[tokio::test]
async fn apply_error_halts_the_machine() {
    let tmp = tempfile::tempdir().unwrap();
    let halt = HaltCell::default();
    let mut m = Machine::open(tmp.path(), DEFAULT_RESTORE_LIMITS, halt.clone(), clock()).unwrap();
    m.apply(vec![kv_set(1, "a")]).await.unwrap();
    // An unknown type without the ignore flag (FSM-2).
    let err: StorageError<u128> = m
        .apply(vec![fsm(2, 0, vec![0x7f, 0x80])])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unknown message type 127"),
        "{err}"
    );
    assert_eq!(halt.get(), Some("unknown message type 127"));
    assert!(m.apply(vec![kv_set(3, "b")]).await.is_err());
    assert_eq!(m.applied(), Some(log_id(1)));
    assert_eq!(m.store_index(), 1);
    assert!(m.reader().snapshot().kv_get("b").0.is_none());
}

// req: ARC-7
#[tokio::test]
async fn replicas_apply_the_stamped_time() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a_clock = Arc::new(CountingClock::default());
    let b_clock = Arc::new(CountingClock::default());
    b_clock.inner.advance(Duration::from_hours(24 * 365));
    let mut a = open(a_dir.path(), a_clock.clone());
    let mut b = open(b_dir.path(), b_clock.clone());
    a.apply(session_entries()).await.unwrap();
    b.apply(session_entries()).await.unwrap();
    for m in [&a, &b] {
        let snap = m.reader().snapshot();
        assert!(snap.kv_lock_delayed("k", T + 9 * SECOND));
        assert!(!snap.kv_lock_delayed("k", T + 10 * SECOND));
    }
    assert_eq!(a_clock.reads.load(Ordering::SeqCst), 0);
    assert_eq!(b_clock.reads.load(Ordering::SeqCst), 0);
}

/// Writes through [`ConsulArchive`] once released.
struct Gated {
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Arc<Notify>,
}

impl SnapshotWriter for Gated {
    fn write(
        &self,
        snap: &unsu_state::Snapshot,
        meta: &kiyome_snapshot::SnapshotMeta,
        out: &mut std::fs::File,
    ) -> Result<(), SnapshotError> {
        if let Some(tx) = self.started.lock().unwrap().take() {
            tx.send(()).unwrap();
        }
        tokio::runtime::Handle::current().block_on(self.release.notified());
        ConsulArchive.write(snap, meta, out)
    }
}

// req: RFT-003
#[tokio::test]
async fn snapshot_build_does_not_block_apply() {
    let tmp = tempfile::tempdir().unwrap();
    let (tx, started) = oneshot::channel();
    let release = Arc::new(Notify::new());
    let mut m = open(tmp.path(), clock()).with_writer(Arc::new(Gated {
        started: Mutex::new(Some(tx)),
        release: release.clone(),
    }));
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    let at_start = m.store_index();
    let mut builder = m.get_snapshot_builder().await;
    let build = tokio::spawn(async move { builder.build_snapshot().await });
    started.await.unwrap();
    for i in 3..103 {
        m.apply(vec![kv_set(i, "b")]).await.unwrap();
    }
    assert_eq!(m.store_index(), 102);
    assert!(!build.is_finished());
    release.notify_one();
    let snap = build.await.unwrap().unwrap();
    assert_eq!(snap.meta.last_log_id, Some(log_id(2)));
    let archive = kiyome_snapshot::read_archive(&snapshot_bytes(snap)[..]).unwrap();
    assert_eq!(archive.meta.index, at_start);
}

// req: RFT-003, ARC-7
#[tokio::test]
async fn snapshot_files_are_consul_archives() {
    let tmp = tempfile::tempdir().unwrap();
    let clock = clock();
    clock.advance(Duration::from_millis(1234));
    let t = u64::try_from(clock.now().as_millisecond()).unwrap();
    let mut m = open(tmp.path(), clock.clone());
    m.apply(vec![membership(1), blank(2), kv_set(3, "a")])
        .await
        .unwrap();
    let snap = m
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let names = pairs(tmp.path());
    assert_eq!(names.len(), 2, "{names:?}");
    let snap_file = tmp
        .path()
        .join(names.iter().find(|n| n.ends_with(".snap")).unwrap());
    assert_eq!(
        std::fs::metadata(&snap_file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let archive = kiyome_snapshot::read_archive(std::fs::File::open(&snap_file).unwrap()).unwrap();
    assert_eq!(
        archive.meta,
        kiyome_snapshot::read_archive(&snapshot_bytes(snap)[..])
            .unwrap()
            .meta
    );
    // snapshot.md §2: `<term>-<index>-<unix millis>`, voters with Suffrage 0.
    assert!(
        archive.meta.id.ends_with(&format!("-{t}")),
        "{}",
        archive.meta.id
    );
    assert_eq!(archive.meta.index, 3);
    assert_eq!(archive.meta.term, 1);
    assert_eq!(archive.meta.configuration_index, 1);
    let servers: Vec<_> = archive
        .meta
        .configuration
        .servers
        .iter()
        .map(|s| (s.suffrage, s.id.as_str(), s.address.as_str()))
        .collect();
    assert_eq!(
        servers,
        [
            (
                0,
                "00000000-0000-4000-8000-000000000001",
                "10.89.231.10:8300"
            ),
            (
                0,
                "00000000-0000-4000-8000-000000000002",
                "10.89.231.11:8300"
            ),
        ]
    );
    assert_eq!(
        archive.meta.peers,
        ["10.89.231.10:8300", "10.89.231.11:8300"]
    );
    for _ in 0..2 {
        m.get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
    }
    assert_eq!(pairs(tmp.path()).len(), 4, "{:?}", pairs(tmp.path()));
}

/// Hands `from`'s snapshot to `to` the way openraft receives it.
async fn transfer(snap: Snapshot<TypeConfig>, to: &mut Machine) -> Result<(), StorageError<u128>> {
    let meta = snap.meta.clone();
    let data = snapshot_bytes(snap);
    let mut buf = to.begin_receiving_snapshot().await.unwrap();
    buf.write_all(&data).await.unwrap();
    to.install_snapshot(&meta, buf).await
}

// req: RFT-003, FSM-3
#[tokio::test]
async fn install_replaces_the_state() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![membership(1), kv_set(2, "a"), kv_set(3, "b")])
        .await
        .unwrap();
    let snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let mut b = open(b_dir.path(), clock());
    b.apply(vec![kv_set(1, "x")]).await.unwrap();
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(**b.reader().snapshot(), **a.reader().snapshot());
    assert_eq!(b.applied(), Some(log_id(3)));
    assert_eq!(
        b.applied_state().await.unwrap().1,
        a.applied_state().await.unwrap().1
    );
    // The pair is kept: openraft is served it.
    let current = b.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta.last_log_id, Some(log_id(3)));
    assert_eq!(pairs(b_dir.path()).len(), 2);
}

// req: FSM-2
#[tokio::test]
async fn refused_install_halts() {
    let tmp = tempfile::tempdir().unwrap();
    let halt = HaltCell::default();
    let mut m = Machine::open(tmp.path(), DEFAULT_RESTORE_LIMITS, halt.clone(), clock()).unwrap();
    m.apply(vec![kv_set(1, "a")]).await.unwrap();
    let mut buf = m.begin_receiving_snapshot().await.unwrap();
    buf.write_all(b"not an archive").await.unwrap();
    let meta = kiyome_raft::openraft::SnapshotMeta {
        last_log_id: Some(log_id(9)),
        last_membership: kiyome_raft::openraft::StoredMembership::default(),
        snapshot_id: "0-1-9-1".into(),
    };
    assert!(m.install_snapshot(&meta, buf).await.is_err());
    assert!(
        halt.get()
            .unwrap()
            .starts_with("snapshot install refused: "),
        "{:?}",
        halt.get()
    );
    assert_eq!(m.store_index(), 1);
    assert_eq!(m.applied(), Some(log_id(1)));
}

// req: RFT-003
#[tokio::test]
async fn snapshot_id_carries_the_base() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![membership(1), kv_set(2, "a"), kv_set(3, "b")])
        .await
        .unwrap();
    assert_eq!(a.base(), 0);
    let mut snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert!(
        snap.meta.snapshot_id.starts_with("0-"),
        "{}",
        snap.meta.snapshot_id
    );
    snap.meta.snapshot_id = format!("5-{}", &snap.meta.snapshot_id[2..]);
    let mut b = open(b_dir.path(), clock());
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(b.base(), 5);
    b.apply(vec![kv_set(4, "c")]).await.unwrap();
    assert_eq!(b.store_index(), 9);
    drop(b);
    // The base comes back from the pair's ID.
    let b = open(b_dir.path(), clock());
    assert_eq!(b.base(), 5);
}

// req: RFT-003
#[tokio::test]
async fn snapshot_receive_over_the_limit_fails() {
    let mut buf = SnapshotBuf::new(1024);
    buf.write_all(&[1; 1000]).await.unwrap();
    let err = buf.write_all(&[2; 25]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::FileTooLarge);
    buf.write_all(&[3; 24]).await.unwrap();
    let err = buf.seek(SeekFrom::Start(1025)).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    buf.seek(SeekFrom::Start(1023)).await.unwrap();
    let err = buf.write_all(&[4; 2]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::FileTooLarge);
    buf.shutdown().await.unwrap();
    let data = buf.into_inner().unwrap();
    assert_eq!(data.len(), 1024);
    assert!(data[1000..].iter().all(|&b| b == 3));
}

async fn session_machine(dir: &Path) -> Machine {
    let mut m = open(dir, clock());
    m.apply(session_entries()).await.unwrap();
    m
}

// req: ARC-7
#[tokio::test]
async fn lock_delay_after_restart_follows_the_stamped_time() {
    let tmp = tempfile::tempdir().unwrap();
    drop(session_machine(tmp.path()).await);
    let mut m = open(tmp.path(), clock());
    assert_eq!(m.applied(), None);
    // openraft replays the log from the last applied ID.
    m.apply(session_entries()).await.unwrap();
    let snap = m.reader().snapshot();
    assert!(snap.kv_lock_delayed("k", T + 9 * SECOND));
    assert!(!snap.kv_lock_delayed("k", T + 10 * SECOND));
}

// req: FSM-3
#[tokio::test]
async fn lock_delay_before_the_snapshot_is_not_restored() {
    let tmp = tempfile::tempdir().unwrap();
    let m = session_machine(tmp.path()).await;
    m.clone()
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(m);
    let m = open(tmp.path(), clock());
    assert_eq!(m.applied(), Some(log_id(4)));
    assert_eq!(m.store_index(), 4);
    // server.md §6.3: the table is not in the snapshot.
    assert!(!m.reader().snapshot().kv_lock_delayed("k", T + SECOND));
}

// req: RFT-003
#[tokio::test]
async fn reopen_loads_the_newest_readable_pair() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    m.apply(vec![kv_set(3, "b")]).await.unwrap();
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(m);
    let names = pairs(tmp.path());
    let newest = names.iter().rfind(|n| n.ends_with(".snap")).unwrap();
    std::fs::write(tmp.path().join(newest), b"corrupt").unwrap();
    std::fs::write(
        tmp.path().join("00000000000000000009.snap.tmp"),
        b"left over",
    )
    .unwrap();
    let mut m = open(tmp.path(), clock());
    assert_eq!(m.applied(), Some(log_id(2)));
    assert_eq!(m.store_index(), 2);
    assert!(m.reader().snapshot().kv_get("b").0.is_none());
    assert!(!pairs(tmp.path()).iter().any(|n| n.ends_with(".tmp")));
    let current = m.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta.last_log_id, Some(log_id(2)));
}

// req: RFT-003
#[test]
fn applied_round_trips_through_the_codec() {
    // openraft hands `Applied` back in-process (`ClientWriteResponse.data`); a
    // forwarded write's answer crosses the wire as msgpack.
    let all = [
        Applied::None,
        Applied::Bool(true),
        Applied::Id("s".into()),
        Applied::Txn(TxnResponse::default()),
        Applied::Error("e".into()),
    ];
    for applied in all {
        let committed = Committed { applied, index: 7 };
        let bytes = kiyome_codec::to_vec(&committed).unwrap();
        assert_eq!(
            kiyome_codec::from_slice::<Committed>(&bytes).unwrap(),
            committed
        );
    }
    // The response's log ID does not fit msgpack: its node ID is a u128.
    let resp = ClientWriteResponse::<TypeConfig> {
        log_id: log_id(7),
        data: Committed {
            applied: Applied::None,
            index: 7,
        },
        membership: None,
    };
    assert!(kiyome_codec::to_vec(&resp).is_err());
}

// req: RFT-003
#[tokio::test]
async fn build_beside_install_keeps_the_installed_pair_newest() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![
        membership(1),
        kv_set(2, "a"),
        kv_set(3, "b"),
        kv_set(4, "c"),
    ])
    .await
    .unwrap();
    let installed = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let (tx, started) = oneshot::channel();
    let release = Arc::new(Notify::new());
    let mut b = open(b_dir.path(), clock()).with_writer(Arc::new(Gated {
        started: Mutex::new(Some(tx)),
        release: release.clone(),
    }));
    b.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    // The build captures the older state, then waits in its writer while the
    // newer snapshot is installed and published.
    let mut builder = b.get_snapshot_builder().await;
    let build = tokio::spawn(async move { builder.build_snapshot().await });
    started.await.unwrap();
    transfer(installed, &mut b).await.unwrap();
    release.notify_one();
    let older = build.await.unwrap().unwrap();
    assert_eq!(older.meta.last_log_id, Some(log_id(2)));
    let current = b.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta.last_log_id, Some(log_id(4)));
    drop(b);
    assert_eq!(open(b_dir.path(), clock()).applied(), Some(log_id(4)));
}

// req: FSM-2
#[tokio::test]
async fn malformed_snapshot_id_halts_the_install() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![kv_set(1, "a"), kv_set(2, "b")]).await.unwrap();
    let snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let mut meta = snap.meta.clone();
    let data = snapshot_bytes(snap);
    let halt = HaltCell::default();
    let mut b = Machine::open(b_dir.path(), DEFAULT_RESTORE_LIMITS, halt.clone(), clock()).unwrap();
    b.apply(vec![kv_set(1, "x")]).await.unwrap();
    for id in ["0-1-2", "x-1-2-1", "0-1-2-1-1", ""] {
        meta.snapshot_id = id.into();
        let mut buf = b.begin_receiving_snapshot().await.unwrap();
        buf.write_all(&data).await.unwrap();
        assert!(b.install_snapshot(&meta, buf).await.is_err(), "{id:?}");
    }
    assert!(
        halt.get()
            .unwrap()
            .starts_with("snapshot install refused: snapshot ID \"0-1-2\""),
        "{:?}",
        halt.get()
    );
    assert_eq!(b.store_index(), 1);
    assert_eq!(b.applied(), Some(log_id(1)));
    assert!(b.reader().snapshot().kv_get("x").0.is_some());
    assert!(b.reader().snapshot().kv_get("a").0.is_none());
}

// req: FSM-2
#[tokio::test]
async fn overflowing_base_halts_the_apply() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![kv_set(1, "a")]).await.unwrap();
    let mut snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    snap.meta.snapshot_id = format!("{}-1-1-1", u64::MAX);
    let halt = HaltCell::default();
    let mut b = Machine::open(b_dir.path(), DEFAULT_RESTORE_LIMITS, halt.clone(), clock()).unwrap();
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(b.base(), u64::MAX);
    b.apply(vec![blank(2)]).await.unwrap();
    assert!(b.apply(vec![kv_set(3, "b")]).await.is_err());
    assert_eq!(halt.get(), Some("log index 3 plus base overflows"));
    assert_eq!(b.applied(), Some(log_id(2)));
    assert_eq!(b.store_index(), 1);
}

// req: RFT-003
#[tokio::test]
async fn snapshot_buf_bounds_relative_seeks() {
    let mut buf = SnapshotBuf::new(1024);
    buf.write_all(&[1; 100]).await.unwrap();
    let invalid = |e: std::io::Error| assert_eq!(e.kind(), ErrorKind::InvalidInput);
    // From the end (100); past it is a gap (ruling M4c-Q53).
    invalid(buf.seek(SeekFrom::End(1)).await.unwrap_err());
    invalid(buf.seek(SeekFrom::End(i64::MAX)).await.unwrap_err());
    invalid(buf.seek(SeekFrom::End(-101)).await.unwrap_err());
    assert_eq!(buf.seek(SeekFrom::End(0)).await.unwrap(), 100);
    // From the current position (100, then 10).
    invalid(buf.seek(SeekFrom::Current(1)).await.unwrap_err());
    assert_eq!(buf.seek(SeekFrom::Current(-90)).await.unwrap(), 10);
    invalid(buf.seek(SeekFrom::Current(91)).await.unwrap_err());
    invalid(buf.seek(SeekFrom::Current(-11)).await.unwrap_err());
    assert_eq!(buf.seek(SeekFrom::Current(90)).await.unwrap(), 100);
    assert_eq!(buf.into_inner().unwrap().len(), 100);
}

// req: RFT-003
#[tokio::test]
async fn half_pairs_are_removed_at_open() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![kv_set(1, "a")]).await.unwrap();
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(m);
    let whole = pairs(tmp.path());
    std::fs::write(tmp.path().join("00000000000000000007.snap"), b"no json").unwrap();
    std::fs::write(tmp.path().join("00000000000000000008.json"), b"{}").unwrap();
    let m = open(tmp.path(), clock());
    assert_eq!(pairs(tmp.path()), whole);
    assert_eq!(m.applied(), Some(log_id(1)));
}

// req: RFT-003
#[test]
fn a_pair_numbered_u64_max_refuses_the_open() {
    let tmp = tempfile::tempdir().unwrap();
    for ext in ["snap", "json"] {
        std::fs::write(tmp.path().join(format!("{}.{ext}", u64::MAX)), b"").unwrap();
    }
    let err = Machine::open(
        tmp.path(),
        DEFAULT_RESTORE_LIMITS,
        HaltCell::default(),
        clock(),
    )
    .err()
    .unwrap();
    assert!(matches!(err, MachineError::PairsExhausted), "{err}");
}

/// Limits no snapshot of these tests fits in.
const TINY: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: 16,
        small_member: 16,
    },
    max_elements: 1,
    decoded_bytes: 1,
    max_structs: usize::MAX,
    max_depth: usize::MAX,
};

// req: RFT-003, FSM-3
#[tokio::test]
async fn own_snapshot_over_the_restore_limit_still_opens() {
    // ruling: M4c-Q51: the restore limits are for user restores only.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), kv_set(2, "a"), kv_set(3, "b")])
        .await
        .unwrap();
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(m);
    let before = pairs(tmp.path());
    let m = Machine::open(tmp.path(), TINY, HaltCell::default(), clock()).unwrap();
    assert_eq!(m.applied(), Some(log_id(3)));
    assert!(m.reader().snapshot().kv_get("b").0.is_some());
    assert_eq!(pairs(tmp.path()), before);
}

// req: RFT-003, FSM-3
#[tokio::test]
async fn install_with_verify_server_hostname_is_unlimited() {
    // ruling: M4c-Q53: peers are authenticated servers, so the leader's snapshot is not limited.
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![membership(1), kv_set(2, "a"), kv_set(3, "b")])
        .await
        .unwrap();
    let snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let halt = HaltCell::default();
    let mut b = Machine::open(b_dir.path(), TINY, halt.clone(), clock())
        .unwrap()
        .with_verified_peers(true);
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(halt.get(), None);
    assert_eq!(**b.reader().snapshot(), **a.reader().snapshot());
}

// req: RFT-003, FSM-3, FSM-2
#[tokio::test]
async fn follower_with_smaller_limits_installs_a_state_the_leader_accepted() {
    // ruling: M4c-Q117: an unverified peer's snapshot is held to the cluster-wide apply
    // ceiling, not to this node's restore limits.
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    let archive = small_archive();
    let p = thirds(&archive);
    a.apply(vec![
        membership(1),
        part(2, ID, &p, 0),
        part(3, ID, &p, 1),
        part(4, ID, &p, 2),
        restore(5, ID, archive.len()),
    ])
    .await
    .unwrap();
    let snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let halt = HaltCell::default();
    let mut b = Machine::open(b_dir.path(), TINY, halt.clone(), clock()).unwrap();
    b.apply(vec![kv_set(1, "x")]).await.unwrap();
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(halt.get(), None);
    assert_eq!(**b.reader().snapshot(), **a.reader().snapshot());
    assert_eq!(b.applied(), Some(log_id(5)));
}

// req: RFT-003
#[tokio::test]
async fn install_without_a_staging_drops_an_open_one() {
    // ruling: M4c-Q104.
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![membership(1), kv_set(2, "a"), kv_set(3, "b")])
        .await
        .unwrap();
    let snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let mut b = open(b_dir.path(), clock());
    let p = thirds(&small_archive());
    b.apply(vec![part(1, ID, &p, 0)]).await.unwrap();
    assert!(b.staged().is_some());
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(b.staged(), None);
    assert!(!b_dir.path().join("staging").exists());
}

// req: RFT-003
#[tokio::test]
async fn open_removes_a_leftover_staging() {
    // ruling: M4c-Q104: the loaded pair has no staging, so none is left.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![kv_set(1, "a")]).await.unwrap();
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let p = thirds(&small_archive());
    m.apply(vec![part(2, ID, &p, 0)]).await.unwrap();
    assert!(tmp.path().join("staging").exists());
    drop(m);
    let m = open(tmp.path(), clock());
    assert_eq!(m.staged(), None);
    assert!(!tmp.path().join("staging").exists());
}

// req: RFT-003, ARC-6
#[tokio::test]
async fn snapshot_buf_refuses_gaps() {
    // ruling: M4c-Q53: the buffer grows only with bytes received.
    let mut buf = SnapshotBuf::new(u64::MAX);
    buf.write_all(&[1; 10]).await.unwrap();
    let invalid = |e: std::io::Error| assert_eq!(e.kind(), ErrorKind::InvalidInput);
    invalid(buf.seek(SeekFrom::Start(11)).await.unwrap_err());
    invalid(buf.seek(SeekFrom::End(1)).await.unwrap_err());
    invalid(buf.seek(SeekFrom::Current(1)).await.unwrap_err());
    assert_eq!(buf.seek(SeekFrom::Start(10)).await.unwrap(), 10);
    buf.write_all(&[2; 5]).await.unwrap();
    assert_eq!(buf.seek(SeekFrom::Start(3)).await.unwrap(), 3);
    buf.write_all(&[3; 2]).await.unwrap();
    assert_eq!(
        buf.into_inner().unwrap(),
        [1, 1, 1, 3, 3, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2]
    );
}

// req: RFT-003, ARC-6
#[tokio::test]
async fn unverified_receive_buffer_holds_one_archive_and_one_staging() {
    // ruling: M4c-Q117 (amended): the archive's bound under the apply ceiling, plus one staging.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = Machine::open(tmp.path(), TINY, HaltCell::default(), clock()).unwrap();
    let a = APPLY_RESTORE_LIMITS.archive;
    let archive = a.state_bin + 2 * a.small_member + (1 << 20);
    assert_eq!(archive, (16 << 30) + 3 * (1 << 20));
    let buf = m.begin_receiving_snapshot().await.unwrap();
    assert_eq!(buf.max(), archive + RESTORE_ARCHIVE_CEILING);
    let mut m = m.with_verified_peers(true);
    assert_eq!(m.begin_receiving_snapshot().await.unwrap().max(), u64::MAX);
}

// req: RFT-003, ARC-6
#[tokio::test]
async fn one_frame_with_a_huge_offset_is_refused() {
    // ruling: M4c-Q53. openraft seeks to the chunk's offset, then writes it: an offset of
    // 1 TiB must fail before the write could zero-fill up to it.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock()).with_verified_peers(true);
    let mut buf = m.begin_receiving_snapshot().await.unwrap();
    let start = std::time::Instant::now();
    let err = buf.seek(SeekFrom::Start(1 << 40)).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    // The refused seek moved nothing: the chunk lands at 0, and nothing large is allocated.
    let err = buf
        .write_all(&[0; 100])
        .await
        .map(|()| buf.into_inner().unwrap().capacity());
    assert!(matches!(err, Ok(c) if c < 1 << 20), "{err:?}");
    assert!(start.elapsed() < Duration::from_secs(1));
}

/// The ID of the user restores of these tests.
const ID: u128 = 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef;

fn part_at(term: u64, index: u64, id: u128, offset: usize, bytes: &[u8]) -> Entry<TypeConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(term, NODE_1), index),
        payload: EntryPayload::Normal(LogEntry::RestorePart {
            id,
            offset: offset as u64,
            bytes: bytes.to_vec(),
        }),
    }
}

/// The `RestorePart` at `index` of `parts[k]`, in term 1.
fn part(index: u64, id: u128, parts: &[Vec<u8>], k: usize) -> Entry<TypeConfig> {
    let offset = parts[..k].iter().map(Vec::len).sum();
    part_at(1, index, id, offset, &parts[k])
}

fn restore(index: u64, id: u128, len: usize) -> Entry<TypeConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(LogEntry::Restore {
            id,
            len: len as u64,
        }),
    }
}

/// `archive` in 3 parts.
fn thirds(archive: &[u8]) -> Vec<Vec<u8>> {
    archive
        .chunks(archive.len().div_ceil(3))
        .map(<[u8]>::to_vec)
        .collect()
}

/// A small archive with `Index` 30.
fn small_archive() -> Vec<u8> {
    let kv: Vec<_> = (0..5)
        .map(|i| (format!("k{i}"), format!("v{i}").into_bytes()))
        .collect();
    support::archive_with(30, &kv)
}

/// An archive of incompressible values, cut into parts of `RESTORE_PART` bytes: 3 of them.
fn big_parts() -> (Vec<u8>, Vec<Vec<u8>>) {
    let kv: Vec<_> = (0..5)
        .map(|i| (format!("k{i}"), support::random(i, RESTORE_PART / 2)))
        .collect();
    let archive = support::archive_with(30, &kv);
    let parts: Vec<_> = archive.chunks(RESTORE_PART).map(<[u8]>::to_vec).collect();
    assert_eq!(parts.len(), 3);
    (archive, parts)
}

fn restored(archive: &[u8]) -> Fsm {
    let mut fsm = Fsm::new();
    fsm.restore(archive).unwrap();
    fsm
}

fn ends(dir: &Path, ext: &str) -> Vec<String> {
    pairs(dir)
        .into_iter()
        .filter(|n| n.ends_with(ext))
        .collect()
}

// req: RFT-003, SNAP-001
#[tokio::test]
async fn restore_entry_applies_the_staged_parts() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let archive = small_archive();
    let p = thirds(&archive);
    m.apply(vec![membership(1), kv_set(2, "old")])
        .await
        .unwrap();
    m.apply(vec![
        part(3, ID, &p, 0),
        part(4, ID, &p, 1),
        part(5, ID, &p, 2),
    ])
    .await
    .unwrap();
    assert_eq!(m.staged(), Some((ID, archive.len() as u64)));
    let out = m.apply(vec![restore(6, ID, archive.len())]).await.unwrap();
    assert_eq!(out[0].applied, Applied::None);
    assert_eq!(**m.reader().snapshot(), **restored(&archive).snapshot());
    assert_eq!(m.staged(), None);
    assert!(!tmp.path().join("staging").exists());
}

// req: RFT-003
#[tokio::test]
async fn parts_out_of_order_or_of_another_id_are_skipped() {
    // ruling: M4c-Q91.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let archive = small_archive();
    let p = thirds(&archive);
    let first = p[0].len();
    m.apply(vec![part(1, ID, &p, 0)]).await.unwrap();
    let staged = Some((ID, first as u64));
    assert_eq!(m.staged(), staged);
    m.apply(vec![part_at(1, 2, ID, first + 1, &p[1])])
        .await
        .unwrap();
    assert_eq!(m.staged(), staged);
    m.apply(vec![part_at(1, 3, ID + 1, first, &p[1])])
        .await
        .unwrap();
    assert_eq!(m.staged(), staged);
    m.apply(vec![part_at(1, 4, ID + 1, 0, &p[1])])
        .await
        .unwrap();
    assert_eq!(m.staged(), Some((ID + 1, p[1].len() as u64)));
    let out = m.apply(vec![restore(5, ID, first)]).await.unwrap();
    assert_eq!(
        out[0].applied,
        Applied::Error(format!("restore {ID:032x} is not staged"))
    );
    assert_eq!(m.staged(), None);
    assert_eq!(m.store_index(), 0);
}

// req: RFT-003
#[tokio::test]
async fn new_term_drops_an_open_staging() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let p = thirds(&small_archive());
    m.apply(vec![part(1, ID, &p, 0), part(2, ID, &p, 1)])
        .await
        .unwrap();
    assert!(m.staged().is_some());
    m.apply(vec![blank(3)]).await.unwrap();
    assert_eq!(m.staged(), None);
    assert!(!tmp.path().join("staging").exists());
    // ruling: M4c-Q104: a part of another term finds nothing staged.
    m.apply(vec![part(4, ID, &p, 0), part(5, ID, &p, 1)])
        .await
        .unwrap();
    let offset = p[0].len() + p[1].len();
    m.apply(vec![part_at(2, 6, ID, offset, &p[2])])
        .await
        .unwrap();
    assert_eq!(m.staged(), None);
}

// req: RFT-003, SNAP-001
#[tokio::test]
async fn snapshot_during_staging_carries_the_parts() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    let archive = small_archive();
    let p = thirds(&archive);
    let len = (p[0].len() + p[1].len()) as u64;
    a.apply(vec![
        membership(1),
        kv_set(2, "a"),
        part(3, ID, &p, 0),
        part(4, ID, &p, 1),
    ])
    .await
    .unwrap();
    let snap = a
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert!(
        snap.meta
            .snapshot_id
            .ends_with(&format!("-{ID:032x}-{len}")),
        "{}",
        snap.meta.snapshot_id
    );
    assert_eq!(ends(a_dir.path(), ".stage").len(), 1);
    // The pair's archive is a Consul archive by itself (SNAP-001).
    let snap_file = a_dir.path().join(&ends(a_dir.path(), ".snap")[0]);
    kiyome_snapshot::read_archive(std::fs::File::open(snap_file).unwrap()).unwrap();
    let mut b = open(b_dir.path(), clock());
    transfer(snap, &mut b).await.unwrap();
    assert_eq!(b.staged(), Some((ID, len)));
    for m in [&mut a, &mut b] {
        m.apply(vec![part(5, ID, &p, 2), restore(6, ID, archive.len())])
            .await
            .unwrap();
    }
    assert_eq!(**a.reader().snapshot(), **b.reader().snapshot());
    assert_eq!(a.store_index(), b.store_index());
    assert_eq!(**a.reader().snapshot(), **restored(&archive).snapshot());
}

/// What openraft 0.9.26 sends of `snap` from `offset` on, `size` bytes at most.
async fn chunk(snap: &mut Snapshot<TypeConfig>, offset: usize, size: usize) -> Vec<u8> {
    let file = &mut snap.snapshot;
    file.seek(SeekFrom::Start(offset as u64)).await.unwrap();
    let mut chunk = Vec::with_capacity(size);
    while chunk.len() < chunk.capacity() && file.read_buf(&mut chunk).await.unwrap() > 0 {}
    chunk
}

// req: RFT-003, SNAP-001
#[tokio::test]
async fn follower_installs_from_a_streamed_pair() {
    // ruling: M4d-Q101: with a staging, so that both files are sent.
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    let (_, p) = big_parts();
    a.apply(vec![
        membership(1),
        kv_set(2, "a"),
        part(3, ID, &p, 0),
        part(4, ID, &p, 1),
    ])
    .await
    .unwrap();
    a.build_snapshot().await.unwrap();
    let mut snap = a.get_current_snapshot().await.unwrap().unwrap();
    let mut b = open(b_dir.path(), clock());
    let mut buf = b.begin_receiving_snapshot().await.unwrap();
    let end = snap.snapshot.seek(SeekFrom::End(0)).await.unwrap();
    // The archive ends inside a chunk.
    let mut sent = 0;
    while sent < end {
        let chunk = chunk(&mut snap, usize::try_from(sent).unwrap(), 100_000).await;
        buf.seek(SeekFrom::Start(sent)).await.unwrap();
        buf.write_all(&chunk).await.unwrap();
        sent += chunk.len() as u64;
    }
    b.install_snapshot(&snap.meta, buf).await.unwrap();
    assert_eq!(**b.reader().snapshot(), **a.reader().snapshot());
    assert_eq!(b.staged(), Some((ID, 2 * RESTORE_PART as u64)));
    for ext in [".snap", ".stage"] {
        let file = |dir: &Path| std::fs::read(dir.join(&ends(dir, ext)[0])).unwrap();
        assert!(file(a_dir.path()) == file(b_dir.path()), "{ext}");
    }
}

// req: RFT-003
#[tokio::test]
async fn a_pair_removed_while_it_is_sent_is_sent_whole() {
    // ruling: M4d-Q101.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let p = thirds(&small_archive());
    m.apply(vec![membership(1), kv_set(2, "a"), part(3, ID, &p, 0)])
        .await
        .unwrap();
    let mut built = m.build_snapshot().await.unwrap();
    let mut current = m.get_current_snapshot().await.unwrap().unwrap();
    let read = |ext| std::fs::read(tmp.path().join(&ends(tmp.path(), ext)[0])).unwrap();
    let first = [".snap", ".stage"]
        .map(|ext| ends(tmp.path(), ext))
        .concat();
    let whole = [read(".snap"), read(".stage")].concat();
    let half = whole.len() / 2;
    let halves = [
        chunk(&mut built, 0, half).await,
        chunk(&mut current, 0, half).await,
    ];
    for i in 4..6 {
        m.apply(vec![kv_set(i, "b")]).await.unwrap();
        m.build_snapshot().await.unwrap();
    }
    assert!(first.iter().all(|file| !tmp.path().join(file).exists()));
    for (mut snap, half) in [built, current].into_iter().zip(halves) {
        let rest = chunk(&mut snap, half.len(), whole.len()).await;
        assert_eq!([half, rest].concat(), whole);
    }
}

// req: SNAP-001, ARC-6
#[tokio::test]
async fn a_user_save_is_a_file_of_mode_0600_open_at_its_start() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    let (mut file, index) = m.save_user().unwrap();
    assert_eq!(pairs(tmp.path()), Vec::<String>::new());
    assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let mut archive = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut archive).unwrap();
    assert_eq!(
        (archive.len() as u64, index),
        (file.metadata().unwrap().len(), 2)
    );
    assert_eq!(**restored(&archive).snapshot(), **m.reader().snapshot());
}

// req: RFT-003
#[tokio::test]
async fn pair_with_staging_reopens_with_it() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let p = thirds(&small_archive());
    m.apply(vec![membership(1), part(2, ID, &p, 0), part(3, ID, &p, 1)])
        .await
        .unwrap();
    let staged = m.staged();
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(m);
    let mut m = open(tmp.path(), clock());
    assert_eq!(m.staged(), staged);
    let stage = tmp.path().join(&ends(tmp.path(), ".stage")[0]);
    let before = std::fs::read(&stage).unwrap();
    m.apply(vec![part(4, ID, &p, 2)]).await.unwrap();
    assert_eq!(
        m.staged().unwrap().1,
        p.iter().map(Vec::len).sum::<usize>() as u64
    );
    // ruling: M4c-Q104: the staging is a copy of the pair's.
    assert_eq!(std::fs::read(&stage).unwrap(), before);
}

// req: RFT-004, FSM-3
#[tokio::test]
async fn a_staged_restore_is_read_from_its_file() {
    // ruling: M5-Q76. The pair holds all parts, and the `Restore` entry comes after the start.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let archive = small_archive();
    let p = thirds(&archive);
    let parts = (0..3).map(|k| part(3 + k as u64, ID, &p, k));
    m.apply([membership(1), kv_set(2, "a")]).await.unwrap();
    m.apply(parts).await.unwrap();
    m.build_snapshot().await.unwrap();
    let before = (m.applied(), m.staged(), (**m.reader().snapshot()).clone());
    drop(m);
    let mut m = open(tmp.path(), clock());
    let after = (m.applied(), m.staged(), (**m.reader().snapshot()).clone());
    assert_eq!(after, before);
    assert_eq!(std::fs::read(tmp.path().join("staging")).unwrap(), archive);
    // A later part would go on from there; what the file has beyond the staging is not read.
    let staging = std::fs::OpenOptions::new()
        .append(true)
        .open(tmp.path().join("staging"));
    std::io::Write::write_all(&mut staging.unwrap(), b"more").unwrap();
    let out = m.apply([restore(6, ID, archive.len())]).await.unwrap();
    assert_eq!(out[0].applied, Applied::None);
    assert_eq!(**m.reader().snapshot(), **restored(&archive).snapshot());
    drop(m);

    let stage = tmp.path().join(&ends(tmp.path(), ".stage")[0]);
    std::fs::write(&stage, &archive[1..]).unwrap();
    let halt = HaltCell::default();
    let refused = Machine::open(tmp.path(), DEFAULT_RESTORE_LIMITS, halt, clock());
    let refused = refused.map(drop).unwrap_err();
    assert!(matches!(refused, MachineError::ShortStage(_)), "{refused}");
}

// req: RFT-003
#[tokio::test]
async fn build_during_staging_copies_only_the_captured_length() {
    // ruling: M4c-Q104.
    let tmp = tempfile::tempdir().unwrap();
    let (tx, started) = oneshot::channel();
    let release = Arc::new(Notify::new());
    let mut m = open(tmp.path(), clock()).with_writer(Arc::new(Gated {
        started: Mutex::new(Some(tx)),
        release: release.clone(),
    }));
    let (archive, p) = big_parts();
    m.apply(vec![membership(1), part(2, ID, &p, 0), part(3, ID, &p, 1)])
        .await
        .unwrap();
    let mut builder = m.get_snapshot_builder().await;
    let build = tokio::spawn(async move { builder.build_snapshot().await });
    started.await.unwrap();
    m.apply(vec![part(4, ID, &p, 2)]).await.unwrap();
    assert_eq!(m.staged(), Some((ID, archive.len() as u64)));
    release.notify_one();
    build.await.unwrap().unwrap();
    let stage = std::fs::read(tmp.path().join(&ends(tmp.path(), ".stage")[0])).unwrap();
    assert_eq!(stage.len(), 2 * RESTORE_PART);
    assert_eq!(stage, [&p[0][..], &p[1][..]].concat());
}

// req: RFT-003
#[tokio::test]
async fn stage_files_go_with_their_pairs() {
    // ruling: M4c-Q104.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let p = thirds(&small_archive());
    m.apply(vec![membership(1), part(2, ID, &p, 0)])
        .await
        .unwrap();
    for _ in 0..3 {
        m.get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
    }
    let stem = |n: &String| n.split('.').next().unwrap().to_owned();
    let kept: Vec<_> = ends(tmp.path(), ".json").iter().map(stem).collect();
    let staged: Vec<_> = ends(tmp.path(), ".stage").iter().map(stem).collect();
    assert_eq!(kept.len(), 2);
    assert_eq!(staged, kept);
    drop(m);
    std::fs::write(tmp.path().join("00000000000000000001.stage"), b"stray").unwrap();
    let m = open(tmp.path(), clock());
    assert_eq!(
        ends(tmp.path(), ".stage")
            .iter()
            .map(stem)
            .collect::<Vec<_>>(),
        kept
    );
    assert!(m.staged().is_some());
}

// req: RFT-003
#[tokio::test]
async fn restore_index_follows_ruling_q36() {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let archive = support::archive_with(319, &[("k".into(), b"v".to_vec())]);
    let p = thirds(&archive);
    m.apply(vec![membership(1), blank(2), kv_set(3, "a"), blank(4)])
        .await
        .unwrap();
    m.apply(vec![
        part(5, ID, &p, 0),
        part(6, ID, &p, 1),
        part(7, ID, &p, 2),
    ])
    .await
    .unwrap();
    assert_eq!(m.base(), 0);
    let out = m.apply(vec![restore(8, ID, archive.len())]).await.unwrap();
    // ruling: M4c-Q36: base = max(base, A + 1 - r) = 319 + 1 - 8.
    assert_eq!(m.base(), 312);
    assert_eq!(m.store_index(), 320);
    assert_eq!(out[0].index, 320);
    assert_eq!(m.reader().snapshot().table_index(Table::Kvs), 319);
    let out = m.apply(vec![kv_set(9, "x")]).await.unwrap();
    assert_eq!(out[0].index, 321);

    let low = support::archive_with(5, &[("k".into(), b"v".to_vec())]);
    m.apply(vec![part_at(1, 39, ID + 1, 0, &low)])
        .await
        .unwrap();
    m.apply(vec![restore(40, ID + 1, low.len())]).await.unwrap();
    assert_eq!(m.base(), 312);
    assert_eq!(m.store_index(), 352);
    assert_eq!(m.reader().snapshot().table_index(Table::Kvs), 5);
}

// req: RFT-003, ARC-6
#[tokio::test]
async fn build_writes_the_checked_state_and_not_a_later_write() {
    // ruling: M4d-Q80.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    let size = m.check_build().unwrap();
    // Room for exactly this state.
    let mut m = m.with_snapshot_limits(RestoreLimits {
        archive: Limits {
            state_bin: size.bytes.max(size.copies),
            small_member: 1 << 20,
        },
        max_elements: size.units,
        decoded_bytes: u64::MAX,
        max_structs: usize::MAX,
        max_depth: usize::MAX,
    });
    m.check_build().unwrap();
    let checked = m.reader().snapshot();
    // Between the check and the build, a user restore, which has the apply ceiling, takes the
    // state over the limits; a write would be refused (ruling M4d-Q100).
    let big = support::archive_with(5, &[("k".into(), vec![b'x'; 8192])]);
    m.apply(vec![part_at(1, 3, ID, 0, &big), restore(4, ID, big.len())])
        .await
        .unwrap();
    let first = m.build_snapshot().await.unwrap();
    assert_eq!(first.meta.last_log_id, Some(log_id(2)));
    let archive = first.snapshot.into_inner().unwrap();
    assert_eq!(**restored(&archive).snapshot(), **checked);

    // The trigger's check refuses the state now, and a build without a capture answers the
    // pair before instead of an error, which would stop Raft.
    let err = m.check_build().unwrap_err();
    assert!(
        matches!(
            err,
            MachineError::Snapshot(SnapshotError::SaveTooLarge { .. })
        ),
        "{err}"
    );
    let again = m.build_snapshot().await.unwrap();
    assert_eq!(again.meta, first.meta);
    assert_eq!(again.snapshot.into_inner().unwrap(), archive);
    // Under limits it fits, the next build moves on.
    let mut m = m.with_snapshot_limits(APPLY_RESTORE_LIMITS);
    let newer = m.build_snapshot().await.unwrap();
    assert_eq!(newer.meta.last_log_id, Some(log_id(4)));
}

// req: RFT-003, ARC-6
#[tokio::test]
async fn oversize_build_without_a_pair_before_answers_nothing_newer() {
    // ruling: M4d-Q80 (amended)
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock()).with_snapshot_limits(RestoreLimits {
        archive: Limits {
            state_bin: 1,
            small_member: 1,
        },
        max_elements: 1,
        decoded_bytes: u64::MAX,
        max_structs: usize::MAX,
        max_depth: usize::MAX,
    });
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    answers_nothing_newer(&mut m).await;
    assert_eq!(pairs(tmp.path()), Vec::<String>::new());
}

/// A failed build of `m` answers a snapshot that openraft ignores: it is not newer than none.
async fn answers_nothing_newer(m: &mut Machine) {
    let snap = m.build_snapshot().await.unwrap();
    assert_eq!(
        (snap.meta.last_log_id, snapshot_bytes(snap)),
        (None, vec![])
    );
}

/// No peer: a network for one voter.
struct NoPeers;

type RpcResult<T, E = Infallible> = Result<T, RPCError<u128, BasicNode, RaftError<u128, E>>>;

impl RaftNetworkFactory<TypeConfig> for NoPeers {
    type Network = Self;

    async fn new_client(&mut self, _: u128, _: &BasicNode) -> Self {
        Self
    }
}

impl RaftNetwork<TypeConfig> for NoPeers {
    async fn append_entries(
        &mut self,
        _: AppendEntriesRequest<TypeConfig>,
        _: RPCOption,
    ) -> RpcResult<AppendEntriesResponse<u128>> {
        std::future::pending().await
    }

    async fn install_snapshot(
        &mut self,
        _: InstallSnapshotRequest<TypeConfig>,
        _: RPCOption,
    ) -> RpcResult<InstallSnapshotResponse<u128>, InstallSnapshotError> {
        std::future::pending().await
    }

    async fn vote(&mut self, _: VoteRequest<u128>, _: RPCOption) -> RpcResult<VoteResponse<u128>> {
        std::future::pending().await
    }
}

/// [`FullDisk`] while `full`, counting its writes; else [`ConsulArchive`].
#[derive(Default)]
struct SometimesFull {
    full: AtomicBool,
    failed: AtomicUsize,
}

impl SnapshotWriter for SometimesFull {
    fn write(
        &self,
        snap: &unsu_state::Snapshot,
        meta: &kiyome_snapshot::SnapshotMeta,
        out: &mut std::fs::File,
    ) -> Result<(), SnapshotError> {
        if self.full.load(Ordering::SeqCst) {
            self.failed.fetch_add(1, Ordering::SeqCst);
            return FullDisk.write(snap, meta, out);
        }
        ConsulArchive.write(snap, meta, out)
    }
}

// req: RFT-003, FSM-2
#[tokio::test]
async fn raft_goes_on_after_a_failed_build() {
    // Through a live Raft: openraft takes the older pair as nothing new.
    let tmp = tempfile::tempdir().unwrap();
    let writer = Arc::new(SometimesFull::default());
    let m = open(&tmp.path().join("snapshots"), clock()).with_writer(writer.clone());
    let log = RedbLogStore::<TypeConfig>::open(tmp.path().join("raft.redb")).unwrap();
    let (log, wrapped) = durable::pair(log, m).await.unwrap();
    let config = Config {
        snapshot_policy: SnapshotPolicy::Never,
        max_in_snapshot_log_to_keep: 0,
        purge_batch_size: 1,
        ..Config::default()
    };
    let raft = Raft::new(NODE_1, Arc::new(config), NoPeers, log, wrapped)
        .await
        .unwrap();
    let one = BTreeMap::from([(NODE_1, BasicNode::new("10.89.231.10:8300"))]);
    raft.initialize(one).await.unwrap();
    let wait = || raft.wait(Some(Duration::from_secs(10)));
    wait().current_leader(NODE_1, "one voter").await.unwrap();
    let write = async |key: &str| {
        let EntryPayload::Normal(entry) = kv_set(0, key).payload else {
            unreachable!()
        };
        raft.client_write(entry).await.unwrap().log_id
    };
    let first = write("a").await;
    raft.trigger().snapshot().await.unwrap();
    wait().snapshot(first, "first").await.unwrap();
    wait().purged(Some(first), "first").await.unwrap();

    writer.full.store(true, Ordering::SeqCst);
    write("b").await;
    // The second failure starts only once openraft has taken the answer of the first.
    for n in 1..=2 {
        while writer.failed.load(Ordering::SeqCst) < n {
            raft.trigger().snapshot().await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    let last = write("c").await;
    let m = raft.metrics().borrow().clone();
    assert_eq!((m.snapshot, m.purged), (Some(first), Some(first)));

    writer.full.store(false, Ordering::SeqCst);
    let moved = |m: &RaftMetrics<u128, BasicNode>| m.snapshot == Some(last);
    for _ in 0..10_000 {
        if moved(&raft.metrics().borrow()) {
            break;
        }
        raft.trigger().snapshot().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    wait().snapshot(last, "the next build").await.unwrap();
    wait().purged(Some(last), "the next build").await.unwrap();
    raft.shutdown().await.unwrap();
}

/// Fails every write, after some bytes, as a full disk does.
struct FullDisk;

impl SnapshotWriter for FullDisk {
    fn write(
        &self,
        _: &unsu_state::Snapshot,
        _: &kiyome_snapshot::SnapshotMeta,
        out: &mut std::fs::File,
    ) -> Result<(), SnapshotError> {
        std::io::Write::write_all(out, b"part").unwrap();
        let full = std::io::Error::from(ErrorKind::StorageFull);
        Err(SnapshotError::Archive(full.into()))
    }
}

// req: RFT-003, FSM-2
#[tokio::test]
async fn a_build_that_cannot_write_answers_the_pair_before() {
    // An error would stop Raft; openraft ignores a pair it has.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    let first = m.build_snapshot().await.unwrap().meta;
    let before = pairs(tmp.path());
    m.apply(vec![kv_set(3, "b")]).await.unwrap();
    let mut full = m.clone().with_writer(Arc::new(FullDisk));
    assert_eq!(full.build_snapshot().await.unwrap().meta, first);
    // As the trigger does it, with a checked capture.
    full.check_build().unwrap();
    assert_eq!(full.build_snapshot().await.unwrap().meta, first);
    // Nothing is left behind to fill the disk further.
    assert_eq!(pairs(tmp.path()), before);
    // A staging that cannot be read back fails after the archive is written.
    let p = thirds(&small_archive());
    m.apply(vec![part(4, ID, &p, 0)]).await.unwrap();
    std::fs::write(tmp.path().join("staging"), b"").unwrap();
    assert_eq!(m.build_snapshot().await.unwrap().meta, first);
    std::fs::remove_file(tmp.path().join("staging")).unwrap();
    // So does one that cannot be opened, in the capture.
    assert_eq!(m.build_snapshot().await.unwrap().meta, first);
    assert_eq!(pairs(tmp.path()), before);
}

// req: RFT-003, FSM-2
#[tokio::test]
async fn a_build_that_cannot_write_without_a_pair_before_answers_nothing_newer() {
    // ruling: M4d-Q80 (amended): an error would stop Raft.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock()).with_writer(Arc::new(FullDisk));
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    answers_nothing_newer(&mut m).await;
    assert_eq!(pairs(tmp.path()), Vec::<String>::new());
}

// req: RFT-003, FSM-2
#[tokio::test]
async fn a_failed_build_that_cannot_be_discarded_is_an_error() {
    // What is left of it could be served as a pair.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    m.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    // The archive cannot take the name of a directory, which is not removed as a file.
    std::fs::create_dir(tmp.path().join(format!("{:020}.snap", 1))).unwrap();
    m.build_snapshot().await.unwrap_err();
}

// req: RFT-003, FSM-3
#[tokio::test]
async fn a_pair_with_a_state_this_version_refuses_is_kept_and_refuses_the_start() {
    // ruling: M4d-Q93: its archive is whole, so it is no corrupt pair: another version wrote it.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    for i in 1..=2 {
        m.apply(vec![kv_set(i, "a")]).await.unwrap();
        m.build_snapshot().await.unwrap();
    }
    drop(m);
    let node = |name: &str, id: &str| {
        let node = RegisterRequest {
            node: name.into(),
            id: id.into(),
            ..RegisterRequest::default()
        };
        (0, enc(&node))
    };
    let whole = files(tmp.path());
    let number = "00000000000000000002";
    let json = std::str::from_utf8(&whole[&format!("{number}.json")]).unwrap();
    let json = json.split_once('\n').map_or(json, |(_, json)| json);
    let unknown_id = json.replace("\"0-1-2-2\"", "\"v2\"");
    let mut newer =
        kiyome_snapshot::SnapshotMeta::new(1, 30, 0, kiyome_snapshot::Configuration::default(), 0);
    newer.version = 2;
    let meta = b"{\"Version\":\"next\"}";
    let sums = format!("{}  meta.json\n{}  state.bin\n", sha256(meta), sha256(b""));
    let odd_meta = support::tar_gz(&[
        ("meta.json", b'0', meta),
        ("state.bin", b'0', b""),
        ("SHA256SUMS", b'0', sums.as_bytes()),
    ]);
    let archive = |meta, bin: &[u8]| kiyome_snapshot::write_archive(Vec::new(), meta, bin, 0);
    for (ext, bytes, why) in [
        (
            "snap",
            archive_of(&[node("n1", "i1"), node("N1", "i2")]),
            "have names that differ only in case",
        ),
        (
            "snap",
            archive_of(&[(63, enc(&0))]),
            "unrecognized snapshot record type 63",
        ),
        (
            "snap",
            archive_of(&[(64, enc(&0))]),
            "record type 64 is an Enterprise",
        ),
        (
            "snap",
            archive_of(&[(0, enc(&0))]),
            "snapshot record type 0: ",
        ),
        ("snap", archive(&newer, b"").unwrap(), "version 2"),
        (
            "snap",
            archive(
                &kiyome_snapshot::SnapshotMeta {
                    version: 1,
                    ..newer.clone()
                },
                b"\xc1",
            )
            .unwrap(),
            "state.bin header",
        ),
        ("snap", odd_meta, "invalid type: string"),
        ("json", summed(&unknown_id), "\"v2\""),
        (
            "json",
            summed("{\"v\":2}"),
            "snapshot metadata: missing field",
        ),
        ("json", json.into(), "snapshot metadata without a checksum"),
    ] {
        for (name, bytes) in &whole {
            std::fs::write(tmp.path().join(name), bytes).unwrap();
        }
        std::fs::write(tmp.path().join(format!("{number}.{ext}")), &bytes).unwrap();
        let before = files(tmp.path());
        let limits = DEFAULT_RESTORE_LIMITS;
        let refused = Machine::open(tmp.path(), limits, HaltCell::default(), clock());
        let text = refused.map(drop).expect_err(why).to_string();
        for part in [
            "snapshot pair 2 ",
            why,
            "an older version of unsu wrote it, reset the data directory",
            "a newer one did, start that version again",
        ] {
            assert!(text.contains(part), "{text}");
        }
        assert_eq!(files(tmp.path()), before);
    }
}

/// The files of `dir` and what they hold.
fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let read = |name: String| {
        let bytes = std::fs::read(dir.join(&name)).unwrap();
        (name, bytes)
    };
    pairs(dir).into_iter().map(read).collect()
}

fn sha256(data: &[u8]) -> String {
    let hex: Vec<_> = Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    hex.concat()
}

/// `json` with its checksum, as in a pair's `.json`.
fn summed(json: &str) -> Vec<u8> {
    format!("{}\n{json}", sha256(json.as_bytes())).into()
}

// req: RFT-003, FSM-3
#[tokio::test]
async fn a_damaged_pair_is_passed_over_for_the_older_one() {
    // rulings: M4c-Q51, M4d-Q93: damage refuses no start, and never loads as another state.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    for i in 1..=2 {
        m.apply(vec![kv_set(i, "a")]).await.unwrap();
        m.build_snapshot().await.unwrap();
    }
    drop(m);
    let whole = files(tmp.path());
    for ext in ["json", "snap"] {
        let name = format!("00000000000000000002.{ext}");
        let good = &whole[&name];
        let mut damaged = Vec::new();
        for i in 0..good.len() {
            for bit in 0..8 {
                let mut d = good.clone();
                d[i] ^= 1 << bit;
                damaged.push(d);
            }
            damaged.push(good[..i].to_vec());
            let (mut head, mut tail) = (good.clone(), good.clone());
            head[..=i].fill(0);
            tail[i..].fill(0);
            damaged.extend([head, tail]);
        }
        for d in damaged {
            std::fs::write(tmp.path().join(&name), &d).unwrap();
            let m = open(tmp.path(), clock());
            let applied = m.applied().map(|id| id.index);
            // Some bits of a gzip header mean nothing.
            let same = ext == "snap" && applied == Some(2);
            let shown = String::from_utf8_lossy(&d);
            assert!(applied == Some(1) || same, "{name}: {applied:?} {shown}");
        }
        std::fs::write(tmp.path().join(&name), good).unwrap();
    }
}

/// Builds `m`'s kept capture and returns the snapshot's log index.
async fn build_kept(m: &mut Machine) -> Option<u64> {
    let built = m.build_snapshot().await.unwrap();
    built.meta.last_log_id.map(|id| id.index)
}

// req: RFT-003
#[tokio::test]
async fn a_kept_capture_built_after_an_install_stays_older() {
    // ruling: M4d-Q80: the pair number is the capture's, so the installed pair stays newest.
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = open(a_dir.path(), clock());
    a.apply(vec![membership(1), kv_set(2, "a"), kv_set(3, "b")])
        .await
        .unwrap();
    let installed = a.build_snapshot().await.unwrap();
    let mut b = open(b_dir.path(), clock());
    b.apply(vec![membership(1), kv_set(2, "a")]).await.unwrap();
    b.check_build().unwrap();
    transfer(installed, &mut b).await.unwrap();
    assert_eq!(build_kept(&mut b).await, Some(2));
    let current = b.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta.last_log_id, Some(log_id(3)));
    drop(b);
    assert_eq!(open(b_dir.path(), clock()).applied(), Some(log_id(3)));
}

// req: RFT-003, SNAP-001
#[tokio::test]
async fn a_kept_capture_replays_a_restore_and_later_stagings() {
    // ruling: M4d-Q80: captured with two of three parts staged; then the third, the restore and
    // another staging change the state, `base` and the staging file.
    let tmp = tempfile::tempdir().unwrap();
    let mut m = open(tmp.path(), clock());
    let archive = small_archive();
    let p = thirds(&archive);
    m.apply(vec![
        membership(1),
        kv_set(2, "a"),
        part(3, ID, &p, 0),
        part(4, ID, &p, 1),
    ])
    .await
    .unwrap();
    let staged = m.staged();
    m.check_build().unwrap();
    let tail = || {
        vec![
            part(5, ID, &p, 2),
            restore(6, ID, archive.len()),
            part(7, ID + 1, &p, 0),
        ]
    };
    m.apply(tail()).await.unwrap();
    assert_eq!(build_kept(&mut m).await, Some(4));
    let stage = std::fs::read(tmp.path().join(&ends(tmp.path(), ".stage")[0])).unwrap();
    assert_eq!(stage, [&p[0][..], &p[1][..]].concat());
    // A restart from the pair and the log after it reaches the same state.
    let live = (m.staged(), m.base(), (**m.reader().snapshot()).clone());
    drop(m);
    let mut m = open(tmp.path(), clock());
    assert_eq!((m.applied(), m.staged()), (Some(log_id(4)), staged));
    m.apply(tail()).await.unwrap();
    assert_eq!(
        (m.staged(), m.base(), (**m.reader().snapshot()).clone()),
        live
    );
}

/// A Register record (`snapshot.md` §6) of node `n` with `meta` entries of `NodeMeta` and
/// `checks` checks; each check record of a save repeats the node's fields. The node is stored
/// once, so the restore holds about the archive's size: only the save would repeat it.
#[derive(Serialize)]
struct Amplifying {
    #[serde(rename = "Node")]
    node: String,
    #[serde(rename = "NodeMeta")]
    meta: BTreeMap<String, String>,
    #[serde(rename = "Checks")]
    checks: Vec<BTreeMap<&'static str, String>>,
}

/// One [`Amplifying`] record. Bounded: at most a few MiB.
fn amplifying(meta: usize, value_len: usize, checks: usize) -> (u8, Vec<u8>) {
    let record = Amplifying {
        node: "n".into(),
        meta: (0..meta)
            .map(|i| (format!("m{i}"), "v".repeat(value_len)))
            .collect(),
        checks: (0..checks)
            .map(|i| BTreeMap::from([("CheckID", format!("c{i}"))]))
            .collect(),
    };
    // `snapshot.md` §5: type 0 is Register.
    (0, enc(&record))
}

/// 20 000 `NodeMeta` entries and 20 000 checks: about 10^5 units in, about 4 × 10^8 saved.
fn over_the_unit_ceiling() -> Vec<u8> {
    archive_of(&[amplifying(20_000, 0, 20_000)])
}

// req: FSM-3, ARC-6
#[tokio::test]
async fn only_a_user_restore_is_held_to_its_decoded_bytes() {
    // ruling: M5-Q91: 50 000 empty checks are some 40 MiB decoded, from 50 KB. The replacement of
    // one by the next leaves one check, which every server can save.
    let mut record = b"\x82\xa4Node\xa1n\xa6Checks\xdc\xc3\x50".to_vec();
    record.resize(record.len() + 50_000, 0x80);
    let archive = archive_of(&[(0, record)]);
    let limits = RestoreLimits {
        decoded_bytes: 1 << 20,
        ..DEFAULT_RESTORE_LIMITS
    };
    let tmp = tempfile::tempdir().unwrap();
    let halt = HaltCell::default();
    let mut m = Machine::open(tmp.path(), limits, halt.clone(), clock()).unwrap();
    assert_eq!(
        m.check_user(&archive).unwrap_err().to_string(),
        "snapshot decodes to more than 1048576 bytes (limits.restore_max_bytes)"
    );
    // The apply and an install do not know this server's limit.
    let p = thirds(&archive);
    m.apply((0..3).map(|k| part(1 + k as u64, ID, &p, k)))
        .await
        .unwrap();
    let out = m.apply([restore(4, ID, archive.len())]).await.unwrap();
    assert_eq!(out[0].applied, Applied::None);
    let state = (**m.reader().snapshot()).clone();
    assert_eq!(state.node_checks("n").count(), 1);
    // Nor does its own pair, at a limit that no record is within.
    let built = m.build_snapshot().await.unwrap();
    let least = RestoreLimits {
        decoded_bytes: 1,
        ..limits
    };
    let dir = tempfile::tempdir().unwrap();
    let mut follower = Machine::open(dir.path(), least, halt.clone(), clock()).unwrap();
    transfer(built, &mut follower).await.unwrap();
    assert_eq!(**follower.reader().snapshot(), state);
    drop(follower);
    let again = Machine::open(dir.path(), least, halt, clock()).unwrap();
    assert_eq!(**again.reader().snapshot(), state);
}

// req: RFT-003, ARC-6
#[test]
fn restore_that_saves_over_the_ceiling_is_refused_before_propose() {
    // ruling: M4d-Q75: within the user limits, but a node's fields repeat in each check.
    let tmp = tempfile::tempdir().unwrap();
    let m = open(tmp.path(), clock());
    let ceiling = APPLY_RESTORE_LIMITS;
    let err = m.check_user(&over_the_unit_ceiling()).unwrap_err();
    assert!(
        matches!(
            err,
            MachineError::Snapshot(SnapshotError::SavesTooLarge { units, max_elements, .. })
                if units > max_elements && max_elements == ceiling.max_elements
        ),
        "{err}"
    );
    // A 2 MiB `NodeMeta` value in 2^14 checks: 32 GiB saved, over the 16 GiB of `state.bin`,
    // computed and never built.
    let err = m
        .check_user(&archive_of(&[amplifying(1, 2 << 20, 1 << 14)]))
        .unwrap_err();
    assert!(
        matches!(
            err,
            MachineError::Snapshot(SnapshotError::SavesTooLarge { bytes, max_bytes, .. })
                if bytes > max_bytes && max_bytes == ceiling.archive.state_bin
        ),
        "{err}"
    );
    assert!(
        err.to_string().ends_with(&format!(
            "over the restore ceiling of {} elements and {} bytes",
            ceiling.max_elements, ceiling.archive.state_bin
        )),
        "{err}"
    );
}

// req: RFT-003, ARC-6
#[test]
fn restore_that_saves_as_the_ceiling_is_accepted_and_one_more_is_not() {
    // rulings: M4d-Q75, M5-Q91: few elements and bytes come in, what they save as decides.
    let tmp = tempfile::tempdir().unwrap();
    let m = open(tmp.path(), clock());
    let ceiling = APPLY_RESTORE_LIMITS;
    let size = |records: &[(u8, Vec<u8>)]| {
        let archive = archive_of(records);
        let prepared = prepare_restore(|| Ok(&archive[..]), DEFAULT_RESTORE_LIMITS).unwrap();
        prepared.check_saved(NO_RESTORE_LIMITS).unwrap()
    };
    let check = |records: &[(u8, Vec<u8>)]| m.check_user(&archive_of(records));

    // A nil of a type that unsu keeps as it is (13, `snapshot.md` §5) costs one unit.
    let nils = |n: u64| vec![(13, vec![0xc0]); usize::try_from(n).unwrap()];
    let mut records = vec![amplifying(8000, 0, 33_280)];
    let missing = ceiling.max_elements - size(&records).units;
    assert!(missing < 1 << 20, "{missing}");
    records.extend(nils(missing));
    assert_eq!(size(&records).units, ceiling.max_elements);
    check(&records).unwrap();
    records.extend(nils(1));
    let err = check(&records).unwrap_err();
    assert!(
        matches!(
            err,
            MachineError::Snapshot(SnapshotError::SavesTooLarge { units, max_elements, .. })
                if units == max_elements + 1
        ),
        "{err}"
    );

    let key = |len: u64| {
        let value = vec![0; usize::try_from(len).unwrap()];
        let entry = DirEntry {
            key: "k".into(),
            value: Some(unsu_structs::go::Bytes(value)),
            ..DirEntry::default()
        };
        // Type 2 is KVS.
        (2, enc(&entry))
    };
    let node = amplifying(1, (1 << 20) - 1024, 1 << 14);
    // The length of a value of 2^16 bytes and more takes four bytes, whatever it is.
    let least = 1 << 16;
    let missing = ceiling.archive.state_bin - size(&[node.clone(), key(least)]).bytes;
    assert!(missing < 32 << 20, "{missing}");
    let records = [node.clone(), key(least + missing)];
    assert_eq!(size(&records).bytes, ceiling.archive.state_bin);
    check(&records).unwrap();
    let err = check(&[node, key(least + missing + 1)]).unwrap_err();
    assert!(
        matches!(
            err,
            MachineError::Snapshot(SnapshotError::SavesTooLarge { bytes, max_bytes, .. })
                if bytes == max_bytes + 1
        ),
        "{err}"
    );
}

// req: RFT-003, ARC-6
#[tokio::test]
async fn restore_that_saves_over_the_ceiling_is_refused_at_apply() {
    // ruling: M4d-Q75
    refused_at_apply(&over_the_unit_ceiling(), "restored state would save as ").await;
}

// req: RFT-003, RFT-004, FSM-2
#[tokio::test]
async fn a_record_type_that_only_the_leader_knows_stops_the_server_until_its_update() {
    // ruling: M8-Q5; `snapshot.md` §5.1. The same restore without the record stands for a version
    // of unsu that knows it.
    let node = RegisterRequest {
        node: "n1".into(),
        ..RegisterRequest::default()
    };
    let known = archive_of(&[(0, enc(&node))]);
    for (kind, text) in [
        (63, "unrecognized snapshot record type 63"),
        (99, "snapshot record type 99 is an Enterprise record"),
    ] {
        let unknown = archive_of(&[(0, enc(&node)), (kind, vec![0x80])]);
        let old = refused_at_apply(&unknown, text).await;
        let leader = tempfile::tempdir().unwrap();
        let entries = || {
            let p = thirds(&known);
            vec![
                membership(1),
                kv_set(2, "old"),
                part(3, ID, &p, 0),
                part(4, ID, &p, 1),
                part(5, ID, &p, 2),
                restore(6, ID, known.len()),
                kv_set(7, "on"),
            ]
        };
        let mut machines = [open(leader.path(), clock()), open(old.path(), clock())];
        for m in &mut machines {
            m.apply(entries()).await.unwrap();
        }
        let [leader, old] = machines;
        assert_eq!(**old.reader().snapshot(), **leader.reader().snapshot());
        assert_eq!(old.store_index(), leader.store_index());
        assert!(old.store_index() > 30);
    }
}

// req: RFT-003, CAT-001
#[tokio::test]
async fn an_archive_with_an_id_twice_or_folded_names_is_refused_at_apply() {
    let node = |name: &str, id: &str| RegisterRequest {
        node: name.into(),
        id: id.into(),
        ..RegisterRequest::default()
    };
    let service = |id: &str| RegisterRequest {
        service: Some(Box::new(NodeService {
            id: id.into(),
            service: "web".into(),
            ..NodeService::default()
        })),
        ..node("n1", "i1")
    };
    for (first, second, text) in [
        (
            service("s1"),
            service("S1"),
            "services \"s1\" and \"S1\" on node \"n1\" of the snapshot have IDs that differ only in \
             case",
        ),
        (
            node("n1", "i1"),
            node("n2", "i1"),
            "nodes \"n1\" and \"n2\" of the snapshot both have the ID \"i1\"",
        ),
        (
            node("n1", "i1"),
            node("N1", "i2"),
            "nodes \"n1\" and \"N1\" of the snapshot have names that differ only in case",
        ),
    ] {
        // rulings: M4d-Q109, Q111; `snapshot.md` §5: type 0 is Register.
        let archive = archive_of(&[(0, enc(&first)), (0, enc(&second))]);
        refused_at_apply(&archive, text).await;
    }
}

/// A Consul archive of `records` with `Index` 30.
fn archive_of(records: &[(u8, Vec<u8>)]) -> Vec<u8> {
    let mut bin = Vec::new();
    kiyome_snapshot::StateBin::write_header(&mut bin, 30).unwrap();
    for (kind, record) in records {
        kiyome_snapshot::StateBin::write_record(&mut bin, *kind, record);
    }
    let meta =
        kiyome_snapshot::SnapshotMeta::new(1, 30, 0, kiyome_snapshot::Configuration::default(), 0);
    kiyome_snapshot::write_archive(Vec::new(), &meta, &bin, 0).unwrap()
}

/// The user's check refuses `archive` with `text`. Forced past it, the apply halts (ruling M8-Q5)
/// and changes nothing. Its directory.
async fn refused_at_apply(archive: &[u8], text: &str) -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    let halt = HaltCell::default();
    let mut m = Machine::open(tmp.path(), DEFAULT_RESTORE_LIMITS, halt.clone(), clock()).unwrap();
    let refused = m.check_user(archive).unwrap_err().to_string();
    assert!(refused.starts_with(text), "{refused}");
    m.apply(vec![membership(1), kv_set(2, "old")])
        .await
        .unwrap();
    let before = m.reader().snapshot();
    let p = thirds(archive);
    m.apply(vec![
        part(3, ID, &p, 0),
        part(4, ID, &p, 1),
        part(5, ID, &p, 2),
        restore(6, ID, archive.len()),
    ])
    .await
    .unwrap_err();
    assert_eq!(
        halt.get(),
        Some(&*format!(
            "this server cannot take a restore that its leader took: {refused}; run the same version of unsu on all servers, then start this one again"
        ))
    );
    assert_eq!(**m.reader().snapshot(), **before);
    assert_eq!(m.applied(), Some(log_id(5)));
    tmp
}
