//! User restores through the Raft log in parts (rulings M4c-Q91, Q92, Q101, Q102): the leader
//! checks the archive under its own restore limits, then proposes it in `RestorePart` entries
//! and a `Restore` entry, which every server applies from its own staged copy.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::OwnedMutexGuard;
use tokio_util::sync::CancellationToken;
use unsu_fsm::Applied;
use unsu_structs::go::duration::format_go;

use crate::raft::{Committed, LogEntry, MachineError, RESTORE_PART};
use crate::{ProposeError, Server};

/// How long a restore waits for the snapshot and the purge after the one before (ruling M5-Q94).
pub(crate) const ROUND_MAX: Duration = Duration::from_secs(60);

/// Why a user restore did not apply.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RestoreError {
    /// Another snapshot operation runs on this server (ruling M4c-Q102).
    // unsu text
    #[error("a snapshot restore is already running")]
    Busy,
    /// The archive does not read, or is over this server's restore limits; nothing was
    /// proposed (ruling M4c-Q92).
    #[error(transparent)]
    Refused(MachineError),
    /// A part or the `Restore` entry was not committed; a later blank entry or restore drops
    /// the parts staged so far.
    #[error(transparent)]
    Propose(ProposeError),
    /// The `Restore` entry applied with this error on every server; the state is unchanged.
    #[error("{0}")]
    Applied(String),
    /// The `Restore` entry did not apply within this deadline (ruling M4c-Q101); its apply
    /// keeps this server's snapshot slot until it ends.
    // unsu text, ruling M4c-Q101
    #[error(
        "the restore was proposed but did not apply within {}; it may still apply",
        format_go(*.0)
    )]
    NotApplied(Duration),
}

impl Server {
    /// Replaces the state on every server with a user's archive (M4c-2's `0x05`). The archive
    /// is checked under this server's restore limits, off the async workers, before anything is
    /// proposed; then it is proposed in parts of [`RESTORE_PART`] bytes, each under
    /// `propose_timeout`, and the `Restore` entry under `propose_timeout` plus
    /// `limits.rpc_client_timeout`. Answers the `Restore` entry's commit.
    ///
    /// Before the first part it waits until this server has a snapshot of the restore before and
    /// has purged that from its log, for a minute at most (ruling M5-Q94): restores without a
    /// pause would fill the disk.
    ///
    /// # Errors
    /// [`RestoreError`]: another restore runs here, the archive is refused, an entry is not
    /// committed, or the restore applied with an error or not in time.
    pub async fn restore(&self, archive: Vec<u8>) -> Result<Committed, RestoreError> {
        let slot = self.snapshot_slot().ok_or(RestoreError::Busy)?;
        self.restore_in(slot, archive, &CancellationToken::new())
            .await
    }

    /// The one snapshot operation of this server (ruling M4c-Q102); `None` while another runs.
    pub(crate) fn snapshot_slot(&self) -> Option<OwnedMutexGuard<()>> {
        Arc::clone(&self.0.snapshot_op).try_lock_owned().ok()
    }

    /// [`restore`](Self::restore) with the snapshot slot already taken. `gone` ends it while it
    /// still waits for the one before.
    pub(crate) async fn restore_in(
        &self,
        slot: OwnedMutexGuard<()>,
        archive: Vec<u8>,
        gone: &CancellationToken,
    ) -> Result<Committed, RestoreError> {
        let machine = self.0.machine.clone();
        // ruling: M4c-Q92: the proposer's limits, before any part. The check owns the slot
        // (Q102), so a caller that goes away does not free it while the check runs.
        let checked = tokio::task::spawn_blocking(move || {
            let checked = machine.check_owned(archive);
            (slot, checked)
        })
        .await
        .map_err(|e| RestoreError::Refused(MachineError::Archive(format!("check failed: {e}"))))?;
        let (slot, archive) = checked;
        let archive = archive.map_err(RestoreError::Refused)?;
        self.round_ended(gone).await?;
        let id = self.0.ids.generate().as_u128();
        let mut offset = 0;
        for bytes in archive.chunks(RESTORE_PART) {
            #[cfg(test)]
            tests::pause(offset).await;
            let part = LogEntry::RestorePart {
                id,
                offset,
                bytes: bytes.to_vec(),
            };
            self.propose_entry(part, self.0.propose_timeout)
                .await
                .map_err(RestoreError::Propose)?;
            offset = offset.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        }
        // Not held through the apply, which reads its own staged copy.
        drop(archive);
        // ruling: M4c-Q101: the apply decodes the whole archive on every server.
        let deadline = self
            .0
            .propose_timeout
            .saturating_add(self.0.config.limits.rpc_client_timeout);
        if let Some(reason) = self.halted() {
            return Err(RestoreError::Propose(ProposeError::Halted(reason)));
        }
        let start = tokio::time::Instant::now();
        // A deadline that passes while the lane is still held proposed nothing.
        let Ok(_lane) = tokio::time::timeout(deadline, self.0.lane.read()).await else {
            return Err(RestoreError::Propose(ProposeError::Timeout));
        };
        let left = deadline.saturating_sub(start.elapsed());
        let restore = LogEntry::Restore { id, len: offset };
        // The apply keeps the slot (Q102) past the answer's deadline, as a local
        // write keeps its slots (Q109), so no other snapshot operation decodes beside it.
        let this = self.clone();
        let write = tokio::spawn(async move {
            let _slot = slot;
            let write = this.write_entry(restore);
            this.0.stop.run_until_cancelled(write).await
        });
        let committed = match tokio::time::timeout(left, write).await {
            Ok(Ok(Some(r))) => r.map_err(RestoreError::Propose)?,
            // ruling: M4c-Q140: stopped by `shutdown`, or its task cancelled, as a write (Q110).
            Ok(Ok(None) | Err(_)) => {
                return Err(RestoreError::Propose(ProposeError::LeaderChanged {
                    leader: None,
                }));
            }
            // The deadline passed; it may still apply.
            Err(_) => return Err(RestoreError::NotApplied(deadline)),
        };
        match committed.applied {
            Applied::Error(e) => Err(RestoreError::Applied(e)),
            _ => Ok(committed),
        }
    }

    /// Waits for the snapshot and the purge after the restore before, or for [`ROUND_MAX`]. Holds
    /// nothing but the caller's slot, so neither can wait for it in turn.
    ///
    /// # Errors
    /// [`ProposeError::NotLeader`] when this server leads no more or stops, or when `gone`;
    /// nothing was proposed.
    async fn round_ended(&self, gone: &CancellationToken) -> Result<(), RestoreError> {
        let mut leadership = self.leadership();
        let term = *leadership.borrow();
        tokio::select! {
            biased;
            () = self.0.machine.settled() => Ok(()),
            () = tokio::time::sleep(ROUND_MAX) => Ok(()),
            _ = leadership.wait_for(|t| t.is_none() || *t != term) => Err(NOT_LEADER),
            () = self.0.stop.cancelled() => Err(NOT_LEADER),
            () = gone.cancelled() => Err(NOT_LEADER),
        }
    }
}

const NOT_LEADER: RestoreError = RestoreError::Propose(ProposeError::NotLeader { leader: None });

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::cell::RefCell;

    use tokio::sync::Notify;
    use unsu_state::KvRead as _;

    use super::*;
    use crate::raft::{set_apply_elements, set_restore_delay};
    use crate::snapshots::tests::set_delay;
    use crate::support::{
        Cluster, Opts, addr, archive_with, kv_set, random, sim, snapshot_call, snapshot_header,
        transfer_leader, wait_until,
    };

    /// The offset of the part a restore stops before, the signal that it stopped, and the
    /// gate it waits for.
    type Pause = (u64, Arc<Notify>, Arc<Notify>);

    thread_local! {
        /// The pause of the restores on this thread.
        static PAUSE: RefCell<Option<Pause>> = const { RefCell::new(None) };
    }

    pub(super) async fn pause(offset: u64) {
        let pause = PAUSE.with(|p| p.borrow().clone());
        if let Some((_, reached, gate)) = pause.filter(|(at, ..)| *at == offset) {
            reached.notify_one();
            gate.notified().await;
        }
    }

    fn last_log_index(s: &Server) -> u64 {
        s.metrics().borrow().last_log_index.unwrap_or(0)
    }

    // req: RFT-003
    #[test]
    fn staging_survives_heartbeats() {
        // ruling: M4c-Q104: only a new term drops a staging.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let kv: Vec<_> = (0..5)
                .map(|i| (format!("k{i}"), random(i, RESTORE_PART / 2)))
                .collect();
            let archive = archive_with(10, &kv);
            let parts = archive.len().div_ceil(RESTORE_PART) as u64;
            assert_eq!(parts, 3);
            let (reached, gate) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let two = 2 * RESTORE_PART as u64;
            PAUSE.with(|p| *p.borrow_mut() = Some((two, reached.clone(), gate.clone())));
            let before = last_log_index(&s);
            let task = tokio::spawn({
                let (s, archive) = (s.clone(), archive.clone());
                async move { s.restore(archive).await }
            });
            reached.notified().await;
            assert_eq!(last_log_index(&s), before + 2);
            let heartbeat = unsu_config::raft_timings(&s.0.config).0.heartbeat_ms;
            tokio::time::sleep(Duration::from_millis(10 * heartbeat)).await;
            for i in c.all() {
                let staged = c.server(i).unwrap().0.machine.staged();
                assert_eq!(staged.map(|(_, len)| len), Some(two), "s{i}");
            }
            gate.notify_one();
            task.await??;
            assert_eq!(last_log_index(&s), before + parts + 1);
            let snap = c.converged(&c.all()).await?;
            let mut fresh = unsu_fsm::Fsm::new();
            fresh.restore(&archive[..])?;
            assert_eq!(**snap, **fresh.snapshot());
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003, FSM-3
    #[test]
    fn a_crash_between_a_restore_and_its_snapshot_starts_right() {
        // ruling: M5-Q94: the log still holds the restore, and the start does the rest.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        let cc = c.clone();
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            set_delay(Duration::from_hours(1));
            let archive = archive_with(5, &[("k".into(), b"v".to_vec())]);
            c.server(1).unwrap().restore(archive).await?;
            let restore = last_log_index(&c.server(1).unwrap());
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(std::fs::read_dir(c.snapshots(1))?.count(), 0);
            c.crash(1);
            wait_until("the crash", || c.running().is_empty()).await?;
            set_delay(Duration::ZERO);
            c.restart(1);
            c.started().await?;
            wait_until("the purge", || {
                let purged = c.server(1).unwrap().metrics().borrow().purged;
                purged.is_some_and(|p| p.index >= restore)
            })
            .await?;
            let s = c.server(1).unwrap();
            assert_eq!(*s.restores().borrow(), restore);
            assert_eq!(s.reader().snapshot().kv_entries().count(), 1);
            Ok(())
        });
        cc.run(&mut sim);
    }

    // req: RFT-003, ARC-6
    #[test]
    fn a_restore_during_the_build_does_not_skip_the_purge() {
        // ruling: M5-Q94. The next restores come sooner than the build of the one before ends.
        let mut sim = sim(900);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            set_delay(Duration::from_secs(100));
            let mut restores = Vec::new();
            for _ in 0..6 {
                s.restore(archive_with(5, &[("k".into(), b"v".to_vec())]))
                    .await?;
                restores.push(last_log_index(&s));
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            let purged = s.metrics().borrow().purged.map(|p| p.index);
            assert!(purged >= Some(restores[1]), "{purged:?} of {restores:?}");
            Ok(())
        });
        sim.run().unwrap();
    }

    fn one_key() -> Vec<u8> {
        archive_with(5, &[("k".into(), b"v".to_vec())])
    }

    /// Two servers of three, and the third.
    fn victim(c: &Cluster, l: usize) -> (usize, Vec<usize>) {
        let v = c.all().into_iter().find(|i| *i != l).unwrap();
        (v, c.all().into_iter().filter(|i| *i != v).collect())
    }

    /// Stages `archive` in two parts on every server; the `Restore` entry for it.
    async fn stage(c: &Cluster, l: usize, archive: &[u8]) -> crate::support::Result<LogEntry> {
        let s = c.server(l).unwrap();
        let (id, half) = (u128::from(last_log_index(&s)), archive.len() / 2);
        for (offset, bytes) in [(0, &archive[..half]), (half, &archive[half..])] {
            let part = LogEntry::RestorePart {
                id,
                offset: offset as u64,
                bytes: bytes.to_vec(),
            };
            s.propose_entry(part, Duration::from_secs(5)).await?;
        }
        let len = archive.len() as u64;
        wait_until("the parts everywhere", || {
            let staged = |i: usize| c.server(i).unwrap().0.machine.staged();
            c.all().into_iter().all(|i| staged(i) == Some((id, len)))
        })
        .await?;
        Ok(LogEntry::Restore { id, len })
    }

    // req: FSM-2, RFT-004, RFT-003
    #[test]
    fn a_damaged_staging_file_stops_the_server() {
        // ruling: M8-Q5. A byte is changed at the start, in the middle or in the checksums, or the file is
        // cut short.
        let damages: [fn(&mut Vec<u8>); 4] = [
            |file| file[0] ^= 0x10,
            |file| {
                let middle = file.len() / 2;
                file[middle] ^= 0x10;
            },
            |file| {
                // The last byte that counts is of SHA256SUMS, the archive's last file.
                let reads = |file: &[u8]| unsu_fsm::Fsm::new().restore(file).is_ok();
                for at in (0..file.len()).rev() {
                    file[at] ^= 0x10;
                    if !reads(file) {
                        break;
                    }
                    file[at] ^= 0x10;
                }
            },
            |file| file.truncate(file.len() - 1),
        ];
        for (run, damage) in damages.into_iter().enumerate() {
            let mut sim = sim(300);
            let c = Cluster::start(&mut sim, 3, &Opts::default());
            let cc = c.clone();
            sim.client("test", async move {
                c.started().await?;
                let l = c.wait_leader(&c.all()).await?;
                c.propose(&c.all(), kv_set("old", b"v".to_vec())).await?;
                let old = c.converged(&c.all()).await?;
                let (bad, others) = victim(&c, l);
                let restore = stage(&c, l, &one_key()).await?;
                let file = c.snapshots(bad).join("staging");
                let mut bytes = std::fs::read(&file)?;
                damage(&mut bytes);
                std::fs::write(&file, bytes)?;
                let leader = c.server(l).unwrap();
                let done = leader
                    .propose_entry(restore, Duration::from_secs(5))
                    .await?;
                assert_eq!(done.applied, Applied::None);
                wait_until("the halt", || c.server(bad).unwrap().halted().is_some()).await?;
                let why = c.server(bad).unwrap().halted().unwrap();
                assert!(why.contains(file.to_str().unwrap()), "{run}: {why}");
                // The old state, and the others go on with the new one.
                assert_eq!(c.data(bad).unwrap(), **old);
                c.propose(&others, kv_set("on", b"v".to_vec())).await?;
                let new = c.converged(&others).await?;
                assert!(new.kv_get("k").0.is_some() && new.kv_get("old").0.is_none());
                c.crash(bad);
                wait_until("the crash", || c.running().len() == 2).await?;
                if run % 2 == 1 {
                    // Its log is gone: the leader has purged the restore and sends its snapshot.
                    wait_until("the purge", || {
                        let purged = leader.metrics().borrow().purged;
                        purged.is_some_and(|p| p.index >= *leader.restores().borrow())
                    })
                    .await?;
                    for e in std::fs::read_dir(c.dir(bad))? {
                        let e = e?.path();
                        if e.is_dir() {
                            std::fs::remove_dir_all(e)?;
                        } else {
                            std::fs::remove_file(e)?;
                        }
                    }
                }
                c.restart(bad);
                c.started().await?;
                assert_eq!(**c.converged(&c.all()).await?, **new);
                assert_eq!(c.server(bad).unwrap().halted(), None);
                Ok(())
            });
            cc.run(&mut sim);
        }
    }

    /// Proposes `archives` unchecked under apply limits of 10 elements: each is refused with its
    /// text, no server halts or changes its state, and the next write goes through.
    fn refused_by_all(archives: Vec<(Vec<u8>, &'static str)>) {
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.propose(&c.all(), kv_set("old", b"v".to_vec())).await?;
            let old = c.converged(&c.all()).await?;
            set_apply_elements(Some(10));
            for (archive, text) in archives {
                let restore = stage(&c, l, &archive).await?;
                let s = c.server(l).unwrap();
                let done = s.propose_entry(restore, Duration::from_secs(5)).await?;
                assert!(
                    matches!(&done.applied, Applied::Error(e) if e.contains(text)),
                    "{done:?}"
                );
                wait_until("the refusal everywhere", || {
                    let staged = |i: usize| c.server(i).unwrap().0.machine.staged();
                    c.all().into_iter().all(|i| staged(i).is_none())
                })
                .await?;
                for i in c.all() {
                    assert_eq!(c.server(i).unwrap().halted(), None, "s{i}");
                    assert_eq!(c.data(i).unwrap(), **old, "s{i}");
                }
            }
            set_apply_elements(None);
            c.propose(&c.all(), kv_set("on", b"v".to_vec())).await?;
            c.converged(&c.all()).await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: FSM-2, RFT-004
    #[test]
    fn a_restore_over_a_limit_is_refused_by_all() {
        // rulings: M8-Q5, M4c-Q115
        let kv: Vec<_> = (0..100).map(|i| (format!("k{i}"), Vec::new())).collect();
        refused_by_all(vec![(
            archive_with(200, &kv),
            "limits.restore_max_elements",
        )]);
    }

    // req: FSM-2, RFT-004
    #[test]
    fn a_type_that_unsu_refuses() {
        // ruling: M8-Q5; `snapshot.md` §5.1.
        let with = |kind| {
            let good = kiyome_snapshot::read_archive(&archive_with(5, &[])[..]).unwrap();
            let mut bin = good.state_bin.clone();
            kiyome_snapshot::StateBin::write_record(&mut bin, kind, &[0x80]);
            kiyome_snapshot::write_archive(Vec::new(), &good.meta, &bin, 0).unwrap()
        };
        refused_by_all(vec![
            (with(63), "unrecognized snapshot record type 63"),
            (with(99), "record type 99 is an Enterprise record"),
        ]);
    }

    // req: RFT-003, ARC-6
    #[test]
    fn restores_without_a_pause_leave_two_in_the_log() {
        // ruling: M5-Q94: each waits for the purge of the one before, which here is slow.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            set_delay(Duration::from_secs(5));
            let mut restores = Vec::new();
            for n in 0..8 {
                s.restore(one_key()).await?;
                restores.push(last_log_index(&s));
                let purged = s.metrics().borrow().purged.map_or(0, |p| p.index);
                let held = restores.iter().filter(|r| **r > purged).count();
                assert!(held <= 2, "{held} after {n}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003, RFT-004
    #[test]
    fn a_server_that_is_away_holds_up_no_restore() {
        // openraft puts a purge off while it sends one of its entries.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        let cc = c.clone();
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let away = c.all().into_iter().find(|i| *i != l).unwrap();
            let s = c.server(l).unwrap();
            for cut in [true, false] {
                if cut {
                    crate::support::isolate(away, &[l]);
                } else {
                    turmoil::repair(crate::support::host(away), crate::support::host(l));
                    c.crash(away);
                }
                let start = tokio::time::Instant::now();
                for _ in 0..5 {
                    s.restore(one_key()).await?;
                }
                let took = start.elapsed();
                assert!(took < Duration::from_secs(10), "{cut}: {took:?}");
            }
            Ok(())
        });
        cc.run(&mut sim);
    }

    // req: RFT-003, ARC-6
    #[test]
    fn a_restore_waits_a_minute_at_most_for_the_one_before() {
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            set_delay(Duration::from_secs(200));
            s.restore(one_key()).await?;
            let start = tokio::time::Instant::now();
            s.restore(one_key()).await?;
            let took = start.elapsed();
            let bounds = ROUND_MAX..ROUND_MAX + Duration::from_secs(1);
            assert!(bounds.contains(&took), "{took:?}");
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003, ARC-6
    #[test]
    fn what_ends_the_wait_for_the_restore_before() {
        // The caller that leaves, the leadership and the shutdown. Nothing is proposed.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            set_delay(Duration::from_secs(50));
            s.restore(one_key()).await?;
            let before = last_log_index(&s);
            let soon = Duration::from_secs(2);
            let request = unsu_structs::SnapshotRequest::default();
            let archive = std::io::Cursor::new(one_key());
            let call = s.restore_snapshot(request, archive);
            tokio::time::timeout(soon, call).await.unwrap_err();
            tokio::time::sleep(Duration::from_millis(100)).await;
            // The slot is free again.
            let waits = |s: &Server| {
                let s = s.clone();
                tokio::spawn(async move { s.restore(one_key()).await })
            };
            let task = waits(&s);
            tokio::time::sleep(soon).await;
            assert!(!task.is_finished());
            assert_eq!(last_log_index(&s), before);
            transfer_leader(l).await?;
            let e = tokio::time::timeout(soon, task).await??.unwrap_err();
            assert_eq!(e.to_string(), "not the leader");
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            let l = c.wait_leader(&others).await?;
            let s = c.server(l).unwrap();
            // On port 8300, where a stop waits for the calls that go on.
            let task = tokio::spawn(async move {
                let header = snapshot_header(1, false, "dc1");
                let called = snapshot_call(&addr(l), &header, Some(&one_key()), true).await;
                called.unwrap().0.error
            });
            tokio::time::sleep(soon).await;
            assert!(!task.is_finished());
            let start = tokio::time::Instant::now();
            s.shutdown().await;
            assert!(start.elapsed() < Duration::from_secs(1));
            assert!(task.await?.ends_with("not the leader"));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: WIRE-004, RFT-003
    #[test]
    fn a_relay_waits_longer_than_the_leader_for_the_restore_before() {
        let mut sim = sim(300);
        let opts = Opts {
            hcl: "limits {\n  rpc_client_timeout = \"2s\"\n}".into(),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let f = c.all().into_iter().find(|i| *i != l).unwrap();
            let f = c.server(f).unwrap();
            set_delay(Duration::from_secs(50));
            let start = tokio::time::Instant::now();
            for _ in 0..2 {
                let request = unsu_structs::SnapshotRequest::default();
                f.restore_snapshot(request, std::io::Cursor::new(one_key()))
                    .await?;
            }
            assert!(start.elapsed() > Duration::from_secs(45));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003
    #[test]
    fn restore_entry_deadline_covers_the_decode() {
        // ruling: M4c-Q101.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let archive = archive_with(5, &[("k".into(), b"v".to_vec())]);
            let propose = s.0.propose_timeout;
            set_restore_delay(propose + Duration::from_secs(1));
            s.restore(archive.clone()).await?;
            // config.md §5.7: `rpc_hold_timeout` 7s and `limits.rpc_client_timeout` 60s.
            let past = propose + s.0.config.limits.rpc_client_timeout + Duration::from_secs(1);
            set_restore_delay(past);
            let err = s.restore(archive.clone()).await.unwrap_err();
            assert!(matches!(err, RestoreError::NotApplied(_)), "{err}");
            assert_eq!(
                err.to_string(),
                "the restore was proposed but did not apply within 1m7s; it may still apply"
            );
            // The apply still holds the slot (ruling M4c-Q102).
            let busy = s.restore(archive.clone()).await.unwrap_err();
            assert!(matches!(busy, RestoreError::Busy), "{busy}");
            set_restore_delay(Duration::ZERO);
            wait_until("the apply to end", || s.snapshot_slot().is_some()).await?;
            s.restore(archive).await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003
    #[test]
    fn shutdown_during_the_restore_apply_answers_leader_changed() {
        // ruling: M4c-Q140: as a write stopped by `shutdown` (Q110); only the deadline of Q101
        // answers `NotApplied`.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let archive = archive_with(5, &[("k".into(), b"v".to_vec())]);
            set_restore_delay(Duration::from_secs(5));
            let before = last_log_index(&s);
            let task = tokio::spawn({
                let s = s.clone();
                async move { s.restore(archive).await }
            });
            // The part and the `Restore` entry are in the log: the apply waits.
            wait_until("the restore entry", || last_log_index(&s) == before + 2).await?;
            tokio::time::sleep(Duration::from_secs(1)).await;
            s.clone().shutdown().await;
            let err = task.await?.unwrap_err();
            assert!(
                matches!(
                    err,
                    RestoreError::Propose(ProposeError::LeaderChanged { leader: None })
                ),
                "{err}"
            );
            assert_eq!(err.to_string(), "the leader changed after the proposal");
            set_restore_delay(Duration::ZERO);
            Ok(())
        });
        sim.run().unwrap();
    }
}
