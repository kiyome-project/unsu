//! The leader's `autopilot-config` subsystem (`server.md` §4 step 3; ruling M4d-Q54): it writes
//! the default autopilot configuration once, unless one is stored.

use std::sync::Arc;
use std::time::Duration;

use kiyome_core::Clock;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use unsu_config::Config;
use unsu_fsm::MessageType;
use unsu_structs::{AutopilotConfig, AutopilotSetConfigRequest};

use crate::Server;
use crate::endpoints::{autopilot_defaults, entry};

/// How long a failed or refused write waits before it is tried again (unsu value).
// ruling: M4d-Q54
const RETRY: Duration = Duration::from_secs(10);

/// The write of the config's `autopilot` keys (`config.md` §5.1) with `CAS` and `ModifyIndex`
/// 0, so it applies only while no configuration is stored (`rpc.md` §9.17 q; ruling M4d-Q54).
pub(crate) fn default_config_request(cfg: &Config) -> AutopilotSetConfigRequest {
    let a = &cfg.autopilot;
    let nanos = |d: Duration| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
    AutopilotSetConfigRequest {
        datacenter: cfg.datacenter.clone(),
        cas: true,
        config: AutopilotConfig {
            cleanup_dead_servers: a.cleanup_dead_servers,
            last_contact_threshold: nanos(a.last_contact_threshold),
            max_trailing_logs: a.max_trailing_logs,
            min_quorum: a.min_quorum.into(),
            server_stabilization_time: nanos(a.server_stabilization_time),
            modify_index: 0,
            ..autopilot_defaults()
        },
        ..AutopilotSetConfigRequest::default()
    }
}

/// Writes [`default_config_request`] until a configuration is stored, one write at a time and
/// every [`RETRY`] after a failed one, then ends; `stop` ends it at once (ruling M4d-Q48).
pub(crate) async fn run_config(server: Server, clock: Arc<dyn Clock>, stop: CancellationToken) {
    let stored = || server.reader().snapshot().autopilot_config().is_some();
    loop {
        if stored() {
            return;
        }
        let write = async {
            let e = entry(
                MessageType::Autopilot,
                &default_config_request(&server.0.config),
            )
            .map_err(|e| e.text)?;
            server.propose(e).await.map_err(|e| e.to_string())
        };
        match stop.run_until_cancelled(write).await {
            None => return,
            Some(Ok(_)) => {}
            // unsu text
            Some(Err(e)) => {
                warn!(error = %e, "failed to write the default autopilot configuration");
            }
        }
        if stored() {
            return;
        }
        if stop.run_until_cancelled(clock.sleep(RETRY)).await.is_none() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use unsu_fsm::Applied;

    use super::*;
    use crate::support::{Cluster, Opts, addr, config, enc, rpc, sim};

    // req: RFT-005
    #[test]
    fn default_config_request_follows_the_config() {
        let dir = tempfile::tempdir().unwrap();
        let extra = "autopilot {\n  cleanup_dead_servers = false\n  min_quorum = 3\n  server_stabilization_time = \"30s\"\n}\n";
        let cfg = config(dir.path(), "", extra);
        let r = default_config_request(&cfg);
        assert!(r.cas);
        assert_eq!(r.datacenter, "dc1");
        let c = &r.config;
        assert!(!c.cleanup_dead_servers);
        assert_eq!(
            (c.min_quorum, c.server_stabilization_time),
            (3, 30_000_000_000)
        );
        // config.md §5.1's defaults for the keys not set.
        assert_eq!(
            (c.last_contact_threshold, c.max_trailing_logs),
            (200_000_000, 250)
        );
        // rpc.md §9.17 q: CAS with index 0 writes only while none is stored.
        assert_eq!((c.modify_index, c.create_index), (0, 0));
    }

    // req: RFT-005
    #[test]
    fn operator_config_is_not_overwritten_by_the_default() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let set = AutopilotSetConfigRequest {
                config: AutopilotConfig {
                    min_quorum: 3,
                    ..autopilot_defaults()
                },
                ..AutopilotSetConfigRequest::default()
            };
            rpc(&addr(1), "Operator.AutopilotSetConfiguration", &enc(&set)).await?;
            let request = default_config_request(&s.0.config);
            let committed = s
                .propose(entry(MessageType::Autopilot, &request).unwrap())
                .await?;
            assert_eq!(committed.applied, Applied::Bool(false));
            let stored = s.reader().snapshot().autopilot_config().cloned().unwrap();
            assert_eq!(stored.min_quorum, 3);
            // The subsystem sees a stored config and ends without writing.
            let index = s.reader().snapshot().index();
            let clock: Arc<dyn Clock> = Arc::new(c.clock(1).clone());
            run_config(s.clone(), clock, CancellationToken::new()).await;
            assert_eq!(s.reader().snapshot().index(), index);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn default_config_is_written_once() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            assert!(s.reader().snapshot().autopilot_config().is_none());
            let clock: Arc<dyn Clock> = Arc::new(c.clock(1).clone());
            // A stopped subsystem writes nothing.
            let stop = CancellationToken::new();
            stop.cancel();
            run_config(s.clone(), Arc::clone(&clock), stop).await;
            assert!(s.reader().snapshot().autopilot_config().is_none());
            run_config(s.clone(), clock, CancellationToken::new()).await;
            let stored = s.reader().snapshot().autopilot_config().cloned().unwrap();
            let mut want = default_config_request(&s.0.config).config;
            want.create_index = stored.create_index;
            want.modify_index = stored.modify_index;
            assert_eq!(*stored, want);
            assert!(stored.create_index > 0);
            Ok(())
        });
        sim.run().unwrap();
    }
}
