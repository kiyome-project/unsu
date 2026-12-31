//! The catalog follows the agents, on clients and on servers (AE-001, AE-003, AGT-004).

use indexmap::IndexMap;
use unsu_agent::{Definition, Own, RedbStore, StopsAt, Store};
use unsu_checks::Status;
use unsu_state::Snapshot;
use unsu_structs::{CheckType, Node, NodeService, RegisterRequest, ServiceDefinition};

use super::*;

/// The most between two full syncs, and some time to do it.
const FULL: Duration = Duration::from_secs(125);

/// The services and checks of an agent whose node is `name` with `id` at `ip`, with `store`.
async fn owner(
    upstream: Upstream,
    gossip: unsu_server::Gossip,
    cfg: Arc<Config>,
    id: u128,
    store: impl Store + 'static,
) -> Result<unsu_agent::Agent> {
    let env = Env::new(
        Arc::new(SimClock::new(0)),
        Arc::new(SeededRng::new(9)),
        Arc::new(SeqIdGen::default()),
    );
    let own = Own::new(&cfg, id);
    let started = unsu_agent::Agent::start(
        upstream,
        Arc::new(store),
        Vec::new(),
        (cfg, own),
        gossip,
        env,
    );
    Ok(started.await?)
}

/// Those of the client agent `a` with `hcl`, which has `dir`.
async fn of_client(a: &Agent, c: &Cluster, dir: &Path, hcl: &str) -> Result<unsu_agent::Agent> {
    let cfg = config(dir, C1, &c.all(), hcl);
    let id = node_id(c, C1).ok_or("no node")?;
    let store = RedbStore::open(dir)?;
    owner(a.client().clone().into(), a.gossip(), cfg, id, store).await
}

/// Those of server `i`.
async fn of_server(c: &Cluster, i: usize, hcl: &str) -> Result<unsu_agent::Agent> {
    let node = c.node(i).ok_or("no server")?;
    let dir = c.dir(i);
    let at = format!(
        "bind_addr = \"{}\"\nnode_name = \"{}\"\n{hcl}",
        ip(&host(i)),
        host(i)
    );
    let cfg = support::config(&dir, "", &at);
    let id = support::node_uuid(i).as_u128();
    let store = RedbStore::open(&dir)?;
    owner(node.server().clone().into(), node.gossip(), cfg, id, store).await
}

/// The catalog as the leader has it.
fn catalog(c: &Cluster) -> Option<Snapshot> {
    let leader = c.leader(&c.running())?;
    Some(c.server(leader)?.reader().snapshot())
}

fn node(c: &Cluster, name: &str) -> Option<Node> {
    Some(catalog(c)?.node(name)?.as_ref().clone())
}

fn node_id(c: &Cluster, name: &str) -> Option<u128> {
    let id = node(c, name)?.id.parse::<uuid::Uuid>().ok()?;
    Some(id.as_u128())
}

fn has(c: &Cluster, name: &str, service: &str) -> bool {
    catalog(c).is_some_and(|s| s.node_service(name, service).is_some())
}

fn check_status(c: &Cluster, name: &str, check: &str) -> Option<String> {
    let snap = catalog(c)?;
    let check = snap.node_checks(name).find(|c| c.check_id == check)?;
    Some(check.status.clone())
}

fn service(id: &str) -> Definition {
    Definition::Service(Box::new(ServiceDefinition {
        id: id.into(),
        name: "web".into(),
        check: CheckType {
            check_id: format!("{id}-ttl"),
            ttl: 3_600_000_000_000,
            ..CheckType::default()
        },
        ..ServiceDefinition::default()
    }))
}

/// Registers the service `id` on the node `name` past its agent.
async fn past_the_agent(client: &Client, name: &str, id: &str) -> Result {
    let request = RegisterRequest {
        node: name.into(),
        address: "192.0.2.9".into(),
        skip_node_update: true,
        service: Some(Box::new(NodeService {
            id: id.into(),
            service: id.into(),
            ..NodeService::default()
        })),
        ..RegisterRequest::default()
    };
    client
        .call(Request::CatalogRegister(Box::new(request)))
        .await?;
    Ok(())
}

// req: AE-001, AE-003, AGT-004
#[test]
fn servers_and_clients_keep_their_own_and_what_the_leader_wrote() {
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    let run = || keep_their_own(seen);
    tracing::subscriber::with_default(logs, run);
}

fn keep_their_own(seen: support::capture::Logs) {
    let hcl = "node_meta { rack = \"r1\" }\nadvertise_addr_wan = \"198.51.100.7\"\n\
               tagged_addresses { x = \"not an address\" lan = \"nope\" }";
    with_servers(600, 3, hcl, move |c, a| async move {
        let dir = tempfile::tempdir()?;
        let mut agents = vec![(C1.to_owned(), of_client(&a, &c, dir.path(), hcl).await?)];
        for i in c.all() {
            agents.push((host(i), of_server(&c, i, hcl).await?));
        }
        for (name, agent) in &agents {
            let id = format!("web-{name}");
            agent.register(service(&id), false).await?;
            agent
                .update_check(&format!("{id}-ttl"), Status::Passing, "up")
                .await?;
        }
        let there = || {
            agents.iter().all(|(name, _)| {
                let id = format!("web-{name}");
                has(&c, name, &id)
                    && check_status(&c, name, &format!("{id}-ttl")).as_deref() == Some("passing")
            })
        };
        within(S, "every service", there).await?;
        // Somebody writes to the nodes past their agents.
        for (name, _) in &agents {
            past_the_agent(a.client(), name, "foreign").await?;
        }
        let whole = || {
            there()
                && agents.iter().all(|(name, _)| {
                    let of_server = name != C1;
                    let own = node(&c, name).is_some_and(|n| {
                        let meta = n.meta.unwrap_or_default();
                        let tagged = n.tagged_addresses.unwrap_or_default();
                        meta.get("rack").is_some_and(|r| r == "r1")
                            && meta.contains_key("consul-version")
                            // config.md §9.4
                            && tagged.get("lan") == Some(&n.address)
                            && tagged.get("wan").is_some_and(|w| w == "198.51.100.7")
                            // config.md §5.1
                            && tagged.get("x").is_some_and(|x| x == "not an address")
                    });
                    own && has(&c, name, "consul") == of_server
                        && check_status(&c, name, "serfHealth").as_deref() == Some("passing")
                })
        };
        let cleared = || agents.iter().all(|(name, _)| !has(&c, name, "foreign"));
        within(FULL, "the foreign services to go", cleared).await?;
        for (name, _) in &agents {
            let of = |l: &&String| {
                let has = |text: &str| l.contains(text);
                has("removed from the catalog") && has("service foreign") && has(name)
            };
            assert_eq!(seen.lines().iter().filter(of).count(), 1, "{name}");
        }
        assert!(whole());
        // Then nobody writes any more: neither the agents nor the leader undo the other's.
        let index = || {
            let snap = catalog(&c)?;
            let nodes = snap.nodes().map(|n| n.modify_index);
            let services = snap.instances().map(|(_, s)| s.modify_index);
            let checks = snap.nodes().flat_map(|n| snap.node_checks(&n.node));
            let checks = checks.map(|c| c.modify_index);
            nodes.chain(services).chain(checks).max()
        };
        let before = index();
        tokio::time::sleep(FULL).await;
        assert_eq!(index(), before);
        assert!(whole());

        // Another leader does not undo it either.
        let leader = c.leader(&c.all()).ok_or("no leader")?;
        let upstream = Upstream::from(a.client().clone());
        upstream.transfer_leadership(None).await?;
        within(20 * S, "another leader", || {
            c.leader(&c.all()).is_some_and(|l| l != leader)
        })
        .await?;
        for _ in 0..25 {
            tokio::time::sleep(5 * S).await;
            assert!(whole());
        }
        assert!(cleared());
        for (_, agent) in &agents {
            agent.shutdown().await;
        }
        Ok(())
    });
}

// req: AE-001, AGT-003, AGT-004
#[test]
fn a_restart_brings_all_back_and_the_new_config() {
    with_servers(800, 1, "", |c, a| async move {
        let dir = tempfile::tempdir()?;
        for name in [C1.to_owned(), host(1)] {
            let passing = || check_status(&c, &name, "web-ttl").as_deref() == Some("passing");
            for (i, rack) in ["r1", "r2"].into_iter().enumerate() {
                let wan = format!("198.51.100.{}", i + 1);
                let hcl = format!(
                    "node_meta {{ rack = \"{rack}\" }}\nadvertise_addr_wan = \"{wan}\"\n\
                     tagged_addresses {{ x = \"{rack}\" }}"
                );
                let agent = if name == C1 {
                    of_client(&a, &c, dir.path(), &hcl).await?
                } else {
                    of_server(&c, 1, &hcl).await?
                };
                let changed = || {
                    let node = node(&c, &name).unwrap_or_default();
                    let has = |of: Option<IndexMap<String, String>>, name: &str, value: &str| {
                        of.is_some_and(|of| of.get(name).is_some_and(|v| v == value))
                    };
                    has(node.meta, "rack", rack)
                        && has(node.tagged_addresses.clone(), "wan", &wan)
                        && has(node.tagged_addresses, "x", rack)
                };
                within(S, "the new config", changed).await?;
                if i == 0 {
                    agent.register(service("web"), false).await?;
                    agent.update_check("web-ttl", Status::Passing, "up").await?;
                    within(S, "the check", passing).await?;
                }
                agent.shutdown().await;
                drop(agent);
                // The catalog keeps it while no agent runs.
                tokio::time::sleep(FULL).await;
                assert!(passing());
            }
        }
        Ok(())
    });
}

// req: AE-001, RFT-003
#[test]
fn the_services_come_back_after_a_restore() {
    with_servers(400, 3, "", |c, a| async move {
        let dir = tempfile::tempdir()?;
        let client = of_client(&a, &c, dir.path(), "").await?;
        client.register(service("web"), false).await?;
        let mut servers = Vec::new();
        for i in c.all() {
            let agent = of_server(&c, i, "").await?;
            agent.register(service("web"), false).await?;
            servers.push(agent);
        }
        let on_servers = || c.all().iter().all(|i| has(&c, &host(*i), "web"));
        within(S, "all services", || on_servers() && has(&c, C1, "web")).await?;
        // It has no node at all.
        let old = archive_with(5000, &[("a".into(), b"2".to_vec())]);
        let upstream = Upstream::from(a.client().clone());
        let request = SnapshotRequest::default();
        upstream.restore_snapshot(request, Cursor::new(old)).await?;
        within(5 * S, "those of the servers", on_servers).await?;
        within(FULL, "those of the client", || has(&c, C1, "web")).await
    });
}

// req: AE-003, AGT-004
#[test]
fn a_name_with_another_node_id_is_left_alone() {
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    let run = || {
        with_servers(200, 1, "", |c, a| async move {
            past_the_agent(a.client(), C1, "theirs").await?;
            let theirs = node(&c, C1).ok_or("no node")?.id;
            let dir = tempfile::tempdir()?;
            let store = RedbStore::open(dir.path())?;
            let cfg = config(dir.path(), C1, &c.all(), "");
            let upstream = a.client().clone().into();
            let agent = owner(upstream, a.gossip(), cfg, 0xbb, store).await?;
            agent.register(service("web"), false).await?;
            tokio::time::sleep(FULL).await;
            assert!(has(&c, C1, "theirs") && !has(&c, C1, "web"));
            assert_eq!(node(&c, C1).map(|n| n.id).as_ref(), Some(&theirs));
            let ours = uuid::Uuid::from_u128(0xbb).to_string();
            let lines = seen.lines();
            let refused = |l: &&String| l.contains(&theirs) && l.contains(&ours);
            assert!(lines.iter().any(|l| refused(&l)), "{lines:?}");
            Ok(())
        });
    };
    tracing::subscriber::with_default(logs, run);
}

// req: AE-001
#[test]
fn ten_minutes_without_a_server_are_a_line_a_minute() {
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    let run = || {
        with_servers(900, 1, "", |c, a| async move {
            let dir = tempfile::tempdir()?;
            turmoil::partition(host(1), C1);
            let agent = of_client(&a, &c, dir.path(), "").await?;
            let text = "the catalog does not follow";
            // The start alone is no trouble.
            tokio::time::sleep(40 * S).await;
            assert_eq!(seen.count(tracing::Level::WARN, text), 0);
            turmoil::repair(host(1), C1);
            tokio::time::sleep(35 * S).await;
            turmoil::partition(host(1), C1);
            tokio::time::sleep(30 * S).await;
            for i in 0..10 {
                agent.register(service(&format!("web{i}")), false).await?;
                tokio::time::sleep(60 * S).await;
            }
            let said = seen.count(tracing::Level::WARN, text);
            assert!((9..=12).contains(&said), "{said}");
            turmoil::repair(host(1), C1);
            let all = || (0..10).all(|i| has(&c, C1, &format!("web{i}")));
            within(120 * S, "all services", all).await?;
            assert!(!seen.lines().iter().any(|l| l.contains("panic")));
            Ok(())
        });
    };
    tracing::subscriber::with_default(logs, run);
}

// req: AGT-003
#[test]
fn a_store_that_fails_changes_nothing() {
    with_servers(200, 1, "", |c, a| async move {
        for after in [false, true] {
            let dir = tempfile::tempdir()?;
            let cfg = config(dir.path(), C1, &c.all(), "");
            let id = node_id(&c, C1).ok_or("no node")?;
            let store = StopsAt::new(RedbStore::open(dir.path())?, 2, after);
            let upstream = a.client().clone().into();
            let agent = owner(upstream, a.gossip(), cfg, id, store).await?;
            agent.register(service("one"), false).await?;
            assert!(agent.register(service("two"), false).await.is_err());
            within(S, "the first", || has(&c, C1, "one")).await?;
            assert!(!has(&c, C1, "two"));
            agent.shutdown().await;
            drop(agent);
            // As after a kill: what the disk has counts.
            let agent = of_client(&a, &c, dir.path(), "").await?;
            within(S, "the first", || has(&c, C1, "one")).await?;
            within(S, "the second", || has(&c, C1, "two") == after).await?;
            agent.deregister("one").await?;
            agent.shutdown().await;
        }
        Ok(())
    });
}
