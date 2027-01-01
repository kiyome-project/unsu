//! The catalog follows the agents, on clients and on servers (AE-001, AE-003, AGT-004).

use indexmap::IndexMap;
use unsu_agent::{Definition, Own, RedbStore, StopsAt, Store, StoreError};
use unsu_checks::{Answer, Fixed, Places, Status};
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
    let runs = Fixed::new(env.clone(), |_| Answer::Never);
    let started = unsu_agent::Agent::start(
        upstream,
        Arc::new(store),
        Vec::new(),
        (cfg, own),
        gossip,
        (Arc::new(runs), Places::new(1)),
        env,
    );
    Ok(started.await?)
}

/// The store in `dir`. A commit on a thread of its own can outlive the agent for a moment of real time,
/// and has the file until then.
fn open(dir: &Path) -> Result<RedbStore> {
    let end = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match RedbStore::open(dir) {
            Err(StoreError::Locked { .. }) if std::time::Instant::now() < end => {
                std::thread::sleep(Duration::from_millis(5));
            }
            opened => return Ok(opened?),
        }
    }
}

/// Those of the client agent `a` with `hcl`, which has `dir`.
async fn of_client(a: &Agent, c: &Cluster, dir: &Path, hcl: &str) -> Result<unsu_agent::Agent> {
    client_with(a, c, dir, hcl, open(dir)?).await
}

async fn client_with(
    a: &Agent,
    c: &Cluster,
    dir: &Path,
    hcl: &str,
    store: impl Store + 'static,
) -> Result<unsu_agent::Agent> {
    let cfg = config(dir, C1, &c.all(), hcl);
    let id = node_id(c, C1).ok_or("no node")?;
    owner(a.client().clone().into(), a.gossip(), cfg, id, store).await
}

/// Those of server `i`.
async fn of_server(c: &Cluster, i: usize, hcl: &str) -> Result<unsu_agent::Agent> {
    server_with(c, i, hcl, open(&c.dir(i))?).await
}

async fn server_with(
    c: &Cluster,
    i: usize,
    hcl: &str,
    store: impl Store + 'static,
) -> Result<unsu_agent::Agent> {
    let node = c.node(i).ok_or("no server")?;
    let dir = c.dir(i);
    let at = format!(
        "bind_addr = \"{}\"\nnode_name = \"{}\"\n{hcl}",
        ip(&host(i)),
        host(i)
    );
    let cfg = support::config(&dir, "", &at);
    let id = support::node_uuid(i).as_u128();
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
            // Said once the answer is there, a moment after the catalog has it.
            within(S, "its line", || seen.lines().iter().any(|l| of(&l))).await?;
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
            let store = open(dir.path())?;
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
            let store = StopsAt::new(open(dir.path())?, 2, after);
            let agent = client_with(&a, &c, dir.path(), "", store).await?;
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

/// What an agent or the catalog has of the node: the port of each service and the status of each check,
/// sorted. One that is there twice is twice in it.
type Shown = Vec<String>;

fn shown_by(agent: &unsu_agent::Agent) -> Shown {
    let local = agent.local();
    let services = local.services();
    let services = services.map(|(_, s)| format!("{} {}", s.service.id, s.service.port));
    let checks = local
        .checks()
        .map(|(_, c)| format!("{} {}", c.id, c.status().as_str()));
    let mut all: Vec<_> = services.chain(checks).collect();
    all.sort();
    all
}

fn shown_in_catalog(c: &Cluster, name: &str) -> Shown {
    let Some(snap) = catalog(c) else {
        return Vec::new();
    };
    let services = snap
        .instances()
        .filter(|(n, s)| n.node == name && s.id != "consul");
    let services = services.map(|(_, s)| format!("{} {}", s.id, s.port));
    let checks = snap
        .node_checks(name)
        .filter(|c| c.check_id != "serfHealth");
    let checks = checks.map(|c| format!("{} {}", c.check_id, c.status));
    let mut all: Vec<_> = services.chain(checks).collect();
    all.sort();
    all
}

/// Longer than a state of a check waits for its commit, one second (ruling M9-Q7).
const STORED: Duration = Duration::from_millis(1_100);

/// The most from the start of an agent to the end of its second full sync (ruling M9-Q22).
const TWICE: Duration = Duration::from_secs(25);

/// One commit each: what `agent` has at the start and after each step that it answered. Ends with the
/// first that fails, as nobody gets an answer from an agent that was killed.
async fn sequence(agent: &unsu_agent::Agent) -> Vec<Shown> {
    let web = |port| {
        let Definition::Service(mut def) = service("web") else {
            unreachable!()
        };
        def.port = port;
        Definition::Service(def)
    };
    let mut seen = vec![shown_by(agent)];
    for step in 1..=8 {
        let done = match step {
            1 => agent.register(web(80), false).await,
            2 => agent.register(web(81), false).await,
            3 => agent.register(service("db"), false).await,
            4 => {
                let beat = agent.update_check("web-ttl", Status::Passing, "up").await;
                // Stored at once, the next one after its second.
                tokio::time::sleep(S / 10).await;
                beat
            }
            5 => {
                let beat = agent
                    .update_check("web-ttl", Status::Critical, "down")
                    .await;
                tokio::time::sleep(STORED).await;
                beat
            }
            6 => agent.maintenance(Some("db"), Some("why"), true).await,
            7 => agent.deregister("db").await,
            _ => agent.deregister_check("web-ttl").await,
        };
        if done.is_err() {
            break;
        }
        seen.push(shown_by(agent));
    }
    seen
}

// req: AGT-003, AE-001 (rulings M9-Q6 and M9-Q7)
#[test]
fn no_commit_point_loses_a_service() {
    with_servers(3_000, 1, "", |c, a| async move {
        for name in [C1.to_owned(), host(1)] {
            let start = async |dir: &Path, commit, after| {
                let store = StopsAt::new(open(dir)?, commit, after);
                if name == C1 {
                    client_with(&a, &c, dir, "", store).await
                } else {
                    server_with(&c, 1, "", store).await
                }
            };
            let dir = tempfile::tempdir()?;
            let whole = start(dir.path(), usize::MAX, false).await?;
            let states = sequence(&whole).await;
            assert_eq!(
                states[4],
                ["db 0", "db-ttl critical", "web 81", "web-ttl passing"]
            );
            assert_eq!(states.len(), 9);
            whole.shutdown().await;
            for commit in 1..states.len() {
                for after in [false, true] {
                    let what = format!("{name}, commit {commit}, after it: {after}");
                    let dir = tempfile::tempdir()?;
                    let agent = start(dir.path(), commit, after).await?;
                    let seen = sequence(&agent).await;
                    // The beats are answered before their commits.
                    let answered = if matches!(commit, 4 | 5) { 6 } else { commit };
                    assert_eq!(seen.len(), answered, "{what}");
                    agent.shutdown().await;
                    drop(agent);

                    // Back at once: a server can still take the last write of the one before.
                    let agent = start(dir.path(), usize::MAX, false).await?;
                    let want = &states[if after { commit } else { commit - 1 }];
                    assert_eq!(&shown_by(&agent), want, "{what}");
                    let same = || &shown_in_catalog(&c, &name) == want;
                    if let Err(e) = within(TWICE, &what, same).await {
                        panic!("{e}: {:?} not {want:?}", shown_in_catalog(&c, &name));
                    }
                    agent.shutdown().await;
                }
            }
        }
        Ok(())
    });
}

// req: CHK-001 (checks.md §8; ruling M11-Q15)
#[test]
fn an_alias_follows_another_node() {
    with_servers(600, 3, "", |c, a| async move {
        let dir = tempfile::tempdir()?;
        let client = of_client(&a, &c, dir.path(), "").await?;
        let far = of_server(&c, 1, "").await?;
        far.register(service("web"), false).await?;
        for (id, service, node) in [("far", "web", host(1)), ("own", "", C1.to_owned())] {
            let check = CheckType {
                name: id.to_owned(),
                alias_service: service.to_owned(),
                alias_node: node,
                ..CheckType::default()
            };
            let alias = unsu_agent::Definition::Check(Box::new(unsu_config::CheckDefinition {
                service_id: String::new(),
                token: String::new(),
                check,
            }));
            client.register(alias, false).await?;
        }
        let is =
            |id: &str, want: Status| client.local().check(id).is_some_and(|c| c.status() == want);
        far.update_check("web-ttl", Status::Passing, "").await?;
        within(5 * S, "the alias", || is("far", Status::Passing)).await?;
        // The other alias is a check of this node, and passes.
        within(3 * S, "that of the own node", || is("own", Status::Passing)).await?;
        far.update_check("web-ttl", Status::Warning, "late").await?;
        within(2 * S, "the warning", || is("far", Status::Warning)).await?;
        let local = client.local();
        let output = local.check("far").map(|c| c.output().to_owned());
        assert_eq!(
            output.as_deref(),
            Some("Aliased check \"Service 'web' check\" failing: late")
        );
        // Whichever server the client asks, and while there is none for a moment.
        for (i, status) in [(2, Status::Passing), (3, Status::Warning)] {
            c.crash(i);
            far.update_check("web-ttl", status, "").await?;
            within(60 * S, "the alias", || is("far", status)).await?;
            c.restart_node(i);
            c.wait_leader(&c.all()).await?;
        }
        // And the service, which takes its check along.
        far.deregister("web").await?;
        within(30 * S, "the service to go", || is("far", Status::Critical)).await?;
        let local = client.local();
        let output = local.check("far").map(|c| c.output().to_owned());
        let text = format!("Service web could not be found on node {}", host(1));
        assert_eq!(output, Some(text));
        // The own alias sees that one fail.
        within(2 * S, "the own node", || is("own", Status::Critical)).await?;
        // And not itself, which would hold it there.
        client.deregister_check("far").await?;
        within(3 * S, "the own node", || is("own", Status::Passing)).await
    });
}
