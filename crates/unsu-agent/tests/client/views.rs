//! One view of a service for all who read it, at unsu's servers (CACHE-002).

use std::collections::HashMap;
use std::sync::Mutex;

use kiyome_core::Rng as _;
use unsu_agent::{Ask, Cache, Health, Hit};
use unsu_structs::{
    CheckServiceNode, DeregisterRequest, HealthCheck, IndexedCheckServiceNodes, NodeService,
    RegisterRequest, ServiceSpecificRequest,
};

use super::cache::{ME, NOW, cache_with, index, register};
use super::*;

/// Blocking calls feed its views.
const BY_CALLS: &str = "use_streaming_backend = false";

fn of(name: &str) -> ServiceSpecificRequest {
    ServiceSpecificRequest {
        service_name: name.into(),
        ..ServiceSpecificRequest::default()
    }
}

/// What the tests change of an instance: its node, ID, tags, and the status of its check.
fn told(nodes: &[CheckServiceNode]) -> Vec<String> {
    let one = |n: &CheckServiceNode| {
        let (node, own) = (n.node.as_ref().unwrap(), n.service.as_ref().unwrap());
        let checks = n.checks.iter().flatten().map(|c| c.status.as_str());
        let checks: Vec<_> = checks.collect();
        let tags = own.tags.iter().flatten().cloned().collect::<Vec<_>>();
        let (tags, checks) = (tags.join(","), checks.join(","));
        format!("{}/{} {tags} {checks}", node.node, own.id)
    };
    nodes.iter().map(one).collect()
}

/// An answer: whether it is from a view, its index and its instances.
struct Answer {
    streamed: Option<bool>,
    index: u64,
    nodes: Vec<String>,
    hit: Hit,
}

async fn get(
    cache: &Cache,
    request: ServiceSpecificRequest,
    ask: Ask,
    aged: bool,
) -> std::result::Result<Answer, String> {
    let (health, hit) = Box::pin(cache.health(request, ask, aged, ME)).await?;
    Ok(match health {
        Health::View(seen) => Answer {
            streamed: Some(seen.streamed),
            index: seen.index,
            nodes: told(&seen.nodes),
            hit,
        },
        Health::Server(reply) => {
            let found = decode::<IndexedCheckServiceNodes>(reply).await;
            let found = found.map_err(|e| e.to_string())?;
            Answer {
                streamed: None,
                index: found.index,
                nodes: told(&found.nodes.unwrap_or_default()),
                hit,
            }
        }
    })
}

/// What the server `i` says itself.
async fn at_server(c: &Cluster, i: usize, name: &str) -> Result<(u64, Vec<String>)> {
    let request = Request::HealthServiceNodes(Box::new(of(name)));
    let reply = c.server(i).ok_or("no server")?.call(request, ME).await?;
    let found: IndexedCheckServiceNodes = decode(reply).await?;
    Ok((found.index, told(&found.nodes.unwrap_or_default())))
}

fn streams(c: &Cluster) -> usize {
    let of = |i: &usize| c.server(*i).map_or(0, |s| s.subscriptions().streams);
    c.all().iter().map(of).sum()
}

/// `web` with this ID, tag and status of its check on `node`.
fn instance(name: &str, node: &str, id: &str, tag: &str, status: &str) -> Request {
    Request::CatalogRegister(Box::new(RegisterRequest {
        node: node.into(),
        address: "192.0.2.1".into(),
        service: Some(Box::new(NodeService {
            id: id.into(),
            service: name.into(),
            tags: Some(vec![tag.into()]),
            ..NodeService::default()
        })),
        check: Some(Box::new(HealthCheck {
            node: node.into(),
            check_id: format!("check-{id}"),
            service_id: id.into(),
            status: status.into(),
            ..HealthCheck::default()
        })),
        ..RegisterRequest::default()
    }))
}

fn gone(node: &str, id: &str) -> Request {
    Request::CatalogDeregister(Box::new(DeregisterRequest {
        node: node.into(),
        service_id: id.into(),
        ..DeregisterRequest::default()
    }))
}

/// Writes until a server says that it is done.
async fn write(client: &Client, request: &Request) -> Result {
    for _ in 0..200 {
        if client.call(request.clone()).await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(S / 2).await;
    }
    Err("no write".into())
}

/// The bytes of a snapshot.
async fn saved(client: &Client) -> Result<Vec<u8>> {
    let (_, mut from) = client.save_snapshot(SnapshotRequest::default()).await?;
    let mut archive = Vec::new();
    from.read_to_end(&mut archive).await?;
    Ok(archive)
}

/// Numbers below what is asked for.
struct Dice(SeededRng);

impl Dice {
    fn roll(&self, below: usize) -> usize {
        usize::try_from(self.0.next_u64() % below as u64).unwrap()
    }

    fn pick<T: Copy>(&self, of: &[T]) -> T {
        of[self.roll(of.len())]
    }
}

/// The instances of a service, sorted, and until when they were so.
type Was = (Option<Instant>, Vec<String>);

/// What each service was.
#[derive(Default)]
struct Past {
    all: HashMap<&'static str, Vec<Was>>,
    /// When the last fault or restore was over.
    trouble: Option<Instant>,
    /// How many answers were held against it, and those that were wrong.
    answers: usize,
    wrong: Vec<String>,
}

impl Past {
    /// Something begins to be true, before the write of it.
    fn begins(&mut self, name: &'static str, nodes: Vec<String>) {
        self.all.entry(name).or_default().push((None, nodes));
    }

    /// The last one alone is true now.
    fn is_so(&mut self, name: &str) {
        let Some((_, before)) = self.all.get_mut(name).and_then(|all| all.split_last_mut()) else {
            return;
        };
        for (until, _) in before {
            until.get_or_insert_with(Instant::now);
        }
    }

    /// Whether `nodes` were so at `at` or after it.
    fn has(&self, name: &str, nodes: &[String], at: Instant) -> bool {
        let mut nodes = nodes.to_vec();
        nodes.sort();
        let all = self.all.get(name).into_iter().flatten();
        let mut fits = all.filter(|(until, _)| until.is_none_or(|until| until >= at));
        fits.any(|(_, so)| *so == nodes)
    }
}

/// `node/id` with its line, of one service.
type Model = BTreeMap<(&'static str, String), String>;

fn lines(model: &Model) -> Vec<String> {
    let mut lines: Vec<_> = model.values().cloned().collect();
    lines.sort();
    lines
}

const NAMES: [&str; 3] = ["web", "Db", "mail"];
const NODES: [&str; 5] = ["m1", "N2", "n10", "Z", "a"];
/// An answer without an age may be so old: the time in which an agent sees that a silent server is lost,
/// or that one has lost its leader (rulings M12-Q13, Q21).
const UNSEEN: Duration = Duration::from_secs(75);
/// Or this without a fault: blocking calls ask at most once a second.
const CALM: Duration = Duration::from_secs(2);

/// Reads `name` again and again, and holds each answer against what was.
async fn read_on(cache: Cache, name: &'static str, blocks: bool, past: Arc<Mutex<Past>>) {
    let mut seen = 0;
    loop {
        let ask = if blocks {
            index(seen, 15 * S)
        } else {
            Ask::default()
        };
        // Who waits sees no age.
        if let Ok(answer) = get(&cache, of(name), ask, !blocks).await {
            let age = match answer.hit {
                Hit::Hit { age } if !blocks => age,
                _ => Duration::ZERO,
            };
            let now = Instant::now();
            let mut past = past.lock().unwrap();
            let is_calm = past
                .trouble
                .is_none_or(|at| now.saturating_duration_since(at) > UNSEEN);
            let unseen = if is_calm { CALM } else { UNSEEN };
            let at = now.checked_sub(age + unseen).unwrap_or(now);
            if !past.has(name, &answer.nodes, at) {
                let wrong = format!("{name} {blocks} {age:?}: {:?}", answer.nodes);
                past.wrong.push(wrong);
            }
            past.answers += 1;
            seen = answer.index;
        }
        tokio::time::sleep(S / 2).await;
    }
}

/// A server dies, or loses the others or the agent, and comes back.
async fn disturb(c: &Cluster, dice: &Dice, fault: usize) -> Result {
    let i = dice.pick(&[1, 2, 3]);
    let others: Vec<_> = c.all().into_iter().filter(|j| *j != i).collect();
    match fault {
        17 => {
            c.crash(i);
            tokio::time::sleep(S * 15).await;
            c.restart(i);
        }
        18 => {
            support::isolate(i, &others);
            tokio::time::sleep(S * 15).await;
            support::heal(i, &others);
        }
        _ => {
            turmoil::partition(C1, host(i));
            tokio::time::sleep(S * 20).await;
            turmoil::repair(C1, host(i));
        }
    }
    c.wait_leader(&c.all()).await?;
    Ok(())
}

async fn restore(client: &Client, archive: &[u8]) -> Result {
    for _ in 0..50 {
        let from = Cursor::new(archive.to_vec());
        let done = client.restore_snapshot(SnapshotRequest::default(), from);
        if done.await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(S).await;
    }
    Err("no restore".into())
}

/// Changes, faults and restores in an order drawn from `seed`.
fn views_follow_in(seed: u64) {
    with_servers(700, 3, "", move |c, a| async move {
        let client = a.client().clone();
        let dice = Dice(SeededRng::new(seed));
        let past = Arc::new(Mutex::new(Past::default()));
        for name in NAMES {
            past.lock().unwrap().begins(name, Vec::new());
        }
        let caches = ["", BY_CALLS].map(|hcl| cache_with(client.clone(), hcl));
        let mut readers = JoinSet::new();
        for cache in &caches {
            for name in NAMES {
                for blocks in [false, true] {
                    readers.spawn(read_on(cache.clone(), name, blocks, Arc::clone(&past)));
                }
            }
        }
        let mut model: BTreeMap<&str, Model> = NAMES.map(|n| (n, Model::new())).into();
        let mut kept = (saved(&client).await?, model.clone());
        for step in 0..50 {
            let name = dice.pick(&NAMES);
            let (node, id) = (dice.pick(&NODES), dice.pick(&["1", "x", "Y"]));
            let id = format!("{name}-{id}");
            // No fault in the first half.
            let request = match dice.roll(if step < 25 { 17 } else { 20 }) {
                0..12 => {
                    let tag = format!("t{step}");
                    let status = dice.pick(&["passing", "warning", "critical"]);
                    let line = format!("{node}/{id} {tag} {status}");
                    model
                        .get_mut(name)
                        .unwrap()
                        .insert((node, id.clone()), line);
                    Some(instance(name, node, &id, &tag, status))
                }
                12..16 => {
                    let was = model.get_mut(name).unwrap().remove(&(node, id.clone()));
                    was.map(|_| gone(node, &id))
                }
                16 => {
                    kept = (saved(&client).await?, model.clone());
                    None
                }
                fault => {
                    past.lock().unwrap().trouble = Some(Instant::now() + S * 600);
                    disturb(&c, &dice, fault).await?;
                    past.lock().unwrap().trouble = Some(Instant::now());
                    None
                }
            };
            if let Some(request) = request {
                past.lock().unwrap().begins(name, lines(&model[name]));
                write(&client, &request).await?;
                past.lock().unwrap().is_so(name);
            } else if step >= 25 && dice.roll(3) == 0 {
                model = kept.1.clone();
                for name in NAMES {
                    past.lock().unwrap().begins(name, lines(&model[name]));
                }
                past.lock().unwrap().trouble = Some(Instant::now() + S * 600);
                restore(&client, &kept.0).await?;
                past.lock().unwrap().trouble = Some(Instant::now());
                for name in NAMES {
                    past.lock().unwrap().is_so(name);
                }
            }
            tokio::time::sleep(S / 10 * u32::try_from(dice.roll(30))?).await;
        }
        tokio::time::sleep(S * 90).await;
        let leader = c.wait_leader(&c.all()).await?;
        for name in NAMES {
            let (_, want) = at_server(&c, leader, name).await?;
            assert_eq!(want.len(), model[name].len(), "seed {seed}: {name}");
            for cache in &caches {
                let now = get(cache, of(name), Ask::default(), true).await?;
                assert_eq!(now.nodes, want, "seed {seed}: {name}");
                assert!(now.hit == NOW && now.streamed.is_some() || want.is_empty());
            }
        }
        {
            let past = past.lock().unwrap();
            assert_eq!(past.wrong, [""; 0], "seed {seed}");
            assert!(past.answers > 500, "{}", past.answers);
        }
        readers.shutdown().await;
        Ok(())
    });
}

// req: CACHE-002 (rulings M12-Q8, Q12, Q14)
#[test]
fn views_follow() {
    views_follow_in(1);
}

// req: CACHE-002 (rulings M12-Q8, Q12, Q14)
#[test]
fn views_follow_another_way() {
    views_follow_in(2);
}

// req: CACHE-002, BQ-4 (ruling M12-Q8)
#[test]
fn rows_have_the_order_of_a_server() {
    with_servers(400, 1, "", |c, a| async move {
        let client = a.client();
        let cache = cache_with(client.clone(), "");
        let dice = Dice(SeededRng::new(3));
        // Letters of both cases and what lies between them in ASCII, prefixes of each other, no letters.
        let nodes = [
            "a", "B", "b1", "B-1", "a.b", "A0", "Z", "z_z", "n10", "N2", "é",
        ];
        let ids = [
            "web", "WEB", "Web-1", "web_1", "web.1", "a", "B", "~", "É", "0", "web-10",
        ];
        let mut most = 0;
        for step in 0..500 {
            let (node, id) = (dice.pick(&nodes), dice.pick(&ids));
            let request = if dice.roll(4) == 0 {
                gone(node, id)
            } else {
                let service = dice.pick(&["web", "web", "web", "Web", "db"]);
                instance(service, node, id, &format!("t{step}"), "passing")
            };
            // A server refuses some of them.
            drop(client.call(request).await);
            let (_, want) = at_server(&c, 1, "web").await?;
            tokio::time::sleep(S / 20).await;
            let now = get(&cache, of("web"), Ask::default(), true).await?;
            assert_eq!(now.nodes, want, "step {step}");
            most = most.max(want.len());
        }
        assert!(most > 30, "{most}");
        assert_eq!(streams(&c), 1);
        Ok(())
    });
}

// req: CACHE-002 (ruling M12-Q8)
#[test]
fn one_view_whoever_asks() {
    with_servers(200, 1, "", |c, a| async move {
        let client = a.client();
        for i in 0..50 {
            let status = ["passing", "critical"][i % 2];
            let of = instance("web", "n1", &format!("i{i}"), &format!("t{i}"), status);
            client.call(of).await?;
        }
        let cache = cache_with(client.clone(), "");
        let mut readers = JoinSet::new();
        for i in 0..50 {
            let cache = cache.clone();
            readers.spawn(async move {
                let mut request = of(["web", "WEB"][i % 2]);
                match i % 3 {
                    0 => request.filter = format!("Service.ID == i{i}"),
                    1 => {
                        request.tag_filter = true;
                        request.service_tags = Some(vec![format!("t{i}")]);
                    }
                    _ => {
                        request.filter = format!("t{i} in Service.Tags");
                        request.health_filter_type = 1;
                    }
                }
                let ask = index(u64::from(i % 5 == 0), S);
                (i, get(&cache, request, ask, i % 4 == 0).await)
            });
        }
        while let Some(done) = readers.join_next().await {
            let (i, answer) = done?;
            let answer = answer?;
            let is_there = i % 3 != 2 || i % 2 == 0;
            assert_eq!(answer.nodes.len(), usize::from(is_there), "{i}");
            assert_eq!(answer.streamed, Some(true));
        }
        assert_eq!((cache.figures().views, streams(&c)), (1, 1));
        cache.stop();
        tokio::time::sleep(S).await;
        assert_eq!(streams(&c), 0);
        Ok(())
    });
}

// req: CACHE-002 (ruling M12-Q13)
#[test]
fn a_leader_change_is_not_seen() {
    with_servers(300, 3, "", |c, a| async move {
        let client = a.client();
        client.call(register("web", "t1")).await?;
        let cache = cache_with(client.clone(), "");
        let first = get(&cache, of("web"), Ask::default(), true).await?;
        for turn in 2..4 {
            let before = c.wait_leader(&c.all()).await?;
            client.transfer_leadership(None).await?;
            let moved = || c.leader(&c.all()).is_some_and(|now| now != before);
            wait_until("another leader", moved).await?;
            for _ in 0..45 {
                let now = get(&cache, of("web"), Ask::default(), true).await?;
                assert_eq!((now.hit, now.streamed), (NOW, Some(true)));
                tokio::time::sleep(S).await;
            }
            write(client, &register("web", &format!("t{turn}"))).await?;
            tokio::time::sleep(S / 5).await;
            let now = get(&cache, of("web"), Ask::default(), true).await?;
            assert_eq!(now.nodes, [format!("n1/web t{turn} ")]);
            assert!(now.index > first.index);
        }
        assert_eq!(streams(&c), 1);
        Ok(())
    });
}

// req: CACHE-002 (rulings M12-Q12, Q19)
#[test]
fn a_restore_wakes_who_waits() {
    with_servers(600, 1, "", |_, a| async move {
        let client = a.client();
        client.call(register("web", "t1")).await?;
        let archive = saved(client).await?;
        for hcl in ["", BY_CALLS] {
            for aged in [true, false] {
                for i in 0..300 {
                    client.call(kv_write("a", &[b'x'; 9][..i % 9])).await?;
                }
                client.call(register("web", "t2")).await?;
                let cache = cache_with(client.clone(), hcl);
                let first = get(&cache, of("web"), Ask::default(), aged).await?;
                assert_eq!(first.nodes, ["n1/web t2 "]);
                let waits = {
                    let cache = cache.clone();
                    let ask = index(first.index, 100 * S);
                    tokio::spawn(async move { get(&cache, of("web"), ask, aged).await })
                };
                tokio::time::sleep(3 * S).await;
                assert!(!waits.is_finished());
                let start = Instant::now();
                let from = Cursor::new(archive.clone());
                client
                    .restore_snapshot(SnapshotRequest::default(), from)
                    .await?;
                let woken = waits.await??;
                let what = format!("{hcl} {aged} after {:?}", start.elapsed());
                assert_eq!(woken.nodes, ["n1/web t1 "], "{what}");
                assert_eq!(woken.streamed, Some(hcl.is_empty()), "{what}");
                assert!(woken.index + 200 < first.index, "{what}");
                assert!(start.elapsed() < 7 * S, "{what}");
                cache.stop();
            }
        }
        Ok(())
    });
}

// req: CACHE-002, WIRE-002 (rulings M9-Q3, M12-Q12)
#[test]
fn the_group_changes() {
    let mut sim = sim(300);
    // Two clusters of one server.
    let opts = NodeOpts {
        n: 2,
        expect: 1,
        start_after: vec![20 * S, Duration::ZERO],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cluster = c.clone();
    sim.client(C1, async move {
        let dir = tempfile::tempdir()?;
        wait_until("the first server", || c.server(2).is_some()).await?;
        c.wait_leader(&[2]).await?;
        let a = agent(C1, config(dir.path(), C1, &[2], ""), None).await?;
        let client = a.client();
        wait_until("a server", || client.server().is_some()).await?;
        for i in 0..100 {
            client
                .call(kv_write("a", format!("{i}").as_bytes()))
                .await?;
        }
        client.call(register("web", "own")).await?;
        within(60 * S, "the other one", || {
            c.server(1)
                .is_some_and(|s| s.group().is_some() && s.leader_addr().is_some())
        })
        .await?;
        let other = c.server(1).ok_or("no server")?;
        other.call(register("web", "other"), ME).await?;
        let caches = ["", BY_CALLS].map(|hcl| cache_with(client.clone(), hcl));
        let mut waits = JoinSet::new();
        for cache in caches.clone() {
            let first = get(&cache, of("web"), Ask::default(), true).await?;
            assert_eq!(first.nodes, ["n1/web own "]);
            let ask = index(first.index, 200 * S);
            waits.spawn(async move { get(&cache, of("web"), ask, true).await });
        }
        tokio::time::sleep(2 * S).await;
        let start = Instant::now();
        c.shutdown_node(2, true).await?;
        while let Some(woken) = waits.join_next().await {
            assert_eq!(woken??.nodes, ["n1/web other "]);
        }
        assert!(start.elapsed() < 60 * S, "{:?}", start.elapsed());
        for cache in caches {
            let now = get(&cache, of("web"), Ask::default(), true).await?;
            assert_eq!(
                (now.nodes, now.hit),
                (vec!["n1/web other ".to_owned()], NOW)
            );
        }
        Ok(())
    });
    cluster.run(&mut sim);
}
