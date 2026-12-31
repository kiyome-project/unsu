//! What an agent keeps of its servers' answers, at unsu's servers (CACHE-001, ruling M12-Q1).

use unsu_agent::{Ask, Cache, Control, Hit};
use unsu_server::Server;
use unsu_structs::{
    DCSpecificRequest, DeregisterRequest, IndexedServiceNodes, IndexedServices, NodeService,
    RegisterRequest, ServiceSpecificRequest,
};

use super::*;

pub(super) const ME: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 9);

/// Followers hear from their leader far more often than this.
pub(super) const NOW: Hit = Hit::Hit {
    age: Duration::ZERO,
};

fn cache(agent: impl Into<Upstream>) -> Cache {
    cache_with(agent, "")
}

pub(super) fn cache_with(agent: impl Into<Upstream>, hcl: &str) -> Cache {
    let hcl = format!("data_dir = \"/unused\"\nbind_addr = \"10.0.0.1\"\n{hcl}");
    let mut s = Sources::default();
    s.sources.push(Source::Hcl(hcl));
    let cfg = Arc::new(load(&s).unwrap().config);
    let env = Env::new(
        Arc::new(SimClock::new(0)),
        Arc::new(SeededRng::new(5)),
        Arc::new(SeqIdGen::default()),
    );
    Cache::new(agent, cfg, env)
}

pub(super) fn index(index: u64, wait: Duration) -> Ask {
    Ask {
        index,
        wait: i64::try_from(wait.as_nanos()).unwrap(),
        ..Ask::default()
    }
}

fn service(name: &str) -> Request {
    Request::CatalogServiceNodes(Box::new(ServiceSpecificRequest {
        service_name: name.into(),
        ..ServiceSpecificRequest::default()
    }))
}

/// Puts the service `name` with the tag `tag` on the node `n1`.
pub(super) fn register(name: &str, tag: &str) -> Request {
    Request::CatalogRegister(Box::new(RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        service: Some(Box::new(NodeService {
            id: name.into(),
            service: name.into(),
            tags: Some(vec![tag.into()]),
            ..NodeService::default()
        })),
        ..RegisterRequest::default()
    }))
}

fn deregister(name: &str) -> Request {
    Request::CatalogDeregister(Box::new(DeregisterRequest {
        node: "n1".into(),
        service_id: name.into(),
        ..DeregisterRequest::default()
    }))
}

/// The tags of the instances of `name`, and where the answer is from.
async fn tags(cache: &Cache, name: &str, ask: Ask) -> Result<(String, u64, Hit)> {
    let (reply, hit) = cache.read(service(name), ask, ME).await?;
    let found: IndexedServiceNodes = decode(reply).await?;
    let tags = found.service_nodes.into_iter().flatten();
    let tags = tags.flat_map(|s| s.service_tags.unwrap_or_default());
    let tags: Vec<_> = tags.collect();
    Ok((tags.join(" "), found.index, hit))
}

// req: CACHE-001 (ruling M12-Q1, cache.md §4.2)
#[test]
fn an_unsu_server_says_not_modified_only_without_a_change() {
    with_servers(200, 1, "", |c, a| async move {
        let server = c.server(1).ok_or("no server")?;
        let client = a.client();
        client.call(register("web", "t1")).await?;
        // What a 2.1.1 agent sends: whether the answer is unchanged, its index and its tags.
        let ask = |of_all: bool, index: u64| {
            let (server, wait) = (server.clone(), 5_000_000_000);
            async move {
                if of_all {
                    let request = DCSpecificRequest {
                        allow_not_modified_response: true,
                        allow_stale: true,
                        min_query_index: index,
                        max_query_time: wait,
                        ..DCSpecificRequest::default()
                    };
                    let request = Request::CatalogListServices(Box::new(request));
                    let reply = server.call(request, ME).await?;
                    let found: IndexedServices = decode(reply).await?;
                    let web = found.services.and_then(|s| s.get("web").cloned());
                    let tags = web.map(|t| t.join(" "));
                    Result::Ok((found.not_modified, found.index, tags))
                } else {
                    let request = ServiceSpecificRequest {
                        service_name: "web".into(),
                        allow_not_modified_response: true,
                        allow_stale: true,
                        min_query_index: index,
                        max_query_time: wait,
                        ..ServiceSpecificRequest::default()
                    };
                    let request = Request::CatalogServiceNodes(Box::new(request));
                    let found: IndexedServiceNodes =
                        decode(server.call(request, ME).await?).await?;
                    let web = found.service_nodes.and_then(|mut s| s.pop());
                    let tags = web.map(|s| s.service_tags.unwrap_or_default().join(" "));
                    Ok((found.not_modified, found.index, tags))
                }
            }
        };
        for of_all in [true, false] {
            for (change, want) in [
                (register("web", "t2"), Some("t2")),
                (deregister("web"), None),
                (register("web", "t1"), Some("t1")),
            ] {
                let (_, index, _) = ask(of_all, 0).await?;
                let (waits, change) = tokio::join!(ask(of_all, index), async {
                    tokio::time::sleep(S).await;
                    client.call(change).await
                });
                change?;
                let (not_modified, now, tags) = waits?;
                assert!(!not_modified && now > index, "{of_all}: {want:?}");
                assert_eq!(tags.as_deref(), want, "{of_all}");
            }
            let (_, index, _) = ask(of_all, 0).await?;
            // ruling: M4c-Q130: of these two `Catalog.ListServices` alone says it.
            let tags = (!of_all).then(|| "t1".to_owned());
            assert_eq!(ask(of_all, index).await?, (of_all, index, tags));
        }
        Ok(())
    });
}

// req: CACHE-001 (rulings M12-Q1, Q11)
#[test]
fn as_many_as_there_may_be_outlive_their_server() {
    with_servers(300, 3, "", |c, a| async move {
        let client = a.client();
        client.call(register("s7", "t1")).await?;
        let cache = cache(client.clone());
        let names: Vec<_> = (0..256).map(|i| format!("s{i}")).collect();
        for name in &names {
            let (_, _, hit) = tags(&cache, name, Ask::default()).await?;
            assert_eq!(hit, Hit::Miss);
        }
        tokio::time::sleep(S).await;
        assert_eq!(cache.figures().calls, 256);
        // They hold up nobody.
        let start = Instant::now();
        client.call(register("s7", "t2")).await?;
        assert!(start.elapsed() < S);
        tokio::time::sleep(S).await;
        let (now, seen, hit) = tags(&cache, "s7", Ask::default()).await?;
        assert_eq!((now.as_str(), hit), ("t2", NOW));
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move {
                let waits = tags(&cache, "s7", index(seen, 200 * S)).await;
                waits.map_err(|e| e.to_string())
            })
        };
        let i = asked(client, &c);
        c.crash(i);
        // A write on a session that is lost would not be repeated.
        tokio::time::sleep(Duration::from_millis(100)).await;
        for name in &names {
            tags(&cache, name, Ask::default()).await?;
        }
        client.call(register("s7", "t3")).await?;
        let (now, ..) = waits.await??;
        assert_eq!(now, "t3");
        // The next pauses of those whose first try found no server are over.
        tokio::time::sleep(30 * S).await;
        assert_eq!(cache.figures().calls, 256);
        for name in &names {
            let (_, _, hit) = tags(&cache, name, Ask::default()).await?;
            assert_eq!(hit, NOW);
        }
        cache.stop();
        tokio::time::sleep(S).await;
        let waiting = |i: &usize| c.server(*i).map_or(0, |s| s.blocking_reads());
        assert_eq!(c.running().iter().map(waiting).sum::<usize>(), 0);
        Ok(())
    });
}

// req: CACHE-001 (ruling M12-Q20)
#[test]
fn a_leader_that_dies_ends_no_entry() {
    with_servers(300, 3, "", |c, a| async move {
        let client = a.client();
        let mut leader = c.wait_leader(&c.all()).await?;
        if asked(client, &c) == leader {
            client.transfer_leadership(None).await?;
            let follows = || {
                let own = c.server(leader).and_then(|s| s.leader_addr());
                own.is_some_and(|now| now != support::addr(leader))
            };
            wait_until("another leader", follows).await?;
            leader = c.wait_leader(&c.all()).await?;
        }
        assert_ne!(asked(client, &c), leader);
        client.call(register("web", "t1")).await?;
        let cache = cache(client.clone());
        let (_, seen, _) = tags(&cache, "web", Ask::default()).await?;
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move {
                let waits = tags(&cache, "web", index(seen, 200 * S)).await;
                waits.map_err(|e| e.to_string())
            })
        };
        // As a program without the cache asks: by way of the leader.
        let mut plain = service("web");
        plain.set_min_query_index(seen);
        let plain = {
            let cache = cache.clone();
            tokio::spawn(async move { cache.past(plain, ME).await.map(|_| ()) })
        };
        tokio::time::sleep(2 * S).await;
        c.crash(leader);
        let failed = plain.await?.expect_err("the leader is dead");
        assert!(failed.lost, "{failed:?}");
        tokio::time::sleep(S / 10).await;
        assert!(!waits.is_finished());
        let (now, _, hit) = tags(&cache, "web", Ask::default()).await?;
        assert_eq!((now.as_str(), hit), ("t1", NOW));
        c.wait_leader(&c.running()).await?;
        client.call(register("web", "t2")).await?;
        let (now, ..) = waits.await??;
        assert_eq!(now, "t2");
        Ok(())
    });
}

// req: CACHE-001 (ruling M12-Q1, http-api.md §3.4.3)
#[test]
fn a_restore_reaches_what_follows() {
    with_servers(200, 1, "", |_, a| async move {
        let client = a.client();
        let saved = client.save_snapshot(SnapshotRequest::default()).await?;
        let mut archive = Vec::new();
        let mut from = saved.1;
        from.read_to_end(&mut archive).await?;
        client.call(register("web", "t1")).await?;
        let cache = cache(client.clone());
        for want in [Hit::Miss, NOW] {
            let (now, _, hit) = tags(&cache, "web", Ask::default()).await?;
            assert_eq!((now.as_str(), hit), ("t1", want));
        }
        tokio::time::sleep(5 * S).await;
        let request = SnapshotRequest::default();
        client
            .restore_snapshot(request, Cursor::new(archive))
            .await?;
        tokio::time::sleep(3 * S).await;
        let (now, _, hit) = tags(&cache, "web", Ask::default()).await?;
        assert_eq!((now.as_str(), hit), ("", NOW));
        Ok(())
    });
}

/// `Ask` with these seconds.
fn at_most(max_age: Option<u64>, stale_if_error: Option<u64>) -> Ask {
    Ask {
        control: Control {
            max_age: max_age.map(Duration::from_secs),
            stale_if_error: stale_if_error.map(Duration::from_secs),
        },
        ..Ask::default()
    }
}

// req: CACHE-001 (ruling M12-Q15)
#[test]
fn a_server_answers_from_its_own_state() {
    with_servers(400, 3, "", |c, a| async move {
        let client = a.client();
        client.call(register("web", "t1")).await?;
        let leader = c.wait_leader(&c.all()).await?;
        let follower = if leader == 1 { 2 } else { 1 };
        let of = |i| c.server(i).ok_or("no server");
        for i in [leader, follower] {
            let (server, cache) = (of(i)?, cache(of(i)?));
            wait_until("the service", || {
                server
                    .reader()
                    .snapshot()
                    .node_service("n1", "web")
                    .is_some()
            })
            .await?;
            let (_, at, hit) = tags(&cache, "web", Ask::default()).await?;
            assert_eq!(hit, Hit::Miss);
            for name in ["web", "WEB"] {
                for ask in [Ask::default(), at_most(Some(0), None)] {
                    let (now, _, hit) = tags(&cache, name, ask).await?;
                    assert_eq!((now.as_str(), hit), ("t1", NOW));
                }
            }
            // It waits as without `?cached`, and holds no call on its own.
            let start = Instant::now();
            tags(&cache, "web", index(at, 16 * S)).await?;
            assert!(start.elapsed() >= 16 * S);
            let figures = cache.figures();
            assert_eq!((figures.following, figures.calls), (0, 0));
        }

        // Cut off from its leader it says how old its state is.
        let others: Vec<_> = c.all().into_iter().filter(|j| *j != follower).collect();
        let cache = cache(of(follower)?);
        tags(&cache, "web", Ask::default()).await?;
        support::isolate(follower, &others);
        tokio::time::sleep(20 * S).await;
        let age = |hit| match hit {
            Hit::Hit { age } => age.as_secs(),
            Hit::Miss => 0,
        };
        let (now, _, hit) = tags(&cache, "web", Ask::default()).await?;
        assert_eq!(now, "t1");
        assert!((18..=21).contains(&age(hit)), "{hit:?}");
        let (_, _, hit) = tags(&cache, "web", at_most(Some(60), None)).await?;
        assert!(age(hit) > 0);
        // Too old: the leader is asked, and there is none.
        let refused = tags(&cache, "web", at_most(Some(5), None)).await;
        assert!(refused.is_err());
        let refused = tags(&cache, "web", at_most(Some(5), Some(6))).await;
        assert!(refused.is_err());
        let (now, _, hit) = tags(&cache, "web", at_most(Some(5), Some(300))).await?;
        assert_eq!(now, "t1");
        assert!(age(hit) > 20, "{hit:?}");
        Ok(())
    });
}

// req: CACHE-001 (ruling M12-Q15)
#[test]
fn a_server_that_never_had_a_leader_asks_for_one() {
    with_servers(400, 3, "", |c, a| async move {
        a.client().call(register("web", "t1")).await?;
        for i in c.all() {
            c.crash(i);
        }
        wait_until("all to be down", || c.running().is_empty()).await?;
        c.restart(1);
        let alone = |s: &Server| s.leader_contact().is_none();
        wait_until("one server", || c.server(1).is_some_and(|s| alone(&s))).await?;
        let cache = cache(c.server(1).ok_or("no server")?);
        let refused = tags(&cache, "web", Ask::default()).await;
        assert_eq!(
            refused.err().map(|e| e.to_string()).as_deref(),
            Some(unsu_rpc::NO_LEADER)
        );
        Ok(())
    });
}
