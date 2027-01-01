//! `Internal.EventFire`: what a server sends to its pool, and what it refuses (`events.md` §2.5).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use serde::Serialize;
use serde_json::{Map, Value};
use support::{Cluster, NodeOpts, addr, alive, enc, rpc, sim, wait_until};
use tokio::sync::broadcast::Receiver;
use unsu_server::GossipEvent;
use unsu_structs::go::Bytes;

/// A request with the fields that a call gives, in place of all.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Raw<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    datacenter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<Bytes>,
}

fn raw<'a>(datacenter: &'a str, name: &'a str, payload: &[u8]) -> Raw<'a> {
    Raw {
        datacenter: Some(datacenter),
        name: Some(name),
        payload: Some(Bytes(payload.to_vec())),
    }
}

/// A recorded call with its bytes.
#[derive(Serialize)]
struct Call {
    #[serde(flatten)]
    rest: Map<String, Value>,
    #[serde(rename = "Payload")]
    payload: Bytes,
}

/// The next event of a user in `pool`: its name on the wire and its bytes.
async fn next(pool: &mut Receiver<GossipEvent>) -> (String, Vec<u8>) {
    let event = async {
        loop {
            if let GossipEvent::User { name, payload, .. } = pool.recv().await.unwrap()
                && name.starts_with("consul:event:")
            {
                return (name, payload);
            }
        }
    };
    let wait = Duration::from_secs(20);
    tokio::time::timeout(wait, event).await.expect("an event")
}

/// Runs `test` with the address of a server in `dc1` and the pool as the other server sees it.
fn on_two<T: Future<Output = ()> + 'static>(
    test: impl FnOnce(String, Receiver<GossipEvent>) -> T + 'static,
) {
    let mut sim = sim(120);
    let opts = NodeOpts {
        n: 2,
        hcl: "datacenter = \"dc1\"\n".into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        wait_until("one pool", || c.all().iter().all(|i| alive(&c, *i) == 2)).await?;
        // Any server answers, here the one that does not lead.
        let pool = c.node(leader).unwrap().membership().subscribe();
        test(addr(3 - leader), pool).await;
        Ok(())
    });
    sim.run().unwrap();
}

fn fixture(name: &str) -> String {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m14/logs/"
    );
    std::fs::read_to_string(format!("{dir}{name}")).unwrap()
}

fn unhex(text: &str) -> Vec<u8> {
    let digits = text.as_bytes().chunks(2);
    digits
        .map(|d| u8::from_str_radix(std::str::from_utf8(d).unwrap(), 16).unwrap())
        .collect()
}

// req: EVT-001, WIRE-001
#[test]
fn a_consul_agent_can_send() {
    on_two(async |to, mut pool| {
        let mut taken = 0;
        for run in [1, 2] {
            let log = fixture(&format!("f2rpc-{run}.txt"));
            let lines: Vec<&str> = log.lines().collect();
            for of in lines.windows(3) {
                // The bytes, the call that has them, and its reply.
                let Some((_, bytes)) = of[0].split_once("}, bytes ") else {
                    continue;
                };
                let call = of[1].split_once("Internal.EventFire ");
                let call = call.filter(|(call, _)| call.contains("RPC call c"));
                let (Some((_, call)), false) = (call, of[2].contains(" ERROR ")) else {
                    continue;
                };
                let call: Map<String, Value> = serde_json::from_str(call).unwrap();
                // A call for the other datacenter, which is not here.
                if call["Datacenter"] != "dc1" {
                    continue;
                }
                let mut rest = call.clone();
                rest.remove("Payload").unwrap();
                let payload = Bytes(unhex(bytes));
                let body = enc(&Call { rest, payload });
                let reply = rpc(&to, "Internal.EventFire", &body).await.unwrap();
                let reply: Value = kiyome_codec::from_slice(&reply).unwrap();
                assert_eq!(reply["Index"], 1);
                let name = format!("consul:event:{}", call["Name"].as_str().unwrap());
                assert_eq!(next(&mut pool).await, (name, unhex(bytes)));
                taken += 1;
            }
        }
        assert_eq!(taken, 8);
    });
}

// req: EVT-001, WIRE-001 (ruling M14-Q15)
#[test]
fn a_server_looks_into_nothing() {
    on_two(async |to, mut pool| {
        let fire = async |body: Vec<u8>| {
            let reply = rpc(&to, "Internal.EventFire", &body).await;
            reply.map(drop).map_err(|e| e.to_string())
        };
        let nameless = Raw {
            name: None,
            ..raw("dc1", "", b"y")
        };
        let empty = Raw {
            payload: None,
            ..raw("dc1", "raw6", b"")
        };
        let other = Raw {
            datacenter: None,
            ..raw("", "raw2", b"y")
        };
        let pays: [(Raw<'_>, &str, &[u8]); 8] = [
            (
                raw("dc1", "raw1", b"\x81\xa1v\x01"),
                "raw1",
                b"\x81\xa1v\x01",
            ),
            (raw("", "raw2", b"y"), "raw2", b"y"),
            (other, "raw2", b"y"),
            (nameless, "", b"y"),
            (raw("dc1", "raw5", b"p"), "raw5", b"p"),
            (empty, "raw6", b""),
            (raw("dc1", "raw7", &[b'y'; 361]), "raw7", &[b'y'; 361]),
            // The prefix of the wire comes before this one too.
            (
                raw("dc1", "consul:event:raw9", b"p"),
                "consul:event:raw9",
                b"p",
            ),
        ];
        for (body, name, payload) in pays {
            assert_eq!(fire(enc(&body)).await, Ok(()), "{name}");
            let want = (format!("consul:event:{name}"), payload.to_vec());
            assert_eq!(next(&mut pool).await, want);
        }
        // As text.
        let text = enc(&serde_json::json!({"Datacenter": "dc1", "Name": "t", "Payload": "p"}));
        assert_eq!(fire(text).await, Ok(()));
        let want = ("consul:event:t".to_owned(), b"p".to_vec());
        assert_eq!(next(&mut pool).await, want);

        // §2.4: the limit is on the name with its prefix and the payload, then on the message.
        let before = "error broadcasting event: user event exceeds configured limit of 512 bytes \
                      before encoding";
        let after = "error broadcasting event: encoded user event exceeds configured limit of 512 \
                     bytes after encoding";
        for (length, want) in [(499, before), (498, after)] {
            let body = enc(&raw("dc1", "x", &vec![b'y'; length]));
            let refused = fire(body).await.unwrap_err();
            assert!(refused.ends_with(want), "{length}: {refused}");
        }
        let refused = fire(enc(&raw("nope", "x", b"y"))).await.unwrap_err();
        assert!(refused.ends_with("No path to datacenter"), "{refused}");
        // Nothing of these went out.
        assert_eq!(fire(enc(&raw("dc1", "last", b"y"))).await, Ok(()));
        assert_eq!(next(&mut pool).await.0, "consul:event:last");
    });
}
