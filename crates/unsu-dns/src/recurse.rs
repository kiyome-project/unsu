//! Names of others: a query goes to the recursors one after the other, and what the first of them
//! answers goes to the client as it came (dns.md §19).
//!
//! No answer is kept (ruling: REC-Q8), only failures for a while (ruling: REC-Q6). What waits for a
//! recursor holds a place of its own and none of the lookups' (ruling: REC-Q3), so a dead recursor
//! stops recursion alone.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use hickory_proto::op::{Edns, Message, Query, ResponseCode};
use hickory_proto::rr::{DNSClass, Name, RData, Record, RecordType};
use kiyome_core::{Env, rng::shuffle};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::OnceCell;
use tokio::time::{Instant, timeout};
use tracing::{debug, warn};
use unsu_config::{Config, RECURSION_TIME, RecursorStrategy};
use unsu_server::{Conns, Rare};

use crate::packet::{Asked, answers, encode, question_bytes, udp_size};

/// The clients that wait for a recursor at a time, once for UDP and once for TCP, but at most a
/// thirty-second of the files that may be open, as each has one socket at most; half of them for one
/// client (unsu value; ruling: REC-Q3).
const PLACES: u64 = 128;

/// How long an equal question fails after one that did (unsu value; RFC 9520 §3.2; ruling: REC-Q6).
/// So a resolver that sends everything back and asks again after a failure ends its own circle.
const FAILED_FOR: Duration = Duration::from_secs(5);

/// The most failures that are kept; others are not (unsu value).
const FAILED: usize = 1024;

/// The bytes before the question (RFC 1035 §4.1.1).
const HEADER: usize = 12;

/// What a recursor is asked. Equal ones share a search (ruling: REC-Q6): names are equal whatever
/// their case is, and the packet has the one of the client that came first.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[expect(clippy::struct_excessive_bools, reason = "independent facts")]
pub(crate) struct Question {
    pub query: Query,
    pub rd: bool,
    pub cd: bool,
    pub dnssec_ok: bool,
    /// The client's size, within the limits of unsu.
    pub edns: Option<u16>,
    pub tcp: bool,
}

impl Question {
    /// `None` for what is not passed on: zone transfers, and classes other than IN. Consul passes on
    /// both (dns.md §19.1; ruling: REC-Q7).
    pub(crate) fn of(asked: &Asked) -> Option<Self> {
        let query = &asked.query;
        let is_transfer = matches!(query.query_type, RecordType::AXFR | RecordType::IXFR);
        (!is_transfer && query.query_class == DNSClass::IN).then(|| Self {
            query: query.clone(),
            rd: asked.rd,
            cd: asked.cd,
            dnssec_ok: asked.dnssec_ok,
            edns: asked.edns.map(|_| udp_size(asked.edns)),
            tcp: asked.tcp,
        })
    }

    /// Built anew, so that no EDNS option of the client goes out; Consul passes them on (dns.md
    /// §19.1; ruling: REC-Q7).
    fn packet(&self, id: u16) -> Option<Vec<u8>> {
        let mut m = Message::query();
        m.metadata.id = id;
        m.metadata.recursion_desired = self.rd;
        m.metadata.checking_disabled = self.cd;
        m.queries.push(self.query.clone());
        m.edns = self.edns.map(|size| {
            let mut edns = Edns::new();
            edns.set_max_payload(size).set_dnssec_ok(self.dnssec_ok);
            edns
        });
        encode(&m, false)
    }
}

/// What a packet from a recursor is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// It ends the search.
    Answer,
    /// The next recursor is asked.
    Failure(ResponseCode),
    /// It may be forged: the wait goes on.
    Ignored,
}

/// Whether `packet` answers `question` that was sent with `id`. Consul takes one to another question
/// too (dns.md §19.2; ruling: REC-Q5). It is read up to the end of its question (ruling: REC-Q14).
pub(crate) fn accept(question: &Question, id: u16, packet: &[u8]) -> Verdict {
    let Some((&header, rest)) = packet.split_first_chunk::<HEADER>() else {
        return Verdict::Ignored;
    };
    let [i1, i0, flags, more, q1, q0, ..] = header;
    // RFC 1035 §4.1.1: QR, and opcode 0.
    if u16::from_be_bytes([i1, i0]) != id || flags & 0xf8 != 0x80 {
        return Verdict::Ignored;
    }
    // dns.md §19.2: NOERROR and NXDOMAIN.
    let is_answer = matches!(more & 0xf, 0 | 3);
    match (u16::from_be_bytes([q1, q0]), is_answer) {
        (1, _) if !begins_with(rest, &question.query) => Verdict::Ignored,
        (1, true) => Verdict::Answer,
        // Some resolvers leave the question out of a FORMERR.
        (0 | 1, false) => Verdict::Failure(ResponseCode::from_low(more & 0xf)),
        _ => Verdict::Ignored,
    }
}

/// Whether `bytes` begin with `query`. Only its name has no case. No name stands before it, so it
/// has no pointer, and the lengths of its labels are no letters.
fn begins_with(bytes: &[u8], query: &Query) -> bool {
    let ours = question_bytes(query);
    let theirs = bytes.get(..ours.len()).unwrap_or_default();
    match (theirs.split_last_chunk::<4>(), ours.split_last_chunk::<4>()) {
        (Some((name, kind)), Some((our_name, our_kind))) => {
            name.eq_ignore_ascii_case(our_name) && kind == our_kind
        }
        _ => false,
    }
}

/// `reply` for the client that asked `asked`: with its ID and its spelling of the name, and over UDP
/// not larger than it takes: then TC=1, where Consul fails (dns.md §19.2; ruling: REC-Q8).
/// [`accept`] has taken `reply`.
pub(crate) fn relay(asked: &Asked, reply: &[u8]) -> Vec<u8> {
    let Some((&[_, _, flags, more, counts @ ..], rest)) = reply.split_first_chunk::<HEADER>()
    else {
        return Vec::new();
    };
    let (id, question) = (asked.id.to_be_bytes(), question_bytes(&asked.query));
    if !asked.tcp && reply.len() > usize::from(udp_size(asked.edns)) {
        // RFC 1035 §4.1.1: TC, and one question. Without a record, so the client asks over TCP.
        let head = [flags | 2, more, 0, 1, 0, 0, 0, 0, 0, 0];
        return [&id, &head[..], &question].concat();
    }
    let records = rest.get(question.len()..).unwrap_or_default();
    [&id, &[flags, more], &counts[..], &question, records].concat()
}

/// The most CNAMEs of a chain that go into an answer (unsu value).
const LINKS: usize = 8;
/// The longest answer that is read as a whole, as the time for it grows with the square of its size
/// (ruling: REC-Q10).
const LONGEST: usize = 4096;

/// The records of `reply` from `target` on: CNAMEs, then addresses; and whether it was cut short, and
/// then none (dns.md §19.4).
pub(crate) fn chain(reply: &[u8], target: &Name) -> (Vec<Record>, bool) {
    // RFC 1035 §4.1.1: TC and the code.
    let Some(&[_, _, flags, more]) = reply.first_chunk() else {
        return (Vec::new(), false);
    };
    let is_cut = flags & 2 != 0;
    if is_cut || more & 0xf != 0 || reply.len() > LONGEST {
        return (Vec::new(), is_cut);
    }
    let mut left = answers(reply).unwrap_or_default();
    let (mut chain, mut name) = (Vec::new(), target.clone());
    // Each record counts once, so a circle ends.
    while chain.len() < LINKS {
        let next = left.iter().enumerate().find_map(|(i, r)| match &r.data {
            RData::CNAME(to) if r.name == name => Some((i, to.0.clone())),
            _ => None,
        });
        let Some((i, to)) = next else { break };
        chain.push(left.remove(i));
        name = to;
    }
    left.retain(|r| r.name == name && matches!(r.data, RData::A(_)));
    chain.append(&mut left);
    (chain, is_cut)
}

/// Why there is no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoAnswer {
    /// Every recursor failed.
    Failed,
    /// Too many clients wait.
    NoPlace,
}

/// A search under way: the answer, or `None` if every recursor failed.
type Search = OnceCell<Option<Arc<[u8]>>>;

#[derive(Default)]
struct Searches {
    /// Never more than there are places.
    under_way: HashMap<Question, Weak<Search>>,
    /// Those that failed, and when.
    failed: HashMap<Question, Instant>,
}

/// The recursors, and who waits for them.
pub(crate) struct Recursion {
    /// With the warning of each.
    recursors: Vec<(SocketAddr, Rare)>,
    strategy: RecursorStrategy,
    /// For each recursor.
    time: Duration,
    /// Whether everybody is served.
    is_open: bool,
    env: Env,
    /// Of UDP and of TCP.
    places: [Conns; 2],
    all_places: u64,
    searches: Mutex<Searches>,
}

impl Recursion {
    /// `None` without recursors.
    pub(crate) fn new(config: &Config, env: Env) -> Option<Self> {
        let dns = &config.dns;
        (!dns.recursors.is_empty()).then(|| Self {
            recursors: dns
                .recursors
                .iter()
                .map(|r| (*r, Rare::default()))
                .collect(),
            strategy: dns.recursor_strategy,
            time: dns.recursor_timeout,
            is_open: config.compat_mode,
            env,
            places: <[Conns; 2]>::default(),
            // The system does not refuse this; 1024 is its usual limit.
            all_places: (unsu_sys::open_files().unwrap_or(1024) / 32).clamp(2, PLACES),
            searches: Mutex::default(),
        })
    }

    /// With the places of `old`, whose clients may still wait.
    pub(crate) fn beside(self, old: &Self) -> Self {
        Self {
            places: old.places.clone(),
            ..self
        }
    }

    /// Whether the recursors are asked for `client` (ruling: REC-Q13).
    pub(crate) fn serves(&self, client: IpAddr) -> bool {
        self.is_open || is_inner(client)
    }

    /// What the recursors answer. `client` waits for it in one of the places.
    pub(crate) async fn ask(
        &self,
        question: &Question,
        client: IpAddr,
    ) -> Result<Arc<[u8]>, NoAnswer> {
        let [of_udp, of_tcp] = &self.places;
        let places = if question.tcp { of_tcp } else { of_udp };
        let of_client = u32::try_from(self.all_places / 2).unwrap_or(u32::MAX);
        let place = places.take(client, of_client, self.all_places);
        let _place = place.map_err(|_| NoAnswer::NoPlace)?;
        let search = self.search(question)?;
        // If the client that asks goes, the next one that waits asks. The limit is within: else a
        // query that comes back in a circle would begin a search of its own when the first ends.
        let answer = search.get_or_init(async || {
            let answer = timeout(RECURSION_TIME, self.ask_all(question)).await;
            let answer = answer.ok().flatten();
            if answer.is_none() {
                self.keep(question);
            }
            answer
        });
        answer.await.clone().ok_or(NoAnswer::Failed)
    }

    /// That of an equal question, or a new one, unless an equal one has just failed.
    fn search(&self, question: &Question) -> Result<Arc<Search>, NoAnswer> {
        let mut searches = self.searches.lock().unwrap_or_else(PoisonError::into_inner);
        let failed = searches.failed.get(question);
        if failed.is_some_and(|at| at.elapsed() < FAILED_FOR) {
            return Err(NoAnswer::Failed);
        }
        let under_way = &mut searches.under_way;
        if let Some(search) = under_way.get(question).and_then(Weak::upgrade) {
            return Ok(search);
        }
        under_way.retain(|_, search| search.strong_count() > 0);
        let search = Arc::default();
        under_way.insert(question.clone(), Arc::downgrade(&search));
        Ok(search)
    }

    /// `question` has failed.
    fn keep(&self, question: &Question) {
        let mut searches = self.searches.lock().unwrap_or_else(PoisonError::into_inner);
        let failed = &mut searches.failed;
        failed.retain(|_, at| at.elapsed() < FAILED_FOR);
        if failed.len() < FAILED {
            failed.insert(question.clone(), Instant::now());
        }
    }

    /// One try each, and who failed is not remembered (dns.md §19).
    async fn ask_all(&self, question: &Question) -> Option<Arc<[u8]>> {
        let mut recursors = self.recursors.clone();
        if self.strategy == RecursorStrategy::Random {
            shuffle(&**self.env.rng(), &mut recursors);
        }
        for (recursor, warning) in recursors {
            // ruling: REC-Q12: names only at debug. unsu text
            let problem = match timeout(self.time, self.exchange(recursor, question)).await {
                Ok(Ok(Ok(answer))) => return Some(answer.into()),
                Ok(Ok(Err(code))) => format!("answered: {code}"),
                Ok(Err(e)) => format!("did not answer: {e}"),
                Err(_) => format!("did not answer: nothing within {:?}", self.time),
            };
            if let Some(left_out) = warning.due() {
                warn!(left_out, "recursor {recursor} {problem}");
            }
            debug!(query = %question.query, "recursor {recursor} {problem}");
        }
        None
    }

    /// The answer of `recursor`, or its code if that tells of a failure.
    async fn exchange(
        &self,
        recursor: SocketAddr,
        question: &Question,
    ) -> io::Result<Result<Vec<u8>, ResponseCode>> {
        // ruling: REC-Q5: from the system, as `env.rng()` is not for secrets.
        let [.., i1, i0] = self.env.ids().generate().into_bytes();
        let id = u16::from_be_bytes([i1, i0]);
        let query = question.packet(id).ok_or(io::ErrorKind::InvalidInput)?;
        let judge = |packet: &[u8]| match accept(question, id, packet) {
            Verdict::Answer => Some(Ok(packet.to_vec())),
            Verdict::Failure(code) => Some(Err(code)),
            Verdict::Ignored => None,
        };
        if question.tcp {
            let mut io = TcpStream::connect(recursor).await?;
            // RFC 1035 §4.2.2
            let len = u16::try_from(query.len()).map_err(io::Error::other)?;
            io.write_all(&[&len.to_be_bytes(), &query[..]].concat())
                .await?;
            let mut packet = vec![0; io.read_u16().await?.into()];
            io.read_exact(&mut packet).await?;
            // Nobody else can write there, so it is not forged: the recursor is at fault. unsu text
            let end = judge(&packet);
            return end.ok_or_else(|| io::Error::other("not an answer to the question"));
        }
        let any: IpAddr = match recursor {
            SocketAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
            SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
        };
        // ruling: REC-Q5: a new port each time, and nothing from another address.
        let io = UdpSocket::bind((any, 0)).await?;
        io.connect(recursor).await?;
        io.send(&query).await?;
        // One byte more than was asked for, which tells that the answer is larger.
        let mut packet = vec![0; usize::from(udp_size(question.edns)) + 1];
        loop {
            let len = io.recv(&mut packet).await?;
            if let Some(end) = judge(packet.get(..len).unwrap_or_default()) {
                return Ok(end);
            }
        }
    }
}

/// Whether `ip` is of an inner network (ruling: REC-Q13): loopback, private, link-local, and the
/// shared ones of RFC 6598.
fn is_inner(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            let is_shared = matches!(ip.octets(), [100, 64..=127, ..]);
            ip.is_loopback() || ip.is_private() || ip.is_link_local() || is_shared
        }
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local(),
    }
}

#[cfg(test)]
mod tests {
    use hickory_proto::op::OpCode;
    use hickory_proto::rr::rdata::{A, AAAA, CNAME};
    use tokio::time::sleep;

    use super::*;
    use crate::packet::tests::{logged, opt_record};

    const ID: u16 = 0x1234;

    fn asked(name: &str, kind: u16, edns: Option<u16>, tcp: bool) -> Asked {
        Asked {
            id: 0xabcd,
            rd: true,
            cd: false,
            query: Query::query(self::name(name), RecordType::from(kind)),
            edns,
            dnssec_ok: false,
            tcp,
        }
    }

    /// A packet with these flags and counts, and what follows them.
    fn packet(id: u16, flags: u16, counts: [u16; 4], rest: &[u8]) -> Vec<u8> {
        let [qd, an, ns, ar] = counts;
        let head = [id, flags, qd, an, ns, ar].map(u16::to_be_bytes);
        [head.as_flattened(), rest].concat()
    }

    // req: DNSS-003, SEC-007, ARC-6
    #[test]
    fn only_the_answer_to_the_question_counts() {
        use ResponseCode as Code;
        use Verdict::{Answer, Failure as Fails, Ignored};
        const RIGHT: &[u8] = b"\x02ok\x04test\0\0\x41\0\x01";
        let question = Question::of(&asked("ok.test.", 65, None, false)).unwrap();
        let one = [1, 0, 0, 0];
        let none = [0; 4];
        // ruling: REC-Q5
        for (what, id, flags, counts, rest, want) in [
            ("right", ID, 0x8180, one, RIGHT, Answer),
            ("NXDOMAIN", ID, 0x8183, one, RIGHT, Answer),
            ("TC, AA, no RA", ID, 0x8600, one, RIGHT, Answer),
            (
                "capitals",
                ID,
                0x8180,
                one,
                b"\x02oK\x04TEst\0\0\x41\0\x01",
                Answer,
            ),
            ("SERVFAIL", ID, 0x8182, one, RIGHT, Fails(Code::ServFail)),
            ("REFUSED", ID, 0x8185, one, RIGHT, Fails(Code::Refused)),
            ("NOTIMP", ID, 0x8184, one, RIGHT, Fails(Code::NotImp)),
            ("FORMERR", ID, 0x8181, one, RIGHT, Fails(Code::FormErr)),
            ("FORMERR alone", ID, 0x8181, none, b"", Fails(Code::FormErr)),
            (
                "SERVFAIL alone",
                ID,
                0x8182,
                none,
                b"",
                Fails(Code::ServFail),
            ),
            ("a query", ID, 0x0100, one, RIGHT, Ignored),
            ("another ID", ID + 1, 0x8180, one, RIGHT, Ignored),
            ("another ID, FORMERR", ID + 1, 0x8181, none, b"", Ignored),
            ("opcode 4", ID, 0xa180, one, RIGHT, Ignored),
            ("NOERROR alone", ID, 0x8180, none, b"", Ignored),
            ("NXDOMAIN alone", ID, 0x8183, none, b"", Ignored),
            ("two questions", ID, 0x8180, [2, 0, 0, 0], RIGHT, Ignored),
            ("two, SERVFAIL", ID, 0x8182, [2, 0, 0, 0], RIGHT, Ignored),
            (
                "another name",
                ID,
                0x8180,
                one,
                b"\x02ko\x04test\0\0\x41\0\x01",
                Ignored,
            ),
            (
                "another, SERVFAIL",
                ID,
                0x8182,
                one,
                b"\x02ko\x04test\0\0\x41\0\x01",
                Ignored,
            ),
            (
                "a longer name",
                ID,
                0x8180,
                one,
                b"\x02ok\x04test\x01a\0\0\x41\0\x01",
                Ignored,
            ),
            // As `a` to `A`.
            (
                "type 97",
                ID,
                0x8180,
                one,
                b"\x02ok\x04test\0\0\x61\0\x01",
                Ignored,
            ),
            (
                "class CH",
                ID,
                0x8180,
                one,
                b"\x02ok\x04test\0\0\x41\0\x03",
                Ignored,
            ),
            (
                "cut short",
                ID,
                0x8180,
                one,
                &RIGHT[..RIGHT.len() - 1],
                Ignored,
            ),
        ] {
            let packet = packet(id, flags, counts, rest);
            assert_eq!(accept(&question, ID, &packet), want, "{what}");
            assert_eq!(accept(&question, ID, &packet[..11]), Ignored, "{what}");
        }
    }

    // req: DNSS-003, SEC-007
    #[test]
    fn a_relayed_answer_is_the_recursors() {
        // The recursor's spelling, and records that unsu does not look at.
        let reply = |len: usize| {
            let question = b"\x02ok\x04test\0\0\x01\0\x01";
            let mut p = packet(ID, 0x8583, [1, 7, 8, 9], question);
            p.resize(len, 0xc7);
            p
        };
        // ruling: REC-Q8
        for (edns, tcp, len, whole) in [
            (None, false, 512, true),
            (None, false, 513, false),
            (Some(100), false, 512, true),
            (Some(1232), false, 1232, true),
            (Some(1232), false, 1233, false),
            (Some(9000), false, 4096, true),
            (Some(9000), false, 4097, false),
            (None, true, 60_000, true),
        ] {
            let what = format!("{edns:?}, TCP {tcp}, {len}");
            let got = relay(&asked("oK.Test.", 1, edns, tcp), &reply(len));
            let question = b"\x02oK\x04Test\0\0\x01\0\x01";
            let mut want = packet(0xabcd, 0x8583, [1, 7, 8, 9], question);
            if whole {
                want.resize(len, 0xc7);
            } else {
                // TC, without a record.
                want = packet(0xabcd, 0x8783, [1, 0, 0, 0], question);
            }
            assert!(got == want, "{what}: {:?}", &got[..want.len().min(40)]);
        }
    }

    fn name(of: &str) -> Name {
        Name::from_ascii(of).unwrap()
    }

    fn cname(of: &str, to: &str) -> Record {
        Record::from_rdata(name(of), 88, RData::CNAME(CNAME(name(to))))
    }

    fn a(of: &str, last: u8) -> Record {
        Record::from_rdata(name(of), 77, RData::A(A::new(10, 60, 0, last)))
    }

    fn reply(answers: Vec<Record>) -> Message {
        let mut m = Message::response(ID, OpCode::Query);
        m.answers = answers;
        m
    }

    // req: DNSS-003, SEC-007, SEC-009
    #[test]
    fn a_chain_is_short() {
        let of = |m: &Message, target: &str| chain(&m.to_vec().unwrap(), &name(target));
        let recorded = crate::common::recording::load_m6("f9");
        // dns.md §19
        for (does, records) in [("ok", 1), ("alias", 2), ("half", 1), ("back", 1), ("nx", 0)] {
            let query = format!("{does}.seq.test A udp");
            let line = recorded.iter().find(|l| l.query == query).unwrap();
            let m = line.response.as_ref().unwrap();
            let got = of(m, &format!("{does}.seq.test."));
            assert_eq!(got, (m.answers.clone(), false), "{does}");
            assert_eq!(got.0.len(), records, "{does}");
        }
        // ruling: REC-Q10
        let mut links: Vec<_> = (0..9)
            .map(|i| cname(&format!("n{i}.test."), &format!("n{}.test.", i + 1)))
            .collect();
        links.push(a("n9.test.", 1));
        // In any order, as nothing demands one.
        let m = reply(links.iter().rev().cloned().collect());
        assert_eq!(of(&m, "n0.test."), (links[..8].to_vec(), false));
        assert_eq!(of(&m, "n1.test."), (links[1..].to_vec(), false));
        let round = vec![cname("a.test.", "b.test."), cname("b.test.", "a.test.")];
        assert_eq!(of(&reply(round.clone()), "a.test."), (round, false));

        let ip = AAAA::new(0xfd00, 0, 0, 0, 0, 0, 0, 1);
        let mut other_class = a("a.test.", 3);
        other_class.dns_class = DNSClass::CH;
        let m = reply(vec![
            a("other.test.", 1),
            Record::from_rdata(name("a.test."), 77, RData::AAAA(ip)),
            other_class,
            a("A.tesT.", 2),
        ]);
        assert_eq!(of(&m, "a.test."), (vec![a("A.tesT.", 2)], false));

        let mut m = reply(vec![a("a.test.", 1)]);
        let mut bytes = m.to_vec().unwrap();
        m.metadata.truncation = true;
        assert_eq!(of(&m, "a.test."), (vec![], true));
        m.metadata.truncation = false;
        m.metadata.response_code = ResponseCode::NXDomain;
        assert_eq!(of(&m, "a.test."), (vec![], false));
        // What follows the message is not looked at, but it counts.
        bytes.resize(4096, 0);
        assert_eq!(chain(&bytes, &name("a.test.")).0.len(), 1);
        bytes.push(0);
        assert_eq!(chain(&bytes, &name("a.test.")), (vec![], false));
        assert_eq!(chain(&bytes[..20], &name("a.test.")), (vec![], false));
    }

    fn recursion(more: &str) -> Recursion {
        with(&format!("recursors = [\"192.0.2.1\"]\n{more}"))
    }

    // req: DNSS-003, SEC-007
    #[test]
    fn nothing_of_a_bad_answer_is_logged() {
        // ruling: REC-Q12. An option of 5 bytes, of which one is there: hickory-proto logs it,
        // whatever section it is in.
        let opt = opt_record(1232, 0, b"\xfd\xe9\x00\x05s");
        let good = reply(vec![a("a.test.", 1)]).to_vec().unwrap();
        let (head, answer) = good.split_at(HEADER);
        for (what, counts, rest) in [
            ("answer", [0, 2, 0, 0], [&opt, answer]),
            ("authority", [0, 1, 1, 0], [answer, &opt]),
            ("additional", [0, 1, 0, 1], [answer, &opt]),
        ] {
            let counts = counts.map(u16::to_be_bytes);
            let p = [&head[..4], counts.as_flattened(), rest[0], rest[1]].concat();
            let line = logged(&|| drop(Message::from_vec(&p)));
            assert!(line.contains("collected: [115]"), "{what}: {line}");
            assert_eq!(logged(&|| drop(chain(&p, &name("a.test.")))), "", "{what}");
            assert_eq!(chain(&p, &name("a.test.")).0.len(), 1, "{what}");
        }
    }

    fn with(hcl: &str) -> Recursion {
        let config = crate::common::support::config("/unused".as_ref(), "", hcl);
        Recursion::new(&config, crate::common::support::env(1)).unwrap()
    }

    // req: DNSS-003, SEC-007
    #[test]
    fn only_searches_under_way_are_kept() {
        // ruling: REC-Q6
        let of = |name| Question::of(&asked(name, 1, None, false)).unwrap();
        let recursion = recursion("");
        let under_way = recursion.search(&of("a.test.")).unwrap();
        for name in ["b.test.", "c.test.", "d.test."] {
            recursion.search(&of(name)).unwrap();
        }
        assert_eq!(recursion.searches.lock().unwrap().under_way.len(), 2);
        let same = recursion.search(&of("A.test.")).unwrap();
        assert!(Arc::ptr_eq(&under_way, &same));
    }

    // req: DNSS-003, SEC-007
    #[tokio::test(start_paused = true)]
    async fn a_failure_is_kept_for_a_while() {
        // ruling: REC-Q6
        let recursor = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let recursion = with(&format!(
            "recursors = [\"{}\"]",
            recursor.local_addr().unwrap()
        ));
        let question = Question::of(&asked("a.test.", 1, None, false)).unwrap();
        let client = Ipv4Addr::LOCALHOST.into();
        let start = Instant::now();
        assert_eq!(
            recursion.ask(&question, client).await,
            Err(NoAnswer::Failed)
        );
        let mut packet = [0; 512];
        assert!(recursor.try_recv(&mut packet).is_ok());
        for after in [0, 4999] {
            let failed = Instant::now();
            sleep(Duration::from_millis(after)).await;
            assert_eq!(
                recursion.ask(&question, client).await,
                Err(NoAnswer::Failed)
            );
            assert_eq!(failed.elapsed().as_millis(), u128::from(after));
            assert!(recursor.try_recv(&mut packet).is_err());
        }
        assert_eq!(start.elapsed().as_millis(), 2000 + 4999);
        sleep(Duration::from_millis(1)).await;
        let answers = async {
            let (len, from) = recursor.recv_from(&mut packet).await.unwrap();
            packet[2] |= 0x80;
            recursor.send_to(&packet[..len], from).await.unwrap();
        };
        let (answer, ()) = tokio::join!(recursion.ask(&question, client), answers);
        assert!(answer.is_ok());
        // An answer is not kept.
        assert!(
            recursion
                .search(&question)
                .is_ok_and(|search| search.get().is_none())
        );
    }

    // req: DNSS-003, SEC-007
    #[tokio::test(start_paused = true)]
    async fn not_all_failures_are_kept() {
        // ruling: REC-Q6
        let recursion = recursion("");
        let of = |i| Question::of(&asked(&format!("n{i}.test."), 1, None, false)).unwrap();
        for i in 0..=1024 {
            recursion.keep(&of(i));
        }
        assert!(recursion.search(&of(1023)).is_err());
        assert!(recursion.search(&of(1024)).is_ok());
        sleep(Duration::from_secs(5)).await;
        recursion.keep(&of(1024));
        assert!(recursion.search(&of(1024)).is_err());
        assert_eq!(recursion.searches.lock().unwrap().failed.len(), 1);
    }

    // req: DNSS-003, SEC-007
    #[tokio::test(start_paused = true)]
    async fn who_comes_later_does_not_begin_again() {
        // ruling: REC-Q6: as a query that comes back in a circle, with recursors that take longer
        // together than a query may.
        let mut silent = Vec::new();
        for _ in 0..3 {
            silent.push(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        }
        let list: Vec<_> = silent.iter().map(|s| s.local_addr().unwrap()).collect();
        let list = list.iter().map(SocketAddr::to_string).collect::<Vec<_>>();
        let time = "dns_config { recursor_timeout = \"4s\" }";
        let recursion = with(&format!("recursors = {list:?}\n{time}"));
        let question = Question::of(&asked("a.test.", 1, None, false)).unwrap();
        let start = Instant::now();
        let ask = async |after| {
            sleep(Duration::from_secs(after)).await;
            let answer = recursion.ask(&question, Ipv4Addr::LOCALHOST.into()).await;
            assert_eq!(answer, Err(NoAnswer::Failed));
            assert_eq!(start.elapsed().as_secs(), RECURSION_TIME.as_secs());
        };
        tokio::join!(ask(0), ask(1), ask(9));
        let mut packet = [0; 512];
        assert!(silent[0].try_recv(&mut packet).is_ok());
        assert!(silent[0].try_recv(&mut packet).is_err());
    }

    // req: DNSS-003, SEC-007, SEC-010
    #[test]
    fn who_may_recurse() {
        let (closed, open) = (recursion(""), recursion("compat_mode = true"));
        // ruling: REC-Q13: the first and the last, and those beyond.
        for (within, beyond) in [
            (
                ["127.0.0.0", "127.255.255.255"],
                ["126.255.255.255", "128.0.0.0"],
            ),
            (
                ["10.0.0.0", "10.255.255.255"],
                ["9.255.255.255", "11.0.0.0"],
            ),
            (
                ["172.16.0.0", "172.31.255.255"],
                ["172.15.255.255", "172.32.0.0"],
            ),
            (
                ["192.168.0.0", "192.168.255.255"],
                ["192.167.255.255", "192.169.0.0"],
            ),
            (
                ["100.64.0.0", "100.127.255.255"],
                ["100.63.255.255", "100.128.0.0"],
            ),
            (
                ["169.254.0.0", "169.254.255.255"],
                ["169.253.255.255", "169.255.0.0"],
            ),
            (["::1", "::1"], ["::", "::2"]),
            (
                ["fc00::", "fdff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"],
                ["fbff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "fe00::"],
            ),
            (
                ["fe80::", "febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff"],
                ["fe7f:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "fec0::"],
            ),
            (
                ["::ffff:10.0.0.1", "::ffff:127.0.0.1"],
                ["203.0.113.9", "2001:db8::1"],
            ),
            (
                ["::ffff:100.64.0.1", "fe80::1"],
                ["::ffff:203.0.113.9", "0.0.0.0"],
            ),
        ] {
            for (ips, may) in [(within, true), (beyond, false)] {
                for ip in ips.map(|ip| ip.parse().unwrap()) {
                    assert_eq!(closed.serves(ip), may, "{ip}");
                    assert!(open.serves(ip), "{ip}");
                }
            }
        }
    }
}
