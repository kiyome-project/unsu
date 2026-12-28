//! Bytes to a query, and a message to bytes. No byte that a client sends can end the process, and
//! none of them is logged.

use std::collections::HashMap;

use hickory_proto::op::{Edns, Header, HeaderCounts, Message, OpCode, Query, ResponseCode};
use hickory_proto::rr::{DNSClass, Name, RData, Record};
use hickory_proto::serialize::binary::BinEncodable;
use tracing::dispatcher::{Dispatch, with_default};

/// The largest answer over UDP to a client without EDNS (RFC 1035 §4.2.1).
const SMALL: u16 = 512;
/// The largest over UDP with it (ruling: M6-Q30), and the size that the answer's OPT names (dns.md
/// §13.2).
const LARGE: u16 = 4096;
/// What an answer leaves of the client's size (dns.md §13).
const SPARE: usize = 8;

/// The largest query. A name may be a chain of pointers, so the time to parse a packet grows with
/// the square of its size (ruling: M6-Q21).
pub(crate) const LARGEST_QUERY: usize = 4096;

/// A query to answer: opcode QUERY, one question of class IN.
#[derive(Debug)]
pub(crate) struct Asked {
    pub id: u16,
    pub rd: bool,
    pub query: Query,
    /// The size its OPT names; `None` without one.
    pub edns: Option<u16>,
    pub tcp: bool,
}

impl Asked {
    /// Bytes of the largest answer (dns.md §13).
    pub(crate) fn room(&self) -> usize {
        let size = if self.tcp {
            u16::MAX
        } else {
            self.edns.unwrap_or(SMALL).clamp(SMALL, LARGE)
        };
        usize::from(size) - SPARE
    }

    /// Bytes of the largest answer of one record, which may leave nothing (dns.md §13.1; ruling:
    /// M6-Q30).
    pub(crate) fn room_of_one(&self) -> usize {
        usize::from(if self.tcp { u16::MAX } else { LARGE })
    }

    /// Whether the number of answers is limited (dns.md §13).
    pub(crate) fn is_small(&self) -> bool {
        !self.tcp && self.edns.is_none_or(|size| size <= SMALL)
    }
}

/// What a packet is (ruling: M6-Q13).
#[derive(Debug)]
pub(crate) enum Read {
    Asked(Asked),
    /// The reply to one that is not looked up.
    Refuse(Message),
    /// No reply.
    Ignore,
}

/// Reads a packet, the header first: a reply never gets one, so two servers cannot answer each
/// other for ever.
pub(crate) fn read(packet: &[u8], tcp: bool) -> Read {
    // RFC 1035 §4.1.1: ID, then QR, opcode (4 bits), AA, TC, RD.
    let Some(&[id_high, id_low, flags, ..]) = packet.first_chunk::<12>() else {
        return Read::Ignore;
    };
    if flags & 0x80 != 0 {
        return Read::Ignore;
    }
    let id = u16::from_be_bytes([id_high, id_low]);
    let rd = flags & 1 != 0;
    let op = OpCode::from_u8(flags >> 3 & 0xf);
    let refuse = |code| {
        let mut m = Message::error_msg(id, op, code);
        m.metadata.recursion_desired = rd;
        m
    };
    if op != OpCode::Query {
        return Read::Refuse(refuse(ResponseCode::NotImp));
    }
    if packet.len() > LARGEST_QUERY {
        return Read::Refuse(refuse(ResponseCode::FormErr));
    }
    // hickory-proto writes bytes of a bad OPT to the log, at `warn`.
    let message = with_default(&Dispatch::none(), || Message::from_vec(packet));
    let Ok((Ok([query]), edns)) = message.map(|m| (<[Query; 1]>::try_from(m.queries), m.edns))
    else {
        return Read::Refuse(refuse(ResponseCode::FormErr));
    };
    // RFC 6891 §6.1.3
    let code = if edns.as_ref().is_some_and(|e| e.version() > 0) {
        ResponseCode::BADVERS
    } else if query.query_class != DNSClass::IN {
        ResponseCode::Refused
    } else {
        return Read::Asked(Asked {
            id,
            rd,
            query,
            edns: edns.map(|e| e.max_payload()),
            tcp,
        });
    };
    let mut m = refuse(code);
    m.queries.push(query);
    m.edns = edns.map(|_| opt());
    if let (ResponseCode::BADVERS, Some(edns)) = (code, &mut m.edns) {
        edns.set_rcode_high(code.high());
    }
    Read::Refuse(m)
}

/// The OPT of every reply to a query that had one (dns.md §2).
pub(crate) fn opt() -> Edns {
    let mut edns = Edns::new();
    edns.set_max_payload(LARGE);
    edns
}

/// The records of an answer, an authority and an additional section.
pub(crate) type Sections<'a> = [Vec<&'a Record>; 3];

/// The bytes of a message; names point back to earlier ones with `compress`. `None` for more than
/// a message can have.
pub(crate) fn encode(m: &Message, compress: bool) -> Option<Vec<u8>> {
    let sections = [&m.answers, &m.authorities, &m.additionals].map(|s| s.iter().collect());
    write(m, &sections, compress, usize::from(u16::MAX))
}

/// The bytes of `m` with these records in place of its own; `None` for more than `most`, and that
/// without writing them all.
///
/// Not hickory-proto's encoder, which looks for an earlier name among the first few alone: the sizes
/// of dns.md §13 are those of answers that point to any.
pub(crate) fn write(
    m: &Message,
    sections: &Sections<'_>,
    compress: bool,
    most: usize,
) -> Option<Vec<u8>> {
    let opt = m.edns.as_ref().map(Record::from);
    let [answers, authorities, additionals] = sections;
    let len = |records: usize| u16::try_from(records).ok();
    let counts = HeaderCounts {
        queries: len(m.queries.len())?,
        answers: len(answers.len())?,
        authorities: len(authorities.len())?,
        additionals: len(additionals.len() + usize::from(opt.is_some()))?,
    };
    let metadata = m.metadata;
    let mut out = Writer {
        bytes: Header { metadata, counts }.to_bytes().ok()?,
        names: compress.then(HashMap::new),
    };
    for query in &m.queries {
        out.name(&query.name, false);
        out.u16(query.query_type.into());
        out.u16(query.query_class.into());
    }
    for record in sections.iter().flatten().copied().chain(&opt) {
        out.record(record)?;
        if out.bytes.len() > most {
            return None;
        }
    }
    (out.bytes.len() <= most).then_some(out.bytes)
}

struct Writer {
    bytes: Vec<u8>,
    /// Where a name begins that a later one can point to; `None` without compression.
    names: Option<HashMap<Vec<u8>, u16>>,
}

impl Writer {
    fn u16(&mut self, n: u16) {
        self.bytes.extend(n.to_be_bytes());
    }

    /// RFC 1035 §4.1.4; `whole` for one that points to no other (RFC 2782).
    fn name(&mut self, name: &Name, whole: bool) {
        let mut rest = Vec::with_capacity(name.len());
        for label in name {
            // A label has 63 bytes at most.
            rest.push(u8::try_from(label.len()).unwrap_or_default());
            rest.extend(label);
        }
        let mut rest = &rest[..];
        while let Some(&len) = rest.first() {
            if let Some(names) = &mut self.names {
                match names.get(rest) {
                    Some(at) if !whole => {
                        let pointer = 0xc000 | *at;
                        return self.u16(pointer);
                    }
                    Some(_) => {}
                    // A pointer has 14 bits.
                    None => {
                        let at = u16::try_from(self.bytes.len()).ok();
                        if let Some(at) = at.filter(|at| *at < 1 << 14) {
                            names.insert(rest.to_vec(), at);
                        }
                    }
                }
            }
            let (label, after) = rest.split_at(usize::from(len) + 1);
            self.bytes.extend(label);
            rest = after;
        }
        self.bytes.push(0);
    }

    /// `None` for data that is too long (RFC 1035 §4.1.3).
    fn record(&mut self, r: &Record) -> Option<()> {
        self.name(&r.name, false);
        self.u16(r.record_type().into());
        self.u16(r.dns_class.into());
        self.bytes.extend(r.ttl.to_be_bytes());
        let at = self.bytes.len();
        self.u16(0);
        match &r.data {
            RData::CNAME(name) => self.name(name, false),
            RData::NS(name) => self.name(name, false),
            RData::PTR(name) => self.name(name, false),
            RData::SRV(srv) => {
                for n in [srv.priority, srv.weight, srv.port] {
                    self.u16(n);
                }
                self.name(&srv.target, true);
            }
            RData::SOA(soa) => {
                self.name(&soa.mname, false);
                self.name(&soa.rname, false);
                self.bytes.extend(soa.serial.to_be_bytes());
                for n in [soa.refresh, soa.retry, soa.expire] {
                    self.bytes.extend(n.to_be_bytes());
                }
                self.bytes.extend(soa.minimum.to_be_bytes());
            }
            // Those have no name.
            data => self.bytes.extend(data.to_bytes().ok()?),
        }
        let len = u16::try_from(self.bytes.len() - at - 2).ok()?;
        self.bytes
            .get_mut(at..at + 2)?
            .copy_from_slice(&len.to_be_bytes());
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use hickory_proto::op::MessageType;

    use super::*;

    const QUERY: [u8; 2] = [0x01, 0x00];
    /// `web.consul A IN`
    const QUESTION: &[u8] = b"\x03web\x06consul\x00\x00\x01\x00\x01";

    /// The header with ID 0x1234, and what follows it.
    fn packet(flags: [u8; 2], counts: [u8; 4], rest: &[&[u8]]) -> Vec<u8> {
        let [qd, an, ns, ar] = counts;
        let mut p = vec![0x12, 0x34, flags[0], flags[1], 0, qd, 0, an, 0, ns, 0, ar];
        p.extend(rest.concat());
        p
    }

    /// RFC 6891 §6.1.2
    fn opt_record(size: u16, version: u8, data: &[u8]) -> Vec<u8> {
        let [high, low] = size.to_be_bytes();
        let len = u8::try_from(data.len()).unwrap();
        let mut o = vec![0, 0, 41, high, low, 0, version, 0, 0, 0, len];
        o.extend(data);
        o
    }

    fn asked(packet: &[u8], tcp: bool) -> Asked {
        match read(packet, tcp) {
            Read::Asked(a) => a,
            other => panic!("{other:?}"),
        }
    }

    fn refused(packet: &[u8]) -> Message {
        match read(packet, false) {
            Read::Refuse(m) => m,
            other => panic!("{other:?}"),
        }
    }

    // req: DNS-004
    #[test]
    fn a_query_is_read() {
        let a = asked(&packet(QUERY, [1, 0, 0, 0], &[QUESTION]), true);
        assert_eq!((a.id, a.rd, a.edns, a.tcp), (0x1234, true, None, true));
        assert_eq!(a.query.to_string(), "web.consul. IN A");
        assert!(!asked(&packet([0, 0], [1, 0, 0, 0], &[QUESTION]), false).rd);
        // Records in a query are not looked at: here an A as answer.
        let record = b"\xc0\x0c\x00\x01\x00\x01\x00\x00\x00\x00\x00\x04\x0a\x00\x00\x01";
        asked(&packet(QUERY, [1, 1, 0, 0], &[QUESTION, record]), false);
    }

    // req: SEC-007
    #[test]
    fn no_query_no_reply() {
        let whole = packet(QUERY, [1, 0, 0, 0], &[QUESTION]);
        let reply = packet([0x81, 0], [1, 0, 0, 0], &[QUESTION]);
        // An opcode that is refused, but in a reply.
        let update = packet([0xa8, 0], [0, 0, 0, 0], &[]);
        for p in [&[], &whole[..11], &reply, &update] {
            assert!(matches!(read(p, false), Read::Ignore), "{p:?}");
        }
    }

    // req: DNS-004, SEC-007
    #[test]
    fn refusals() {
        // ruling: M6-Q13, M6-Q12
        let chaos = b"\x03web\x06consul\x00\x00\x01\x00\x03";
        let (opt_0, opt_1) = (opt_record(1232, 0, b""), opt_record(1232, 1, b""));
        let one = [1, 0, 0, 0];
        let with_opt = [1, 0, 0, 1];
        let table = [
            ("update", packet([0x29, 0], one, &[QUESTION]), 4, false),
            ("opcode 15", packet([0x79, 0], one, &[QUESTION]), 4, false),
            ("none", packet(QUERY, [0; 4], &[]), 1, false),
            (
                "two",
                packet(QUERY, [2, 0, 0, 0], &[QUESTION, QUESTION]),
                1,
                false,
            ),
            ("cut", packet(QUERY, one, &[&QUESTION[..9]]), 1, false),
            (
                "two OPT",
                packet(QUERY, [1, 0, 0, 2], &[QUESTION, &opt_0, &opt_0]),
                1,
                false,
            ),
            ("chaos", packet(QUERY, one, &[chaos]), 5, false),
            (
                "chaos, OPT",
                packet(QUERY, with_opt, &[chaos, &opt_0]),
                5,
                true,
            ),
            (
                "version 1",
                packet(QUERY, with_opt, &[QUESTION, &opt_1]),
                16,
                true,
            ),
        ];
        for (what, p, code, opt) in table {
            let m = refused(&p);
            let bytes = encode(&m, true).unwrap();
            assert!(bytes.len() <= p.len() + 11, "{what}");
            let m = Message::from_vec(&bytes).unwrap();
            let md = &m.metadata;
            assert_eq!(u16::from(md.response_code), code, "{what}");
            assert_eq!(
                (md.id, md.message_type, md.recursion_desired),
                (0x1234, MessageType::Response, true),
                "{what}"
            );
            assert_eq!(u8::from(md.op_code), p[2] >> 3, "{what}");
            assert!(!md.authoritative && !md.recursion_available, "{what}");
            assert_eq!(m.all_sections().count(), 0, "{what}");
            assert_eq!(m.edns.map(|e| (e.max_payload(), e.version())), {
                opt.then_some((4096, 0))
            });
        }
        let without_rd = packet([0x28, 0], one, &[QUESTION]);
        assert!(!refused(&without_rd).metadata.recursion_desired);
    }

    // req: SEC-007
    #[test]
    fn compression_loops_end() {
        let names: [&[u8]; 4] = [
            b"\xc0\x0c",         // to itself
            b"\xc0\x0e\xc0\x0c", // two, to each other
            b"\xc0\x12",         // forward
            b"\x01a\xc0\x0c",    // to the label before it
        ];
        for name in names {
            let p = packet(QUERY, [1, 0, 0, 0], &[name, b"\x00\x01\x00\x01\x00"]);
            assert_eq!(refused(&p).metadata.response_code, ResponseCode::FormErr);
        }
    }

    // req: SEC-007
    #[test]
    fn a_large_packet_is_not_parsed() {
        // One name of pointers, each to the one before, and records whose name is its end.
        let mut chain = packet(QUERY, [1, 1, 0, 0], &[QUESTION, b"\0\0\x0a\0\x01\0\0\0\0"]);
        chain.extend(16000_u16.to_be_bytes());
        let mut last = 12;
        for _ in 0..8000 {
            let at = u16::try_from(chain.len()).unwrap();
            chain.extend((0xc000_u16 | last).to_be_bytes());
            last = at;
        }
        while chain.len() < 65000 {
            chain.extend((0xc000_u16 | last).to_be_bytes());
            chain.extend(b"\0\x0a\0\x01\0\0\0\0\0\x01-");
            chain[7] = chain[7].wrapping_add(1);
            chain[6] += u8::from(chain[7] == 0);
        }
        // Good queries of 4096 and 4097 bytes, filled with one record.
        let filled = |size: usize| {
            let mut p = packet(QUERY, [1, 1, 0, 0], &[QUESTION, b"\0\0\x0a\0\x01\0\0\0\0"]);
            let rest = size - p.len() - 2;
            p.extend(u16::try_from(rest).unwrap().to_be_bytes());
            p.resize(size, 0);
            p
        };
        for tcp in [false, true] {
            asked(&filled(4096), tcp);
            for p in [&chain, &filled(4097)] {
                let Read::Refuse(m) = read(p, tcp) else {
                    panic!("{} bytes are read", p.len());
                };
                assert_eq!(m.metadata.response_code, ResponseCode::FormErr);
            }
        }
    }

    // req: DNS-004, SEC-007
    #[test]
    fn sizes() {
        let ask = |size: Option<u16>, tcp| match size {
            None => asked(&packet(QUERY, [1, 0, 0, 0], &[QUESTION]), tcp),
            Some(size) => {
                let opt = opt_record(size, 0, b"");
                asked(&packet(QUERY, [1, 0, 0, 1], &[QUESTION, &opt]), tcp)
            }
        };
        let table = [
            // dns.md §13
            (None, 504),
            (Some(0), 504),
            (Some(100), 504),
            (Some(512), 504),
            (Some(513), 505),
            (Some(1232), 1224),
            (Some(4096), 4088),
            // ruling: M6-Q30
            (Some(65535), 4088),
        ];
        for (size, room) in table {
            let a = ask(size, false);
            assert_eq!((a.room(), a.is_small()), (room, room == 504), "{size:?}");
            let a = ask(size, true);
            assert_eq!((a.room(), a.is_small()), (65527, false), "{size:?}");
            assert_eq!(a.edns.is_some(), size.is_some());
        }
    }

    // req: SEC-007
    #[test]
    fn a_bad_option_is_not_logged() {
        #[derive(Clone, Default)]
        struct Log(Arc<Mutex<Vec<u8>>>);
        impl Write for Log {
            fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend(line);
                Ok(line.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // An option of 5 bytes, of which one is there.
        let opt = opt_record(1232, 0, b"\xfd\xe9\x00\x05s");
        let p = packet(QUERY, [1, 0, 0, 1], &[QUESTION, &opt]);
        let log = Log::default();
        let out = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || out.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            Message::from_vec(&p).unwrap();
            let line = std::mem::take(&mut *log.0.lock().unwrap());
            assert_ne!(line, b"", "what hickory-proto logs is seen here");
            read(&p, false);
            assert_eq!(*log.0.lock().unwrap(), b"");
        });
    }

    // req: DNS-003
    #[test]
    fn names_are_compressed_on_demand() {
        let mut m = Message::response(1, OpCode::Query);
        let query = asked(&packet(QUERY, [1, 0, 0, 0], &[QUESTION]), false).query;
        m.queries = vec![query.clone(), query];
        let short = encode(&m, true).unwrap();
        let long = encode(&m, false).unwrap();
        // The second name is a pointer of 2 bytes in place of its 12.
        assert_eq!((short.len(), long.len()), (12 + 16 + 6, 12 + 2 * 16));
        assert_eq!(
            Message::from_vec(&short).unwrap().queries,
            Message::from_vec(&long).unwrap().queries
        );
    }
}
