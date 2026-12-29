//! Bytes to a query, and a message to bytes. No byte that a client sends can end the process, and
//! none of them is logged.

use std::collections::HashMap;

use hickory_proto::op::{Edns, Header, HeaderCounts, Message, OpCode, Query, ResponseCode};
use hickory_proto::rr::rdata::{A, CNAME};
use hickory_proto::rr::{DNSClass, Name, RData, Record, RecordType};
use hickory_proto::serialize::binary::{BinDecodable, BinDecoder, BinEncodable, DecodeError};

/// The largest answer over UDP to a client without EDNS (RFC 1035 §4.2.1).
const SMALL: u16 = 512;
/// The largest over UDP with it (ruling: M6-Q30), and the size that the answer's OPT names (dns.md
/// §13.2).
const LARGE: u16 = 4096;
/// What an answer leaves of the client's size (dns.md §13).
const SPARE: usize = 8;

/// The largest query. A name may be a chain of pointers, so the time to parse a packet grows with
/// the square of its size (rulings: M6-Q21, Q32).
pub(crate) const LARGEST_QUERY: usize = 4096;
/// The largest over UDP, where a sender costs nothing: a question has some 270 bytes at most, so
/// there is room for EDNS options (unsu value; ruling: M6-Q32).
pub(crate) const LARGEST_UDP_QUERY: usize = 1232;

/// A query to answer: opcode QUERY and one question, of whatever class (dns.md §14).
#[derive(Debug, Clone)]
#[expect(clippy::struct_excessive_bools, reason = "independent facts")]
pub(crate) struct Asked {
    pub id: u16,
    pub rd: bool,
    pub cd: bool,
    pub query: Query,
    /// The size its OPT names; `None` without one.
    pub edns: Option<u16>,
    /// DO in its OPT (RFC 3225).
    pub dnssec_ok: bool,
    pub tcp: bool,
}

/// Bytes of the largest answer over UDP to a client with this size in its OPT (dns.md §13; ruling:
/// M6-Q30).
pub(crate) fn udp_size(edns: Option<u16>) -> u16 {
    edns.unwrap_or(SMALL).clamp(SMALL, LARGE)
}

impl Asked {
    /// Bytes of the largest answer (dns.md §13).
    pub(crate) fn room(&self) -> usize {
        let size = if self.tcp {
            u16::MAX
        } else {
            udp_size(self.edns)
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

/// What a packet is (dns.md §14).
#[derive(Debug)]
pub(crate) enum Read {
    Asked(Asked),
    /// The reply to one that is not looked up.
    Refuse(Message),
    /// No reply.
    Ignore,
}

/// Reads a packet, the header first: a reply never gets one, so two servers cannot answer each
/// other for ever (dns.md §14).
pub(crate) fn read(packet: &[u8], tcp: bool) -> Read {
    // RFC 1035 §4.1.1: ID, then QR, opcode (4 bits), AA, TC, RD; RA, Z, AD, CD, RCODE; four counts.
    let Some((&header, rest)) = packet.split_first_chunk::<12>() else {
        return Read::Ignore;
    };
    let [id_high, id_low, flags, more, q_high, q_low, ..] = header;
    if flags & 0x80 != 0 {
        return Read::Ignore;
    }
    let id = u16::from_be_bytes([id_high, id_low]);
    let rd = flags & 1 != 0;
    let op = OpCode::from_u8(flags >> 3 & 0xf);
    let refuse = |code, query| {
        let mut m = Message::error_msg(id, op, code);
        m.metadata.recursion_desired = rd;
        m.queries = Vec::from_iter(query);
        Read::Refuse(m)
    };
    // ruling: M6-Q32: opcode 4 too.
    if op != OpCode::Query {
        return refuse(ResponseCode::NotImp, None);
    }
    let largest = if tcp {
        LARGEST_QUERY
    } else {
        LARGEST_UDP_QUERY
    };
    if packet.len() > largest || [q_high, q_low] != [0, 1] {
        return refuse(ResponseCode::FormErr, None);
    }
    if rest.is_empty() {
        return refuse(ResponseCode::Refused, None);
    }
    let mut decoder = BinDecoder::new(packet);
    let question = decoder.read_slice(12).and_then(|_| question(&mut decoder));
    let Ok(query) = question else {
        return refuse(ResponseCode::FormErr, None);
    };
    match client_opt(&header, &mut decoder) {
        Ok(opt) => Read::Asked(Asked {
            id,
            rd,
            cd: more & 0x10 != 0,
            query,
            edns: opt.map(|(size, _)| size),
            dnssec_ok: opt.is_some_and(|(_, dnssec_ok)| dnssec_ok),
            tcp,
        }),
        Err(_) => refuse(ResponseCode::FormErr, Some(query)),
    }
}

fn number(decoder: &mut BinDecoder<'_>) -> Result<u16, DecodeError> {
    // Any number is one.
    Ok(decoder.read_u16()?.unverified())
}

/// One that ends after its name has type 0 and class 0 (dns.md §14).
pub(crate) fn question(decoder: &mut BinDecoder<'_>) -> Result<Query, DecodeError> {
    let name = Name::read(decoder)?;
    let (kind, class) = if decoder.is_empty() {
        (0, 0)
    } else {
        (number(decoder)?, number(decoder)?)
    };
    let mut query = Query::query(name, RecordType::from(kind));
    query.set_query_class(class.into());
    Ok(query)
}

/// The size and DO in the OPT of the additional section, if there is one: nothing else in the records
/// matters, not even that there are as many as `header` says (dns.md §13.2, §14).
fn client_opt(
    header: &[u8; 12],
    decoder: &mut BinDecoder<'_>,
) -> Result<Option<(u16, bool)>, DecodeError> {
    let [.., a1, a0, n1, n0, r1, r0] = *header;
    let [answers, authorities, additionals] =
        [[a1, a0], [n1, n0], [r1, r0]].map(|n| u32::from(u16::from_be_bytes(n)));
    let before = answers + authorities;
    let mut opt = None;
    for i in 0..before + additionals {
        if decoder.is_empty() {
            break;
        }
        Name::read(decoder)?;
        let (kind, class) = (number(decoder)?, number(decoder)?);
        // The TTL. RFC 6891 §6.1.3: code, version, and flags that begin with DO.
        number(decoder)?;
        let flags = number(decoder)?;
        let len = usize::from(number(decoder)?);
        let data = decoder.read_slice(len)?.unverified();
        if i >= before && RecordType::from(kind) == RecordType::OPT {
            // RFC 6891 §6.1.2
            let mut options = BinDecoder::new(data);
            while !options.is_empty() {
                number(&mut options)?;
                let len = usize::from(number(&mut options)?);
                options.read_slice(len)?;
            }
            opt = Some((class, flags & 0x8000 != 0));
        }
    }
    Ok(opt)
}

/// The A and CNAME records of class IN in the answers of `reply`. By hand: where a stranger's packet
/// has a bad OPT, in whatever section, hickory-proto logs its bytes at `warn` (ruling: REC-Q12).
/// None if one of them has another length than it says.
pub(crate) fn answers(reply: &[u8]) -> Result<Vec<Record>, DecodeError> {
    let mut decoder = BinDecoder::new(reply);
    // RFC 1035 §4.1.1
    decoder.read_slice(4)?;
    let (questions, answers) = (number(&mut decoder)?, number(&mut decoder)?);
    decoder.read_slice(4)?;
    for _ in 0..questions {
        question(&mut decoder)?;
    }
    let mut records = Vec::new();
    for _ in 0..answers {
        let name = Name::read(&mut decoder)?;
        let (kind, class) = (number(&mut decoder)?, number(&mut decoder)?);
        // Any number is one.
        let ttl = decoder.read_u32()?.unverified();
        let len = usize::from(number(&mut decoder)?);
        let start = decoder.index();
        let data = match (RecordType::from(kind), DNSClass::from(class)) {
            (RecordType::A, DNSClass::IN) => RData::A(A::read(&mut decoder)?),
            (RecordType::CNAME, DNSClass::IN) => RData::CNAME(CNAME(Name::read(&mut decoder)?)),
            _ => {
                decoder.read_slice(len)?;
                continue;
            }
        };
        if decoder.index() - start != len {
            return Ok(Vec::new());
        }
        records.push(Record::from_rdata(name, ttl, data));
    }
    Ok(records)
}

/// A question as it stands in a packet, its name without a pointer.
pub(crate) fn question_bytes(query: &Query) -> Vec<u8> {
    let mut out = Writer {
        bytes: Vec::new(),
        names: None,
    };
    out.question(query);
    out.bytes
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
        out.question(query);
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

    fn question(&mut self, query: &Query) {
        self.name(&query.name, false);
        self.u16(query.query_type.into());
        self.u16(query.query_class.into());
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
pub(crate) mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use hickory_proto::op::MessageType;
    use hickory_proto::rr::rdata::TXT;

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
    pub(crate) fn opt_record(size: u16, version: u8, data: &[u8]) -> Vec<u8> {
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
    fn a_pointer_has_14_bits() {
        // RFC 1035 §4.1.4
        for (at, pointed) in [(0x3fff, true), (0x4000, false)] {
            let name = |s| Name::from_ascii(s).unwrap();
            // The header takes 12 bytes; the root and its record 11, and each string 1.
            let mut texts = vec![vec![0_u8; 255]; 63];
            texts.push(vec![0; at - 12 - 11 - 63 * 256 - 1]);
            let texts = TXT::try_new(texts.iter().map(|t| &**t)).unwrap();
            let mut m = Message::response(1, OpCode::Query);
            m.answers
                .push(Record::from_rdata(Name::root(), 0, RData::TXT(texts)));
            for _ in 0..2 {
                let data = RData::from(std::net::IpAddr::from([10, 0, 0, 1]));
                m.answers.push(Record::from_rdata(name("abc."), 0, data));
            }
            let bytes = encode(&m, true).unwrap();
            assert_eq!(&bytes[at..at + 5], b"\x03abc\0");
            let second = if pointed { 2 } else { 5 };
            assert_eq!(bytes.len(), at + 5 + second + 2 * 14);
            assert_eq!(Message::from_vec(&bytes).unwrap().answers, m.answers);
        }
    }

    // req: DNS-004
    #[test]
    fn a_query_is_read() {
        let a = asked(&packet(QUERY, [1, 0, 0, 0], &[QUESTION]), true);
        assert_eq!((a.id, a.rd, a.edns, a.tcp), (0x1234, true, None, true));
        assert_eq!(a.query.to_string(), "web.consul. IN A");
        let a = asked(&packet([0, 0x10], [1, 0, 0, 0], &[QUESTION]), false);
        assert!(!a.rd && a.cd);
        // Records in a query are not looked at: here an A as answer.
        let record = b"\xc0\x0c\x00\x01\x00\x01\x00\x00\x00\x00\x00\x04\x0a\x00\x00\x01";
        asked(&packet(QUERY, [1, 1, 0, 0], &[QUESTION, record]), false);
        // dns.md §14: any OPT of the additional section, and none of another.
        let (one, two) = (
            opt_record(1232, 1, b""),
            opt_record(700, 0, b"\0\x03\0\x01a"),
        );
        for (counts, size) in [
            ([1, 0, 0, 2], Some(700)),
            ([1, 0, 1, 1], Some(700)),
            ([1, 1, 1, 0], None),
        ] {
            let p = packet(QUERY, counts, &[QUESTION, &one, &two]);
            assert_eq!(asked(&p, false).edns, size);
        }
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
        // dns.md §14; more in `tests/m6.rs`.
        let opt = opt_record(1232, 0, b"");
        let cut = opt_record(1232, 0, b"\0\x03\0\x05a");
        let record = b"\x01x\0\0\x01\0\x01\0\0\0\x05\0\x04abcd";
        let one = [1, 0, 0, 0];
        let table = [
            ("update", packet([0x29, 0], one, &[QUESTION]), 4, 0),
            // ruling: M6-Q32
            ("notify", packet([0x21, 0], one, &[QUESTION]), 4, 0),
            ("opcode 15", packet([0x79, 0], one, &[QUESTION]), 4, 0),
            ("none", packet(QUERY, [0; 4], &[]), 1, 0),
            ("two", packet(QUERY, [2, 0, 0, 0], &[QUESTION; 2]), 1, 0),
            ("not there", packet(QUERY, one, &[]), 5, 0),
            ("cut", packet(QUERY, one, &[&QUESTION[..9]]), 1, 0),
            ("type cut", packet(QUERY, one, &[&QUESTION[..13]]), 1, 0),
            ("no class", packet(QUERY, one, &[&QUESTION[..14]]), 1, 0),
            (
                "option cut",
                packet(QUERY, [1, 0, 0, 1], &[QUESTION, &cut]),
                1,
                1,
            ),
            (
                "name cut",
                packet(QUERY, [1, 0, 0, 2], &[QUESTION, &opt, &record[..1]]),
                1,
                1,
            ),
            (
                "record cut",
                packet(QUERY, [1, 1, 0, 0], &[QUESTION, &record[..14]]),
                1,
                1,
            ),
            (
                "data cut",
                packet(QUERY, [1, 0, 1, 0], &[QUESTION, &record[..16]]),
                1,
                1,
            ),
        ];
        for (what, p, code, questions) in table {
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
            assert_eq!(
                (m.queries.len(), m.all_sections().count()),
                (questions, 0),
                "{what}"
            );
            assert_eq!(m.edns, None, "{what}");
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
        // Good queries of the largest size and of a byte more, filled with one record.
        let filled = |size: usize| {
            let mut p = packet(QUERY, [1, 1, 0, 0], &[QUESTION, b"\0\0\x0a\0\x01\0\0\0\0"]);
            let rest = size - p.len() - 2;
            p.extend(u16::try_from(rest).unwrap().to_be_bytes());
            p.resize(size, 0);
            p
        };
        // ruling: M6-Q32
        for (tcp, largest) in [(false, 1232), (true, 4096)] {
            asked(&filled(largest), tcp);
            for p in [&chain, &filled(largest + 1)] {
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

    /// What `run` logs at the default level.
    pub(crate) fn logged(run: &dyn Fn()) -> String {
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
        let log = Log::default();
        let out = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || out.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, run);
        let bytes = log.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    // req: DNSS-003, SEC-007, ARC-6
    #[test]
    fn an_answer_of_another_length_is_none() {
        let address = |len, data: &[u8]| {
            let head = b"\0\0\x01\0\x01\0\0\0\x4d\0";
            let p = packet([0x81, 0x80], [0, 1, 0, 0], &[head, &[len], data]);
            answers(&p).unwrap_or_default()
        };
        let read = address(4, &[10, 60, 0, 1]);
        assert_eq!(read.len(), 1);
        assert_eq!(
            (read[0].ttl, read[0].data.to_string()),
            (77, "10.60.0.1".into())
        );
        for len in [0, 3, 5] {
            assert_eq!(address(len, &[10, 60, 0, 1, 0]), [], "{len}");
        }
    }

    // req: SEC-007
    #[test]
    fn a_bad_option_is_not_logged() {
        // hickory-proto does that. An option of 5 bytes, of which one is there.
        let opt = opt_record(1232, 0, b"\xfd\xe9\x00\x05s");
        let p = packet(QUERY, [1, 0, 0, 1], &[QUESTION, &opt]);
        let line = logged(&|| drop(Message::from_vec(&p)));
        assert_ne!(line, "", "what hickory-proto logs is seen here");
        assert_eq!(logged(&|| drop(read(&p, false))), "");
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
