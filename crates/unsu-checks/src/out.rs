//! What a check says: the end of an output, and texts without a password.

use std::collections::VecDeque;
use std::io;

/// The most bytes of a text that a target chose, but for an output.
const SHORT_MAX: usize = 512;

/// Keeps the last bytes of an output, however much comes.
pub(crate) struct Tail {
    max: usize,
    kept: VecDeque<u8>,
    total: u64,
}

impl Tail {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            max,
            kept: VecDeque::new(),
            total: 0,
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        self.total += bytes.len() as u64;
        let bytes = bytes.get(bytes.len().saturating_sub(self.max)..);
        let bytes = bytes.unwrap_or_default();
        let too_many = (self.kept.len() + bytes.len()).saturating_sub(self.max);
        self.kept.drain(..too_many);
        self.kept.extend(bytes);
    }

    /// How many bytes came.
    pub(crate) fn total(&self) -> u64 {
        self.total
    }

    /// The last bytes as a text of at most as many. A character that was cut in front is left out; what
    /// is no UTF-8 is U+FFFD.
    pub(crate) fn finish(mut self) -> String {
        let is_cut = self.total > self.kept.len() as u64;
        let bytes = self.kept.make_contiguous();
        let rest = bytes.iter().take(3).take_while(|b| **b & 0xc0 == 0x80);
        let bytes = bytes.get(if is_cut { rest.count() } else { 0 }..);
        let text = String::from_utf8_lossy(bytes.unwrap_or_default());
        // U+FFFD takes more than the byte that it stands for.
        let mut from = text.len().saturating_sub(self.max);
        while !text.is_char_boundary(from) {
            from += 1;
        }
        text.get(from..).unwrap_or_default().to_owned()
    }
}

/// The beginning of `text`, which a target chose.
pub(crate) fn short(text: &str) -> &str {
    text.get(..text.floor_char_boundary(SHORT_MAX))
        .unwrap_or_default()
}

/// What the system says of `e`, in the words of the recording: `connection refused`.
pub(crate) fn system(e: &io::Error) -> String {
    if e.kind() == io::ErrorKind::ConnectionReset {
        // h2 keeps the kind alone.
        return "connection reset by peer".to_owned();
    }
    let text = e.to_string();
    let text = text.split(" (os error ").next().unwrap_or_default();
    let mut chars = text.chars();
    let first = chars.next().map(|c| c.to_ascii_lowercase());
    first.into_iter().chain(chars).collect()
}

/// `url` with `***` for its password, and for a user that stands alone: it can be a token (ruling M11-Q12). Of
/// one that `is_good` for nothing nobody knows where its password ends, so more than that can be gone.
pub(crate) fn masked(url: &str, is_good: bool) -> String {
    let start = url.find("://").map_or(0, |i| i + 3);
    let (scheme, rest) = url.split_at_checked(start).unwrap_or((url, ""));
    let end = if is_good && !hides_a_password(url) {
        rest.find(['/', '?', '#']).unwrap_or(rest.len())
    } else {
        rest.len()
    };
    let (authority, path) = rest.split_at_checked(end).unwrap_or((rest, ""));
    let Some((user, host)) = authority.rsplit_once('@') else {
        return url.to_owned();
    };
    match user.split_once(':') {
        Some((user, _)) => format!("{scheme}{user}:***@{host}{path}"),
        None => format!("{scheme}***@{host}{path}"),
    }
}

/// Whether `url` can have been meant otherwise: in `http://me:12#x@h/` the port 12 is the start of a password
/// whose `#` is not encoded.
pub(crate) fn hides_a_password(url: &str) -> bool {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, path) = rest.split_at_checked(end).unwrap_or((rest, ""));
    let port = authority.rsplit(']').next().unwrap_or_default();
    !authority.contains('@') && port.contains(':') && path.contains('@')
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn tail(max: usize, parts: &[&[u8]]) -> String {
        let mut tail = Tail::new(max);
        for part in parts {
            tail.push(part);
        }
        tail.finish()
    }

    // req: CHK-001 (checks.md §3.2, ruling M11-Q13)
    #[test]
    fn the_last_bytes_of_an_output() {
        assert_eq!(tail(4, &[]), "");
        assert_eq!(tail(4, &[b"abcd"]), "abcd");
        assert_eq!(tail(4, &[b"ab", b"cde"]), "bcde");
        assert_eq!(tail(4, &[b"ab", b"0123456789"]), "6789");
        // Inside a character of two, three and four bytes.
        assert_eq!(tail(3, &["\u{e4}bc".as_bytes()]), "bc");
        assert_eq!(tail(4, &["\u{20ac}\u{20ac}".as_bytes()]), "\u{20ac}");
        assert_eq!(tail(5, &["\u{1f600}bc".as_bytes()]), "bc");
        // What was not cut stays.
        assert_eq!(tail(9, &[b"\x80a\xff"]), "\u{fffd}a\u{fffd}");
        // Never more than was asked for.
        assert_eq!(tail(4, &[b"\xff\xff\xffa"]), "\u{fffd}a");
    }

    proptest! {
        // req: CHK-001
        #[test]
        fn a_tail_is_the_end_of_the_whole(
            parts in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..20), 0..10),
            max in 1_usize..40,
        ) {
            let mut tail = Tail::new(max);
            for part in &parts {
                tail.push(part);
                prop_assert!(tail.kept.len() <= max);
            }
            let whole = parts.concat();
            prop_assert_eq!(tail.total(), whole.len() as u64);
            prop_assert_eq!(&*tail.kept.make_contiguous(), &whole[whole.len().saturating_sub(max)..]);
            prop_assert!(tail.finish().len() <= max);
        }
    }

    // req: CHK-001 (ruling M11-Q12)
    #[test]
    fn a_password_is_masked() {
        for (url, good, bad) in [
            ("http://h/x@y:z", "http://h/x@y:z", "http://***@y:z"),
            ("http://[::1]/x@y", "http://[::1]/x@y", "http://[:***@y"),
            ("http://me@h:1/", "http://***@h:1/", "http://***@h:1/"),
            // A password that is not encoded, behind what looks like a port
            ("http://me:12#pw@h/", "http://me:***@h/", "http://me:***@h/"),
            ("http://me:12/pw@h/", "http://me:***@h/", "http://me:***@h/"),
            ("http://me:?pw@h/", "http://me:***@h/", "http://me:***@h/"),
            (
                "http://me:pw@h:1/a:b@c",
                "http://me:***@h:1/a:b@c",
                "http://me:***@c",
            ),
            ("http://me:p@w@h", "http://me:***@h", "http://me:***@h"),
            ("http://:pw@h?q", "http://:***@h?q", "http://:***@h?q"),
            ("me:p/w@h:1/x", "me:***@h:1/x", "me:***@h:1/x"),
        ] {
            assert_eq!(masked(url, true), good);
            assert_eq!(masked(url, false), bad);
        }
    }

    // req: CHK-001
    #[test]
    fn texts_of_the_system_and_of_others() {
        let e = io::Error::from_raw_os_error(111);
        assert_eq!(system(&e), "connection refused");
        assert_eq!(system(&io::Error::other("")), "");
        let e = io::Error::from(io::ErrorKind::ConnectionReset);
        assert_eq!(system(&e), "connection reset by peer");
        let long = "\u{e4}".repeat(300);
        assert_eq!(short(&long), "\u{e4}".repeat(256));
        assert_eq!(short(&format!("a{long}")).len(), 511);
    }
}
