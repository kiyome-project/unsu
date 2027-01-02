//! The patterns of events (`events.md` §2.6) for the crate `regex`. Each agent asks a pattern
//! whether it is meant, and for `exec` that decides where a command runs: so a pattern finds what it
//! finds at Consul, or it is refused.

use std::fmt::Write as _;

use regex::bytes::{Regex, RegexBuilder};
use regex_syntax::ast;

use crate::query::{Folds, MAX_REGEXP_LEN, REGEXP_NEST_LIMIT};

/// Of a compiled pattern; `x{1000}` fits. Each agent decides for itself, so this may change, unlike
/// that of the queries (unsu value).
const SIZE_LIMIT: usize = 256 << 10;

/// Of each automaton that a pattern builds while it searches, for each thread that it searches on. One that
/// needs more is slower and finds the same (unsu value).
const DFA_LIMIT: usize = 65_536;

/// The most repeats, those of groups in groups multiplied (`events.md` §2.6).
const REPEATS_MAX: u32 = 1000;

/// The categories that `\p` takes, in any case. Not `C` and `Cn`: whether code points without a
/// character are in them is not recorded.
const CATEGORIES: &str = "Any ASCII Cc Cf Co L Ll Lm Lo Lt Lu M Mc Me Mn N Nd Nl No P Pc Pd Pe Pf Pi \
    Po Ps S Sc Sk Sm So Z Zl Zp Zs Close_Punctuation Connector_Punctuation Control Currency_Symbol \
    Dash_Punctuation Decimal_Number Enclosing_Mark Final_Punctuation Format Initial_Punctuation \
    Letter Letter_Number Line_Separator Lowercase_Letter Mark Math_Symbol Modifier_Letter \
    Modifier_Symbol Nonspacing_Mark Number Open_Punctuation Other_Letter Other_Number \
    Other_Punctuation Other_Symbol Paragraph_Separator Private_Use Punctuation Separator \
    Space_Separator Spacing_Mark Symbol Titlecase_Letter Uppercase_Letter";

/// The scripts that `\p` takes, in any case. The crate knows more names for each, such as `Grek`.
const SCRIPTS: &str = "Adlam Ahom Anatolian_Hieroglyphs Arabic Armenian Avestan Balinese Bamum \
    Bassa_Vah Batak Bengali Bhaiksuki Bopomofo Brahmi Braille Buginese Buhid Canadian_Aboriginal \
    Carian Caucasian_Albanian Chakma Cham Cherokee Chorasmian Common Coptic Cuneiform Cypriot \
    Cypro_Minoan Cyrillic Deseret Devanagari Dives_Akuru Dogra Duployan Egyptian_Hieroglyphs Elbasan \
    Elymaic Ethiopic Garay Georgian Glagolitic Gothic Grantha Greek Gujarati Gunjala_Gondi Gurmukhi \
    Gurung_Khema Han Hangul Hanifi_Rohingya Hanunoo Hatran Hebrew Hiragana Imperial_Aramaic \
    Inherited Inscriptional_Pahlavi Inscriptional_Parthian Javanese Kaithi Kannada Katakana Kawi \
    Kayah_Li Kharoshthi Khitan_Small_Script Khmer Khojki Khudawadi Kirat_Rai Lao Latin Lepcha Limbu \
    Linear_A Linear_B Lisu Lycian Lydian Mahajani Makasar Malayalam Mandaic Manichaean Marchen \
    Masaram_Gondi Medefaidrin Meetei_Mayek Mende_Kikakui Meroitic_Cursive Meroitic_Hieroglyphs Miao \
    Modi Mongolian Mro Multani Myanmar Nabataean Nag_Mundari Nandinagari New_Tai_Lue Newa Nko Nushu \
    Nyiakeng_Puachue_Hmong Ogham Ol_Chiki Ol_Onal Old_Hungarian Old_Italic Old_North_Arabian \
    Old_Permic Old_Persian Old_Sogdian Old_South_Arabian Old_Turkic Old_Uyghur Oriya Osage Osmanya \
    Pahawh_Hmong Palmyrene Pau_Cin_Hau Phags_Pa Phoenician Psalter_Pahlavi Rejang Runic Samaritan \
    Saurashtra Sharada Shavian Siddham SignWriting Sinhala Sogdian Sora_Sompeng Soyombo Sundanese \
    Sunuwar Syloti_Nagri Syriac Tagalog Tagbanwa Tai_Le Tai_Tham Tai_Viet Takri Tamil Tangsa Tangut \
    Telugu Thaana Thai Tibetan Tifinagh Tirhuta Todhri Toto Tulu_Tigalari Ugaritic Vai Vithkuqi \
    Wancho Warang_Citi Yezidi Yi Zanabazar_Square";

/// The names between `[:` and `:]`, which count in this case only.
const POSIX: &str =
    "alnum alpha ascii blank cntrl digit graph lower print punct space upper word xdigit";

/// `text` as `events.md` §2.6 has it, over bytes: only there has the crate an ASCII `\B`.
///
/// # Errors
/// The recorded text after `error parsing regexp: `, or one of unsu for what is not known or costs
/// too much.
// ruling: M14-Q1
pub fn go_regex(text: &str) -> Result<Regex, String> {
    translate(text).and_then(|(pattern, folds)| build(&pattern, folds))
}

fn build(pattern: &str, folds: bool) -> Result<Regex, String> {
    // unsu texts
    if folds {
        // The build would look up the other case of each set before it knows any size.
        let mut parser = ast::parse::ParserBuilder::new();
        let ast = parser.nest_limit(REGEXP_NEST_LIMIT).build().parse(pattern);
        if ast.is_ok_and(|ast| ast::visit(&ast, Folds::default()).is_err()) {
            return Err("unsu: the pattern has too many wide character classes with (?i)".into());
        }
    }
    let mut builder = RegexBuilder::new(pattern);
    builder.size_limit(SIZE_LIMIT).nest_limit(REGEXP_NEST_LIMIT);
    builder.dfa_size_limit(DFA_LIMIT);
    builder.build().map_err(|e| match e {
        regex::Error::CompiledTooBig(max) => {
            format!("unsu: the pattern compiles to more than {max} bytes")
        }
        _ => "unsu: the pattern is not known or too deeply nested".into(),
    })
}

/// The pattern for the crate, and whether `(?i)` is in it. Whether a `*` takes as little as it can
/// is left out: that changes no answer.
fn translate(text: &str) -> Result<(String, bool), String> {
    let mut reader = Reader {
        text,
        rest: text,
        out: String::with_capacity(2 * text.len()),
        flags: Flags::default(),
        folds: false,
        groups: Vec::new(),
        repeats: 1,
        last: Last::Nothing,
    };
    if text.len() > MAX_REGEXP_LEN {
        // unsu text
        return Err(format!(
            "unsu: the pattern is longer than {MAX_REGEXP_LEN} bytes"
        ));
    }
    reader.read()?;
    Ok((reader.out, reader.folds))
}

fn refused(why: &str, part: &str) -> String {
    format!("error parsing regexp: {why}: `{part}`")
}

/// For what `events.md` §2.6 does not say. // unsu text
fn unknown(why: &str) -> String {
    format!("unsu: {why} is not supported in a pattern")
}

#[derive(Clone, Copy, Default)]
struct Flags {
    i: bool,
    m: bool,
    s: bool,
}

/// What a `*` behind it repeats.
enum Last<'a> {
    Nothing,
    /// Something with so many repeats in it.
    One(u32),
    /// The end of `\Q..\E`.
    Quoted,
    /// A repetition, with the text from its sign on.
    Repeated(&'a str),
}

/// What `\d` and the like are in a set; the crate's own know Unicode.
fn class(letter: char) -> Option<&'static str> {
    Some(match letter {
        'd' => "0-9",
        'D' => r"\x{0}-\x{2F}\x{3A}-\x{10FFFF}",
        's' => r"\x{9}\x{A}\x{C}\x{D}\x{20}",
        'S' => r"\x{0}-\x{8}\x{B}\x{E}-\x{1F}\x{21}-\x{10FFFF}",
        'w' => r"0-9A-Za-z\x{5F}",
        'W' => r"\x{0}-\x{2F}\x{3A}-\x{40}\x{5B}-\x{5E}\x{60}\x{7B}-\x{10FFFF}",
        _ => return None,
    })
}

struct Reader<'a> {
    text: &'a str,
    rest: &'a str,
    out: String,
    flags: Flags,
    folds: bool,
    /// The flags outside each open group, and the repeats beside it.
    groups: Vec<(Flags, u32)>,
    /// The most repeats of anything in the group so far.
    repeats: u32,
    last: Last<'a>,
}

impl<'a> Reader<'a> {
    fn next(&mut self) -> Option<char> {
        let mut chars = self.rest.chars();
        let c = chars.next();
        self.rest = chars.as_str();
        c
    }

    fn eat(&mut self, prefix: &str) -> bool {
        let rest = self.rest.strip_prefix(prefix);
        self.rest = rest.unwrap_or(self.rest);
        rest.is_some()
    }

    /// What was read since `rest` was `from`.
    fn since(&self, from: &'a str) -> &'a str {
        let read = from.len() - self.rest.len();
        from.get(..read).unwrap_or(from)
    }

    fn read(&mut self) -> Result<(), String> {
        loop {
            let from = self.rest;
            let Some(c) = self.next() else {
                break;
            };
            match c {
                '\\' => self.escape(from)?,
                '[' => self.set(from)?,
                '(' => self.open(from)?,
                ')' => {
                    let Some((flags, beside)) = self.groups.pop() else {
                        return Err(refused("unexpected )", self.text));
                    };
                    self.out.push(')');
                    self.flags = flags;
                    self.last = Last::One(self.repeats);
                    self.repeats = self.repeats.max(beside);
                }
                '|' => {
                    self.out.push('|');
                    self.last = Last::Nothing;
                }
                '^' | '$' | '.' => self.one(c.encode_utf8(&mut [0; 4])),
                '*' | '+' | '?' => self.repeat(from, 1)?,
                '{' => match self.count(from)? {
                    Some(count) => self.repeat(from, count)?,
                    None => self.literal('{'),
                },
                c => self.literal(c),
            }
        }
        if self.groups.is_empty() {
            Ok(())
        } else {
            Err(refused("missing closing )", self.text))
        }
    }

    fn one(&mut self, written: &str) {
        self.out.push_str(written);
        self.last = Last::One(1);
    }

    /// Writes `c` so that it stands for itself, in a set too.
    fn character(&mut self, c: char) {
        if c.is_ascii_alphanumeric() || !c.is_ascii() {
            self.out.push(c);
        } else {
            let _ = write!(self.out, r"\x{{{:X}}}", u32::from(c));
        }
    }

    fn literal(&mut self, c: char) {
        self.character(c);
        self.last = Last::One(1);
    }

    /// The highest count behind a `{`, or `None` where that is a character.
    fn count(&mut self, from: &'a str) -> Result<Option<u32>, String> {
        let Some((counts, rest)) = self.rest.split_once('}') else {
            return Ok(None);
        };
        let (low, high) = counts.split_once(',').unwrap_or((counts, counts));
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if low.is_empty() || !digits(low) || !digits(high) {
            return Ok(None);
        }
        if [low, high]
            .iter()
            .any(|n| n.len() > 1 && n.starts_with('0'))
        {
            return Err(unknown("a repeat count with a zero in front"));
        }
        self.rest = rest;
        let low = low.parse::<u32>().ok();
        let high = if high.is_empty() {
            low
        } else {
            high.parse().ok()
        };
        match low.zip(high) {
            Some((low, high)) if low <= high && high <= REPEATS_MAX => Ok(Some(high)),
            _ => Err(refused("invalid repeat count", self.since(from))),
        }
    }

    /// The sign at `from` was read, which repeats what is before it up to `count` times.
    fn repeat(&mut self, from: &'a str, count: u32) -> Result<(), String> {
        let sign = self.since(from);
        let inner = match self.last {
            Last::Nothing => {
                return Err(refused("missing argument to repetition operator", sign));
            }
            Last::Quoted => return Err(unknown(r"a repetition right behind \E")),
            Last::Repeated(before) => {
                let signs = self.since(before);
                return Err(refused("invalid nested repetition operator", signs));
            }
            Last::One(inner) => inner,
        };
        let all = inner * count.max(1);
        if all > REPEATS_MAX {
            return Err(refused("invalid repeat count", sign));
        }
        self.repeats = self.repeats.max(all);
        self.out.push_str(sign);
        self.eat("?");
        self.last = Last::Repeated(from);
        Ok(())
    }

    /// Behind a `(`.
    fn open(&mut self, from: &'a str) -> Result<(), String> {
        let outside = self.flags;
        if !self.eat("?") {
            self.out.push_str("(?:");
        } else if self.eat("P<") || self.eat("<") {
            let Some((name, rest)) = self.rest.split_once('>') else {
                return Err(refused("invalid named capture", from));
            };
            self.rest = rest;
            let known = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
            if name.is_empty() || !name.bytes().all(known) {
                return Err(refused("invalid named capture", self.since(from)));
            }
            self.out.push_str("(?:");
        } else if !self.flags(from)? {
            self.last = Last::Nothing;
            return Ok(());
        }
        self.groups.push((outside, self.repeats));
        self.repeats = 1;
        self.last = Last::Nothing;
        Ok(())
    }

    /// Behind a `(?`: whether a group begins after the flags.
    fn flags(&mut self, from: &'a str) -> Result<bool, String> {
        let (mut on, mut named) = (true, true);
        let group = loop {
            match self.next() {
                Some('i') => self.flags.i = on,
                Some('m') => self.flags.m = on,
                Some('s') => self.flags.s = on,
                Some('U') => {}
                Some('-') if on => {
                    (on, named) = (false, false);
                    continue;
                }
                Some(end @ (':' | ')')) if named => break end == ':',
                _ => {
                    let why = "invalid or unsupported Perl syntax";
                    return Err(refused(why, self.since(from)));
                }
            }
            named = true;
        };
        self.folds |= self.flags.i;
        let Flags { i, m, s } = self.flags;
        let all = [(i, 'i'), (m, 'm'), (s, 's')];
        let those = |on| all.iter().filter(move |(is, _)| *is == on).map(|(_, c)| c);
        self.out.push_str("(?");
        self.out.extend(those(true));
        if those(false).next().is_some() {
            self.out.push('-');
            self.out.extend(those(false));
        }
        self.out.push(if group { ':' } else { ')' });
        Ok(group)
    }

    /// Behind a `\` that is in no set.
    fn escape(&mut self, from: &'a str) -> Result<(), String> {
        let behind = self.rest;
        match self.next() {
            Some('A') => self.one(r"\A"),
            Some('z') => self.one(r"\z"),
            Some('b') => self.one(r"(?-u:\b)"),
            // The first part is true beside each character, and not within one.
            Some('B') => self.one(r"(?:(?:\b|\B)(?-u:\B))"),
            Some('p' | 'P') => {
                self.property(from)?;
                self.last = Last::One(1);
            }
            Some('Q') => {
                let (quoted, rest) = self.rest.split_once(r"\E").unwrap_or((self.rest, ""));
                quoted.chars().for_each(|c| self.character(c));
                self.rest = rest;
                self.last = Last::Quoted;
            }
            Some(c) if let Some(set) = class(c) => {
                self.folds_well(c == 'W')?;
                self.one(&format!("[{set}]"));
            }
            _ => {
                self.rest = behind;
                let c = self.escaped(from)?;
                self.literal(c);
            }
        }
        Ok(())
    }

    /// Whether the other case belongs to what is taken out or to the rest is not recorded.
    fn folds_well(&self, negated: bool) -> Result<(), String> {
        if negated && self.flags.i {
            return Err(unknown("a negated class with (?i)"));
        }
        Ok(())
    }

    /// The one character that the text behind a `\` stands for.
    fn escaped(&mut self, from: &'a str) -> Result<char, String> {
        let Some(c) = self.next() else {
            return Err(refused("trailing backslash at end of expression", ""));
        };
        let found = match c {
            'a' => Some('\x07'),
            'f' => Some('\x0c'),
            'n' => Some('\n'),
            'r' => Some('\r'),
            't' => Some('\t'),
            'v' => Some('\x0b'),
            '0' => {
                let mut code = 0;
                for _ in 0..2 {
                    let digit = self.rest.chars().next().and_then(|c| c.to_digit(8));
                    let Some(digit) = digit else { break };
                    self.next();
                    code = 8 * code + digit;
                }
                char::from_u32(code)
            }
            'x' => self.hex(),
            c if c.is_ascii_punctuation() || c == ' ' => Some(c),
            _ => None,
        };
        found.ok_or_else(|| refused("invalid escape sequence", self.since(from)))
    }

    /// Behind `\x`.
    fn hex(&mut self) -> Option<char> {
        let mut code = 0;
        if !self.eat("{") {
            for _ in 0..2 {
                code = 16 * code + self.next()?.to_digit(16)?;
            }
            return char::from_u32(code);
        }
        let mut digits = 0;
        loop {
            match self.next()? {
                '}' if digits > 0 => return char::from_u32(code),
                c => code = 16 * code + c.to_digit(16)?,
            }
            digits += 1;
            if code > u32::from(char::MAX) {
                return None;
            }
        }
    }

    /// Behind `\p` or `\P`; writes the class.
    fn property(&mut self, from: &'a str) -> Result<(), String> {
        let mut negated = self.since(from).ends_with('P');
        let behind = self.rest;
        let name = match self.next() {
            Some('{') => {
                if let Some((name, rest)) = self.rest.split_once('}') {
                    self.rest = rest;
                    let positive = name.strip_prefix('^');
                    negated ^= positive.is_some();
                    positive.unwrap_or(name)
                } else {
                    self.rest = "";
                    ""
                }
            }
            _ => self.since(behind),
        };
        let mut all = [CATEGORIES, SCRIPTS].into_iter();
        let known = all.find_map(|names| {
            let mut names = names.split_ascii_whitespace();
            names.find(|known| known.eq_ignore_ascii_case(name))
        });
        let Some(known) = known else {
            let part = self.since(from);
            return Err(refused("invalid character class range", part));
        };
        self.folds_well(negated)?;
        let p = if negated { 'P' } else { 'p' };
        let _ = write!(self.out, r"\{p}{{{known}}}");
        Ok(())
    }

    /// Behind a `[`.
    fn set(&mut self, from: &'a str) -> Result<(), String> {
        let open = || refused("missing closing ]", from);
        self.out.push('[');
        if self.eat("^") {
            self.out.push('^');
        }
        let (mut first, mut behind_class) = (true, false);
        while first || !self.eat("]") {
            let item = self.rest;
            let c = self.next().ok_or_else(open)?;
            let named = self.rest.strip_prefix(':').filter(|_| c == '[');
            if let Some((name, rest)) = named.and_then(|n| n.split_once(":]")) {
                self.rest = rest;
                let positive = name.strip_prefix('^');
                let mut known = POSIX.split_ascii_whitespace();
                if !known.any(|known| known == positive.unwrap_or(name)) {
                    let part = self.since(item);
                    return Err(refused("invalid character class range", part));
                }
                self.folds_well(positive.is_some())?;
                self.out.push_str(self.since(item));
                (first, behind_class) = (false, true);
                continue;
            }
            let letter = self.rest.chars().next().filter(|_| c == '\\');
            let set = letter.and_then(class);
            if set.is_some() || matches!(letter, Some('p' | 'P')) {
                self.next();
                match set {
                    Some(set) => {
                        self.folds_well(letter == Some('W'))?;
                        self.out.push_str(set);
                    }
                    None => self.property(item)?,
                }
                (first, behind_class) = (false, true);
                continue;
            }
            let low = if c == '\\' { self.escaped(item)? } else { c };
            let ends = |rest: &str| rest.is_empty() || rest.starts_with(']');
            let after = self
                .rest
                .strip_prefix('-')
                .filter(|rest| !rest.starts_with(']'));
            if c == '-' && !(first || behind_class || ends(self.rest))
                || c == '-' && after.is_some()
            {
                return Err(unknown("a - within a set that is no range"));
            }
            self.character(low);
            if let Some(after) = after {
                self.rest = after;
                let high = match self.next().ok_or_else(open)? {
                    '\\' => self.escaped(after)?,
                    c => c,
                };
                if high < low {
                    let part = self.since(item);
                    return Err(refused("invalid character class range", part));
                }
                self.out.push('-');
                self.character(high);
            }
            (first, behind_class) = (false, false);
        }
        self.out.push(']');
        self.last = Last::One(1);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use proptest::prelude::*;

    use super::*;

    /// The text that a Python `repr` stands for, and what follows it.
    fn unquoted(row: &str) -> (String, &str) {
        let quote = row.chars().next().unwrap();
        let (mut out, mut rest) = (String::new(), &row[1..]);
        loop {
            let c = rest.chars().next().unwrap();
            rest = &rest[c.len_utf8()..];
            if c == quote {
                return (out, rest);
            }
            if c != '\\' {
                out.push(c);
                continue;
            }
            let digits = match rest.as_bytes()[0] {
                b'x' => 2,
                b'u' => 4,
                b'U' => 8,
                b'n' => {
                    out.push('\n');
                    rest = &rest[1..];
                    continue;
                }
                b => {
                    out.push(b.into());
                    rest = &rest[1..];
                    continue;
                }
            };
            let code = u32::from_str_radix(&rest[1..=digits], 16).unwrap();
            out.push(char::from_u32(code).unwrap());
            rest = &rest[1 + digits..];
        }
    }

    fn recorded(run: u8) -> String {
        let path = format!("../../fixtures/server/m14/logs/f2pattern-{run}.txt");
        std::fs::read_to_string(path).unwrap()
    }

    /// The texts of a recording by their names there.
    fn texts(log: &str) -> Vec<(String, String)> {
        let mut rest = log.split_once("the texts: [").unwrap().1;
        let mut texts = Vec::new();
        while rest.starts_with('\'') {
            let (name, after) = unquoted(rest);
            let text = match &*name {
                "x*60" => "x".repeat(60),
                "(empty)" => String::new(),
                name => unquoted(&format!("'{name}'")).0,
            };
            texts.push((name, text));
            rest = after.trim_start_matches(", ");
        }
        assert_eq!(texts.len(), 27);
        texts
    }

    /// The rows that begin with a pattern, in the part between `from` and `to`.
    fn rows<'a>(log: &'a str, from: &str, to: &str) -> Vec<(String, &'a str)> {
        let part = log.split_once(from).unwrap().1.split_once(to).unwrap().0;
        part.lines()
            .filter_map(|line| {
                line.trim_start()
                    .split_once("  ")
                    .map(|(_, row)| row.trim())
            })
            .filter(|row| row.starts_with(['\'', '"']))
            .map(unquoted)
            .collect()
    }

    // req: EVT-001
    #[test]
    fn all_recorded_patterns() {
        for run in [1, 2] {
            let log = recorded(run);
            let texts = texts(&log);
            let refused = rows(&log, "the texts:", "=== 118 are taken");
            for (pattern, row) in &refused {
                let want = row.split_once("error parsing regexp: ").unwrap().1;
                let got = go_regex(pattern).unwrap_err();
                assert_eq!(got, format!("error parsing regexp: {want}"), "{pattern:?}");
            }
            let taken = rows(&log, "=== 118 are taken", "events were sent");
            for (pattern, want) in &taken {
                let re = go_regex(pattern).unwrap_or_else(|e| panic!("{pattern:?}: {e}"));
                let found = texts.iter().filter(|(_, t)| re.is_match(t.as_bytes()));
                let names: Vec<_> = found.map(|(name, _)| name.as_str()).collect();
                assert_eq!(names.join(" "), want.trim(), "{pattern:?}");
            }
            assert_eq!((refused.len(), taken.len()), (61, 118));
            // The same over service IDs.
            for (pattern, row) in rows(&log, "=== the same in service IDs", "=== the longest") {
                let re = go_regex(&pattern).unwrap();
                let any = texts
                    .iter()
                    .any(|(_, t)| re.is_match(format!("id{t}").as_bytes()));
                assert_eq!(
                    row.trim(),
                    format!("taken by an ID: {}", if any { "True" } else { "False" })
                );
            }
        }
    }

    // req: EVT-001
    #[test]
    fn the_own_words_and_limits() {
        assert_eq!(
            go_regex("[--k]").unwrap_err(),
            "unsu: a - within a set that is no range is not supported in a pattern"
        );
        assert_eq!(
            go_regex(r"\pL{1000}").unwrap_err(),
            "unsu: the pattern compiles to more than 262144 bytes"
        );
        let wide = go_regex(&r"(?i)\pL".repeat(70)).unwrap_err();
        assert!(wide.contains("too many wide"), "{wide}");
        // What the crate reads alike is written as it came.
        assert_eq!(translate("k5\u{e9}").unwrap().0, "k5\u{e9}");
        assert!(translate(&"k".repeat(MAX_REGEXP_LEN)).is_ok());
        let long = go_regex(&"k".repeat(MAX_REGEXP_LEN + 1)).unwrap_err();
        assert!(long.contains("longer than"), "{long}");
    }

    // req: EVT-001
    #[test]
    fn what_is_read_beyond_the_recording() {
        // Each is as `events.md` §2.6 says it in words.
        for (pattern, text, want) in [
            (r"^\75$", "=", None),
            (r"^\075$", "=", Some(true)),
            (r"^\0$", "\0", Some(true)),
            (r"^a\.b$", "a.b", Some(true)),
            (r"^\Qa.*\E$", "a.*", Some(true)),
            (r"^\Qa.\E$", "ab", Some(false)),
            (r"^[a\]b]+$", "a]b", Some(true)),
            (r"^[a-c]+$", "abc", Some(true)),
            (r"^[\]-a]$", "_", Some(true)),
            (r"^[^\D]$", "5", Some(true)),
            (r"^[\W_]$", "-", Some(true)),
            (r"^[\W_]$", "k", Some(false)),
            (r"^(?:(?i)a|b)c$", "BC", Some(false)),
            (r"^(?:(?i)a|b)c$", "Bc", Some(true)),
            (r"^(?i)a(?-i)b$", "Ab", Some(true)),
            (r"^(?i)a(?-i)b$", "AB", Some(false)),
            // A `\B` between the bytes of one character.
            (r"\B", "k\u{e9}k", Some(false)),
            (r"\B", "kk", Some(true)),
            (r"\B", "", Some(true)),
            (r"\B", "\u{e9}", Some(true)),
            (r"^k\B{2}k$", "kk", Some(true)),
            // Not known: refused.
            (r"(?i)^\W$", "", None),
            (r"(?i)^\PL$", "", None),
            (r"(?i)^[^\W]$", "", None),
            (r"(?i)^[[:^alpha:]]$", "", None),
            (r"^\p{Grek}$", "", None),
            (r"^\p{isGreek}$", "", None),
            (r"^\p{OldItalic}$", "", None),
            (r"^\p{C}$", "", None),
            (r"^\p{Assigned}$", "", None),
            (r"[a-c-e]", "", None),
            (r"[--k]", "", None),
            (r"[\Qa\E]", "", None),
            (r"\Qab\E*", "", None),
            (r"a(?i)*", "", None),
            (r"a{01}", "", None),
            (r"(?i", "", None),
            (r"(?", "", None),
            (r"(?P<", "", None),
            (r"(?P", "", None),
            (r"(?-)k", "", None),
            (r"\x", "", None),
            (r"\x{D800}", "", None),
            (r"\p{L", "", None),
            (r"[[:alpha:]", "", None),
            (r"[a-", "", None),
            (r"(|*)", "", None),
            (r"{2}", "", None),
            (r"^\a\f\n\r\t\v$", "\x07\x0c\n\r\t\x0b", Some(true)),
            (r"^k{1,a}$", "k{1,a}", Some(true)),
            (r"^k{0}$", "", Some(true)),
            (r"(?--i)", "", None),
            (r"\x{}", "", None),
            (r"^\x{10FFFF}$", "\u{10FFFF}", Some(true)),
            (r"\x{110000}", "", None),
            (r"^\P{^L}$", "k", Some(true)),
            (r"^[a-a]$", "a", Some(true)),
            (r"x{99999999999999999999}", "", None),
        ] {
            let got = go_regex(pattern)
                .ok()
                .map(|re| re.is_match(text.as_bytes()));
            assert_eq!(got, want, "{pattern:?} in {text:?}");
        }
        for name in format!("{CATEGORIES} {SCRIPTS}").split_ascii_whitespace() {
            go_regex(&format!(r"\p{{{name}}}")).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
        for name in POSIX.split_ascii_whitespace() {
            go_regex(&format!("[[:{name}:][:^{name}:]]")).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    /// Whether `pattern` has only what [`translate`] writes, read without it.
    fn is_plain(pattern: &str) -> bool {
        let mut rest = pattern;
        let mut set = false;
        let tokens = [
            "(?:(?:\\b|\\B)(?-u:\\B))",
            "(?-u:\\b)",
            "\\A",
            "\\z",
            "[^",
            "[:",
            "[",
            "(?ims)",
            "(?ims-)",
            "(?:",
        ];
        while let Some(c) = rest.chars().next() {
            let mut take = c.len_utf8();
            if c == '('
                && rest.starts_with("(?")
                && !rest.starts_with("(?:")
                && !rest.starts_with("(?-u")
            {
                // Flags: only these three.
                let end = rest.find([')', ':']).unwrap();
                if set || !rest[2..end].chars().all(|c| "ims-".contains(c)) {
                    return false;
                }
                take = end + 1;
            } else if let Some(token) = tokens.iter().find(|t| rest.starts_with(**t)) {
                take = token.len();
                if *token == "[:" {
                    take = rest.find(":]").unwrap() + 2;
                    if !set {
                        return false;
                    }
                } else if token.starts_with('[') {
                    if set {
                        return false;
                    }
                    set = true;
                } else if set {
                    return false;
                }
            } else if let Some(hex) = rest.strip_prefix("\\x{") {
                take = 4 + hex.find('}').unwrap();
            } else if rest.starts_with("\\p{") || rest.starts_with("\\P{") {
                take = rest.find('}').unwrap() + 1;
            } else if c == ']' && set {
                set = false;
            } else {
                let more = if set { "-" } else { "^$.|()*+?{}," };
                let known = c.is_ascii_alphanumeric() || !c.is_ascii() || more.contains(c);
                if !known || set && rest.starts_with("--") {
                    return false;
                }
            }
            rest = &rest[take..];
        }
        !set
    }

    fn pieces() -> impl Strategy<Value = String> {
        let piece = prop::sample::select(vec![
            "k",
            "-",
            "&&",
            "~~",
            "--",
            "[",
            "[^",
            "]",
            "[[",
            "]]",
            "[:alpha:]",
            "[:^digit:]",
            "\\w",
            "\\W",
            "\\d",
            "\\D",
            "\\s",
            "\\S",
            "\\b",
            "\\B",
            "\\<",
            "\\b{start}",
            "\\pL",
            "\\P{Greek}",
            "\\p{^Lu}",
            "\\u{4b}",
            "(",
            ")",
            "(?x)",
            "(?i)",
            "(?-u)",
            "(?i-s:",
            "(?P<n>",
            "(?<n>",
            "(?U)",
            "(?:",
            "|",
            "*",
            "+",
            "?",
            "{2}",
            "{,2}",
            "{3,}",
            "{",
            "}",
            "#",
            " ",
            ".",
            "^",
            "$",
            "\\Q",
            "\\E",
            "\\x{26}",
            "\\&",
            "é",
            "\n",
            "5",
        ]);
        prop::collection::vec(piece, 0..12).prop_map(|v| v.concat())
    }

    // Each server of a cluster must compile the template of a query alike, so this changes never.
    // req: PQ-001
    #[test]
    fn the_queries_keep_their_patterns() {
        let log = recorded(1);
        let (from, to) = ("the texts:", "events were sent");
        let all = rows(&log, from, to);
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for (pattern, _) in &all {
            let got = match crate::query::compile_regexp(pattern) {
                Ok(re) => re.as_str().to_owned(),
                Err(e) => e,
            };
            for b in got.bytes().chain([0]) {
                hash = (hash ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
            }
        }
        assert_eq!((all.len(), hash), (179, 12_392_652_220_369_261_896));
    }

    proptest! {
        // req: EVT-001
        #[test]
        fn nothing_unknown_gets_through(text in prop_oneof![pieces(), any::<String>()]) {
            match translate(&text) {
                Ok((pattern, folds)) => {
                    prop_assert!(is_plain(&pattern), "{text:?} gives {pattern:?}");
                    // The crate knows all of it: only a limit refuses it.
                    if let Err(e) = build(&pattern, folds) {
                        prop_assert!(e.contains("more than") || e.contains("too many"), "{text:?} gives {pattern:?}: {e}");
                    }
                }
                Err(e) => prop_assert_eq!(go_regex(&text).unwrap_err(), e),
            }
        }
    }

    // req: EVT-001
    #[test]
    fn a_pattern_costs_little() {
        let long = |piece: &str| piece.repeat(512 / piece.len());
        for (pattern, taken) in [
            ("x{1000}".to_owned(), true),
            ("((k{10}){10}){10}".into(), true),
            ("(x{100}){10}".into(), true),
            (format!("{}k{}", "(".repeat(200), ")".repeat(200)), true),
            (format!("[{}]", r"\pL".repeat(100)), true),
            // Consul takes these two (`f2pattern-*.txt`).
            (r"\pL{1000}".into(), false),
            (r"(\pL{500}|\pN{500}){2}".into(), false),
            (long(r"(?i)\pL"), false),
            (long(r"(\pL{9}|.)"), false),
            (long(r"[^\pL]"), false),
            (long("(){99}"), true),
            (long("(.*)*"), true),
            ("(".repeat(300), false),
        ] {
            let start = Instant::now();
            let re = go_regex(&pattern);
            assert_eq!(re.is_ok(), taken, "{pattern}: {:?}", re.err());
            if let Ok(re) = re {
                re.is_match("k".repeat(4096).as_bytes());
            }
            // A step of the search is bounded by the size. Seconds for a slow machine; it takes
            // milliseconds.
            let took = start.elapsed();
            assert!(took < Duration::from_secs(2), "{pattern}: {took:?}");
        }
    }
}
