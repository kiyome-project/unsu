//! HCL1 forms that `hcl-rs` (HCL2) refuses, rewritten before it parses
//! (ruling M4c-Q41): several attributes and blocks on one line, as in the
//! recorded `-hcl` fragments, and a duplicate attribute (config.md §3).
//!
//! The pass knows blocks and attributes with literal values. It stops at
//! anything else and leaves the rest as it is, for the parser to judge.

use std::collections::HashMap;
use std::ops::Range;

use zeroize::Zeroizing;

use crate::tree::MAX_DEPTH;

/// Where [`split_attributes`] added newlines: the line that starts there in
/// its text, and the characters before it on the file's line.
pub(crate) struct LineMap(Vec<(usize, usize)>);

impl LineMap {
    /// The file's line of the parser's `line`; both count from 1.
    pub(crate) fn original(&self, line: usize) -> usize {
        line - self.0.partition_point(|&(added, _)| added <= line)
    }

    /// The file's column of the parser's `column` in the parser's `line`.
    pub(crate) fn column(&self, line: usize, column: usize) -> usize {
        match self.0.binary_search_by_key(&line, |&(added, _)| added) {
            Ok(i) => column + self.0.get(i).map_or(0, |&(_, before)| before),
            Err(_) => column,
        }
    }
}

/// `text` with a newline before each attribute, block or closing brace that
/// follows another item on its line, and with spaces in place of an attribute
/// that a later one of the same body repeats. A text that parses needs neither.
// ruling: M4c-Q41. config.md §3 records a duplicate scalar only; that the later
// list or object replaces the earlier one too is unsu's choice.
pub(crate) fn split_attributes(text: &str) -> (Zeroizing<String>, LineMap) {
    let mut scanner = Scanner {
        text: text.as_bytes(),
        at: 0,
        cuts: Vec::new(),
        blanks: Vec::new(),
    };
    // `None` is where the pass stopped; the edits before it are sound.
    let _ = scanner.scan();
    let Scanner {
        cuts, mut blanks, ..
    } = scanner;
    blanks.sort_unstable_by_key(|b| b.start);

    // The text may hold `encrypt`: sized for all that is added, so that it
    // does not reallocate and leave a copy behind.
    let mut out = Zeroizing::new(String::with_capacity(text.len() + cuts.len()));
    let mut added = Vec::with_capacity(cuts.len());
    let mut cuts = cuts.into_iter().peekable();
    let mut blanks = blanks.into_iter().peekable();
    let (mut line, mut column) = (1, 0);
    for (i, c) in text.char_indices() {
        if cuts.next_if_eq(&i).is_some() {
            out.push('\n');
            line += 1;
            added.push((line, column));
        }
        while blanks.next_if(|b| b.end <= i).is_some() {}
        let blank = c != '\n' && blanks.peek().is_some_and(|b| b.contains(&i));
        out.push(if blank { ' ' } else { c });
        if c == '\n' {
            line += 1;
            column = 0;
        } else {
            column += 1;
        }
    }
    (out, LineMap(added))
}

/// Reads `text` once, from front to back. The methods that return `None` met
/// something the pass does not know.
struct Scanner<'a> {
    text: &'a [u8],
    at: usize,
    /// Where a newline is missing, in order.
    cuts: Vec<usize>,
    /// The attributes that a later one repeats.
    blanks: Vec<Range<usize>>,
}

impl<'a> Scanner<'a> {
    fn scan(&mut self) -> Option<()> {
        // The attributes of each open body, by name.
        let mut bodies: Vec<HashMap<&[u8], Range<usize>>> = vec![HashMap::new()];
        // Whether the last item was the `{` of a block.
        let mut opened = false;
        // The first attribute behind a `{` on its line: HCL2 takes `s { a = 1 }`,
        // so a newline is missing there only if more follows than the `}`.
        let mut first = None;
        loop {
            let from = self.at;
            let on_new_line = self.trivia(true) || from == 0;
            let start = self.at;
            let next = self.peek()?;
            if next == b'}' {
                bodies.pop();
                if bodies.is_empty() {
                    return None;
                }
                if on_new_line {
                    self.cuts.extend(first);
                } else if !opened && first.is_none() {
                    self.cuts.push(start);
                }
                first = None;
                self.at += 1;
                opened = false;
                continue;
            }
            // `10s = 5` is not `10` and `s = 5`.
            let separate = on_new_line || opened || start > from;
            if !separate || next == b'-' || next.is_ascii_digit() {
                return None;
            }
            let name = self.word();
            if name.is_empty() {
                return None;
            }
            self.cuts.extend(first.take());
            self.trivia(false);
            let attribute = self.peek()? == b'=';
            if opened && attribute && !on_new_line {
                first = Some(start);
            } else if !on_new_line {
                self.cuts.push(start);
            }
            if attribute {
                self.at += 1;
                self.trivia(false);
                self.value()?;
                if let Some(earlier) = bodies.last_mut()?.insert(name, start..self.at) {
                    self.blanks.push(earlier);
                }
                opened = false;
                continue;
            }
            while self.peek()? != b'{' {
                if self.peek()? == b'"' {
                    self.nested()?;
                } else if self.word().is_empty() {
                    return None;
                }
                self.trivia(false);
            }
            if bodies.len() > MAX_DEPTH {
                return None;
            }
            self.at += 1;
            bodies.push(HashMap::new());
            opened = true;
        }
    }

    fn rest(&self) -> &'a [u8] {
        self.text.get(self.at..).unwrap_or_default()
    }

    fn peek(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    fn take_while(&mut self, take: impl Fn(u8) -> bool) -> &'a [u8] {
        let rest = self.rest();
        let len = rest.iter().position(|&b| !take(b)).unwrap_or(rest.len());
        self.at += len;
        rest.get(..len).unwrap_or_default()
    }

    /// An identifier. Every non-ASCII character counts as part of one: the
    /// parser refuses those that are not.
    fn word(&mut self) -> &'a [u8] {
        self.take_while(is_word)
    }

    /// Skips blanks and comments, with `lines` over line ends too. True if a
    /// line ended, not counting those inside a comment.
    fn trivia(&mut self, lines: bool) -> bool {
        let mut ended = false;
        loop {
            match self.rest() {
                [b' ' | b'\t', ..] => self.at += 1,
                [b'\n', ..] if lines => {
                    ended = true;
                    self.at += 1;
                }
                [b'\r', ..] if lines => self.at += 1,
                [b'#', ..] | [b'/', b'/', ..] if lines => {
                    self.take_while(|b| b != b'\n');
                }
                [b'/', b'*', comment @ ..] => {
                    self.at += 2 + comment
                        .windows(2)
                        .position(|w| w == b"*/")
                        .map_or(comment.len(), |end| end + 2);
                }
                _ => return ended,
            }
        }
    }

    /// Skips a literal value.
    fn value(&mut self) -> Option<()> {
        match self.rest() {
            [b'"' | b'[' | b'{', ..] => self.nested(),
            [b'<', b'<', ..] => self.heredoc(),
            _ => {
                let token = self.take_while(|b| is_word(b) || matches!(b, b'.' | b'+'));
                // `1.` is a number to Rust, but to HCL2 the start of `1.x`.
                let number = matches!(token, [b'0'..=b'9', ..] | [b'-', b'0'..=b'9', ..])
                    && !token.ends_with(b".")
                    && std::str::from_utf8(token).is_ok_and(|t| t.parse::<f64>().is_ok());
                (number || matches!(token, b"true" | b"false" | b"null")).then_some(())
            }
        }
    }

    /// Skips a string, list or object with all that it holds; not recursive,
    /// as the text says how deep it nests.
    fn nested(&mut self) -> Option<()> {
        let mut closers = Vec::new();
        loop {
            let in_string = closers.last() == Some(&b'"');
            if !in_string {
                self.trivia(true);
            }
            let closer = match self.rest() {
                [] => return None,
                [b'\\', _, ..] | [b'$', b'$', b'{', ..] | [b'%', b'%', b'{', ..] if in_string => {
                    // `\"` is no end, `$${` and `%%{` open no template.
                    self.at += if self.peek() == Some(b'\\') { 2 } else { 3 };
                    continue;
                }
                [b'$' | b'%', b'{', ..] if in_string => {
                    self.at += 1;
                    Some(b'}')
                }
                [b'"', ..] if !in_string => Some(b'"'),
                [b'[', ..] if !in_string => Some(b']'),
                [b'(', ..] if !in_string => Some(b')'),
                [b'{', ..] if !in_string => Some(b'}'),
                [b'<', b'<', ..] if !in_string => {
                    self.heredoc()?;
                    continue;
                }
                [b @ (b'"' | b']' | b')' | b'}'), ..] if !in_string || *b == b'"' => {
                    if closers.pop() != Some(*b) {
                        return None;
                    }
                    None
                }
                _ => None,
            };
            self.at += 1;
            closers.extend(closer);
            if closers.is_empty() {
                return Some(());
            }
        }
    }

    /// Skips `<<EOT` or `<<-EOT` up to and with the closing `EOT`. An `EOT`
    /// line inside a `${…}` counts as the end too: `parse_hcl` refuses the
    /// interpolation in any case (ruling M4c-Q52).
    fn heredoc(&mut self) -> Option<()> {
        self.at += 2;
        if self.peek() == Some(b'-') {
            self.at += 1;
        }
        let delimiter = self.word();
        if delimiter.is_empty() || !matches!(self.rest(), [b'\n', ..] | [b'\r', b'\n', ..]) {
            return None;
        }
        loop {
            self.take_while(|b| b != b'\n');
            self.peek()?;
            self.at += 1;
            self.take_while(|b| matches!(b, b' ' | b'\t'));
            if self.word() == delimiter {
                return Some(());
            }
        }
    }
}

fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-') || !b.is_ascii()
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use proptest::prelude::*;

    use super::split_attributes;

    fn split(text: &str) -> String {
        split_attributes(text).0.to_string()
    }

    // req: AGT-001
    #[test]
    fn items_on_one_line_are_split() {
        for (text, want) in [
            // The forms of golden/leave-set.cmd and golden/raft-boltdb.cmd.
            (
                "a = true b = \"x\" c = -1.5e+3 d = [1]",
                "a = true \nb = \"x\" \nc = -1.5e+3 \nd = [1]",
            ),
            (
                "s { a = 1 b { c = 2 } d = 3 }",
                "s { \na = 1 \nb { c = 2 } \nd = 3 \n}",
            ),
            ("s { b { c = 2 } }", "s { \nb { c = 2 } \n}"),
            ("s { b {} }", "s { \nb {} \n}"),
            // HCL2 takes one attribute between braces, if both are on its line.
            ("s { a = 1\n}", "s { \na = 1\n}"),
            ("s { a = 1\nb = 2 }", "s { \na = 1\nb = 2 \n}"),
            ("s {\na = 1 }", "s {\na = 1 \n}"),
            (
                "s \"x\" y {a = 1 b = 2}\nc = 1",
                "s \"x\" y {\na = 1 \nb = 2\n}\nc = 1",
            ),
            (
                "a = 1 /* x */ b = 2 # c = 3",
                "a = 1 /* x */ \nb = 2 # c = 3",
            ),
            (
                r#"a = "$${" b = "%%{" c = 1"#,
                "a = \"$${\" \nb = \"%%{\" \nc = 1",
            ),
            ("a = <<E\nx\nE b = 1", "a = <<E\nx\nE \nb = 1"),
            ("m { é = 1 ü = 2 }", "m { \né = 1 \nü = 2 \n}"),
        ] {
            assert_eq!(split(text), want, "{text}");
            hcl::parse(want).unwrap_or_else(|e| panic!("{text}: {e}"));
        }
    }

    // req: AGT-001
    #[test]
    fn separators_inside_strings_heredocs_and_comments_stay() {
        for text in [
            r#"a = "x b = 1""#,
            r#"a = "\" b = 1""#,
            r#"a = "\\" # b = 1"#,
            r#"a = "${" b = 1 "} c = 1""#,
            r#"a = "$${ b = 1" # }"#,
            r#"a = "%{ if x }" # b = 1"#,
            "a = \"x\nb = 1 c = 2\"",
            "a = <<EOT\nx = 1 b = 1\n EOTx b = 2\n  EOT\nb = 1",
            "a = <<-EOT\n  x = 1 b = \"\n  EOT\nb = 1",
            "a = <<EOT\r\nx = 1 b = 1\r\nEOT\r\nb = 1",
            "a = 1 # b = 1 c = 2\nb = 1",
            "a = 1 // b = 1 c = 2\nb = 1",
            "a = 1 /* b = 1\nc = 1 d = 2 */\nb = 1",
            "a = [\n  \"x b = 1\", # ] b = 1\n  [1], /* ] */\n  <<E\n] b = 1\nE\n]\nb = 1",
            "a = {\n  b = 1\n  c = { d = 1 } // } e = 1\n}\nb = 1",
            "s {}\nt { }\nu {\n}\nv { a = 1 }\nw {a = [\n1] /* x */}",
        ] {
            assert_eq!(split(text), text);
        }
    }

    // req: AGT-001, ARC-6
    #[test]
    fn what_hcl1_does_not_record_stays_for_the_parser() {
        for text in [
            // No separator: `10s = 5` is not `10` and `s = 5`.
            "a = 10s = 5",
            "a = \"x\"b = 1",
            "s {}b = 1",
            // Expressions (ruling M4c-Q52).
            "a = 1 + 2 b = 3",
            "a = x b = 3",
            "a = x ? 1 : 2",
            "a = f(1) b = 3",
            "a = 1\na = x\n",
            "s { a = - 1 }",
            "s { a = 1 - x }",
            "s { a = 1.\nx }",
            "a = <<E\n${\nE}\nE",
            // Not closed, or closed wrongly.
            "a = \"x b = 1",
            "a = [1) b = 1",
            "a = [1 b = 1",
            "a = {1] b = 1",
            "a = <<E\nx b = 1",
            "a = << b = 1",
            "a = 1 /* b = 1",
            "a = \nb = 1",
            "a = 1, b = 2",
            "} b = 1",
            "s t",
        ] {
            assert_eq!(split(text), text);
        }
        // The rest is not read behind the depth that `parse_hcl` refuses.
        let deep = "s {\n".repeat(65) + "a = 1 b = 2";
        assert_eq!(split(&deep), deep);
        let allowed = "s {\n".repeat(64) + "a = 1 b = 2";
        assert_ne!(split(&allowed), allowed);
    }

    // req: AGT-001
    #[test]
    fn the_earlier_duplicate_is_blanked() {
        for (text, want) in [
            ("a = 1\na = 2\n", "     \na = 2\n"),
            ("a = \"é\" # x\na = 2", "        # x\na = 2"),
            (
                "a = [\n  1,\n]\nb = 1\na = 2",
                "     \n    \n \nb = 1\na = 2",
            ),
            ("a = 1 a = 2 a = 3", "      \n      \na = 3"),
            ("a = 1 b = 1 b = 2 a = 2", "      \n      \nb = 2 \na = 2"),
            (
                "a = 1\ns { a = 1 }\nt { a = 1 }",
                "a = 1\ns { a = 1 }\nt { a = 1 }",
            ),
            ("s {}\ns {}", "s {}\ns {}"),
        ] {
            assert_eq!(split(text), want, "{text}");
        }
    }

    // req: AGT-001
    #[test]
    fn line_map_names_the_position_in_the_file() {
        // Split: `é = 1 `, `b = 2`, `c = 3 `, `d = 4`.
        let (_, map) = split_attributes("é = 1 b = 2\nc = 3 d = 4\n");
        let at = |line, column| (map.original(line), map.column(line, column));
        assert_eq!(at(1, 3), (1, 3));
        assert_eq!(at(2, 1), (1, 7));
        assert_eq!(at(3, 1), (2, 1));
        assert_eq!(at(4, 5), (2, 11));
        assert_eq!(at(5, 1), (3, 1));
    }

    fn hcl_files(dir: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                hcl_files(&path, found);
            } else if path.extension().is_some_and(|e| e == "hcl") {
                found.push(path);
            }
        }
    }

    // req: AGT-001
    #[test]
    fn text_that_parses_is_unchanged_in_meaning() {
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures");
        let mut files = Vec::new();
        hcl_files(&fixtures, &mut files);
        let mut of_config = 0;
        for path in files {
            let text = std::fs::read_to_string(&path).unwrap();
            // Some fixtures are broken on purpose.
            if let Ok(body) = hcl::parse(&text) {
                assert_eq!(hcl::parse(&split(&text)).unwrap(), body, "{path:?}");
                of_config += usize::from(path.starts_with(fixtures.join("config")));
            }
        }
        // cfg/server.hcl and cfg/dir/c.hcl
        assert_eq!(of_config, 2);
    }

    /// The tokens that the pass looks at, loose or inside a string, a list, an
    /// object, a heredoc or a block, so that much of it parses.
    fn tokens() -> impl Strategy<Value = String> {
        const TOKENS: &str = "a~é~ b = 1~ b = \"x\"~ s {~}~\n~ ~=~\"~\\~${~$${~%{~[~]~(~)~{~,~1~-~+~true~.~?~:~#~//~/*~*/~<<E\n~<<-E\n~\nE~\r\n~\r~\t";
        const AROUND: [(&str, &str); 7] = [
            ("", ""),
            (" = \"", "\"\n"),
            (" = [", "]\n"),
            (" = {", "}\n"),
            (" = <<E\n", "\nE\n"),
            (" {", "}\n"),
            (" = 1 ", "\n"),
        ];
        let token = prop::sample::select(TOKENS.split('~').collect::<Vec<_>>());
        let item = (
            prop::sample::select(&AROUND[..]),
            prop::collection::vec(token, 0..6),
        );
        prop::collection::vec(item, 0..4).prop_map(|items| {
            let mut text = String::new();
            for (i, ((open, close), tokens)) in items.into_iter().enumerate() {
                let name = if open.is_empty() {
                    String::new()
                } else {
                    format!("n{i}")
                };
                text += &[&name, open, &tokens.concat(), close].concat();
            }
            text
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4096))]

        // req: ARC-6
        #[test]
        fn split_never_panics(text in any::<String>(), tokens in tokens()) {
            for text in [text, tokens] {
                let (split, map) = split_attributes(&text);
                // Without its newlines the text is as long as before: nothing is lost.
                let count = |t: &str| t.chars().filter(|&c| c != '\n').count();
                prop_assert_eq!(count(&split), count(&text));
                let lines = |t: &str| t.matches('\n').count() + 1;
                prop_assert_eq!(map.original(lines(&split)), lines(&text));
            }
        }

        // req: AGT-001
        #[test]
        fn tokens_that_parse_are_unchanged_in_meaning(text in tokens()) {
            if let Ok(body) = hcl::parse(&text) {
                let split = split(&text);
                prop_assert_eq!(hcl::parse(&split).ok(), Some(body));
                // More than the meaning: such a text needs no edit.
                prop_assert_eq!(split, text);
            }
        }
    }
}
