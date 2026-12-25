//! A reader for HCL1 (config.md §3.1, §3.2; ruling M4d-Q121). One pass over the text: only the
//! lines of a heredoc are read a second time, to take their indentation off. It recurses once
//! per level, up to [`MAX_DEPTH`].

use zeroize::Zeroizing;

use crate::tree::{MAX_DEPTH, Map, Node};

/// Where and why the text is refused. Never the text, which may hold `encrypt` (SEC-004).
#[derive(Debug)]
pub(crate) struct Fault {
    offset: usize,
    what: &'static str,
}

impl Fault {
    /// unsu text. The line and the column in `text`, both from 1: lines end with LF, and a
    /// column is a character (§3.2, "Position").
    pub(crate) fn show(&self, text: &str) -> String {
        let before = text.get(..self.offset).unwrap_or(text);
        let line = before.matches('\n').count() + 1;
        let column = before.chars().rev().take_while(|&c| c != '\n').count() + 1;
        format!("{} at line {line}, column {column}", self.what)
    }
}

type Read<T> = Result<T, Fault>;

fn fault<T>(offset: usize, what: &'static str) -> Read<T> {
    Err(Fault { offset, what })
}

/// `text` as an object.
pub(crate) fn read(text: &str) -> Read<Map> {
    // §3.2, "Characters and lines": refused also in strings, heredocs and comments.
    if let Some(offset) = text.find(['\0', '\u{e123}']) {
        return fault(offset, "forbidden character");
    }
    Reader { text, at: 0 }.items(0)
}

struct Reader<'a> {
    text: &'a str,
    /// The offset of the next character.
    at: usize,
}

impl<'a> Reader<'a> {
    fn rest(&self) -> &'a str {
        self.text.get(self.at..).unwrap_or_default()
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn next(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.at += c.len_utf8();
        Some(c)
    }

    fn eat(&mut self, token: &str) -> bool {
        let found = self.rest().starts_with(token);
        if found {
            self.at += token.len();
        }
        found
    }

    /// The characters from here on that `of` takes.
    fn run(&mut self, of: impl Fn(char) -> bool) -> &'a str {
        let rest = self.rest();
        let start = self.at;
        self.at += rest.find(|c| !of(c)).unwrap_or(rest.len());
        self.since(start)
    }

    /// The text since `start`.
    fn since(&self, start: usize) -> &'a str {
        self.text.get(start..self.at).unwrap_or_default()
    }

    /// A syntax error at the next character.
    fn wrong<T>(&self) -> Read<T> {
        fault(self.at, "syntax error")
    }

    /// Skips white space and comments.
    fn skip(&mut self) -> Read<()> {
        loop {
            self.run(|c| matches!(c, ' ' | '\t' | '\r' | '\n'));
            if self.eat("#") || self.eat("//") {
                self.run(|c| c != '\n');
            } else if self.eat("/*") {
                let Some(end) = self.rest().find("*/") else {
                    return fault(self.text.len(), "comment not terminated");
                };
                self.at += end + 2;
            } else {
                return Ok(());
            }
        }
    }

    /// What a file holds or, inside of `depth` objects, lists and labels, what an object holds
    /// up to its `}`.
    fn items(&mut self, depth: usize) -> Read<Map> {
        let mut map = Map::new();
        loop {
            self.skip()?;
            match self.peek() {
                None if depth == 0 => return Ok(map),
                Some('}') if depth > 0 => {
                    self.at += 1;
                    return Ok(map);
                }
                _ => {}
            }
            let name = self.name()?;
            self.skip()?;
            let mut labels = Vec::new();
            while !matches!(self.peek(), Some('{' | '=')) {
                self.check(depth + labels.len())?;
                labels.push(self.name()?);
                self.skip()?;
            }
            if self.peek() == Some('=') {
                if !labels.is_empty() {
                    return self.wrong();
                }
                self.at += 1;
                self.skip()?;
            }
            let start = self.at;
            let value = self.value(depth + labels.len())?;
            let value = labels
                .into_iter()
                .rev()
                .fold(value, |inner, label| Node::Map(Map::from([(label, inner)])));
            if !add(&mut map, name, value) {
                return fault(start, "name repeated with another kind of value");
            }
            self.skip()?;
            self.eat(",");
        }
    }

    /// A name or a label.
    fn name(&mut self) -> Read<String> {
        let start = self.at;
        match self.peek() {
            Some('"') => return Ok(std::mem::take(&mut *self.string()?)),
            Some(c) if c == '_' || is_letter(c) => {}
            _ => return self.wrong(),
        }
        match self.word() {
            "true" | "false" => fault(start, "syntax error"),
            name => Ok(name.to_owned()),
        }
    }

    fn word(&mut self) -> &'a str {
        self.run(|c| is_letter(c) || c.is_numeric() || matches!(c, '_' | '-' | '.'))
    }

    /// Refuses one more level inside of `depth`.
    fn check(&self, depth: usize) -> Read<()> {
        if depth < MAX_DEPTH {
            return Ok(());
        }
        fault(self.at, "nesting deeper than 64 levels")
    }

    fn value(&mut self, depth: usize) -> Read<Node> {
        let start = self.at;
        match self.peek() {
            Some('"') => Ok(Node::Str(self.string()?)),
            Some('<') => Ok(Node::Str(self.heredoc()?)),
            Some('-' | '.' | '0'..='9') => self.number(),
            Some('{') => {
                self.check(depth)?;
                self.at += 1;
                Ok(Node::Map(self.items(depth + 1)?))
            }
            Some('[') => {
                self.check(depth)?;
                self.at += 1;
                self.list(depth + 1)
            }
            _ => match self.word() {
                "true" => Ok(Node::Bool(true)),
                "false" => Ok(Node::Bool(false)),
                _ => fault(start, "syntax error"),
            },
        }
    }

    /// A list behind its `[`. One comma or more stands between two values.
    fn list(&mut self, depth: usize) -> Read<Node> {
        let mut items = Vec::new();
        let mut separated = true;
        loop {
            self.skip()?;
            if self.eat(",") {
                separated = true;
            } else if self.eat("]") {
                return Ok(Node::List(items));
            } else if separated {
                items.push(self.value(depth)?);
                separated = false;
            } else {
                return self.wrong();
            }
        }
    }

    /// §3.2, "Numbers". It ends where it no longer fits.
    fn number(&mut self) -> Read<Node> {
        let digit = |c: char| c.is_ascii_digit();
        let start = self.at;
        let sign = if self.eat("-") { "-" } else { "" };
        if !sign.is_empty() && !self.peek().is_some_and(digit) {
            return fault(start, "syntax error");
        }
        let (digits, radix) = if self.eat("0x") || self.eat("0X") {
            let digits = self.run(|c| c.is_ascii_hexdigit());
            if digits.is_empty() {
                return self.wrong();
            }
            (digits, 16)
        } else {
            let digits = self.run(digit);
            let mut float = self.eat(".");
            if float && self.run(digit).is_empty() && digits.is_empty() {
                return fault(start, "syntax error");
            }
            if self.eat("e") || self.eat("E") {
                float = true;
                let _ = self.eat("+") || self.eat("-");
                if self.run(digit).is_empty() {
                    return self.wrong();
                }
            }
            if float {
                return match self.since(start).parse() {
                    Ok(f) if f64::is_finite(f) => Ok(Node::Float(f)),
                    _ => fault(start, "number out of range"),
                };
            }
            (digits, if digits.starts_with('0') { 8 } else { 10 })
        };
        i64::from_str_radix(&format!("{sign}{digits}"), radix)
            .map(Node::Int)
            .or_else(|_| {
                if radix == 8 && digits.contains(['8', '9']) {
                    return fault(start, "not an octal number");
                }
                fault(start, "not a 64-bit integer")
            })
    }

    /// §3.2, "Strings". Between `${` and its `}` the text stays as written, quotes and line
    /// breaks included; nothing is ever evaluated.
    fn string(&mut self) -> Read<Zeroizing<String>> {
        self.at += 1;
        let mut out = Zeroizing::new(String::new());
        let mut braces = 0_usize;
        loop {
            push(
                &mut out,
                self.run(|c| !matches!(c, '"' | '\\' | '\n' | '\r' | '$' | '{' | '}')),
            );
            let start = self.at;
            match self.next() {
                Some('"') if braces == 0 => return Ok(out),
                None => return fault(start, "string not terminated"),
                Some('\n') if braces == 0 => return fault(start, "string not terminated"),
                Some('\\') => {
                    let c = self.escape()?;
                    if braces == 0 {
                        push(&mut out, c.encode_utf8(&mut [0; 4]));
                        continue;
                    }
                }
                Some('$') if self.eat("{") => braces += 1,
                Some('{') if braces > 0 => braces += 1,
                Some('}') if braces > 0 => braces -= 1,
                Some('\r') if braces > 0 && self.peek() == Some('\n') => continue,
                Some(_) => {}
            }
            push(&mut out, self.since(start));
        }
    }

    /// The character of an escape behind its `\`.
    fn escape(&mut self) -> Read<char> {
        let start = self.at;
        let (digits, radix) = match self.next() {
            Some('a') => return Ok('\u{7}'),
            Some('b') => return Ok('\u{8}'),
            Some('f') => return Ok('\u{c}'),
            Some('n') => return Ok('\n'),
            Some('r') => return Ok('\r'),
            Some('t') => return Ok('\t'),
            Some('v') => return Ok('\u{b}'),
            Some(c @ ('\\' | '"')) => return Ok(c),
            Some('x') => (2, 16),
            Some('u') => (4, 16),
            Some('U') => (8, 16),
            Some('0'..='7') => {
                self.at = start;
                (3, 8)
            }
            _ => return fault(start, "syntax error"),
        };
        let mut code = 0;
        for _ in 0..digits {
            let Some(digit) = self.peek().and_then(|c| c.to_digit(radix)) else {
                return self.wrong();
            };
            self.at += 1;
            code = code * radix + digit;
        }
        match char::from_u32(code) {
            // Half of a surrogate pair is no character of its own.
            None if digits == 4 => Ok(char::REPLACEMENT_CHARACTER),
            // ruling: M4d-Q121, a code out of range makes Consul panic. A byte above 0x7f is
            // unsu's own refusal: §3.2 leaves open what Consul keeps of it.
            Some(c) if digits > 3 || c.is_ascii() => Ok(c),
            _ => fault(start, "escape out of range"),
        }
    }

    /// §3.1 and §3.2, "Heredocs".
    fn heredoc(&mut self) -> Read<Zeroizing<String>> {
        self.at += 1;
        if !self.eat("<") {
            return self.wrong();
        }
        let dash = self.eat("-");
        let delimiter = self.run(|c| is_letter(c) || c.is_numeric() || c == '_');
        if delimiter.is_empty() || !(self.eat("\n") || self.eat("\r\n")) {
            return self.wrong();
        }
        let open = fault(self.text.len(), "heredoc not terminated");
        let start = self.at;
        let mut lines = "";
        let indent = loop {
            let line = self.run(|c| c != '\n');
            // The closing line needs its line end too.
            if !self.eat("\n") {
                return open;
            }
            let line = line.strip_suffix('\r').unwrap_or(line);
            match line.strip_suffix(delimiter) {
                Some(indent) if indent.bytes().all(|b| matches!(b, b' ' | b'\t')) => break indent,
                _ => lines = self.since(start),
            }
        };
        // Consul refuses this one, so the text does not go on to the next delimiter.
        if dash && indent.is_empty() {
            return open;
        }
        let strip = dash && lines.split_inclusive('\n').all(|l| l.starts_with(indent));
        let mut out = Zeroizing::new(String::with_capacity(lines.len() + indent.len()));
        for line in lines.lines() {
            // `lines` takes CRLF for a line end too.
            out.push_str(if strip {
                line.strip_prefix(indent).unwrap_or(line)
            } else {
                line
            });
            out.push('\n');
        }
        if !dash {
            out.push_str(indent);
        }
        Ok(out)
    }
}

/// A letter of §3.2, "Names".
// shortcut: std has no general categories, so a few marks and symbols that Unicode calls
// alphabetic pass, and `²` as a digit; take a table when such a name must be refused.
fn is_letter(c: char) -> bool {
    c.is_alphabetic() && !c.is_numeric()
}

/// Appends `s`. A full buffer moves to a larger one here, as `String` would leave its bytes
/// behind without zeroizing them.
fn push(out: &mut Zeroizing<String>, s: &str) {
    if out.capacity() - out.len() < s.len() {
        let mut larger = Zeroizing::new(String::with_capacity((out.len() + s.len()) * 2));
        larger.push_str(out);
        *out = larger;
    }
    out.push_str(s);
}

/// Adds `value` as `name`: a repeated list is appended, repeated objects become a list, and of
/// two scalars of one kind the later counts (§3.1). False for another mixture.
fn add(map: &mut Map, name: String, value: Node) -> bool {
    let Some(first) = map.get_mut(&name) else {
        map.insert(name, value);
        return true;
    };
    match (first, value) {
        (Node::List(l), Node::List(mut later)) => l.append(&mut later),
        (Node::List(l), later @ Node::Map(_)) => l.push(later),
        (first @ Node::Map(_), later @ Node::Map(_)) => {
            let earlier = std::mem::replace(first, Node::List(Vec::new()));
            *first = Node::List(vec![earlier, later]);
        }
        // An empty list too, by unsu's own choice: §3.1 has it add and remove nothing.
        (first @ Node::Map(_), Node::List(mut later))
            if later.iter().all(|n| matches!(n, Node::Map(_))) =>
        {
            let earlier = std::mem::replace(first, Node::List(Vec::new()));
            later.insert(0, earlier);
            *first = Node::List(later);
        }
        // ruling: M4d-Q121. Consul reads some mixtures of scalars as the first one's kind.
        (first, later) if std::mem::discriminant(first) == std::mem::discriminant(&later) => {
            *first = later;
        }
        _ => return false,
    }
    true
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use std::time::{Duration, Instant};

    use proptest::prelude::*;

    use super::{Zeroizing, push, read};
    use crate::MAX_FILE_BYTES;
    use crate::tree::{MAX_DEPTH, Node};

    // req: ARC-6
    #[test]
    fn labels_objects_and_lists_count_as_levels() {
        let objects = |n| "a {".repeat(n) + &"}".repeat(n);
        let lists = |n| format!("a = {}{}", "[".repeat(n), "]".repeat(n));
        let labels = |n| format!("a {}{{}}", "b ".repeat(n - 1));
        for nested in [objects, lists, labels] as [fn(usize) -> String; 3] {
            assert!(read(&nested(MAX_DEPTH)).is_ok());
            assert!(read(&nested(MAX_DEPTH + 1)).is_err());
        }
    }

    // req: ARC-6
    #[test]
    fn the_largest_file_is_read_in_linear_time() {
        let size = usize::try_from(MAX_FILE_BYTES).unwrap();
        for (start, part) in [
            ("/*", "/*"),
            ("", "a=1 "),
            ("", "a=<<E\nE\n"),
            ("a=<<E\n", " E \n"),
            ("a=<<-E\n", " E\r"),
            ("a=\"", "${"),
            ("a=\"${", "\r\n"),
            ("a=0.", "9"),
            ("a=[", ","),
            ("a=", "["),
            ("a", "\n"),
            ("", "a=[1]\n"),
            ("", "a{}\n"),
            ("a{}", "a=[{}]\n"),
        ] {
            let mut text = String::with_capacity(size);
            text.push_str(start);
            text.push_str(&part.repeat((size - start.len()) / part.len()));
            let began = Instant::now();
            if let Err(fault) = read(&text) {
                fault.show(&text);
            }
            let took = began.elapsed();
            // A quadratic pass takes minutes.
            assert!(
                took < Duration::from_secs(30),
                "{start:?} {part:?}: {took:?}"
            );
        }
    }

    // req: ARC-6
    #[test]
    fn long_strings_and_heredocs_are_whole() {
        let text = "é\\n${\"}".repeat(1000);
        let lines = " x\r\n".repeat(1000);
        let map = read(&format!("a = \"{text}\" b = <<-E\n{lines} E\n")).unwrap();
        let is = |name: &str, want: String| matches!(&map[name], Node::Str(s) if **s == want);
        assert!(is("a", "é\n${\"}".repeat(1000)));
        assert!(is("b", "x\n".repeat(1000)));

        // A CR alone stays, and a line that only ends with the delimiter is text.
        let map = read("a = \"${b\rc}\" b = <<E\nxE\n x E\nE\n").unwrap();
        assert!(matches!(&map["a"], Node::Str(s) if **s == "${b\rc}"));
        assert!(matches!(&map["b"], Node::Str(s) if **s == "xE\n x E\n"));
    }

    // req: SEC-004
    #[test]
    fn a_full_buffer_is_replaced() {
        // `String` would grow to 100 and 400 bytes here, and leave its old bytes behind.
        let mut out = Zeroizing::new(String::new());
        push(&mut out, &"a".repeat(100));
        assert!(out.capacity() >= 200);
        push(&mut out, &"a".repeat(150));
        assert!(out.capacity() >= 500);
        assert_eq!(out.len(), 250);
    }

    /// The tokens of the grammar, and what comes close to one.
    fn tokens() -> impl Strategy<Value = String> {
        const TOKENS: &str = "a~é~ b = 1~ b = \"x\"~ = ~ s {~}~{~\"~\\~\\u00~\\777~\\xff~${~$~[~]~,~0~1~8~-~+~0x~e~.~true~null~#~//~/*~*/~/~<<E\n~<<-E\n~<<~\nE~E~ E\n~\n  E\n~\n~\r\n~\r~\t~ ~\0~\u{e123}~\u{feff}";
        let token = prop::sample::select(TOKENS.split('~').collect::<Vec<_>>());
        prop::collection::vec(token, 0..24).prop_map(|tokens| tokens.concat())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4096))]

        // req: ARC-6
        #[test]
        fn no_text_panics(any in any::<String>(), tokens in tokens()) {
            for text in [any, tokens] {
                if let Err(fault) = read(&text) {
                    prop_assert!(text.is_char_boundary(fault.offset), "{:?}", fault);
                }
            }
        }
    }
}
