//! The streams of a command (ruling M7-Q15): all output goes through [`Io`], and it decides the exit
//! code if standard output does not take it.

use std::io::{self, Read, Write};
use std::process::ExitCode;

use serde::Serialize;
use serde_json::ser::PrettyFormatter;
use unsu_api::{Error, escape, os_text};

/// How `unsu` ends (cli.md §4, ruling M7-Q5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Exit {
    /// 0.
    Ok,
    /// 1: any error.
    Error,
    /// 2: `members` without a match; the child of `lock -child-exit-code` failed.
    NoMatch,
    /// 127: no command, or one that does not exist.
    Unknown,
    /// 141: nobody reads standard output any more. A shell shows this for SIGPIPE (cli.md §4.2).
    ClosedPipe,
}

impl From<Exit> for ExitCode {
    fn from(exit: Exit) -> Self {
        Self::from(match exit {
            Exit::Ok => 0,
            Exit::Error => 1,
            Exit::NoMatch => 2,
            Exit::Unknown => 127,
            Exit::ClosedPipe => 141,
        })
    }
}

/// Why a command ends early.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    /// Nobody reads standard output any more: no text, exit 141.
    ClosedPipe,
    /// A line for standard error, exit 1.
    Failed(String),
}

impl Stop {
    /// The end of a write that failed with `e`: `what` was to be done.
    #[must_use]
    pub fn write(what: &str, e: &Error) -> Self {
        Self::write_and(&format!("{what}: "), e, "")
    }

    /// [`write`](Self::write) with a line of the command's own behind the error, and what stands
    /// between `what` and the error at the end of `what`.
    #[must_use]
    pub fn write_and(what: &str, e: &Error, more: &str) -> Self {
        let mut text = format!("{what}{e}");
        // ruling: M7-Q12. unsu text
        let maybe = if e.may_have_been_done() {
            "The write may have been done: read before you write again."
        } else {
            ""
        };
        for line in [more, maybe].into_iter().filter(|line| !line.is_empty()) {
            text.push('\n');
            text.push_str(line);
        }
        Self::Failed(text)
    }
}

/// `value` as Go indents JSON (`fixtures/cli/more/f17-export.txt`), with a newline behind it.
///
/// # Errors
/// What serde says.
pub(crate) fn go_json(value: &impl Serialize, indent: &[u8]) -> Result<Vec<u8>, Stop> {
    let mut out = Vec::new();
    let format = PrettyFormatter::with_indent(indent);
    let mut json = serde_json::Serializer::with_formatter(&mut out, format);
    let written = value.serialize(&mut json);
    // unsu text
    written.map_err(|e| Stop::Failed(format!("the JSON cannot be written: {e}")))?;
    out.push(b'\n');
    // These stand in strings only.
    let mut out = String::from_utf8_lossy(&out).into_owned();
    for (c, escaped) in [
        ('<', "\\u003c"),
        ('>', "\\u003e"),
        ('&', "\\u0026"),
        ('\u{2028}', "\\u2028"),
        ('\u{2029}', "\\u2029"),
    ] {
        out = out.replace(c, escaped);
    }
    Ok(out.into_bytes())
}

/// For [`Io::written`]. unsu text
pub(crate) const DONE: &str = "The write was done.";

/// `text` for a terminal: with the escapes of [`escape`], but newlines and tabs stay. Names, keys and
/// values that others chose stand in it.
#[must_use]
pub fn printable(text: &str) -> String {
    let parts = text.split_inclusive(['\n', '\t']);
    let parts = parts.flat_map(|part| {
        let bare = part.trim_end_matches(['\n', '\t']);
        [
            escape(bare),
            part.get(bare.len()..).unwrap_or_default().to_owned(),
        ]
    });
    parts.collect()
}

/// Standard input, output and error. A standard output that is closed (`>&-`) or cannot be written to
/// (`1</dev/null`) loses the text without an error: Rust hides both.
pub struct Io<'a> {
    /// Standard input.
    pub stdin: &'a mut dyn Read,
    stdout: &'a mut dyn Write,
    stderr: &'a mut dyn Write,
    /// Why standard output takes nothing any more.
    broken: Option<Stop>,
    /// What was written to the cluster, for the case that `broken` hides it.
    done: String,
}

impl<'a> Io<'a> {
    /// The three streams of a process, or those of a test.
    pub fn new(
        stdin: &'a mut dyn Read,
        stdout: &'a mut dyn Write,
        stderr: &'a mut dyn Write,
    ) -> Self {
        Self {
            stdin,
            stdout,
            stderr,
            broken: None,
            done: String::new(),
        }
    }

    /// Writes `bytes` to standard output. A command that writes to the cluster uses
    /// [`written`](Self::written).
    ///
    /// # Errors
    /// [`Stop`], also for each call after the first that failed.
    pub fn out(&mut self, bytes: &[u8]) -> Result<(), Stop> {
        if self.broken.is_none() {
            self.broken = self.stdout.write_all(bytes).err().map(|e| stop(&e));
        }
        self.broken.clone().map_or(Ok(()), Err)
    }

    /// Writes `line` to standard output after a write to the cluster. If that fails the command still
    /// goes on, and [`finish`](Self::finish) says `done` beside the error, so that nobody takes it for
    /// that of the write, and also if a later write failed.
    pub fn written(&mut self, line: &str, done: &str) {
        done.clone_into(&mut self.done);
        let _ = self.out(format!("{line}\n").as_bytes());
    }

    /// Writes `line` and a newline to standard error, with [`printable`], so no command has to think
    /// of it. If that fails there is nobody to tell.
    pub fn err(&mut self, line: &str) {
        let _ = writeln!(self.stderr, "{}", printable(line));
    }

    /// Flushes standard output, for whoever waits for it.
    ///
    /// # Errors
    /// As [`out`](Self::out).
    pub(crate) fn flush(&mut self) -> Result<(), Stop> {
        self.stdout.flush().map_err(|e| stop(&e))
    }

    /// Flushes standard output and gives the exit code for a command that ended with `exit`.
    #[must_use]
    pub fn finish(mut self, exit: Exit) -> Exit {
        if self.broken.is_none() {
            self.broken = self.stdout.flush().err().map(|e| stop(&e));
        }
        match self.broken.take() {
            Some(_) if exit == Exit::Error => {
                if !self.done.is_empty() {
                    self.err(&self.done.clone());
                }
                exit
            }
            Some(Stop::ClosedPipe) => Exit::ClosedPipe,
            Some(Stop::Failed(why)) => {
                self.err(format!("{why}\n{}", self.done).trim_end());
                Exit::Error
            }
            None => exit,
        }
    }
}

fn stop(e: &io::Error) -> Stop {
    match e.kind() {
        io::ErrorKind::BrokenPipe => Stop::ClosedPipe,
        // unsu text
        _ => Stop::Failed(format!("cannot write to standard output: {}", os_text(e))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails, if `lazy` only when it is flushed.
    struct Broken {
        kind: io::ErrorKind,
        lazy: bool,
    }

    impl Write for Broken {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.lazy {
                Ok(bytes.len())
            } else {
                Err(self.kind.into())
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(self.kind.into())
        }
    }

    /// What a command gives whose output breaks, that ends with `exit`, and standard error.
    fn end(kind: io::ErrorKind, lazy: bool, exit: Exit) -> (Result<(), Stop>, Exit, String) {
        let (mut out, mut err) = (Broken { kind, lazy }, Vec::new());
        let mut stdin = io::empty();
        let mut io = Io::new(&mut stdin, &mut out, &mut err);
        let first = io.out(b"a line\n");
        assert_eq!(io.out(b"another\n"), first);
        let exit = io.finish(exit);
        (first, exit, String::from_utf8(err).expect("UTF-8"))
    }

    // req: CLI-002 (cli.md §4, ruling M7-Q5)
    #[test]
    fn exit_codes() {
        for (exit, code) in [
            (Exit::Ok, 0),
            (Exit::Error, 1),
            (Exit::NoMatch, 2),
            (Exit::Unknown, 127),
            (Exit::ClosedPipe, 141),
        ] {
            // It can only be compared as text.
            let (got, want) = (ExitCode::from(exit), ExitCode::from(code));
            assert_eq!(format!("{got:?}"), format!("{want:?}"));
        }
    }

    // req: CLI-002 (ruling M7-Q15; `fixtures/cli/more/f10-output.txt`)
    #[test]
    fn a_closed_pipe_is_quiet() {
        let pipe = io::ErrorKind::BrokenPipe;
        for (lazy, first) in [(false, Err(Stop::ClosedPipe)), (true, Ok(()))] {
            for exit in [Exit::Ok, Exit::NoMatch] {
                let want = (first.clone(), Exit::ClosedPipe, String::new());
                assert_eq!(end(pipe, lazy, exit), want);
            }
            // An error that the command told of counts more.
            assert_eq!(end(pipe, lazy, Exit::Error).1, Exit::Error);
        }
    }

    // req: CLI-002 (ruling M7-Q15)
    #[test]
    fn a_full_disk_is_an_error() {
        let full = io::ErrorKind::StorageFull;
        let text = "cannot write to standard output: no storage space";
        let (first, exit, err) = end(full, false, Exit::Ok);
        assert_eq!(first, Err(Stop::Failed(text.to_owned())));
        assert_eq!((exit, err), (Exit::Error, format!("{text}\n")));
        let (first, exit, err) = end(full, true, Exit::Ok);
        assert_eq!(first, Ok(()));
        assert_eq!((exit, err), (Exit::Error, format!("{text}\n")));
        // The command has told of an error already.
        let (_, exit, err) = end(full, false, Exit::Error);
        assert_eq!((exit, err), (Exit::Error, String::new()));
    }

    // req: CLI-002
    #[test]
    fn output_goes_where_it_belongs() {
        let (mut stdin, mut out, mut err) = (io::empty(), Vec::new(), Vec::new());
        let mut io = Io::new(&mut stdin, &mut out, &mut err);
        assert_eq!(io.out(b"\xff\n"), Ok(()));
        // A terminal would obey what somebody put into a name.
        io.err("a\u{1b}[2J\r\u{202e} line\n\tand another");
        assert_eq!(io.finish(Exit::NoMatch), Exit::NoMatch);
        assert_eq!(out, b"\xff\n");
        let err = String::from_utf8(err).expect("UTF-8");
        assert_eq!(err, "a\\x1b[2J\\r\\u202e line\n\tand another\n");
    }
}
