//! `cargo xtask fixtures compat-cli`: the output of unsu's commands, compared with the recordings of
//! Consul and with a list of known failures (`compat-cli`, spec 08 section 5).

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use clap::Parser;

use crate::compat::{MISSING, check_list, exit_code, read_list};

/// Compares the output of commands with their recordings.
#[derive(Debug, Parser)]
#[command(name = "xtask fixtures compat-cli")]
struct Args {
    /// The recordings of Consul: `CASE.stdout`, `CASE.stderr` and `CASE.code`, as
    /// `fixtures/cli/record.sh` writes them.
    #[arg(long)]
    recorded: PathBuf,
    /// The output of unsu, in files of the same names.
    #[arg(long)]
    actual: PathBuf,
    /// The known failures: `CASE # reason` on a line.
    #[arg(long)]
    known: PathBuf,
    /// How many of the cases that do not wait must agree.
    #[arg(long, value_name = "PERCENT")]
    least: usize,
}

/// `unsu WORD -h` for the commands of later phases (rulings M7-Q6 and Q36). Whoever builds one takes it out.
const WAITING: [&str; 23] = [
    "acl",
    "config",
    "connect",
    "debug",
    "event",
    "exec",
    "force-leave",
    "intention",
    "join",
    "keygen",
    "keyring",
    "leave",
    "login",
    "logout",
    "maint",
    "monitor",
    "peering",
    "reload",
    "resource",
    "rtt",
    "tls",
    "troubleshoot",
    "watch",
];

/// The help of unsu does not name these (ruling M7-Q7); `help` is that of clap.
const NOT_COMPARED: [&str; 8] = [
    "disable-upgrade-migration",
    "h",
    "help",
    "namespace",
    "partition",
    "redundancy-zone-tag",
    "segment",
    "upgrade-version-tag",
];

/// Runs the command. Returns the exit code of the process.
pub fn run(
    args: impl IntoIterator<Item = OsString>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    exit_code(args, out, err, compat)
}

/// Prints what differs and what is wrong with the list. Whether the run passes.
fn compat(args: &Args, out: &mut dyn Write) -> Result<bool> {
    let list = read_list(&args.known)?;
    let (recorded, actual) = (cases(&args.recorded)?, cases(&args.actual)?);
    ensure!(
        !recorded.is_empty(),
        "no recordings in {}",
        args.recorded.display()
    );
    let mut found = Vec::new();
    let (mut agree, mut waiting) = (0, 0);
    for name in &recorded {
        let want = Case::read(&args.recorded, name)?;
        let want = want.with_context(|| format!("the recording {name} is not whole"))?;
        let got = Case::read(&args.actual, name)?;
        let word = name.strip_prefix("help-").filter(|w| WAITING.contains(w));
        let differences = match (got, word) {
            (None, _) => vec![MISSING.to_owned()],
            (Some(got), Some(word)) => got.waits(word),
            (Some(got), None) => want.differences(&got, name),
        };
        if word.is_some() {
            waiting += 1;
        } else if differences.is_empty() {
            agree += 1;
        }
        found.extend(differences.into_iter().map(|what| (name.clone(), what)));
    }
    let new = actual.difference(&recorded);
    found.extend(new.map(|name| (name.clone(), "not recorded".to_owned())));

    let mut ok = check_list(&list, &found, |_| true, out)?;
    let total = recorded.len() - waiting;
    if agree * 100 < total * args.least {
        ok = false;
        writeln!(out, "fewer than {} % of the cases agree", args.least)?;
    }
    let agree = format!("{agree} of {total} cases agree");
    writeln!(out, "{agree}, {waiting} wait for later phases")?;
    Ok(ok)
}

/// The names of the cases in `dir`.
fn cases(dir: &Path) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        let name = path.file_stem().unwrap_or_default().to_string_lossy();
        names.insert(name.into_owned());
    }
    Ok(names)
}

/// What a command did.
struct Case {
    code: String,
    stdout: String,
    stderr: String,
}

impl Case {
    /// Case `name` in `dir`; `None` if one of its files is not there.
    fn read(dir: &Path, name: &str) -> Result<Option<Self>> {
        let read = |what: &str| {
            let path = dir.join(format!("{name}.{what}"));
            match std::fs::read(&path) {
                Ok(bytes) => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
            }
        };
        let (code, stdout, stderr) = (read("code")?, read("stdout")?, read("stderr")?);
        Ok(code
            .zip(stdout)
            .zip(stderr)
            .map(|((code, stdout), stderr)| Self {
                code: code.trim().to_owned(),
                stdout,
                stderr,
            }))
    }

    /// What is wrong if this is not `unsu WORD` of a later phase.
    fn waits(&self, word: &str) -> Vec<String> {
        let text = format!("unsu {word} is not supported yet: it needs ");
        if self.code == "1" && self.stdout.is_empty() && self.stderr.starts_with(&text) {
            Vec::new()
        } else {
            vec![
                "it should wait for a later phase, with exit code 1 and a text that says so"
                    .to_owned(),
            ]
        }
    }

    /// How `got` differs. Help is unsu's own text (CLI-004): of it the code, the stream and the names
    /// of the flags count, also of the usage behind an error; of all else every byte (ruling M7-Q36).
    fn differences(&self, got: &Self, name: &str) -> Vec<String> {
        let mut found = Vec::new();
        if self.code != got.code {
            found.push(format!("code: expected {}, got {}", self.code, got.code));
        }
        let help = name.starts_with("help-") || name.starts_with("usage-");
        for (stream, want, got) in [
            ("stdout", &self.stdout, &got.stdout),
            ("stderr", &self.stderr, &got.stderr),
        ] {
            let what = if !help {
                text_that_differs(want, got)
            } else if want.is_empty() == got.is_empty() {
                flags_that_differ(want, got)
            } else {
                let is = |text: &str| if text.is_empty() { "nothing" } else { "a text" };
                Some(format!("expected {}, got {}", is(want), is(got)))
            };
            found.extend(what.map(|what| format!("{stream}: {what}")));
        }
        found
    }
}

fn text_that_differs(want: &str, got: &str) -> Option<String> {
    let error = want.find("\nUsage:\n").and_then(|at| want.get(..=at));
    match error.and_then(|error| got.strip_prefix(error)) {
        Some(usage) => flags_that_differ(want, usage),
        None => line_that_differs(want, got),
    }
}

/// The first line that is not the same.
fn line_that_differs(want: &str, got: &str) -> Option<String> {
    if want == got {
        return None;
    }
    // With its end: the last one may have none.
    let (mut want, mut got) = (want.split_inclusive('\n'), got.split_inclusive('\n'));
    let mut number = 1;
    loop {
        let (want, got) = (want.next(), got.next());
        if want != got {
            let text = |line: Option<&str>| line.map_or("the end".to_owned(), |l| format!("{l:?}"));
            let (want, got) = (text(want), text(got));
            return Some(format!("line {number}: expected {want}, got {got}"));
        }
        number += 1;
    }
}

fn flags_that_differ(want: &str, got: &str) -> Option<String> {
    let (want, got) = (flags(want), flags(got));
    let names = |names: Vec<&&str>, which: &str| {
        let names: Vec<_> = names.into_iter().map(|name| format!("-{name}")).collect();
        (!names.is_empty()).then(|| format!("{which} {}", names.join(", ")))
    };
    let less = names(want.difference(&got).collect(), "without");
    let more = names(got.difference(&want).collect(), "with");
    let all: Vec<_> = less.into_iter().chain(more).collect();
    (!all.is_empty()).then(|| all.join(", "))
}

/// The flags that a help text describes: `  -name` in that of Consul, where a line of prose stands
/// further in, and `      --name` in that of unsu.
fn flags(help: &str) -> BTreeSet<&str> {
    let names = help.lines().filter_map(|line| {
        let line = line
            .strip_prefix("  -")
            .or_else(|| line.trim_start().strip_prefix("--"))?;
        let end = |c: char| !c.is_ascii_alphanumeric() && c != '-';
        line.split(end).next().filter(|name| !name.is_empty())
    });
    names.filter(|name| !NOT_COMPARED.contains(name)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A case by its name, code, stdout and stderr.
    type Output<'a> = (&'a str, &'a str, &'a str, &'a str);

    /// The exit code and the output of the command.
    fn compare(
        recorded: &[Output<'_>],
        actual: &[Output<'_>],
        known: &str,
        least: &str,
    ) -> (u8, String) {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        for (side, cases) in [("recorded", recorded), ("actual", actual)] {
            let side = dir.join(side);
            std::fs::create_dir(&side).unwrap();
            for (name, code, stdout, stderr) in cases {
                for (what, text) in [("code", code), ("stdout", stdout), ("stderr", stderr)] {
                    std::fs::write(side.join(format!("{name}.{what}")), text).unwrap();
                }
            }
        }
        std::fs::write(dir.join("known"), known).unwrap();
        let mut args: Vec<OsString> = vec!["compat-cli".into(), "--least".into(), least.into()];
        for name in ["recorded", "actual", "known"] {
            args.extend([format!("--{name}").into(), dir.join(name).into()]);
        }
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run(args, &mut out, &mut err);
        out.extend(err);
        (code, String::from_utf8(out).unwrap())
    }

    const KV: Output<'_> = ("kv-get", "0", "a\nb\n", "");

    // req: CLI-003
    #[test]
    fn equal_output_passes() {
        let (code, out) = compare(
            &[KV],
            &[("kv-get", "0\n", "a\nb\n", "")],
            "# a comment\n",
            "100",
        );
        assert_eq!(
            (code, &*out),
            (0, "1 of 1 cases agree, 0 wait for later phases\n")
        );
    }

    // req: CLI-003
    #[test]
    fn every_difference_needs_a_line_with_a_reason() {
        for (got, what) in [
            (("kv-get", "1", "a\nb\n", ""), "code: expected 0, got 1"),
            (
                ("kv-get", "0", "a\nc\n", ""),
                "stdout: line 2: expected \"b\\n\", got \"c\\n\"",
            ),
            (
                ("kv-get", "0", "a\nb", ""),
                "stdout: line 2: expected \"b\\n\", got \"b\"",
            ),
            (
                ("kv-get", "0", "a\nb\n", "x"),
                "stderr: line 1: expected the end, got \"x\"",
            ),
        ] {
            let last = "0 of 1 cases agree, 0 wait for later phases\n";
            let (code, out) = compare(&[KV], &[got], "", "0");
            assert_eq!((code, out), (1, format!("kv-get: {what}\n{last}")));
            let (code, out) = compare(&[KV], &[got], "kv-get # why\n", "0");
            assert_eq!((code, out), (0, format!("kv-get: {what} (known)\n{last}")));
            let (code, out) = compare(&[KV], &[got], "kv-get\n", "0");
            assert_eq!(code, 1);
            assert!(out.contains("kv-get: no reason on the list\n"), "{out}");
        }
        let (code, out) = compare(&[KV], &[KV], "kv-get # why\n", "0");
        assert_eq!(code, 1);
        assert!(out.contains("on the list, but nothing differs"), "{out}");
    }

    // req: CLI-001, CLI-004
    #[test]
    fn of_help_the_flags_count() {
        let theirs = "Usage: consul kv get\n\n  -ca-file=<value>\n     Words of it, or\n     -token\n  \
                      -partition=<x>\n  -stale\n";
        let ours = "Usage: unsu kv get\n      --stale[=<STALE>]  x\n      --ca-file <PATH>  -token\n  \
                    -h, --help  x\n";
        for name in ["help-kv-get", "usage-kv"] {
            let (code, out) = compare(
                &[(name, "0", theirs, "")],
                &[(name, "0", ours, "")],
                "",
                "100",
            );
            assert_eq!(code, 0, "{out}");
        }
        let differs = |got: Output<'_>, what: &str| {
            let (code, out) = compare(&[("help-kv-get", "0", theirs, "")], &[got], "", "0");
            assert_eq!(code, 1);
            assert!(out.starts_with(&format!("help-kv-get: {what}\n")), "{out}");
        };
        let other = ours.replace("ca-file", "ca-fil");
        differs(
            ("help-kv-get", "0", &other, ""),
            "stdout: without -ca-file, with -ca-fil",
        );
        differs(("help-kv-get", "1", ours, ""), "code: expected 0, got 1");
        differs(
            ("help-kv-get", "0", "", ours),
            "stdout: expected a text, got nothing",
        );
    }

    // req: CLI-003, CLI-004 (golden file `members-bad-flag.stderr`)
    #[test]
    fn of_usage_behind_an_error_the_flags_count() {
        let theirs = "no flag -x\nUsage:\n  -wan\n    \tWords\n";
        let recorded = [("members-x", "1", "", theirs)];
        for (ours, want) in [
            ("no flag -x\nWords\n\nUsage: unsu\n      --wan  x\n", ""),
            ("no flag -x\nUsage:\n", "members-x: stderr: without -wan\n"),
            (
                "no flag -y\n      --wan  x\n",
                "members-x: stderr: line 1: expected \"no flag -x\\n\", got \"no flag -y\\n\"\n",
            ),
        ] {
            let (code, out) = compare(&recorded, &[("members-x", "1", "", ours)], "", "0");
            assert_eq!(code == 0, want.is_empty(), "{out}");
            assert!(out.starts_with(want), "{out}");
        }
    }

    // req: CLI-003
    #[test]
    fn no_line_excuses_a_case_that_is_missing() {
        let (code, out) = compare(&[KV, ("kv-put", "0", "", "")], &[KV], "kv-put # why\n", "0");
        assert_eq!(code, 1);
        assert!(out.starts_with("kv-put: missing in the replay\n"), "{out}");
        let (code, out) = compare(&[KV], &[KV, ("new", "0", "", "")], "", "0");
        assert_eq!(code, 1);
        assert!(out.starts_with("new: not recorded\n"), "{out}");
        let (code, out) = compare(&[], &[KV], "", "0");
        assert_eq!(code, 1);
        assert!(out.starts_with("error: no recordings in "), "{out}");
    }

    // req: CLI-003
    #[test]
    fn a_file_that_cannot_be_read_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("kv-get.code")).unwrap();
        let error = Case::read(dir.path(), "kv-get").err().unwrap();
        assert!(error.to_string().ends_with("kv-get.code"), "{error}");
    }

    // req: CLI-003
    #[test]
    fn a_recording_without_all_its_files_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("kv-get.code"), "0").unwrap();
        let args = Args {
            recorded: dir.path().into(),
            actual: dir.path().into(),
            known: "/dev/null".into(),
            least: 0,
        };
        let error = compat(&args, &mut Vec::new()).unwrap_err();
        assert_eq!(error.to_string(), "the recording kv-get is not whole");
    }

    // req: CLI-003 (ruling M7-Q36)
    #[test]
    fn enough_cases_have_to_agree() {
        let names: Vec<_> = (0..20).map(|n| format!("kv-{n}")).collect();
        let cases = |bad: usize| -> Vec<Output<'_>> {
            let cases = names.iter().enumerate();
            cases
                .map(|(n, name)| (&**name, "0", if n < bad { "x" } else { "" }, ""))
                .collect()
        };
        let known: Vec<_> = names
            .iter()
            .take(3)
            .map(|name| format!("{name} # why\n"))
            .collect();
        let known = known.concat();
        assert_eq!(compare(&cases(0), &cases(3), &known, "85").0, 0);
        let (code, out) = compare(&cases(0), &cases(3), &known, "86");
        assert_eq!(code, 1);
        let last =
            "fewer than 86 % of the cases agree\n17 of 20 cases agree, 0 wait for later phases\n";
        assert!(out.ends_with(last), "{out}");
    }

    // req: CLI-001 (ruling M7-Q6)
    #[test]
    fn a_command_that_waits_says_so() {
        let recorded = [KV, ("help-join", "0", "Usage: consul join\n", "")];
        let text = "unsu join is not supported yet: it needs client agents\n";
        let (code, out) = compare(&recorded, &[KV, ("help-join", "1", "", text)], "", "100");
        assert_eq!(
            (code, &*out),
            (0, "1 of 1 cases agree, 1 wait for later phases\n")
        );
        for got in [
            ("help-join", "0", "", text),
            ("help-join", "1", "x", text),
            ("help-join", "1", "", "unknown command: join\n"),
            ("help-join", "0", "Usage: unsu join\n", ""),
        ] {
            let (code, out) = compare(&recorded, &[KV, got], "", "0");
            assert_eq!(code, 1);
            assert!(out.starts_with("help-join: it should wait"), "{out}");
        }
    }
}
