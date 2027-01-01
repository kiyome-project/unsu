//! Go `flag`-style command lines (CLI-002; `docs/protocol/cli.md` §4), copied from ronin's
//! `ronin-cli` (ruling M4d-Q105).
//!
//! Flags are long names with one or two dashes, a value flag takes `=v` or the next word, a
//! bool flag takes `=true`/`=false` only, and parsing stops at the first positional argument
//! or `--`. [`go_flags`] rewrites such a command line into one clap reads the same way;
//! [`flag_error_text`] words clap's errors as the reference does.

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt as _;

/// An unknown flag's error, followed by `-<name>` (cli.md §4, `members-bad-flag`).
pub const FLAG_NOT_DEFINED: &str = "flag provided but not defined:";

/// Rewrites the arguments after a command's name into clap's form:
///
/// - `-x` and `--x` become `--x`; `-x=v` and `--x=v` become `--x=v`;
/// - a flag named in `value_flags` without `=` takes the next word as its
///   value, whatever it looks like (`-job -x` → `--job=-x`);
/// - any other flag is a bool flag, which takes a value only after `=`;
/// - parsing stops at the first positional argument (`-` included) or at
///   `--`: `--` is emitted, then every remaining argument unchanged;
/// - `-h` is `-help`, as with Go's `flag`; a value of it is dropped.
///
/// A value may be any bytes; a flag whose name is no UTF-8 text gets U+FFFD, which no name has.
#[must_use]
pub fn go_flags(args: Vec<OsString>, value_flags: &[&str]) -> Vec<OsString> {
    let mut out = Vec::with_capacity(args.len() + 1);
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        if arg == "--" {
            out.push(arg);
            break;
        }
        let mut parts = arg.as_bytes().splitn(2, |b| *b == b'=');
        // A name that is no UTF-8 is that of an unknown flag then.
        let text = String::from_utf8_lossy(parts.next().unwrap_or_default());
        let inline = parts.next().map(OsStr::from_bytes);
        let name = text
            .strip_prefix("--")
            .or_else(|| text.strip_prefix('-'))
            .filter(|r| !r.is_empty() || inline.is_some());
        let Some(name) = name else {
            out.push(OsString::from("--"));
            out.push(arg);
            break;
        };
        if matches!(name, "h" | "help") {
            // Without a value: clap would show it.
            out.push("--help".into());
            continue;
        }
        let mut flag = OsString::from(format!("--{name}"));
        let next = match inline {
            Some(value) => Some(value.to_owned()),
            None if value_flags.contains(&name) => iter.next(),
            None => None,
        };
        if let Some(value) = next {
            flag.push("=");
            flag.push(value);
        }
        out.push(flag);
    }
    out.extend(iter);
    out
}

/// `args` with the flags in front of the other words, for a command that takes them in any order; what
/// stands behind `--` is no flag.
pub(crate) fn flags_first(
    mut args: impl Iterator<Item = OsString>,
    value_flags: &[String],
) -> Vec<OsString> {
    let (mut flags, mut others) = (Vec::new(), vec![OsString::from("--")]);
    while let Some(arg) = args.next() {
        if arg == "--" {
            others.extend(args);
            break;
        }
        let text = arg.to_string_lossy().into_owned();
        let Some(name) = text.strip_prefix('-').filter(|name| !name.is_empty()) else {
            others.push(arg);
            continue;
        };
        let name = name.strip_prefix('-').unwrap_or(name);
        let value = value_flags.iter().any(|f| f == name);
        flags.push(arg);
        flags.extend(value.then(|| args.next()).flatten());
    }
    flags.extend(others);
    flags
}

/// The flags of `cmd` that take a value: every named argument that needs
/// at least one value. Bool flags take zero or one (`=false`).
#[must_use]
pub fn value_flags(cmd: &clap::Command) -> Vec<String> {
    let mut cmd = cmd.clone();
    cmd.build();
    cmd.get_arguments()
        .filter(|a| !a.is_positional())
        .filter(|a| a.get_num_args().is_some_and(|r| r.min_values() > 0))
        .filter_map(|a| a.get_long().map(str::to_owned))
        .collect()
}

/// How the reason of a value [`go_bool`] refuses begins.
const PARSE_BOOL: &str = "strconv.ParseBool:";

/// The values a bool flag takes after `=`.
///
/// # Errors
///
/// Any other value (cli.md §4, `autopilot-set-config-bad-bool`).
pub fn go_bool(value: &str) -> Result<bool, String> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(format!("{PARSE_BOOL} parsing {value:?}: invalid syntax")),
    }
}

/// A number from 0 to 2^64 - 1.
///
/// # Errors
///
/// Any other text (`fixtures/cli/more/f8-put.txt`).
pub fn go_uint(value: &str) -> Result<u64, String> {
    // Rust would take a `+`.
    let digits = value.bytes().all(|b| b.is_ascii_digit());
    let number = value.parse().ok().filter(|_| digits);
    number.ok_or_else(|| "parse error".to_owned())
}

/// A number that may be below 0.
///
/// # Errors
///
/// As [`go_uint`].
pub fn go_int(value: &str) -> Result<i64, String> {
    value.parse().map_err(|_| "parse error".to_owned())
}

/// The flags whose value is a secret.
const SECRET_FLAGS: [&str; 2] = ["encrypt", "token"];

/// The other flags of Consul that begin with one of these names.
const LONGER_FLAGS: [&str; 2] = ["token-file", "token-dirs"];

/// The first line of a flag error for a clap error: the recorded text for an unknown flag and
/// for a bad bool value (cli.md §4), else unsu's own. It repeats no word that is no flag: it may
/// be a secret that a stray blank cut off from its flag. The name of an unknown flag ends at the
/// first character that no flag has, and behind the name of one of [`SECRET_FLAGS`] in any case, so
/// neither `-encrypt:KEY` nor `-EncryptKEY` shows a key.
#[must_use]
pub fn flag_error_text(e: &clap::Error) -> String {
    use clap::error::{ContextKind, ContextValue, ErrorKind};
    let text = |kind| match e.get(kind) {
        Some(ContextValue::String(s)) => s.as_str(),
        _ => "",
    };
    // clap shows a flag as `--name`, `--name=v`, `--name <NAME>` or `--name[=<NAME>]`.
    let arg = text(ContextKind::InvalidArg);
    let name = arg
        .trim_start_matches('-')
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
        .next()
        .unwrap_or_default();
    match e.kind() {
        ErrorKind::UnknownArgument if arg.starts_with('-') => {
            let glued = |s: &&&str| {
                let start = name.get(..s.len()).unwrap_or_default();
                name.len() > s.len()
                    && !LONGER_FLAGS.contains(&name)
                    && start.eq_ignore_ascii_case(s)
            };
            match SECRET_FLAGS.iter().find(glued) {
                Some(secret) => format!("{FLAG_NOT_DEFINED} -{secret}…"),
                None => format!("{FLAG_NOT_DEFINED} -{name}"),
            }
        }
        // unsu text
        ErrorKind::UnknownArgument => {
            "unexpected argument: this command takes flags only (the argument is not shown, as it \
             may be a secret)"
                .to_owned()
        }
        // unsu text
        ErrorKind::InvalidSubcommand => {
            "unknown command (it is not shown, as it may be a secret)".to_owned()
        }
        ErrorKind::ValueValidation => {
            let why = std::error::Error::source(e).map_or_else(String::new, ToString::to_string);
            let value = text(ContextKind::InvalidValue);
            if why.starts_with(PARSE_BOOL) {
                format!("invalid boolean value {value:?} for -{name}: {why}")
            } else {
                // `fixtures/cli/more/f8-put.txt`
                format!("invalid value {value:?} for flag -{name}: {why}")
            }
        }
        // unsu text
        ErrorKind::InvalidValue if text(ContextKind::InvalidValue).is_empty() => {
            format!("-{name} needs a value")
        }
        // unsu text
        ErrorKind::TooManyValues => format!("-{name} takes no value"),
        _ => {
            let rendered = e.render().to_string();
            let first = rendered.lines().next().unwrap_or_default();
            first.strip_prefix("error: ").unwrap_or(first).to_owned()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    // req: CLI-002 (Go flag parsing stops at the first positional argument)
    #[test]
    fn positional_stops_flag_parsing() {
        assert_eq!(
            go_flags(os(&["web", "-json"]), &[]),
            os(&["--", "web", "-json"])
        );
        assert_eq!(
            go_flags(os(&["-verbose", "web", "-json", "--"]), &[]),
            os(&["--verbose", "--", "web", "-json", "--"])
        );
        assert_eq!(
            go_flags(os(&["-verbose", "--", "-json"]), &[]),
            os(&["--verbose", "--", "-json"])
        );
        assert_eq!(go_flags(os(&["-", "-x"]), &[]), os(&["--", "-", "-x"]));
        assert_eq!(go_flags(os(&["--", "--"]), &[]), os(&["--", "--"]));
        assert_eq!(go_flags(os(&[]), &[]), os(&[]));
    }

    // req: CLI-002 (`--verbose` is accepted like `-verbose`)
    #[test]
    fn double_dash_long_flags() {
        assert_eq!(
            go_flags(os(&["--verbose", "-json", "--t=x", "-address=a=b"]), &[]),
            os(&["--verbose", "--json", "--t=x", "--address=a=b"])
        );
        assert_eq!(go_flags(os(&["-h"]), &[]), os(&["--help"]));
        // A value of `-h` is dropped: clap would show it.
        assert_eq!(go_flags(os(&["--h=1"]), &[]), os(&["--help"]));
        assert_eq!(go_flags(os(&["-help=1"]), &[]), os(&["--help"]));
    }

    // req: CLI-002 (a bool flag takes a value only after `=`)
    #[test]
    fn bool_flag_with_value() {
        assert_eq!(
            go_flags(os(&["-verbose=false", "true"]), &["t"]),
            os(&["--verbose=false", "--", "true"])
        );
        assert_eq!(go_bool("true"), Ok(true));
        assert_eq!(go_bool("T"), Ok(true));
        assert_eq!(go_bool("1"), Ok(true));
        assert_eq!(go_bool("False"), Ok(false));
        assert_eq!(go_bool("0"), Ok(false));
        // cli.md §4
        assert_eq!(
            go_bool("maybe"),
            Err("strconv.ParseBool: parsing \"maybe\": invalid syntax".into())
        );
    }

    // req: CLI-002 (a value flag takes the next word, whatever it is)
    #[test]
    fn value_flag_takes_next_word() {
        assert_eq!(
            go_flags(
                os(&["-per-page", "1", "-job", "-x", "--t", "--"]),
                &["per-page", "job", "t"]
            ),
            os(&["--per-page=1", "--job=-x", "--t=--"])
        );
        assert_eq!(go_flags(os(&["-job"]), &["job"]), os(&["--job"]));
        assert_eq!(
            go_flags(os(&["-job", "a", "b"]), &["job"]),
            os(&["--job=a", "--", "b"])
        );
    }

    // req: CLI-002
    #[test]
    fn arguments_that_are_no_text() {
        use std::os::unix::ffi::OsStringExt;
        let bad = OsString::from_vec(vec![0x2d, 0xff, 0xfe]);
        let args = vec![OsString::from("-v"), bad.clone(), OsString::from("-x")];
        assert_eq!(
            go_flags(args, &[]),
            os(&["--v", "--\u{fffd}\u{fffd}", "--x"])
        );
        // Behind the name of a flag any bytes may stand: a path.
        let path = OsString::from_vec(b"-ca-path=/\xff".to_vec());
        let want = OsString::from_vec(b"--ca-path=/\xff".to_vec());
        assert_eq!(go_flags(vec![path], &["ca-path"]), vec![want]);
        let bad = OsString::from_vec(vec![0xff]);
        let want = vec![OsString::from("--"), bad.clone(), OsString::from("-x")];
        assert_eq!(go_flags(vec![bad.clone(), "-x".into()], &[]), want);
        let mut value = OsString::from("--job=");
        value.push(&bad);
        assert_eq!(
            go_flags(vec![OsString::from("-job"), bad], &["job"]),
            vec![value]
        );
    }

    #[derive(Debug, clap::Parser)]
    struct Probe {
        #[arg(long)]
        job: Option<String>,
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
              value_parser = go_bool)]
        verbose: Option<bool>,
        #[arg(long)]
        count: Option<i64>,
        args: Vec<String>,
    }

    // req: CLI-002
    #[test]
    fn value_flags_are_those_needing_a_value() {
        use clap::CommandFactory;
        assert_eq!(value_flags(&Probe::command()), ["job", "count"]);
    }

    fn clap_error(args: &[&str]) -> clap::Error {
        use clap::Parser;
        Probe::try_parse_from(std::iter::once("probe").chain(args.iter().copied())).unwrap_err()
    }

    // req: CLI-002 (unknown flags read as recorded)
    #[test]
    fn unknown_flags_read_like_go() {
        assert_eq!(
            flag_error_text(&clap_error(&["--nope"])),
            "flag provided but not defined: -nope"
        );
        assert_eq!(
            flag_error_text(&clap_error(&["--nope=1"])),
            "flag provided but not defined: -nope"
        );
        // unsu text: what is glued to the name of a secret's flag is not shown.
        for (flag, shown) in [
            ("--encrypt", "-encrypt"),
            ("--encrypt:c2Vj", "-encrypt"),
            ("--encryptc2Vj", "-encrypt…"),
            ("--encrypt-c2Vj=", "-encrypt…"),
            ("--Encryptc2Vj", "-encrypt…"),
            ("--ENCRYPT-c2Vj=x", "-encrypt…"),
            ("--ENCRYPT", "-ENCRYPT"),
            ("--encode", "-encode"),
            ("--token-c2Vj", "-token…"),
            ("--tokenc2Vj=x", "-token…"),
            ("--TOKENc2Vj", "-token…"),
            ("--token:c2Vj", "-token"),
            // flags of their own
            ("--token-file=x", "-token-file"),
            ("--token-dirs", "-token-dirs"),
            ("--token-filec2Vj", "-token…"),
        ] {
            assert_eq!(
                flag_error_text(&clap_error(&[flag])),
                format!("flag provided but not defined: {shown}")
            );
        }
    }

    // req: SEC-004
    #[test]
    fn a_value_that_a_flag_does_not_take_is_not_repeated() {
        use clap::CommandFactory;
        let cmd = Probe::command().arg(
            clap::Arg::new("on")
                .long("on")
                .action(clap::ArgAction::SetTrue),
        );
        let e = cmd
            .try_get_matches_from(["probe", "--on=c2Vj"])
            .unwrap_err();
        assert_eq!(flag_error_text(&e), "-on takes no value");
    }

    // req: SEC-004
    #[test]
    fn an_argument_that_is_no_flag_is_not_repeated() {
        use clap::error::{ContextKind, ContextValue, ErrorKind};
        let mut odd = clap::Error::new(ErrorKind::UnknownArgument);
        odd.insert(ContextKind::InvalidArg, ContextValue::Bool(true));
        let mut word = clap::Error::new(ErrorKind::UnknownArgument);
        word.insert(
            ContextKind::InvalidArg,
            ContextValue::String("a-secret".into()),
        );
        for e in [clap::Error::new(ErrorKind::UnknownArgument), odd, word] {
            let text = flag_error_text(&e);
            assert!(
                text.starts_with("unexpected argument") && !text.contains("a-secret"),
                "{text}"
            );
        }
    }

    // req: SEC-004
    #[test]
    fn a_command_that_is_none_is_not_repeated() {
        let cmd = clap::Command::new("probe").subcommand(clap::Command::new("on"));
        let e = cmd.try_get_matches_from(["probe", "c2Vj"]).unwrap_err();
        assert_eq!(
            flag_error_text(&e),
            "unknown command (it is not shown, as it may be a secret)"
        );
    }

    // req: CLI-002
    #[test]
    fn bad_values_name_their_flag() {
        for (args, want) in [
            // cli.md §4
            (
                &["--verbose=maybe"][..],
                "invalid boolean value \"maybe\" for -verbose: strconv.ParseBool: parsing \"maybe\": invalid syntax",
            ),
            (
                &["--count=x"],
                "invalid value \"x\" for flag -count: invalid digit found in string",
            ),
            (&["--job"], "-job needs a value"),
        ] {
            assert_eq!(flag_error_text(&clap_error(args)), want);
        }
    }
}
