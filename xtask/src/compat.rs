//! `cargo xtask fixtures compat`: a replay of API scenarios against unsu, compared with the
//! recordings of Consul and with a list of known failures (`compat-api`, spec 08 section 5).

use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use clap::Parser;
use kiyome_xtask::fixtures::{self, Scenario};
use serde_json::{Value, json};

/// Compares a replay of scenarios with their recordings.
#[derive(Debug, Parser)]
#[command(name = "xtask fixtures compat")]
struct Args {
    /// The recordings of Consul; the scenarios are in `scenarios` beside this directory.
    #[arg(long)]
    recorded: PathBuf,
    /// The recordings of unsu. One that is not there differs in every step.
    #[arg(long)]
    actual: PathBuf,
    /// The known failures: `scenario/step # reason` on a line.
    #[arg(long)]
    known: PathBuf,
    /// Names of the scenarios that ran.
    #[arg(required = true)]
    names: Vec<String>,
}

/// What is said of a step that the replay does not have.
pub const MISSING: &str = "missing in the replay";

/// Runs the command. Returns the exit code of the process.
pub fn run(
    args: impl IntoIterator<Item = OsString>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    exit_code(args, out, err, compat)
}

/// Runs a comparison with its arguments: 0 if it passes, 2 if the call is wrong, else 1.
pub fn exit_code<A: Parser>(
    args: impl IntoIterator<Item = OsString>,
    out: &mut impl Write,
    err: &mut impl Write,
    compare: fn(&A, &mut dyn Write) -> Result<bool>,
) -> u8 {
    let args = match A::try_parse_from(args) {
        Ok(args) => args,
        Err(e) => {
            let _ = write!(err, "{}", e.render());
            return if e.use_stderr() { 2 } else { 0 };
        }
    };
    match compare(&args, out) {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(e) => {
            let _ = writeln!(err, "error: {e:#}");
            1
        }
    }
}

/// Prints what differs and what is wrong with the list. Whether the run passes.
fn compat(args: &Args, out: &mut dyn Write) -> Result<bool> {
    let list = read_list(&args.known)?;
    let mut found = Vec::new();
    let mut whole = 0;
    for name in &args.names {
        let differences = differences(args, name)?;
        whole += usize::from(differences.is_empty());
        found.extend(differences);
    }
    let total = std::fs::read_dir(scenarios(args))?.count();
    let all = args.names.len() == total;
    let ran = |step: &str| {
        let scenario = step.split('/').next().unwrap_or_default();
        all || args.names.iter().any(|name| name == scenario)
    };
    let mut ok = check_list(&list, &found, ran, out)?;
    // ruling: M5-Q28; at least 17 of the 20 since the agent has its services
    if all && whole * 20 < total * 17 {
        ok = false;
        writeln!(out, "fewer than 85 % of the scenarios pass")?;
    }
    writeln!(out, "{whole} of {} scenarios pass", args.names.len())?;
    Ok(ok)
}

/// The text of the list of known failures.
pub fn read_list(path: &Path) -> Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))
}

/// Prints the differences, each with its name on the list of known failures, and what is wrong
/// with the list: `name # reason` on a line. `ran` says whether a name was compared. Whether the
/// list explains every difference and nothing else.
pub fn check_list(
    list: &str,
    found: &[(String, String)],
    ran: impl Fn(&str) -> bool,
    out: &mut dyn Write,
) -> Result<bool> {
    let known: Vec<(&str, &str)> = list
        .lines()
        .map(|line| line.split_once('#').unwrap_or((line, "")))
        .map(|(name, reason)| (name.trim(), reason.trim()))
        .filter(|(name, _)| !name.is_empty())
        .collect();
    let mut ok = true;
    for (name, difference) in found {
        // No reason on the list explains that there is no answer.
        let listed = !difference.starts_with(MISSING) && known.iter().any(|(k, _)| k == name);
        ok &= listed;
        let mark = if listed { " (known)" } else { "" };
        writeln!(out, "{name}: {difference}{mark}")?;
    }
    for (name, reason) in known {
        if reason.is_empty() {
            ok = false;
            writeln!(out, "{name}: no reason on the list")?;
        }
        if ran(name) && !found.iter().any(|(differing, _)| differing == name) {
            ok = false;
            writeln!(out, "{name}: on the list, but nothing differs")?;
        }
    }
    Ok(ok)
}

fn scenarios(args: &Args) -> PathBuf {
    args.recorded.with_file_name("scenarios")
}

/// What differs in scenario `name`, each with its `scenario/step`.
fn differences(args: &Args, name: &str) -> Result<Vec<(String, String)>> {
    let scenario = Scenario::load(&scenarios(args).join(format!("{name}.toml")))?;
    let recorded = fixtures::read(&args.recorded.join(format!("{name}.json")))?;
    let actual = args.actual.join(format!("{name}.json"));
    let actual = if actual.exists() {
        fixtures::read(&actual)?
    } else {
        json!({"scenario": name, "steps": []})
    };
    let steps = |recording: &Value| -> Vec<String> {
        let steps = recording.pointer("/steps").and_then(Value::as_array);
        let names = steps.into_iter().flatten().map(|s| s.pointer("/name"));
        names
            .map(|n| n.and_then(Value::as_str).unwrap_or("?").to_owned())
            .collect()
    };
    let (names, replayed) = (steps(&recorded), steps(&actual).len());

    let mut found = Vec::new();
    for difference in fixtures::compare(&recorded, &actual, &scenario.normalize) {
        // `/steps/3/response/status: …`
        let (pointer, what) = difference.split_once(": ").unwrap_or((&difference, ""));
        let mut parts = pointer.trim_start_matches('/').splitn(3, '/');
        let (first, number, rest) = (parts.next(), parts.next(), parts.next());
        let step = number.and_then(|n| names.get(n.parse::<usize>().ok()?));
        match (step, rest) {
            (Some(step), Some(rest)) => {
                found.push((format!("{name}/{step}"), format!("/{rest}: {what}")));
            }
            // The number of steps; those that are missing are named below.
            _ if pointer == "/steps" && replayed < names.len() => {}
            _ => found.push((
                format!("{name}/{}", first.unwrap_or_default()),
                what.to_owned(),
            )),
        }
    }
    let missing = names.iter().skip(replayed);
    found.extend(missing.map(|s| (format!("{name}/{s}"), MISSING.to_owned())));
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Recordings of `names` in a directory of their own. Each scenario has the steps `a` and `b`,
    /// which answer 200 in the recording and, until a test writes another one, in the replay.
    struct Case(tempfile::TempDir);

    impl Case {
        fn new(names: &[&str]) -> Self {
            let case = Self(tempfile::tempdir().unwrap());
            std::fs::create_dir(case.0.path().join("scenarios")).unwrap();
            for name in names {
                let file = case.0.path().join(format!("scenarios/{name}.toml"));
                let text = format!(
                    "name = \"{name}\"\n[normalize]\nvolatile_keys = [\"Age\"]\n\
                     [[step]]\nname = \"a\"\npath = \"/a\"\n[[step]]\nname = \"b\"\npath = \"/b\"\n"
                );
                std::fs::write(file, text).unwrap();
                case.write("recorded", name, &[200, 200]);
                case.write("actual", name, &[200, 200]);
            }
            case
        }

        /// A recording in which the steps answer with these statuses.
        fn write(&self, dir: &str, name: &str, statuses: &[u16]) {
            let steps: Vec<_> = ["a", "b"]
                .iter()
                .zip(statuses)
                .map(|(step, status)| {
                    // `Age` differs in each file, and the scenario masks it.
                    json!({"name": step, "response": {"status": status, "body": {"Age": dir}}})
                })
                .collect();
            let file = self.0.path().join(dir).join(format!("{name}.json"));
            fixtures::write(&file, &json!({"scenario": name, "steps": steps})).unwrap();
        }

        /// The exit code and the output of the command with this list.
        fn run(&self, known: &str, names: &[&str]) -> (u8, String) {
            let dir = self.0.path();
            std::fs::write(dir.join("known"), known).unwrap();
            let mut args: Vec<OsString> = vec!["compat".into()];
            for (flag, path) in [
                ("--recorded", "recorded"),
                ("--actual", "actual"),
                ("--known", "known"),
            ] {
                args.extend([flag.into(), dir.join(path).into()]);
            }
            args.extend(names.iter().map(OsString::from));
            let (mut out, mut err) = (Vec::new(), Vec::new());
            let code = run(args, &mut out, &mut err);
            out.extend(err);
            (code, String::from_utf8(out).unwrap())
        }
    }

    // req: API-001
    #[test]
    fn no_difference_passes() {
        let (code, out) = Case::new(&["s", "t"]).run("# a comment\n\n", &["s", "t"]);
        assert_eq!((code, out.as_str()), (0, "2 of 2 scenarios pass\n"));
    }

    // req: API-001
    #[test]
    fn a_listed_difference_passes() {
        let case = Case::new(&["s", "t"]);
        case.write("actual", "s", &[200, 404]);
        let (code, out) = case.run("s/b # not served yet\n", &["s"]);
        assert_eq!(code, 0, "{out}");
        let line = "s/b: /response/status: expected 200, got 404 (known)\n";
        assert_eq!(out, format!("{line}0 of 1 scenarios pass\n"));
    }

    // req: API-001
    #[test]
    fn a_difference_that_is_not_listed_fails() {
        let case = Case::new(&["s", "t"]);
        case.write("actual", "s", &[404, 404]);
        let (code, out) = case.run("s/b # not served yet\n", &["s"]);
        assert_eq!(code, 1);
        assert!(
            out.contains("s/a: /response/status: expected 200, got 404\n"),
            "{out}"
        );
        assert!(out.ends_with("0 of 1 scenarios pass\n"), "{out}");
    }

    // req: API-001
    #[test]
    fn a_line_without_a_difference_fails_if_its_scenario_ran() {
        let case = Case::new(&["s", "t"]);
        let (code, out) = case.run("s/b # not served yet\n", &["s"]);
        assert_eq!(code, 1);
        assert!(
            out.contains("s/b: on the list, but nothing differs\n"),
            "{out}"
        );
        let (code, out) = case.run("s/b # not served yet\n", &["t"]);
        assert_eq!(code, 0, "{out}");
        // Nobody runs a scenario that does not exist: seen when all run.
        let (code, out) = case.run("nope/b # a typo\n", &["s", "t"]);
        assert_eq!(code, 1);
        assert!(out.contains("nope/b: on the list"), "{out}");
    }

    // req: API-001
    #[test]
    fn a_missing_step_is_a_difference() {
        let case = Case::new(&["s", "t"]);
        case.write("actual", "s", &[200]);
        let (code, out) = case.run("", &["s"]);
        assert_eq!(code, 1);
        assert_eq!(out, "s/b: missing in the replay\n0 of 1 scenarios pass\n");
        // No replay at all, as when the recorder gave up. No line on the list explains that.
        std::fs::remove_file(case.0.path().join("actual/s.json")).unwrap();
        let (code, out) = case.run("s/a # x\ns/b # x\n", &["s"]);
        assert_eq!(code, 1);
        let lines = "s/a: missing in the replay\ns/b: missing in the replay\n";
        assert_eq!(out, format!("{lines}0 of 1 scenarios pass\n"));
    }

    // req: API-001
    #[test]
    fn a_step_too_many_is_a_difference() {
        let case = Case::new(&["s", "t"]);
        case.write("recorded", "s", &[200]);
        let (code, out) = case.run("", &["s"]);
        assert_eq!(code, 1);
        assert!(
            out.starts_with("s/steps: expected 1 items, got 2\n"),
            "{out}"
        );
    }

    // req: API-001
    #[test]
    fn a_line_without_a_reason_fails() {
        let case = Case::new(&["s", "t"]);
        case.write("actual", "s", &[200, 404]);
        for known in ["s/b\n", "s/b #  \n"] {
            let (code, out) = case.run(known, &["s"]);
            assert_eq!(code, 1);
            assert!(out.contains("s/b: no reason on the list\n"), "{out}");
        }
    }

    // req: API-001
    #[test]
    fn a_whole_run_needs_seventeen_of_twenty_scenarios() {
        let names: Vec<String> = (0..20).map(|n| format!("s{n}")).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let case = Case::new(&names);
        let mut known = Vec::new();
        for (n, name) in names.iter().enumerate().take(4) {
            case.write("actual", name, &[200, 404]);
            known.push(format!("{name}/b # not served yet\n"));
            let (code, out) = case.run(&known.concat(), &names);
            assert_eq!(code, u8::from(n == 3), "{out}");
            assert!(out.ends_with(&format!("{} of 20 scenarios pass\n", 19 - n)));
        }
        // A part of them has no such bar.
        assert_eq!(case.run(&known.concat(), &names[..4]).0, 0);
    }

    // req: API-001
    #[test]
    fn a_wrong_call_fails() {
        let case = Case::new(&["s"]);
        assert_eq!(case.run("", &[]).0, 2);
        let (code, out) = case.run("", &["nope"]);
        assert_eq!(code, 1);
        assert!(out.contains("nope.toml"), "{out}");
    }
}
