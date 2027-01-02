//! `unsu validate` (cli.md §6.10; ruling M7-Q28).

use std::ffi::OsString;
use std::path::PathBuf;

use clap::ArgAction;
use unsu_api::os_text;
use unsu_config::{ConfigError, Source, Sources, load};

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::Env;
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "It checks as `unsu agent` does, whose reader it uses. What a file refers to, such as \
                  certificates, is not looked at."
)]
pub(crate) struct Validate {
    /// The format of all files, whatever their extension: hcl or json
    #[arg(long, value_name = "FORMAT")]
    config_format: Option<String>,
    /// Print nothing if the config is valid, warnings neither
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    quiet: bool,
    /// All files of the config: they are checked together, those of a directory in the order of
    /// their names
    #[arg(value_name = "FILE_OR_DIRECTORY")]
    paths: Vec<OsString>,
}

impl Run for Validate {
    #[expect(clippy::unused_async_trait_impl, reason = "it asks no agent")]
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let format = self.config_format.filter(|f| !f.is_empty());
        let format = format.map(|f| f.parse()).transpose().map_err(|_: &str| {
            // The closing quote is missing there too.
            Stop::Failed("-config-format must be either 'hcl' or 'json".to_owned())
        })?;
        if self.paths.is_empty() {
            let why = "Must specify at least one config file or directory";
            return Err(Stop::Failed(why.to_owned()));
        }
        if self.paths.iter().any(|path| path.is_empty()) {
            // unsu text
            let why = "an argument is empty: name a config file or directory";
            return Err(Stop::Failed(why.to_owned()));
        }
        let source = |path: OsString| {
            let path = PathBuf::from(path);
            if path.is_dir() {
                Source::Dir(path)
            } else {
                Source::File(path)
            }
        };
        let loaded = load(&Sources {
            sources: self.paths.into_iter().map(source).collect(),
            format,
            ..Sources::default()
        });
        let loaded =
            loaded.map_err(|e| Stop::Failed(format!("Config validation failed: {}", why(&e))))?;
        let warnings = unsu_agent::check_files(loaded.definitions, (&loaded.config).into())
            .map_err(|e| Stop::Failed(format!("Config validation failed: {e}")))?;
        // ruling: M14-Q6: those that Consul finds only in a reload too.
        let (_, of_watches) = unsu_agent::check_watches(loaded.watches)
            .map_err(|e| Stop::Failed(format!("Config validation failed: {e}")))?;
        if self.quiet {
            return Ok(Exit::Ok);
        }
        io.out(b"Configuration is valid!\n")?;
        for warning in loaded.warnings.iter().chain(&warnings).chain(&of_watches) {
            io.err(warning);
        }
        if !loaded.ignored.is_empty() {
            // unsu text
            io.err(&format!(
                "config keys that have no effect in unsu yet: {}",
                loaded.ignored.join(", ")
            ));
        }
        Ok(Exit::Ok)
    }
}

/// cli.md §6.10: as the agent says it, but for a file that the system refuses.
pub(crate) fn why(e: &ConfigError) -> String {
    match e {
        ConfigError::Read { path, error } if error.raw_os_error().is_some() => {
            let (path, error) = (path.display(), os_text(error));
            format!("config: Open failed on {path}. open {path}: {error}")
        }
        _ => e.refusal(),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::Path;

    use crate::command::tests::unsu;
    use crate::io::Exit;

    const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures");

    /// Compares what `unsu` gives with what was recorded. The cases that differ stand in `differ`,
    /// each with its reason.
    struct Compare {
        differ: &'static [(&'static str, &'static str)],
        seen: usize,
        wrong: Vec<String>,
    }

    impl Compare {
        fn new(differ: &'static [(&'static str, &'static str)]) -> Self {
            let (seen, wrong) = (0, Vec::new());
            Self {
                differ,
                seen,
                wrong,
            }
        }

        fn case(
            &mut self,
            name: &str,
            got: &(Exit, String, String),
            want: &(Exit, String, String),
        ) {
            self.seen += 1;
            let differs = self.differ.iter().any(|(n, _)| *n == name);
            // The texts may differ, but not these, unless that is the reason.
            let excused = [DEPRECATED, NO_START].map(|why| self.differ.contains(&(name, why)));
            let excused = excused.contains(&true);
            let same = (&got.0, &got.1) == (&want.0, &want.1);
            if (got == want) == differs || !(same || excused) {
                self.wrong
                    .push(format!("{name}\n   got {got:?}\n  want {want:?}"));
            }
        }

        fn end(self, cases: usize) {
            assert!(self.wrong.is_empty(), "{}", self.wrong.join("\n"));
            assert_eq!(self.seen, cases);
            assert!(self.differ.iter().all(|(_, why)| !why.is_empty()));
        }
    }

    /// ruling: M9-Q19
    const NO_START: &str = "no agent starts with it";
    const IGNORED: &str = "the keys without an effect are named";
    const PLACE: &str = "a place only, as the text of a parser can quote a secret";
    const FILE: &str = "the file is named too";
    const FIRST: &str = "only the first problem is named";
    const DEPRECATED: &str = "unsu does not know the old name of the key";

    const DIFFER: &[(&str, &str)] = &[
        ("validate-wrong-format", PLACE),
        ("validate-bad-syntax", PLACE),
        ("validate-lswal", IGNORED),
        ("validate-lsbolt", IGNORED),
        ("validate-lsver", IGNORED),
        ("validate-lsver2", IGNORED),
        ("validate-rjw", IGNORED),
        ("validate-ui", IGNORED),
        ("validate-uidir", IGNORED),
        ("validate-sttlbad", FILE),
    ];

    const MORE_DIFFER: &[(&str, &str)] = &[
        ("bootstrap_expect = 1", "one line for one thing"),
        (
            "bootstrap_expect = 2",
            "says in unsu's words why two servers are too few",
        ),
        ("a deprecated key", DEPRECATED),
        ("deprecated ACL keys", DEPRECATED),
        ("a warning and an error", DEPRECATED),
        ("two unknown keys", FIRST),
        ("two wrong types", FIRST),
        ("an unknown key and a wrong type", FIRST),
        ("a service with an error", NO_START),
        ("a duration without a unit", FILE),
    ];

    fn exit(code: &str) -> Exit {
        match code.trim() {
            "0" => Exit::Ok,
            "1" => Exit::Error,
            other => panic!("{other}"),
        }
    }

    // req: CLI-001, CLI-003 (cli.md §6.10)
    #[test]
    fn recorded_cases() {
        let mut compare = Compare::new(DIFFER);
        for (golden, configs) in [
            ("cli/golden", "cli/config"),
            ("config/golden", "config/cfg/validate"),
        ] {
            let configs = format!("{FIXTURES}/{configs}");
            for entry in fs::read_dir(format!("{FIXTURES}/{golden}")).expect(golden) {
                let path = entry.expect("a file").path();
                let name = path.file_name().and_then(|n| n.to_str()).expect("a name");
                let Some(name) = name
                    .strip_suffix(".cmd")
                    .filter(|n| n.starts_with("validate-"))
                else {
                    continue;
                };
                let read = |ending| fs::read_to_string(path.with_extension(ending)).expect(name);
                let line = read("cmd").replace("/c/", &format!("{configs}/"));
                let args = line.split_whitespace().skip_while(|w| *w == "consul");
                let (code, out, err) = unsu(&args.collect::<Vec<_>>());
                let got = (code, out, err.replace(&configs, "/c"));
                let want = (exit(&read("code")), read("stdout"), read("stderr"));
                compare.case(name, &got, &want);
            }
        }
        compare.end(64);
    }

    // req: CLI-001, CLI-003 (`fixtures/cli/more/f16-validate.txt`)
    #[test]
    fn more_recorded_cases() {
        let text = fs::read_to_string(format!("{FIXTURES}/cli/more/f16-validate.txt"));
        let text = text.expect("the recording");
        let mut compare = Compare::new(MORE_DIFFER);
        let mut dir = tempfile::tempdir().expect("a directory");
        for section in text.split("\n## ") {
            let (head, body) = section.split_once('\n').expect("a head");
            let (name, what) = head
                .trim_start_matches("## ")
                .rsplit_once(": ")
                .expect(head);
            if what == "files" {
                dir = tempfile::tempdir().expect("a directory");
                let base = dir.path().to_str().expect("UTF-8");
                fs::create_dir(format!("{base}/cfg")).expect("a directory");
                fs::write(format!("{base}/afile"), "").expect("written");
                let mut file = String::new();
                for line in body.lines() {
                    let begins = line.split_once(": ").filter(|(f, _)| f.contains('.'));
                    let rest = if let Some((name, rest)) = begins {
                        file = format!("{base}/cfg/{name}");
                        fs::write(&file, "").expect("written");
                        rest
                    } else {
                        line
                    };
                    let before = fs::read_to_string(&file).expect("read");
                    let rest = rest.replace("/tmp/w/", &format!("{base}/"));
                    fs::write(&file, format!("{before}{rest}\n")).expect("written");
                }
                continue;
            }
            let base = dir.path().to_str().expect("UTF-8");
            let line = what.replace("/tmp/w/", &format!("{base}/"));
            let (code, out, err) = unsu(&line.split_whitespace().skip(1).collect::<Vec<_>>());
            let got = (code, out, err.replace(base, "/tmp/w"));
            let all = |start: &str| {
                let lines = body.lines().filter_map(|l| l.strip_prefix(start));
                lines.flat_map(|l| [l, "\n"]).collect::<String>()
            };
            let want = (exit(&all("exit ")), all("stdout: "), all("stderr: "));
            compare.case(name, &got, &want);
        }
        compare.end(39);
    }

    fn write(dir: &Path, name: &str, text: &str) -> String {
        let path = dir.join(name);
        fs::write(&path, text).expect("written");
        path.to_str().expect("UTF-8").to_owned()
    }

    // req: SEC-004
    #[test]
    fn a_syntax_error_does_not_show_the_key() {
        let dir = tempfile::tempdir().expect("a directory");
        for (name, text) in [
            ("a.hcl", "encrypt = \"c2VjcmV0\" }"),
            ("b.hcl", "encrypt = c2VjcmV0"),
            ("c.json", "{\"encrypt\": \"c2VjcmV0\""),
            ("d.json", "c2VjcmV0"),
            ("e.hcl", "encrypt = \"c2VjcmV0"),
        ] {
            let (exit, out, err) = unsu(&["validate", &write(dir.path(), name, text)]);
            assert_eq!((exit, &*out), (Exit::Error, ""));
            assert!(err.starts_with("Config validation failed: "), "{err}");
            assert!(!err.contains("c2Vj"), "{err}");
        }
    }

    // req: SEC-004
    #[test]
    fn a_key_writes_no_line_of_its_own() {
        let dir = tempfile::tempdir().expect("a directory");
        for text in [
            r#"{"bad\nConfiguration is valid!": 1}"#,
            r#"{"ports": {"bad\n\tConfiguration is valid!": 1}}"#,
            r#"{"node_meta": {"bad\nConfiguration is valid!": {}}}"#,
            r#"{"tagged_addresses": {"bad\nConfiguration is valid!": "x"}}"#,
            r#"{"service": {"name": "a", "bad\nConfiguration is valid!": 1}}"#,
        ] {
            let (exit, out, err) = unsu(&["validate", &write(dir.path(), "a.json", text)]);
            assert_eq!((exit, &*out), (Exit::Error, ""), "{text}");
            let line = |l: &str| l.trim_start().starts_with("Configuration");
            assert!(!err.lines().any(line), "{err}");
        }
    }

    // req: CLI-001
    #[test]
    fn an_empty_path() {
        let want = "an argument is empty: name a config file or directory\n";
        for args in [&["validate", ""][..], &["validate", "/nofile", ""]] {
            assert_eq!(unsu(args), (Exit::Error, String::new(), want.to_owned()));
        }
    }

    // req: SEC-004
    #[test]
    fn a_config_does_not_steer_the_terminal() {
        let dir = tempfile::tempdir().expect("a directory");
        for (name, text) in [
            ("a.json", r#"{"data_dir": "/x", "a\u001b[2J": 1}"#),
            ("a.json", r#"{"data_dir": "/x", "bind_addr": "\u001b[2J"}"#),
            ("a\u{1b}[2J.json", "{}x"),
        ] {
            let (exit, _, err) = unsu(&["validate", &write(dir.path(), name, text)]);
            assert_eq!(exit, Exit::Error);
            assert!(err.contains("\\x1b") && !err.contains('\u{1b}'), "{err:?}");
        }
    }

    // req: CLI-001
    #[test]
    fn a_file_that_cannot_be_read() {
        let dir = tempfile::tempdir().expect("a directory");
        let path = write(dir.path(), "a.hcl", "");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).expect("mode 0");
        // Root reads it all the same.
        if fs::read(&path).is_err() {
            let want = format!(
                "Config validation failed: config: Open failed on {path}. open {path}: \
                 permission denied\n"
            );
            let got = unsu(&["validate", &path]);
            assert_eq!(got, (Exit::Error, String::new(), want));
        }
        let got = unsu(&["validate", "/dev/null"]);
        assert_eq!(got.0, Exit::Error);
        let got = unsu(&["validate", "-config-format=hcl", "/dev/null"]);
        // unsu text
        let want = "Config validation failed: Error reading /dev/null: not a regular file\n";
        assert_eq!(got, (Exit::Error, String::new(), want.to_owned()));
    }

    // req: CLI-001 (ruling M7-Q28)
    #[test]
    fn keys_without_an_effect_are_named() {
        let dir = tempfile::tempdir().expect("a directory");
        let text = "data_dir = \"/tmp/x\"\nenable_debug = true\nretry_max_wan = 1";
        let path = write(dir.path(), "a.hcl", text);
        let (exit, out, err) = unsu(&["validate", &path]);
        assert_eq!((exit, &*out), (Exit::Ok, "Configuration is valid!\n"));
        let want = "config keys that have no effect in unsu yet: enable_debug, retry_max_wan\n";
        assert_eq!(err, want);
        let got = unsu(&["validate", "-quiet", &path]);
        assert_eq!(got, (Exit::Ok, String::new(), String::new()));
    }

    // req: CLI-001, AE-002 (ruling M9-Q12)
    #[test]
    fn definitions_are_checked_as_the_agent_does() {
        let dir = tempfile::tempdir().expect("a directory");
        let validate = |text: &str| {
            let file = dir.path().join("a.hcl");
            fs::write(&file, format!("data_dir = \"/d\"\n{text}")).expect("a file");
            unsu(&["validate", file.to_str().expect("UTF-8")])
        };
        let (exit, _, err) = validate("services { name = \"a\" }\nservice { name = \"a\" }");
        assert_eq!(exit, Exit::Ok);
        assert!(err.contains("service \"a\" does not count: "), "{err}");
        assert!(!err.contains("no effect"), "{err}");
        let (exit, _, err) = validate("check { name = \"k\", service_id = \"a\", ttl = \"1m\" }");
        assert_eq!(exit, Exit::Ok);
        assert!(err.contains("ServiceID \"a\" does not exist"), "{err}");
        for (check, why) in [
            (
                "http = \"http://x\"",
                "Invalid check: Interval must be > 0 for ",
            ),
            (
                "args = [\"x\"], interval = \"1s\"",
                "Scripts are disabled on this agent; ",
            ),
        ] {
            let service = format!("service {{ name = \"a\", check {{ {check} }} }}");
            let (exit, out, err) = validate(&service);
            assert_eq!((exit, &*out), (Exit::Error, ""));
            assert!(err.starts_with("Config validation failed: "), "{err}");
            let why = format!("a.hcl: service \"a\": {why}");
            assert!(err.contains(&why), "{err}");
        }
    }

    // req: CLI-001, WCH-001 (ruling M14-Q6)
    #[test]
    fn watches_are_checked_as_the_agent_does() {
        let dir = tempfile::tempdir().expect("a directory");
        let validate = |watch: &str| {
            let text = format!("data_dir = \"/d\"\nwatches {{ {watch} }}");
            unsu(&["validate", &write(dir.path(), "a.hcl", &text)])
        };
        let (exit, out, err) = validate("type = \"nodes\", args = []");
        assert_eq!((exit, &*out), (Exit::Ok, "Configuration is valid!\n"));
        assert!(
            err.ends_with("a.hcl: watches[0]: its args are empty, so nothing runs\n"),
            "{err}"
        );
        let (exit, out, err) = validate("type = \"nodes\"");
        assert_eq!((exit, &*out), (Exit::Error, ""));
        assert!(
            err.starts_with("Config validation failed: Failed to parse watch ("),
            "{err}"
        );
        assert!(
            err.ends_with("a.hcl: watches[0]): Must define a watch handler\n"),
            "{err}"
        );
    }
}
