use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc::{Receiver, channel};
use std::thread;

use unsu_api::KvPut;

use super::*;
use crate::flags::go_bool;
use crate::global::Connection;

/// Reads or writes the key `k`: a command as the later ones are, to test what all have in common.
#[derive(clap::Args)]
struct Probe {
    #[command(flatten)]
    connection: Connection,
    #[arg(long, value_parser = go_bool, num_args = 0..=1, require_equals = true,
          default_missing_value = "true")]
    cleanup_dead_servers: Option<bool>,
    #[arg(long)]
    name: Option<String>,
    words: Vec<OsString>,
}

impl Run for Probe {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        if self.name.is_some() || self.cleanup_dead_servers.is_some() {
            return Ok(Exit::NoMatch);
        }
        let client = self.connection.client(env, io)?;
        let failed = |e| Stop::Failed(format!("Error querying Consul agent: {e}"));
        if self.words.len() > 1 {
            let put = client.kv_put("k", b"v".to_vec(), KvPut::default());
            put.await.map_err(failed)?;
            return Ok(Exit::Ok);
        }
        let query = self.connection.query();
        let found = client.kv_get("k", &query).await.map_err(failed)?;
        let (index, _) = found.ok_or(Stop::Failed("nothing".to_owned()))?;
        io.out(format!("{index}\n").as_bytes())?;
        Ok(Exit::Ok)
    }
}

const PROBES: &[Entry] = &[(
    "kv",
    "Keys",
    Node::Group(&[("probe", "Reads a key", leaf::<Probe>())]),
)];

/// The exit code, standard output and standard error of `unsu ARGS`.
pub(crate) fn unsu(args: &[&str]) -> (Exit, String, String) {
    let (exit, out, err) = run_with(TREE, args, &[]);
    (exit.expect("not `agent`"), out, err)
}

type Vars<'a> = &'a [(&'a str, &'a str)];

/// The exit code, standard output and standard error of a command line.
fn run_os(
    tree: &'static [Entry],
    args: Vec<OsString>,
    vars: Vars<'_>,
) -> (Option<Exit>, String, String) {
    let env = |name: &str| {
        let found = vars.iter().find(|(n, _)| *n == name);
        found.map(|(_, v)| OsString::from(v))
    };
    let (mut stdin, mut out, mut err) = (std::io::empty(), Vec::new(), Vec::new());
    let exit = run_in(tree, args, &env, Io::new(&mut stdin, &mut out, &mut err));
    let text = |bytes| String::from_utf8(bytes).expect("UTF-8");
    (exit, text(out), text(err))
}

fn run_with(
    tree: &'static [Entry],
    args: &[&str],
    vars: Vars<'_>,
) -> (Option<Exit>, String, String) {
    run_os(tree, args.iter().map(OsString::from).collect(), vars)
}

pub(crate) fn golden(name: &str) -> String {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/golden");
    fs::read_to_string(format!("{dir}/{name}")).expect(name)
}

/// Reads a request: its head and its body.
pub(crate) fn request(stream: &mut impl Read) -> (String, Vec<u8>) {
    let (mut head, mut byte) = (Vec::new(), [0]);
    while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte).is_ok_and(|n| n > 0) {
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).expect("UTF-8");
    let len = head.to_lowercase();
    let len = len.lines().find_map(|l| l.strip_prefix("content-length: "));
    let mut body = vec![0; len.map_or(0, |n| n.parse().expect("a length"))];
    stream.read_exact(&mut body).expect("the body");
    (head, body)
}

/// A command that ran against a server.
pub(crate) struct Ran {
    pub exit: Exit,
    pub err: String,
    /// The first line, without the version of HTTP, and the body.
    pub requests: Vec<(String, Vec<u8>)>,
}

/// Runs `unsu ARGS` against a server that gives one of `answers` to each request, in this order;
/// `None` closes the connection in place of an answer, and so does the end of the list.
pub(crate) fn talk(
    args: &[&OsStr],
    stdin: &[u8],
    out: &mut dyn Write,
    answers: Vec<Option<(u16, String)>>,
) -> Ran {
    let answers = answers.into_iter();
    let answers = answers.map(|a| a.map(|(status, text)| (status, text.into_bytes())));
    talk_bytes(args, stdin, out, answers.collect())
}

/// [`talk`] with bodies that are no text.
pub(crate) fn talk_bytes(
    args: &[&OsStr],
    mut stdin: &[u8],
    out: &mut dyn Write,
    answers: Vec<Option<(u16, Vec<u8>)>>,
) -> Ran {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address").to_string();
    let (tx, rx) = channel();
    thread::spawn(move || {
        let answers = answers.into_iter().chain(std::iter::repeat(None));
        for (stream, answer) in listener.incoming().zip(answers) {
            let mut stream = stream.expect("a connection");
            let (head, body) = request(&mut stream);
            let line = head.lines().next().unwrap_or_default();
            let line = line.trim_end_matches(" HTTP/1.1").to_owned();
            if tx.send((line, body)).is_err() {
                return;
            }
            if let Some((status, body)) = answer {
                let len = body.len();
                // http-api.md §3.1: a 404 of the KV has it too.
                let index = "X-Consul-Index: 7\r\n";
                let head = format!("HTTP/1.1 {status} X\r\n{index}Content-Length: {len}\r\n\r\n");
                let _ = stream.write_all(&[head.as_bytes(), &body].concat());
            }
        }
    });
    let env = |name: &str| (name == "CONSUL_HTTP_ADDR").then(|| OsString::from(&address));
    let args = args.iter().map(|&a| a.to_owned()).collect();
    let mut err = Vec::new();
    let exit = run_in(TREE, args, &env, Io::new(&mut stdin, out, &mut err));
    Ran {
        exit: exit.expect("not `agent`"),
        err: String::from_utf8(err).expect("UTF-8"),
        requests: rx.try_iter().collect(),
    }
}

/// A server on loopback; its address and the requests.
fn server(answer: impl Fn(&str) -> String + Send + 'static) -> (String, Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address").to_string();
    let (tx, rx) = channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("a connection");
            let (head, _) = request(&mut stream);
            let answer = answer(&head);
            // First, so the request is there when the answer is.
            let _ = tx.send(head);
            let _ = stream.write_all(answer.as_bytes());
        }
    });
    (address, rx)
}

/// What `unsu ARGS` gives when the agent answers with `status` and `body`, and the first line of its
/// request.
pub(crate) fn asked(args: &[&str], status: u16, body: &str) -> ((Exit, String, String), String) {
    let len = body.len();
    let answer = format!("HTTP/1.1 {status} X\r\nContent-Length: {len}\r\n\r\n{body}");
    let (address, requests) = server(move |_| answer.clone());
    let (exit, out, err) = run_with(TREE, args, &[("CONSUL_HTTP_ADDR", &address)]);
    let head = requests.try_recv().unwrap_or_default();
    let line = head.lines().next().unwrap_or_default();
    ((exit.expect("not `agent`"), out, err), line.to_owned())
}

/// What a command gives: its exit code, standard output and standard error.
type Given = (Exit, String, String);

/// What the command line of a case in `fixtures/cli/agent` gives when `answer` has the status and the
/// body for each path, and what was recorded. Of a `gone-` case nobody answers.
pub(crate) fn agent_case(
    case: &str,
    answer: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> (Given, Given) {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/agent");
    let want = |what: &str| fs::read_to_string(format!("{dir}/{case}.{what}")).expect(case);
    let line = want("cmd");
    // The only thing that the shell of the recorder wrote another way is a space.
    let words = line.trim_end().replace("\\ ", "\0");
    let words: Vec<_> = words
        .split(' ')
        .skip(1)
        .map(|w| w.replace('\0', " "))
        .collect();
    let (address, _requests) = server(move |head| {
        let path = head.split(' ').nth(1).expect("a path");
        let (status, body) = answer(path);
        let len = body.len();
        format!("HTTP/1.1 {status} X\r\nContent-Length: {len}\r\n\r\n{body}")
    });
    let gone = case.starts_with("gone-");
    let address = if gone { "127.0.0.1:1" } else { &address };
    let words: Vec<_> = words.iter().map(String::as_str).collect();
    let (exit, out, err) = run_with(TREE, &words, &[("CONSUL_HTTP_ADDR", address)]);
    let code = if want("code").trim() == "0" {
        Exit::Ok
    } else {
        Exit::Error
    };
    let given = (exit.expect("not `agent`"), out, err);
    (given, (code, want("stdout"), want("stderr")))
}

// req: CLI-001, CLI-002, CLI-003 (agent-operations.md §2)
#[test]
fn a_command_of_enterprise_says_so() {
    for case in ["utilization", "utilization-argument", "utilization-today"] {
        let (got, want) = agent_case(case, |_| (200, String::new()));
        assert_eq!(got, want, "{case}");
    }
    let (_, help, _) = run_with(TREE, &["operator", "-h"], &[]);
    assert!(help.contains("  utilization  Only in"), "{help}");
}

const FOUND: &str = "[{\"Key\":\"k\",\"Value\":\"dg==\",\"Flags\":0,\"LockIndex\":0,\
                     \"CreateIndex\":7,\"ModifyIndex\":7}]";

fn found(_: &str) -> String {
    let len = FOUND.len();
    format!("HTTP/1.1 200 OK\r\nX-Consul-Index: 7\r\nContent-Length: {len}\r\n\r\n{FOUND}")
}

// req: CLI-001, CLI-002, CLI-004 (cli.md §4, rulings M7-Q5 and Q7)
#[test]
fn exit_codes() {
    let unexpected = "unexpected argument";
    for args in [
        &["version", "--", "-x"][..],
        &["version", "x"],
        &["version", "-"],
    ] {
        let (exit, _, err) = run_with(TREE, args, &[]);
        assert_eq!(exit, Some(Exit::Error));
        assert!(err.starts_with(unexpected), "{err}");
    }
    let (_, _, err) = run_with(TREE, &["version", "-bogus", "--", "-x"], &[]);
    assert!(
        err.starts_with("flag provided but not defined: -bogus\n"),
        "{err}"
    );
    for args in [&["version", "--"][..], &["version", "-h=x"], &["-h=x"]] {
        assert_eq!(run_with(TREE, args, &[]).0, Some(Exit::Ok), "{args:?}");
    }

    // Beside a recorded case: the same code and the same stream.
    for (args, case) in [
        (&[][..], "help-none"),
        (&["bogus"], "help-unknown"),
        (&["license"], "help-license"),
        (&["namespace"], "help-namespace"),
        (&["partition"], "help-partition"),
        (&["-h"], "help-top"),
        (&["--help"], "help-top"),
        (&["-help"], "help-top"),
        (&["help"], "help-top"),
        (&["--version"], "help-version-flag"),
        (&["-version"], "help-version-flag"),
        (&["operator"], "usage-kv"),
        (&["operator", "bogus"], "usage-kv-unknown"),
        (&["operator", "-h"], "help-operator"),
        (&["help", "operator"], "help-operator"),
        (&["version", "-h"], "help-version"),
        (&["help", "version"], "help-version"),
        (&["help", "bogus"], "help-unknown"),
        (&["version"], "version"),
        (&["version", "-bogus"], "members-bad-flag"),
        (&["version", "x"], "members-bad-flag"),
    ] {
        let (exit, out, err) = run_with(TREE, args, &[]);
        let code = match exit.expect("not `agent`") {
            Exit::Ok => "0",
            Exit::Error => "1",
            Exit::NoMatch => "2",
            Exit::Unknown => "127",
            Exit::ClosedPipe => "141",
        };
        let want = golden(&format!("{case}.code"));
        assert_eq!(code, want.trim(), "{args:?}");
        let silent = |stream| golden(&format!("{case}.{stream}")).is_empty();
        assert_eq!(out.is_empty(), silent("stdout"), "{args:?}: {out}");
        assert_eq!(err.is_empty(), silent("stderr"), "{args:?}: {err}");
        if !err.is_empty() {
            assert!(err.contains("Usage: unsu"), "{err}");
        }
    }

    // The first line of a flag error is the recorded one.
    let first = |text: &str| text.lines().next().map(str::to_owned);
    for (args, case) in [
        (&["kv", "probe", "-bogus"][..], "members-bad-flag"),
        (&["kv", "probe", "k", "-bogus"], ""),
        (
            &["kv", "probe", "-cleanup-dead-servers=maybe"],
            "autopilot-set-config-bad-bool",
        ),
    ] {
        let (exit, out, err) = run_with(PROBES, args, &[("CONSUL_HTTP_ADDR", "x://")]);
        assert_eq!((exit, &*out), (Some(Exit::Error), ""), "{args:?}");
        if case.is_empty() {
            // Behind an argument it is an argument, as with Go.
            assert!(!err.contains("Usage"), "{err}");
        } else {
            assert_eq!(first(&err), first(&golden(&format!("{case}.stderr"))));
            let usage = err.split_once('\n').map(|(_, usage)| usage);
            let usage = usage.unwrap_or_default();
            assert!(usage.starts_with("Usage: unsu kv probe"), "{err}");
        }
    }
    let (exit, _, err) = run_with(PROBES, &["kv", "probe", "-name"], &[]);
    assert_eq!(exit, Some(Exit::Error));
    assert!(err.starts_with("-name needs a value\n"), "{err}");
    // The value of a flag may look like another one; the last of two counts.
    let args = ["kv", "probe", "-name", "-h", "-name=x"];
    assert_eq!(run_with(PROBES, &args, &[]).0, Some(Exit::NoMatch));
}

// req: CLI-001, SEC-004 (ruling M7-Q5)
#[test]
fn an_unknown_command_is_named_unless_it_may_be_a_secret() {
    let hidden = "unknown command (it is not shown, as it may be a secret)";
    for (args, want) in [
        (&["bogus"][..], "unknown command: bogus"),
        (&["force-lave"], "unknown command: force-lave"),
        (&["-bogus"], hidden),
        (&["c2VjcmV0"], hidden),
        (&["b3aa1c5e-0000"], hidden),
        (&["operator", "bogus"], hidden),
        (&["help", "bogus"], "unknown command: bogus"),
        // These have a meaning only as the first word.
        (&["help", "help"], "unknown command: help"),
        (&["kv", "help"], hidden),
        (&["kv", "-version"], hidden),
    ] {
        let (_, _, err) = run_with(TREE, args, &[]);
        assert_eq!(err.lines().next(), Some(want), "{args:?}");
    }
}

// req: CLI-001 (ruling M7-Q6)
#[test]
fn commands_that_wait_say_so() {
    fn waiting(tree: &'static [Entry], before: &[&'static str], all: &mut Vec<Vec<&'static str>>) {
        for (name, _, node) in tree {
            let words = [before, &[*name]].concat();
            match node {
                Node::Waits(_) => all.push(words),
                Node::Group(tree) => waiting(tree, &words, all),
                Node::Leaf(..) | Node::Enterprise | Node::Agent => {}
            }
        }
    }
    let mut all = Vec::new();
    waiting(TREE, &[], &mut all);
    let names: Vec<_> = all.iter().map(|w| w.join(" ")).collect();
    // The table of the plan (`docs/superpowers/plans/2026-12-29-m7-cli.md`), then what comes with M7
    // itself: each goes away with its command.
    let mut want: Vec<_> = "connect,intention,peering,config,services export,\
        services exported-services,services imported-services,troubleshoot,acl,login,logout,tls,\
        event,exec,watch,reload,keyring,debug,resource,\
        operator feature,operator usage"
        .split(',')
        .collect();
    want.sort_unstable();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, want);
    for (words, name) in all.iter().zip(names) {
        let start = format!("unsu {name} is not supported yet: it needs ");
        for args in [
            words.clone(),
            [&**words, &["-h"]].concat(),
            [&**words, &["list", "-x"]].concat(),
            [&["help"], &**words].concat(),
        ] {
            let (exit, out, err) = run_with(TREE, &args, &[]);
            assert_eq!((exit, &*out), (Some(Exit::Error), ""), "{args:?}");
            assert!(err.starts_with(&start), "{err}");
            assert_eq!(err.lines().count(), 1, "{err}");
        }
    }
    let (_, top, _) = run_with(TREE, &["-h"], &[]);
    assert!(
        top.contains("Not supported yet: acl, config, connect, "),
        "{top}"
    );
    assert!(
        top.contains("  version ") && !top.contains("  acl ") && !top.contains("lock-guard"),
        "{top}"
    );
}

// req: CLI-001
#[test]
fn an_empty_argument_has_no_words_of_the_parser() {
    fn leaves(tree: &'static [Entry], before: &[&'static str], all: &mut Vec<Vec<&'static str>>) {
        for (name, _, node) in tree {
            let words = [before, &[*name]].concat();
            match node {
                Node::Leaf(..) => all.push(words),
                Node::Group(tree) => leaves(tree, &words, all),
                Node::Waits(_) | Node::Enterprise | Node::Agent => {}
            }
        }
    }
    let mut all = Vec::new();
    leaves(TREE, &[], &mut all);
    assert!(all.len() > 6, "{all:?}");
    // `keygen` takes any arguments and asks nobody.
    for words in all.into_iter().filter(|w| w[..] != ["keygen"]) {
        // Nothing is asked.
        let vars = [("CONSUL_HTTP_ADDR", "ftp://x")];
        let (exit, _, err) = run_with(TREE, &[&*words, &[""]].concat(), &vars);
        assert_eq!(exit, Some(Exit::Error), "{words:?}");
        assert!(!err.contains(" needs a value"), "{words:?}: {err}");
    }
}

// req: CLI-004: the text behind the flags, which `about` in the tree must not replace.
#[test]
fn the_help_says_more_than_one_line() {
    for (args, wants) in [
        (
            &["validate", "-h"][..],
            &["such as certificates, is not looked at"][..],
        ),
        // rulings M7-Q16, Q17, Q20, Q38
        (
            &["kv", "get", "-h"],
            &[
                "with a newline behind it",
                "-base64 for values that are no text",
            ],
        ),
        (
            &["kv", "put", "-h"],
            &[
                "begins with `@`, or is just `-`, by standard input",
                "nothing is written if it is wrong",
                "not with -acquire or -release",
            ],
        ),
        (
            &["kv", "import", "-h"],
            &["All of DATA is checked before the first key is written"],
        ),
        (&["kv", "delete", "-h"], &["`/` means all"]),
        // rulings M7-Q33, Q35
        (
            &["lock", "-h"],
            &["one quoted word", "Never send SIGSTOP to unsu alone"],
        ),
        (
            &["kv", "export", "-h"],
            &["Keys that `kv import` cannot write are named on standard error"],
        ),
        // rulings M7-Q24 and Q26
        (
            &["operator", "raft", "transfer-leader", "-h"],
            &["an empty one is refused", "`list-peers` shows which"],
        ),
        (
            &["snapshot", "save", "-h"],
            &["its checksums are right", "holds all values of the KV"],
        ),
        (
            &["snapshot", "inspect", "-h"],
            &[
                "No server is asked",
                "names of keys",
                "as far as the second `/`",
            ],
        ),
        (
            &["snapshot", "restore", "-h"],
            &["replaces ALL data", "-stale has no effect"],
        ),
    ] {
        let (exit, out, _) = unsu(args);
        assert_eq!(exit, Exit::Ok);
        for want in wants {
            assert!(out.contains(want), "{out}");
        }
    }
}

// req: CLI-001: a text of the server that sends somebody to a command.
#[test]
fn texts_name_real_commands() {
    fn read(dir: &std::path::Path, all: &mut String) {
        for entry in fs::read_dir(dir).expect("a directory") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                read(&path, all);
            } else {
                all.push_str(&fs::read_to_string(&path).expect("a text"));
            }
        }
    }
    let root = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
    let mut all = fs::read_to_string(root.join("docs/operating.md")).expect("a text");
    for name in ["unsu", "unsu-cli", "unsu-http", "unsu-server"] {
        read(&root.join("crates").join(name).join("src"), &mut all);
    }
    let pattern = regex::Regex::new(r"operator (raft|autopilot) ([a-z]+-?[a-z]*)").expect("one");
    let mut names = BTreeSet::new();
    for found in pattern.captures_iter(&all) {
        let (exit, out, err) = unsu(&["operator", &found[1], &found[2], "-h"]);
        // Prose, such as "`operator raft` and"
        if out.is_empty() && ["and", "or"].contains(&&found[2]) {
            continue;
        }
        assert_eq!((exit, &*err), (Exit::Ok, ""), "{}", &found[0]);
        names.insert(found[2].to_owned());
    }
    assert!(
        names.contains("list-peers") && names.contains("remove-peer"),
        "{names:?}"
    );
}

/// Not shown in the help, and refused (rulings M7-Q7 and Q8).
const ENTERPRISE: &[&str] = &[
    "disable-upgrade-migration",
    "namespace",
    "partition",
    "redundancy-zone-tag",
    "segment",
    "upgrade-version-tag",
];

// req: CLI-001 (cli.md §5), CLI-004: the names are read, not the texts.
#[test]
fn every_flag_is_there() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/golden");
    let mut missing = BTreeSet::new();
    for entry in fs::read_dir(dir).expect("the golden files") {
        let name = entry.expect("a file").file_name();
        let name = name.to_str().expect("UTF-8");
        let Some(case) = name.strip_suffix(".cmd").filter(|n| n.starts_with("help-")) else {
            continue;
        };
        let line = golden(name);
        let words: Vec<_> = line.split_whitespace().skip(1).collect();
        // Not the unknown ones, and not `consul -h` itself.
        let Some((&"-h", words)) = words.split_last() else {
            continue;
        };
        if words.is_empty() || golden(&format!("{case}.code")).trim() != "0" {
            continue;
        }
        let mut node = Some(&Node::Group(TREE));
        for word in words {
            node = match node {
                Some(Node::Group(tree)) => tree.iter().find(|e| e.0 == *word).map(|e| &e.2),
                other => other,
            };
        }
        let help = golden(&format!("{case}.stdout"));
        let mut flags = help.lines().filter_map(|l| l.strip_prefix("  -"));
        let there = match node {
            None => false,
            Some(Node::Leaf(flags_of, _)) => {
                let cmd = flags_of(clap::Command::new("x"));
                let values = value_flags(&cmd);
                flags.all(|line| {
                    let flag = line.split(['=', ' ']).next().unwrap_or_default();
                    let ours = cmd.get_arguments().find(|a| a.get_long() == Some(flag));
                    let Some(ours) = ours else { return false };
                    let takes = values.iter().any(|v| v == flag);
                    assert_eq!(takes, line.contains("=<"), "{words:?} {line}");
                    // The agent refuses it, in its own words (`join-partition`, `force-leave-partition`).
                    let sent = matches!(words, ["join" | "force-leave"]);
                    if ENTERPRISE.contains(&flag) && !sent {
                        assert!(ours.is_hide_set(), "{words:?} {line}");
                        let given = format!("-{flag}=true");
                        let (_, _, err) = unsu(&[words, &[&given]].concat());
                        assert_eq!(err, format!("-{flag} needs Consul Enterprise\n"));
                    }
                    true
                })
            }
            Some(_) => true,
        };
        if !there {
            missing.insert(words.join(" "));
        }
    }
    // What waits counts as there: `commands_that_wait_say_so` has the list.
    assert_eq!(missing, BTreeSet::new());
}

// req: CLI-002 (cli.md §3.3, `fixtures/cli/more/f4-settings.txt`; ruling M7-Q9)
#[test]
fn the_first_token_counts() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = |name: &str, text: &str| {
        let path = dir.path().join(name);
        fs::write(&path, text).expect("written");
        path.to_str().expect("UTF-8").to_owned()
    };
    let one = file("one", " \n file1\t\n");
    let two = file("two", "file2");
    let empty = file("empty", " \n");
    let (address, requests) = server(found);
    let flag = "-token=flag";
    let var = ("CONSUL_HTTP_TOKEN", "var");
    let file_flag = &*format!("-token-file={one}");
    let empty_flag = &*format!("-token-file={empty}");
    let file_var = ("CONSUL_HTTP_TOKEN_FILE", &*two);
    let empty_var = ("CONSUL_HTTP_TOKEN_FILE", &*empty);
    for (flags, vars, want) in [
        (&[][..], &[][..], None),
        (&[flag], &[], Some("flag")),
        (&["-token", "flag"], &[], Some("flag")),
        (&[], &[var], Some("var")),
        (&[file_flag], &[], Some("file1")),
        (&[], &[file_var], Some("file2")),
        (&[flag], &[var], Some("flag")),
        (&[flag, file_flag], &[], Some("file1")),
        (&[], &[var, file_var], Some("file2")),
        (&[flag], &[file_var], Some("flag")),
        (&[file_flag], &[var, file_var], Some("file1")),
        (&["-token="], &[var], Some("var")),
        (&[empty_flag], &[var], Some("var")),
        (&[empty_flag, flag], &[var], Some("flag")),
        (&[], &[var, empty_var], Some("var")),
        (&[], &[("CONSUL_HTTP_TOKEN", "")], None),
    ] {
        let args = [&["kv", "probe"], flags].concat();
        let vars = [&[("CONSUL_HTTP_ADDR", &*address)], vars].concat();
        let (exit, out, err) = run_with(PROBES, &args, &vars);
        assert_eq!(
            (exit, &*out, &*err),
            (Some(Exit::Ok), "7\n", ""),
            "{args:?}"
        );
        let head = requests.recv().expect("a request").to_lowercase();
        let got = head
            .lines()
            .find_map(|l| l.strip_prefix("x-consul-token: "));
        assert_eq!(got, want, "{args:?} {vars:?}");
    }

    let args = ["kv", "probe", "-datacenter=dc9", "-stale", "k"];
    let vars = [
        ("CONSUL_HTTP_ADDR", &*address),
        ("CONSUL_HTTP_AUTH", "user:pass"),
    ];
    assert_eq!(run_with(PROBES, &args, &vars).0, Some(Exit::Ok));
    let head = requests.recv().expect("a request");
    assert!(head.starts_with("GET /v1/kv/k?dc=dc9&stale= "), "{head}");
    assert!(head.contains("Basic dXNlcjpwYXNz"), "{head}");
}

// req: CLI-002, CLI-003 (cli.md §4.1, `fixtures/cli/more/f6-errors.txt`)
#[test]
fn each_command_says_what_was_refused() {
    let all = include_str!("../../../../fixtures/cli/more/f6-errors.txt");
    let mut tried = 0;
    for case in all.split("\n## ") {
        let Some((line, rest)) = case
            .strip_prefix("refused: consul ")
            .and_then(|c| c.split_once('\n'))
        else {
            continue;
        };
        // `members` does not ask for the segment, which only Enterprise has. `snapshot` wants files, and
        // has tests of its own.
        if ["members", "snapshot "].iter().any(|c| line.starts_with(c)) {
            continue;
        }
        let words = line
            .split(' ')
            .map(|w| w.trim_matches('"').replace("\\\"", "\""));
        let args: Vec<_> = words.collect();
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let want = rest.trim_end().replace("<A>", "1").replace("<n>", "1");
        let vars = [("CONSUL_HTTP_ADDR", "127.0.0.1:1")];
        let (exit, out, err) = run_with(TREE, &args, &vars);
        assert_eq!((exit, &*out), (Some(Exit::Error), ""), "{line}");
        // unsu may add a line of its own.
        let first = err.lines().next().unwrap_or_default();
        assert_eq!(format!("exit 1\nstderr: {first}"), want, "{line}");
        tried += 1;
    }
    assert_eq!(tried, 26);
}

// req: CLI-002 (cli.md §3.3 and §3.5; ruling M7-Q8): what Consul's agent refuses, unsu refuses itself.
#[test]
fn settings_that_cannot_be_used() {
    for (vars, want) in [
        (
            [("CONSUL_HTTP_ADDR", "HTTP://x")],
            "Error connecting to Consul agent: Unknown protocol scheme: HTTP",
        ),
        (
            [("CONSUL_HTTP_TOKEN_FILE", "/nofile")],
            "Error connecting to Consul agent: Error loading token file /nofile : \
             open /nofile: no such file or directory",
        ),
        (
            [("CONSUL_NAMESPACE", "x")],
            "CONSUL_NAMESPACE needs Consul Enterprise",
        ),
        (
            [("CONSUL_PARTITION", "default")],
            "CONSUL_PARTITION needs Consul Enterprise",
        ),
    ] {
        let got = run_with(PROBES, &["kv", "probe"], &vars);
        let want = (Some(Exit::Error), String::new(), format!("{want}\n"));
        assert_eq!(got, want);
    }
}

// req: SEC-004 (ruling M7-Q10)
#[test]
fn no_output_holds_the_token() {
    const TOKEN: &str = "s3cr3t-T0ken";
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("token");
    fs::write(&file, TOKEN).expect("written");
    let file = file.to_str().expect("UTF-8");
    // It sends back what it got.
    let (echo, requests) = server(|head| {
        let len = head.len();
        format!("HTTP/1.1 500 X\r\nContent-Length: {len}\r\n\r\n{head}")
    });
    // Bound, but nobody listens.
    let closed = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let _in = runtime.enter();
        let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
        let any = "127.0.0.1:0".parse().expect("an address");
        socket.bind(any).expect("a port");
        socket
    };
    let closed_at = closed.local_addr().expect("its address").to_string();
    let user_part = format!("http://user:{TOKEN}@127.0.0.1:1");

    let given = [
        (vec![format!("-token={TOKEN}")], vec![]),
        (vec!["-token".to_owned(), TOKEN.to_owned()], vec![]),
        (vec![format!("-token-file={file}")], vec![]),
        (vec![], vec![("CONSUL_HTTP_TOKEN", TOKEN.to_owned())]),
        (vec![], vec![("CONSUL_HTTP_TOKEN_FILE", file.to_owned())]),
        (vec![], vec![("CONSUL_HTTP_AUTH", format!("user:{TOKEN}"))]),
        // cut off, or glued to its flag
        (vec!["-token=".to_owned(), TOKEN.to_owned()], vec![]),
        (vec![format!("-token{TOKEN}")], vec![]),
        (vec![format!("--Token-{TOKEN}=x")], vec![]),
        (vec![format!("-token:{TOKEN}")], vec![]),
        (vec![format!("-http-addr={user_part}")], vec![]),
        (vec![], vec![("CONSUL_HTTP_ADDR", user_part.clone())]),
    ];
    let mut texts = 0;
    for (flags, vars) in &given {
        for (more, address) in [
            (&[][..], &*echo),
            (&["-bogus"], &*echo),
            (&["-stale=maybe"], &*echo),
            (&[], "ftp://x"),
            (&[], &*closed_at),
            (&["-h"], &*echo),
            // a write
            (&["k", "v"], &*closed_at),
        ] {
            let flags = flags.iter().map(String::as_str);
            let args: Vec<&str> = ["kv", "probe"]
                .into_iter()
                .chain(flags)
                .chain(more.iter().copied())
                .collect();
            let mut vars: Vec<_> = vars.iter().map(|(n, v)| (*n, v.as_str())).collect();
            vars.push(("CONSUL_HTTP_ADDR", address));
            let (exit, out, err) = run_with(PROBES, &args, &vars);
            let want = if more == ["-h"] && !err.contains("flag provided") && out.contains("Usage")
            {
                Exit::Ok
            } else {
                Exit::Error
            };
            assert_eq!(exit, Some(want), "{args:?}: {err}");
            assert!(!format!("{out}{err}").contains("s3cr3t"), "{out}{err}");
            // Base64 of `user:s3cr3t-T0ken`
            assert!(!format!("{out}{err}").contains("dXNlcjpz"), "{out}{err}");
            texts += 1;
        }
    }
    assert_eq!(texts, 12 * 7);
    // The server got the token in all ways that there are.
    let sent = requests
        .try_iter()
        .filter(|head| head.contains("s3cr3t") || head.contains("dXNlcjpz"));
    assert_eq!(sent.count(), 6);
    // Before the command, or in its place.
    for args in [
        &[TOKEN][..],
        &["operator", TOKEN],
        &["help", TOKEN],
        &["help", "version", TOKEN],
        &["version", TOKEN],
        &["acl", TOKEN],
        &["version", "--", &format!("-{TOKEN}")],
        &["version", &format!("-h={TOKEN}")],
        &["operator", &format!("-h={TOKEN}")],
        &[&format!("-help={TOKEN}")],
    ] {
        let (_, out, err) = run_with(TREE, args, &[]);
        assert!(!format!("{out}{err}").contains("s3cr3t"), "{out}{err}");
    }
}

// req: CLI-001
#[test]
fn the_binary_runs_the_agent() {
    for args in [
        &["agent"][..],
        &["agent", "-h"],
        &["agent", "-dev"],
        &["help", "agent"],
        &["help", "agent", "x"],
    ] {
        let got = run_with(TREE, args, &[]);
        assert_eq!(got, (None, String::new(), String::new()), "{args:?}");
    }
}

// req: CLI-002
#[test]
fn arguments_that_are_no_text() {
    use std::os::unix::ffi::OsStringExt as _;

    let bad = |start: &str| OsString::from_vec([start.as_bytes(), &[0xff]].concat());
    let words = |words: &[&str]| words.iter().map(OsString::from).collect::<Vec<_>>();
    let (exit, _, err) = run_os(TREE, vec![bad("")], &[]);
    assert_eq!(exit, Some(Exit::Unknown));
    assert!(err.starts_with("unknown command (it is not shown"), "{err}");
    // An argument may be any bytes, a path as well, but not a text.
    let probe = |arg| [words(&["kv", "probe"]), vec![arg]].concat();
    let vars = [("CONSUL_HTTP_ADDR", "ftp://x")];
    let scheme = "Error connecting to Consul agent: Unknown protocol scheme: ftp\n";
    assert_eq!(run_os(PROBES, probe(bad("k")), &vars).2, scheme);
    assert_eq!(run_os(PROBES, probe(bad("-ca-path=/x")), &vars).2, scheme);
    let (exit, _, err) = run_os(PROBES, probe(bad("-stale")), &vars);
    assert_eq!(exit, Some(Exit::Error));
    assert!(
        err.starts_with("flag provided but not defined: -stale\n"),
        "{err}"
    );
    let (exit, _, err) = run_os(PROBES, probe(bad("-datacenter=x")), &vars);
    assert_eq!(exit, Some(Exit::Error));
    assert!(err.starts_with("invalid UTF-8"), "{err}");
}
