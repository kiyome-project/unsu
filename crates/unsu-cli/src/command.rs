//! The tree of the commands: it finds the one that a command line names, reads its flags and runs it
//! (cli.md §4 and §5, rulings M7-Q5 to Q7). Help is unsu's own text (CLI-004).

use std::ffi::OsString;
use std::fmt::Write as _;

use clap::ArgMatches;
use clap::error::ErrorKind;

use crate::agent_ops::{ForceLeave, Join, Keygen, Leave, Maint, Reload};
use crate::catalog;
use crate::child::Guard;
use crate::debug::Debug;
use crate::decode::Decode;
use crate::event::Event;
use crate::exec::Exec;
use crate::feature;
use crate::flags::{flag_error_text, flags_first, go_flags, value_flags};
use crate::global::Env;
use crate::info::Info;
use crate::inspect::Inspect;
use crate::io::{Exit, Io, Stop};
use crate::keyring::Keyring;
use crate::kv;
use crate::lock::Lock;
use crate::members::Members;
use crate::monitor::Monitor;
use crate::operator;
use crate::rtt::Rtt;
use crate::services;
use crate::snapshot;
use crate::table::columns;
use crate::usage::Instances;
use crate::validate::Validate;
use crate::version::Version;
use crate::watch::Watch;

/// A command, with its flags and arguments as its fields. The tree replaces a comment on the struct in
/// the help: `#[command(after_help = …)]` holds what is to stand there beside the line of the tree. All arguments are one `Vec<OsString>`: they
/// can begin with `-` and be no UTF-8, and clap's own errors say too little or show them.
pub(crate) trait Run: clap::Args {
    /// Whether its flags can also stand behind its arguments.
    const FLAGS_ANYWHERE: bool = false;

    /// Runs it. The runtime has one thread.
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop>;
}

type Start = fn(&ArgMatches, Env<'_>, &mut Io<'_>) -> Result<Exit, Stop>;

/// What a word leads to.
enum Node {
    /// More words.
    Group(&'static [Entry]),
    /// A command: its flags, whether they can stand behind the arguments, and how it is run.
    Leaf(fn(clap::Command) -> clap::Command, bool, Start),
    /// A command of Consul that unsu does not have yet, and what it needs (ruling M7-Q6).
    Waits(&'static str),
    /// A command that Consul has only for Enterprise, and says so itself.
    Enterprise,
    /// `agent`, which the binary runs.
    Agent,
}

/// The word, what it does in a few words, and where it leads.
type Entry = (&'static str, &'static str, Node);

const fn leaf<T: Run>() -> Node {
    Node::Leaf(T::augment_args, T::FLAGS_ANYWHERE, start::<T>)
}

const fn waits(name: &'static str, needs: &'static str) -> Entry {
    (name, "", Node::Waits(needs))
}

const ACLS: &str = "ACLs";
const CONNECT: &str = "Connect";
const ENTRIES: &str = "config entries";
const PEERING: &str = "cluster peering";
const RECORDING: &str = "a recording of its flags and output";

/// All commands but those of Consul Enterprise, by name: `license`, `namespace` and `partition` are
/// unknown to Consul too (cli.md §5).
const TREE: &[Entry] = &[
    waits("acl", ACLS),
    ("agent", "Run a server or a client agent", Node::Agent),
    (
        "catalog",
        "Show what is registered in a datacenter",
        Node::Group(&[
            (
                "datacenters",
                "Show the datacenters that the servers know",
                leaf::<catalog::Datacenters>(),
            ),
            ("nodes", "Show the nodes", leaf::<catalog::Nodes>()),
            ("services", "Show the services", leaf::<catalog::Services>()),
        ]),
    ),
    waits("config", ENTRIES),
    waits("connect", CONNECT),
    (
        "debug",
        "Collect what helps to find a fault of an agent, as one file",
        leaf::<Debug>(),
    ),
    (
        "event",
        "Send an event to the agents of a datacenter",
        leaf::<Event>(),
    ),
    (
        "exec",
        "Run a command on the nodes that allow it",
        leaf::<Exec>(),
    ),
    (
        "force-leave",
        "Take a failed agent out of the cluster",
        leaf::<ForceLeave>(),
    ),
    ("info", "Show the figures of an agent", leaf::<Info>()),
    waits("intention", CONNECT),
    ("join", "Let an agent join a cluster", leaf::<Join>()),
    ("keygen", "Make a key for the gossip", leaf::<Keygen>()),
    (
        "keyring",
        "Show the gossip keys of all nodes, and change them",
        leaf::<Keyring>(),
    ),
    (
        "kv",
        "Read and write keys",
        Node::Group(&[
            (
                "delete",
                "Delete a key, or all below a prefix",
                leaf::<kv::Delete>(),
            ),
            (
                "export",
                "Write keys and values as JSON, for `kv import`",
                leaf::<kv::Export>(),
            ),
            (
                "get",
                "Show the value of a key, or of many",
                leaf::<kv::Get>(),
            ),
            (
                "import",
                "Write the keys that `kv export` wrote out",
                leaf::<kv::Import>(),
            ),
            ("put", "Write a key", leaf::<kv::Put>()),
        ]),
    ),
    (
        "leave",
        "Let an agent leave its cluster and end",
        leaf::<Leave>(),
    ),
    ("lock", "Run a command while a lock is held", leaf::<Lock>()),
    // `lock` starts it. No help shows it.
    ("lock-guard", "", leaf::<Guard>()),
    waits("login", ACLS),
    waits("logout", ACLS),
    (
        "maint",
        "Take a node or a service out of service for a while",
        leaf::<Maint>(),
    ),
    (
        "members",
        "Show the agents that an agent knows by gossip",
        leaf::<Members>(),
    ),
    (
        "monitor",
        "Show the log of an agent as it is written",
        leaf::<Monitor>(),
    ),
    (
        "operator",
        "Look after the servers as a whole",
        Node::Group(&[
            (
                "autopilot",
                "Look at the health of the servers, and set when dead ones go",
                Node::Group(&[
                    (
                        "get-config",
                        "Show the configuration of autopilot",
                        leaf::<operator::GetConfig>(),
                    ),
                    (
                        "set-config",
                        "Change the configuration of autopilot",
                        leaf::<operator::SetConfig>(),
                    ),
                    (
                        "state",
                        "Show how healthy each server is",
                        leaf::<operator::State>(),
                    ),
                ]),
            ),
            (
                "feature",
                "Look at the feature gates of Consul agents, and set them",
                Node::Group(&[
                    ("get", "Show a feature gate", leaf::<feature::Get>()),
                    ("list", "Show the feature gates", leaf::<feature::List>()),
                    ("set", "Set a feature gate", leaf::<feature::Set>()),
                ]),
            ),
            (
                "raft",
                "Look at the servers of the Raft group, and change them",
                Node::Group(&[
                    (
                        "list-peers",
                        "Show the servers and which one leads",
                        leaf::<operator::ListPeers>(),
                    ),
                    (
                        "remove-peer",
                        "Take a dead server out of the group",
                        leaf::<operator::RemovePeer>(),
                    ),
                    (
                        "transfer-leader",
                        "Let another server lead",
                        leaf::<operator::TransferLeader>(),
                    ),
                ]),
            ),
            (
                "usage",
                "Count what is registered",
                Node::Group(&[(
                    "instances",
                    "Show how many services, instances and nodes there are",
                    leaf::<Instances>(),
                )]),
            ),
            ("utilization", "Only in Consul Enterprise", Node::Enterprise),
        ]),
    ),
    waits("peering", PEERING),
    (
        "reload",
        "Have an agent read its config files again",
        leaf::<Reload>(),
    ),
    waits("resource", RECORDING),
    (
        "rtt",
        "Estimate the round trip time between two nodes",
        leaf::<Rtt>(),
    ),
    (
        "services",
        "Work with the services of an agent",
        Node::Group(&[
            (
                "deregister",
                "Take services from an agent",
                leaf::<services::Deregister>(),
            ),
            waits("export", PEERING),
            waits("exported-services", PEERING),
            waits("imported-services", PEERING),
            (
                "register",
                "Register services with an agent",
                leaf::<services::Register>(),
            ),
        ]),
    ),
    (
        "snapshot",
        "Save, restore and look into the state of the servers",
        Node::Group(&[
            (
                "decode",
                "Print what a saved state holds, a JSON object a line",
                leaf::<Decode>(),
            ),
            (
                "inspect",
                "Show what a saved state holds, and how much of it",
                leaf::<Inspect>(),
            ),
            (
                "restore",
                "Replace the state of the servers by a saved one",
                leaf::<snapshot::Restore>(),
            ),
            (
                "save",
                "Save the state of the servers to a file",
                leaf::<snapshot::Save>(),
            ),
        ]),
    ),
    waits("tls", "the certificate helpers"),
    waits("troubleshoot", CONNECT),
    (
        "validate",
        "Check the files of a config without starting an agent",
        leaf::<Validate>(),
    ),
    (
        "version",
        "Print the unsu and Consul compatibility versions",
        leaf::<Version>(),
    ),
    (
        "watch",
        "Show a part of the cluster, or run a command at each change of it",
        leaf::<Watch>(),
    ),
];

/// Runs the command line `args`, without the name of the program. `None` for `agent` and
/// `help agent`, which the binary runs: nothing was written then.
pub fn run(args: Vec<OsString>, env: Env<'_>, io: Io<'_>) -> Option<Exit> {
    run_in(TREE, args, env, io)
}

fn run_in(
    tree: &'static [Entry],
    args: Vec<OsString>,
    env: Env<'_>,
    mut io: Io<'_>,
) -> Option<Exit> {
    let mut words = args.into_iter();
    let mut entries = tree;
    let mut path = "unsu".to_owned();
    let mut help = false;
    let exit = loop {
        let top = path == "unsu";
        // cli.md §4
        let unknown = if top { Exit::Unknown } else { Exit::Error };
        let Some(word) = words.next() else {
            break if help {
                let _ = io.out(usage(&path, entries).as_bytes());
                Exit::Ok
            } else {
                io.err(usage(&path, entries).trim_end());
                unknown
            };
        };
        let word = match word.to_str().unwrap_or_default() {
            word if matches!(
                word.split('=').next(),
                Some("-h" | "--h" | "-help" | "--help")
            ) =>
            {
                help = true;
                words = Vec::new().into_iter();
                continue;
            }
            "help" if top && !help => {
                help = true;
                continue;
            }
            "-version" | "--version" if top => "version",
            word => word,
        };
        let Some((name, about, node)) = entries.iter().find(|e| e.0 == word) else {
            let plain = |c| matches!(c, 'a'..='z' | '-');
            // ruling: M7-Q5. unsu text
            let why =
                if top && !word.is_empty() && !word.starts_with('-') && word.chars().all(plain) {
                    format!("unknown command: {word}")
                } else {
                    "unknown command (it is not shown, as it may be a secret)".to_owned()
                };
            io.err(&format!("{why}\n{}", usage(&path, entries).trim_end()));
            break unknown;
        };
        let _ = write!(path, " {name}");
        match node {
            Node::Group(inner) => entries = inner,
            Node::Waits(needs) => {
                // unsu text
                io.err(&format!("{path} is not supported yet: it needs {needs}"));
                break Exit::Error;
            }
            Node::Enterprise => {
                // agent-operations.md §2: with any arguments.
                let words = path.strip_prefix("unsu ").unwrap_or(&path);
                io.err(&format!("{words} requires Consul Enterprise"));
                break Exit::Error;
            }
            Node::Agent => return None,
            Node::Leaf(flags_of, anywhere, start) => {
                // After the flags: the comments of flattened structs would take its place.
                let cmd = flags_of(clap::Command::new("unsu").bin_name(&path)).about(*about);
                let cmd = cmd.args_override_self(true);
                let args = if help {
                    vec!["-h".into()]
                } else if *anywhere {
                    flags_first(words, &value_flags(&cmd))
                } else {
                    words.collect()
                };
                break match parse(cmd, args, str::to_owned, &mut io) {
                    Ok(given) => start(&given, env, &mut io).unwrap_or_else(|stop| match stop {
                        Stop::ClosedPipe => Exit::ClosedPipe,
                        Stop::Failed(why) => {
                            io.err(&why);
                            Exit::Error
                        }
                    }),
                    Err(exit) => exit,
                };
            }
        }
    };
    Some(io.finish(exit))
}

/// The help of a word that more words follow.
fn usage(path: &str, entries: &[Entry]) -> String {
    let mut waiting = Vec::new();
    let mut rows = Vec::new();
    for (name, about, node) in entries {
        match node {
            Node::Waits(_) => waiting.push(*name),
            _ if about.is_empty() => {}
            _ => rows.push(vec![format!("  {name}"), (*about).to_owned()]),
        }
    }
    let mut text = format!("Usage: {path} <command> [options] [args]\n");
    if !rows.is_empty() {
        let _ = write!(text, "\nCommands:\n{}", columns(&rows));
    }
    if !waiting.is_empty() {
        let _ = write!(text, "\nNot supported yet: {}\n", waiting.join(", "));
    }
    let _ = write!(
        text,
        "\n`{path} <command> -h` shows the flags of a command.\n"
    );
    text
}

/// Reads `args`, the words after the name of the command `cmd`, the Go way (cli.md §4). `why` may
/// put another text in place of that of an unknown flag.
///
/// # Errors
/// The exit code if the command is not to run: help was asked for, or `args` are refused. The text is
/// written then.
pub fn parse(
    cmd: clap::Command,
    args: Vec<OsString>,
    why: fn(&str) -> String,
    io: &mut Io<'_>,
) -> Result<ArgMatches, Exit> {
    let mut cmd = cmd.no_binary_name(true);
    let values = value_flags(&cmd);
    let values: Vec<&str> = values.iter().map(String::as_str).collect();
    let mut args = go_flags(args, &values);
    // What stands behind `--` is no flag, but clap calls it one if the command has no arguments.
    let mut rest = Vec::new();
    if cmd.get_positionals().next().is_none()
        && let Some(at) = args.iter().position(|a| a == "--")
    {
        rest = args.split_off(at);
    }
    let given = cmd.try_get_matches_from_mut(args);
    let given = given.and_then(|given| match rest.len() {
        0 | 1 => Ok(given),
        _ => Err(clap::Error::new(ErrorKind::UnknownArgument)),
    });
    given.map_err(|e| {
        if e.use_stderr() {
            // The usage follows the error at once, as with Consul.
            let help = cmd.about(None::<&str>).render_help().to_string();
            io.err(&format!(
                "{}\n{}",
                why(&flag_error_text(&e)),
                help.trim_end()
            ));
            Exit::Error
        } else {
            // `finish` knows of an error here.
            let _ = io.out(format!("{}\n", e.render().to_string().trim_end()).as_bytes());
            Exit::Ok
        }
    })
}

fn start<T: Run>(given: &ArgMatches, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
    let failed = |why: String| Stop::Failed(why);
    let command = T::from_arg_matches(given).map_err(|e| failed(flag_error_text(&e)))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    // unsu text
    let runtime = runtime.map_err(|e| failed(format!("cannot start the runtime: {e}")))?;
    runtime.block_on(command.run(env, io))
}

#[cfg(test)]
pub(crate) mod tests;
