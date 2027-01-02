//! `unsu event` (agent-operations.md §2).

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt as _;

use unsu_api::{EventFilters, escape};
use unsu_state::go_regex;

use crate::command::Run;
use crate::global::{Env, Short};
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "Nobody says which agents got an event, and one can be lost. Each agent keeps the last \
                  256 with their payloads, and everybody who reaches one can read them: an event is no \
                  place for a secret."
)]
pub(crate) struct Event {
    #[command(flatten)]
    short: Short,
    /// The name of the event; there is none without
    #[arg(long, value_name = "NAME", default_value = "")]
    name: String,
    /// Only for the nodes in whose name this regular expression is found
    #[arg(long, value_name = "REGEXP", default_value = "")]
    node: String,
    /// Only for the nodes with a service in whose ID this regular expression is found
    #[arg(long, value_name = "REGEXP", default_value = "")]
    service: String,
    /// Only if one of the tags of this service has this regular expression too; needs -service
    #[arg(long, value_name = "REGEXP", default_value = "")]
    tag: String,
    /// At most 300 bytes that the event carries
    #[arg(value_name = "PAYLOAD")]
    arguments: Vec<OsString>,
}

impl Run for Event {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let failed = |why: &str| Err(Stop::Failed(why.to_owned()));
        if self.name.is_empty() {
            return failed("Event name must be specified");
        }
        let mut arguments = self.arguments.into_iter();
        let payload = arguments.next().unwrap_or_default().into_vec();
        if arguments.next().is_some() {
            return failed("Too many command line arguments.");
        }
        check_patterns(&self.node, &self.service, &self.tag)?;
        let client = self.short.client(env, io)?;
        // First, as Consul does it: without an agent nothing was sent, and the text says so.
        let agent = client.agent_self().await;
        agent.map_err(|e| Stop::Failed(format!("Error querying Consul agent: {e}")))?;
        let to = EventFilters {
            node: self.node,
            service: self.service,
            tag: self.tag,
            dc: None,
        };
        let id = client.event_fire(&self.name, payload, to).await;
        let id = id.map_err(|e| Stop::write("Error firing event", &e))?;
        io.out(format!("Event ID: {}\n", escape(&id)).as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// Refuses the patterns of an event that the agents could not use.
///
/// # Errors
/// As recorded.
pub(crate) fn check_patterns(node: &str, service: &str, tag: &str) -> Result<(), Stop> {
    let filters = [("node", node), ("service", service), ("tag", tag)];
    for (kind, text) in filters.into_iter().filter(|(_, text)| !text.is_empty()) {
        go_regex(text).map_err(|why| {
            let why = escape(&why);
            Stop::Failed(format!("Failed to compile {kind} filter regexp: {why}"))
        })?;
    }
    if service.is_empty() && !tag.is_empty() {
        let why = "Cannot provide tag filter without service filter.";
        return Err(Stop::Failed(why.to_owned()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;

    use crate::command::tests::{golden, talk, unsu};
    use crate::io::Exit;

    const ID: &str = "4653475e-bf51-49a8-24c6-dee7eefe5c1d";

    fn recorded(case: &str) -> (String, String) {
        let of = |what| golden(&format!("../agent/{case}.{what}"));
        (of("code").trim().to_owned(), of("stderr"))
    }

    // req: EVT-001, CLI-001, CLI-003
    #[test]
    fn what_is_refused_asks_nobody() {
        let service = "-service=\\[";
        for (case, args) in [
            ("event-bad-node", &["-name=deploy", "-node=["][..]),
            ("event-bad-service", &["-name=deploy", "-service=["]),
            ("event-bad-tag", &["-name=deploy", "-service=x", "-tag=["]),
            ("event-tag-alone", &["-name=deploy", "-tag=x"]),
            ("event-none", &[]),
            ("event-two-payloads", &["-name=deploy", "a", "b"]),
        ] {
            let (code, err) = recorded(case);
            // Behind the reason Consul has the whole help.
            let reason = err.lines().next().unwrap_or_default();
            let got = unsu(&[&["event"], args].concat());
            assert_eq!(got, (Exit::Error, String::new(), format!("{reason}\n")));
            assert_eq!(code, "1");
        }
        // `\[` is a pattern, and the service is there.
        let (_, _, err) = unsu(&["event", "-name=x", service, "-tag=(?i)\\W", "-http-addr=:1"]);
        assert!(err.contains("tag filter regexp: unsu: "), "{err}");
    }

    // req: EVT-001, CLI-001, CLI-003
    #[test]
    fn the_id_comes_out() {
        let run = |args: &[&str], answers: Vec<Option<(u16, String)>>| {
            let args: Vec<_> = [&["event"], args].concat();
            let args: Vec<_> = args.iter().map(OsStr::new).collect();
            let mut out = Vec::new();
            let ran = talk(&args, b"", &mut out, answers);
            (ran, String::from_utf8(out).expect("UTF-8"))
        };
        let fired = || Some((200, format!("{{\"ID\":\"{ID}\"}}")));
        let all = [
            "-name=a/b c",
            "-node=^c",
            "-service=web",
            "-tag=x+",
            "payload",
        ];
        for (case, args, path) in [
            (
                "event-filters",
                &all[..],
                "a%2Fb%20c?node=%5Ec&service=web&tag=x%2B",
            ),
            ("event", &all[..1], "a%2Fb%20c"),
        ] {
            let (ran, out) = run(args, vec![Some((200, "{}".to_owned())), fired()]);
            assert_eq!((ran.exit, &*ran.err), (Exit::Ok, ""));
            let want = golden(&format!("../agent/{case}.stdout"));
            assert_eq!(out, want.replace("<id>", ID));
            let [asked, sent] = &ran.requests[..] else {
                panic!("{:?}", ran.requests)
            };
            assert_eq!(asked.0, "GET /v1/agent/self");
            assert_eq!(sent.0, format!("PUT /v1/event/fire/{path}"));
            let payload: &[u8] = if args.len() > 1 { b"payload" } else { b"" };
            assert_eq!(sent.1, payload);
        }

        // `fixtures/server/m14/logs/f2rpc-1.txt`, at the end.
        let why = "rpc error making call: rpc: can't find method Internal.EventFirX";
        let answers = vec![Some((200, "{}".to_owned())), Some((500, why.to_owned()))];
        let (ran, out) = run(&["-name=lost", "pay"], answers);
        let want = format!("Error firing event: Unexpected response code: 500 ({why})\n");
        assert_eq!((ran.exit, out, ran.err), (Exit::Error, String::new(), want));
        // Nothing was sent without an agent, and nobody knows after an answer that did not come.
        let (ran, _) = run(&["-name=x"], vec![]);
        assert!(
            ran.err.starts_with("Error querying Consul agent: Get "),
            "{}",
            ran.err
        );
        assert!(!ran.err.contains("may have been done"), "{}", ran.err);
        let (ran, _) = run(&["-name=x"], vec![Some((200, "{}".to_owned())), None]);
        assert!(ran.err.contains("may have been done"), "{}", ran.err);
        let (_, err) = recorded("gone-event-name");
        let got = unsu(&["event", "-name=x", "-http-addr=127.0.0.1:1"]);
        assert_eq!(got, (Exit::Error, String::new(), err));
    }
}
