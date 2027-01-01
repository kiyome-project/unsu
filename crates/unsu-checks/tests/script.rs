//! Script checks with real processes against the recording (`checks.md` §6; ruling M11-Q11).
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate
#![allow(clippy::await_holding_lock)] // one runtime for each test

mod common;

use std::os::fd::AsRawFd as _;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{Output, Row, S, alone, local, plan, recorded, run};
use serde_json::json;
use tempfile::TempDir;
use tokio::task::JoinSet;
use tokio::time::sleep;
use unsu_checks::{Plan, Probe, Runs as _, Status};

const MS: Duration = Duration::from_millis(1);

/// A run that is longer than this did not end by itself.
const LONG: Duration = Duration::from_secs(10);

fn script(text: &str, timeout: Duration) -> Plan {
    let args = ["sh", "-c", text].map(str::to_owned).to_vec();
    Plan::new(Probe::Script { args }, S, timeout, 0)
}

fn rows(after: &str) -> Vec<Row> {
    let mut rows = recorded("c2script-1.txt", after);
    rows.retain(|r| {
        // Those that were refused, and one that is an HTTP check
        !r.results.is_empty() && r.definition.get("HTTP").is_none()
    });
    rows
}

/// The state of a process (`proc_pid_stat(5)`) and its parent, its group and its session.
fn stat(pid: &str) -> Option<(char, [u32; 3])> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut rest = stat.rsplit_once(')')?.1.split_whitespace();
    let state = rest.next()?.chars().next()?;
    let mut number = || rest.next()?.parse().ok();
    Some((state, [number()?, number()?, number()?]))
}

/// Whether it runs: one that nobody has reaped does not.
fn lives(pid: &str) -> bool {
    stat(pid).is_some_and(|(state, _)| !"ZX".contains(state))
}

/// The lines of `file` when there are `count`.
async fn lines(file: &Path, count: usize) -> Vec<String> {
    let start = Instant::now();
    loop {
        let text = std::fs::read_to_string(file).unwrap_or_default();
        if text.ends_with('\n') && text.lines().count() >= count {
            return text.lines().map(str::to_owned).collect();
        }
        assert!(start.elapsed() < LONG, "{text}");
        sleep(10 * MS).await;
    }
}

async fn all_end(pids: &[String]) {
    let start = Instant::now();
    while let Some(pid) = pids.iter().find(|p| lives(p)) {
        assert!(start.elapsed() < S, "{pid} lives");
        sleep(5 * MS).await;
    }
}

// req: CHK-001 (checks.md §6.1, §6.2)
#[tokio::test]
async fn ends_and_outputs() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let plain = dir.path().join("plain");
    std::fs::write(&plain, "echo plain\n").unwrap();
    std::fs::set_permissions(&plain, PermissionsExt::from_mode(0o755)).unwrap();
    let plain = plain.to_str().unwrap();
    let runner = local();
    let rows = rows("in a1: ");
    let mut compared = 0;
    for row in rows {
        // They show the machine: `the_process_is_the_recorded_one`.
        if ["env", "who", "group", "in-service"].contains(&&*row.name) {
            continue;
        }
        let mut definition = row.definition.clone();
        if row.name == "no-interpreter" {
            definition["ScriptArgs"] = json!([plain]);
        }
        let (status, output) = run(&runner, &plan(&definition)).await;
        let (want, text) = &row.results[0];
        assert_eq!(status.as_str(), want, "{}: {output}", row.name);
        let output = output.replace(plain, "/tmp/plain");
        assert_eq!(&Output::of(&output), text, "{}", row.name);
        compared += 1;
    }
    assert_eq!(compared, 25);
    // `says-nothing` and `nothing-exit-2`: an output that is empty is no result to `recorded`.
    let nothing = run(&runner, &script("true", 2 * S)).await;
    assert_eq!(nothing, (Status::Passing, String::new()));
    let nothing = run(&runner, &script("exit 2", 2 * S)).await;
    assert_eq!(nothing, (Status::Critical, String::new()));
    let none = Plan::new(Probe::Script { args: Vec::new() }, S, S, 0);
    let want = "exec: no command".to_owned();
    assert_eq!(run(&runner, &none).await, (Status::Critical, want));
    // An argument that no system takes
    let nul = script("a\0b", S);
    assert_eq!(run(&runner, &nul).await.0, Status::Critical);
}

// req: CHK-001 (agent-operations.md §14)
#[tokio::test]
async fn the_table_of_outputs() {
    let _one = alone();
    let runner = local().output_max(8000);
    let of = |most: u32| {
        let text = "seq -w 0 2499"; // 2500 lines of 5 bytes
        let args = json!(["/bin/sh", "-c", text]);
        plan(&json!({"ScriptArgs": args, "Interval": "1h", "OutputMaxSize": most}))
    };
    let all: Vec<_> = (0..2500).map(|n| format!("{n:04}\n")).collect();
    let all = all.concat();
    for (own, kept) in [(10, 10), (5000, 5000), (9000, 8000), (0, 8000)] {
        let end = &all[all.len() - kept..];
        let want = format!("Captured {kept} of 12500 bytes\n...\n{end}");
        let got = run(&runner, &of(own)).await;
        assert_eq!(got, (Status::Passing, want), "{own}");
    }
    runner.discard(true);
    assert_eq!(run(&runner, &of(0)).await, (Status::Passing, String::new()));
    let fails = run(&runner, &script("echo why; exit 2", 2 * S)).await;
    assert_eq!(fails, (Status::Critical, String::new()));
    runner.discard(false);
    let says = run(&runner, &script("echo why", 2 * S)).await;
    assert_eq!(says, (Status::Passing, "why\n".to_owned()));
}

// req: CHK-001 (checks.md §6.1)
#[tokio::test]
async fn the_process_is_the_recorded_one() {
    let _one = alone();
    let runner = local();
    let own = std::process::id();
    let args = ["printf", "<%s>", "a  b", "$HOME * ; exit 1", ""];
    let args = args.map(str::to_owned).to_vec();
    let printed = run(&runner, &Plan::new(Probe::Script { args }, S, S, 0)).await;
    let want = "<a  b><$HOME * ; exit 1><>".to_owned();
    assert_eq!(printed, (Status::Passing, want));

    // What an agent has open: a socket that listens, and a file.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let file = tempfile::tempfile().unwrap();
    let args = ["ls", "-l", "/proc/self/fd"].map(str::to_owned).to_vec();
    let (_, open) = run(&runner, &Plan::new(Probe::Script { args }, S, S, 0)).await;
    assert!(open.contains("0 -> /dev/null\n"), "{open}");
    // Not a comparison of the whole: cargo gives its tests files that all their children get.
    for own in [listener.as_raw_fd(), file.as_raw_fd()] {
        let what = std::fs::read_link(format!("/proc/self/fd/{own}")).unwrap();
        assert!(!open.contains(what.to_str().unwrap()), "{open}");
    }

    let text = "echo $$; readlink /proc/self/fd/0; pwd; umask; id -u; cat; echo end";
    let (_, output) = run(&runner, &script(text, 2 * S)).await;
    let lines: Vec<_> = output.lines().collect();
    let dir = std::env::current_dir().unwrap();
    assert_eq!(lines[1..3], ["/dev/null", dir.to_str().unwrap()]);
    // Nothing to read from stdin
    assert_eq!(lines.last(), Some(&"end"));

    // A group of its own in the agent's session, and the agent as its parent
    let text = "cut -d' ' -f1,4-6 /proc/$$/stat";
    let (_, output) = run(&runner, &script(text, 2 * S)).await;
    let numbers: Vec<u32> = output
        .split_whitespace()
        .map(|n| n.parse().unwrap())
        .collect();
    let session = stat("self").unwrap().1[2];
    assert_eq!(numbers[1..], [own, numbers[0], session]);

    let (_, output) = run(&runner, &script("env", 2 * S)).await;
    // What the shell sets itself
    let is_shells = |name: &str| ["PWD", "OLDPWD", "SHLVL", "_"].contains(&name);
    for (name, value) in std::env::vars().filter(|(name, _)| !is_shells(name)) {
        // A long environment is cut in front.
        if output.len() < 4096 && !value.contains('\n') {
            assert!(output.contains(&format!("{name}={value}\n")), "{name}");
        }
    }
    for line in output
        .lines()
        .filter(|l| output.len() < 4096 && l.contains('='))
    {
        let name = line.split('=').next().unwrap();
        assert!(
            is_shells(name) || std::env::var_os(name).is_some(),
            "{name}"
        );
    }
}

// req: CHK-001 (checks.md §6.3)
#[tokio::test]
async fn the_slow_ones_are_the_recorded_ones() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let mut runs = JoinSet::new();
    let runner = Arc::new(local());
    for mut row in rows("=== the slow ones") {
        // 30 s and 6 s: the text is in `out.rs`, the rest in `it_ends_when_nobody_holds_the_output`.
        if ["no-timeout", "child-holds-output"].contains(&&*row.name) {
            continue;
        }
        let definition = row.definition.to_string();
        let definition = definition.replace("/tmp/", &format!("{}/", dir.path().display()));
        // Those that outlive the run are not to outlive the test by much.
        let definition = definition
            .replace("sleep 1004", "sleep 5")
            .replace("sleep 1006", "sleep 5");
        let plan = plan(&serde_json::from_str(&definition).unwrap());
        let runner = Arc::clone(&runner);
        runs.spawn(async move {
            let (status, output) = run(&runner, &plan).await;
            let (want, text) = row.results.remove(0);
            assert_eq!(status.as_str(), want, "{}: {output}", row.name);
            assert_eq!(Output::of(&output), text, "{}", row.name);
        });
    }
    assert_eq!(runs.len(), 10);
    while let Some(run) = runs.join_next().await {
        run.unwrap();
    }
    // No signal before SIGKILL
    assert!(!dir.path().join("signals").exists());
}

// req: CHK-001 (checks.md §6.3; ruling M11-Q11)
#[tokio::test]
async fn a_group_dies_whole() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pids");
    let at = file.display();
    let text = format!(
        "trap '' TERM INT HUP QUIT; echo first; echo $$ >>{at}
         sh -c 'trap \"\" TERM; echo $$ >>{at}; sleep 60 & echo $! >>{at}; wait' & wait"
    );
    let start = Instant::now();
    let runner = local();
    let (status, output) = run(&runner, &script(&text, S)).await;
    assert!(start.elapsed() >= S && start.elapsed() < LONG);
    assert_eq!(status, Status::Critical);
    assert_eq!(output, "Timed out (1s) running check\n\nfirst\n");
    let pids = lines(&file, 3).await;
    all_end(&pids).await;
    // The program itself is reaped.
    assert!(stat(&pids[0]).is_none());

    // One with a session of its own lives, and nobody waits for the output that it holds.
    std::fs::remove_file(&file).unwrap();
    let text = format!("setsid sh -c 'echo $$ >>{at}; exec sleep 20' & echo first; wait");
    let start = Instant::now();
    let (_, output) = run(&runner, &script(&text, S)).await;
    assert!(start.elapsed() < LONG);
    assert_eq!(output, "Timed out (1s) running check\n\nfirst\n");
    let pids = lines(&file, 1).await;
    assert!(lives(&pids[0]));
    // It is this test's own.
    let _ = std::process::Command::new("kill").arg(&pids[0]).status();

    // Not even if it never stops writing.
    let start = Instant::now();
    let (_, output) = run(&runner, &script("setsid yes & wait", S)).await;
    assert!(start.elapsed() < LONG);
    assert!(
        output.contains("running check\n\nCaptured 4096 of "),
        "{output:.99}"
    );
}

// req: CHK-001 (ruling M11-Q11)
#[tokio::test]
async fn only_its_own_group_is_signalled() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pids");
    let runner = Arc::new(local());
    // The program ends at once, and its child holds the output.
    let text = format!("sleep 60 & echo $$ >{0}; echo $! >>{0}", file.display());
    let plan = script(&text, S);
    let running = Arc::clone(&runner);
    let running = tokio::spawn(async move { run(&running, &plan).await });
    let pids = lines(&file, 2).await;
    sleep(300 * MS).await;
    // Its number is still its own: it is not reaped, and the child is in its group.
    assert_eq!(stat(&pids[0]).unwrap().0, 'Z');
    assert_eq!(stat(&pids[1]).unwrap().1[1].to_string(), pids[0]);
    assert_eq!(running.await.unwrap().0, Status::Critical);
    assert!(stat(&pids[0]).is_none());
    all_end(&pids).await;

    // A neighbour that starts processes all the time notices nothing of 200 groups that are killed.
    let mut neighbour = tokio::process::Command::new("sh");
    neighbour.args(["-c", "while :; do (exit 0); sleep 0.001 || exit 7; done"]);
    let mut neighbour = neighbour
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut runs = JoinSet::new();
    for i in 0..200 {
        let runner = Arc::clone(&runner);
        runs.spawn(async move {
            // Some end by themselves just then.
            let plan = script("sleep 0.1 & echo x", (90 + i % 20) * MS);
            run(&runner, &plan).await;
        });
        if runs.len() >= 16 {
            runs.join_next().await.unwrap().unwrap();
        }
        assert!(neighbour.try_wait().unwrap().is_none());
    }
    while let Some(run) = runs.join_next().await {
        run.unwrap();
    }
    assert!(neighbour.try_wait().unwrap().is_none());
    neighbour.kill().await.unwrap();
    // And none of its own is left behind: a timeout can come before a program has started.
    none_is_left(&runner).await;
}

/// tokio reaps what was dropped when the next child ends.
async fn none_is_left(runner: &unsu_checks::Runner) {
    let start = Instant::now();
    while !children().is_empty() {
        assert!(start.elapsed() < LONG, "{:?}", children());
        run(runner, &script("true", S)).await;
    }
}

/// The processes whose parent is this one, zombies too.
fn children() -> Vec<String> {
    let own = std::process::id();
    let all = std::fs::read_dir("/proc").unwrap();
    let all = all.map(|e| e.unwrap().file_name().into_string().unwrap());
    all.filter(|pid| stat(pid).is_some_and(|(_, [parent, ..])| parent == own))
        .collect()
}

// req: CHK-001 (checks.md §6.3)
#[tokio::test]
async fn it_ends_when_nobody_holds_the_output() {
    let _one = alone();
    let runner = local();
    let start = Instant::now();
    let done = run(&runner, &script("sleep 1 & echo done", 20 * S)).await;
    assert_eq!(done, (Status::Passing, "done\n".to_owned()));
    assert!(start.elapsed() >= S);
    // Who has closed its output runs on, and its code counts.
    let start = Instant::now();
    let text = "echo first; exec >/dev/null 2>&1; sleep 1; exit 1";
    let first = run(&runner, &script(text, 20 * S)).await;
    assert_eq!(first, (Status::Warning, "first\n".to_owned()));
    assert!(start.elapsed() >= S);
    // Up to the timeout
    let text = "echo first; exec >/dev/null 2>&1; sleep 60";
    let (status, output) = run(&runner, &script(text, S)).await;
    assert_eq!(status, Status::Critical);
    assert_eq!(output, "Timed out (1s) running check\n\nfirst\n");
    assert_eq!(children(), Vec::<String>::new());
}

/// Three scripts that run, their processes, and the runs.
async fn three(
    runner: &Arc<unsu_checks::Runner>,
    dir: &Path,
) -> (Vec<String>, JoinSet<(Status, String)>) {
    let mut runs = JoinSet::new();
    let file = dir.join("pids");
    for _ in 0..3 {
        let text = format!(
            "trap '' TERM; sleep 60 & echo \"$$\n$!\" >>{}; wait",
            file.display()
        );
        let runner = Arc::clone(runner);
        runs.spawn(async move { run(&runner, &script(&text, 60 * S)).await });
    }
    (lines(&file, 6).await, runs)
}

// req: CHK-001 (ruling M11-Q11)
#[tokio::test]
async fn stop_ends_them() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let runner = Arc::new(local());
    let (pids, runs) = three(&runner, dir.path()).await;
    assert!(pids.iter().all(|p| lives(p)));
    let start = Instant::now();
    runner.stop().await;
    assert!(start.elapsed() < S, "{:?}", start.elapsed());
    // `stop` has waited for the programs; their children go with the same signal.
    for program in children() {
        assert!(!pids.contains(&program), "{program} is left");
    }
    all_end(&pids).await;
    let stops = (Status::Critical, "the agent stops".to_owned());
    assert_eq!(runs.join_all().await, vec![stops.clone(); 3]);
    // None starts after it.
    let file = dir.path().join("late");
    let late = script(&format!("touch {}", file.display()), S);
    assert_eq!(run(&runner, &late).await, stops);
    sleep(100 * MS).await;
    assert!(!file.exists());
    // One that is being started has ended too: its program was there before the run knew of it.
    for micros in (0..3000).step_by(100) {
        let runner = Arc::new(local());
        let running = Arc::clone(&runner);
        let sleeps = tokio::spawn(async move { run(&running, &script("sleep 60", 60 * S)).await });
        sleep(Duration::from_micros(micros)).await;
        runner.stop().await;
        assert_eq!(children(), Vec::<String>::new(), "after {micros} us");
        assert_eq!(sleeps.await.unwrap(), stops);
    }
    // Without one that runs
    local().stop().await;
}

// req: CHK-001 (ruling M11-Q11)
#[tokio::test]
async fn stop_ends_one_that_nobody_polls() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pid");
    let runner = local();
    let plan = script(&format!("echo $$ >{}; sleep 60", file.display()), 60 * S);
    let mut running = runner.run(&plan);
    assert!(tokio::time::timeout(10 * MS, &mut running).await.is_err());
    let pids = lines(&file, 1).await;
    let start = Instant::now();
    runner.stop().await;
    assert!(start.elapsed() < S, "{:?}", start.elapsed());
    assert!(stat(&pids[0]).is_none());
    assert_eq!(running.await.output, "the agent stops");
}

// req: CHK-001 (ruling M11-Q11): only `setsid` and its like are out of reach.
#[tokio::test]
async fn one_that_moves_into_another_group_dies() {
    let _one = alone();
    let runner = local();
    let text = "$| = 1; setpgrp(0, getpgrp(getppid())) or die; print \"$$\\n\"; sleep 60";
    let args = ["perl", "-e", text].map(str::to_owned).to_vec();
    let plan = Plan::new(Probe::Script { args }, S, S, 0);
    let (_, output) = run(&runner, &plan).await;
    let pid = output.strip_prefix("Timed out (1s) running check\n\n");
    let pid = pid.unwrap_or_else(|| unreachable!("{output}")).trim();
    all_end(&[pid.to_owned()]).await;
}

// req: CHK-001 (ruling M11-Q11: a run that is lost leaves nobody without a timeout)
#[tokio::test]
async fn a_run_that_is_dropped_kills_its_group() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let runner = Arc::new(local());
    let (pids, runs) = three(&runner, dir.path()).await;
    drop(runs);
    all_end(&pids).await;
    none_is_left(&runner).await;
}
