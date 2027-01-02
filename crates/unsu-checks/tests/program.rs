//! Programs of watches and commands with real processes (rulings M14-Q4, Q8 and Q11).
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)] // test-only crate
#![allow(clippy::await_holding_lock)] // one runtime for each test

mod common;

use std::io::Write as _;
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{S, alone};
use tempfile::TempDir;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use unsu_checks::{Program, Start};

const MS: Duration = Duration::from_millis(1);

fn sh(text: &str) -> Start {
    Start {
        args: ["sh", "-c", text].map(str::to_owned).to_vec(),
        ..Start::default()
    }
}

/// All that it writes until nobody holds the output, and its exit code.
async fn whole(start: Start) -> (String, Option<i32>) {
    let mut program = Program::start(start).await.unwrap();
    let (mut all, mut part) = (Vec::new(), Vec::new());
    while program.read(&mut part).await {
        all.extend(&part);
    }
    (String::from_utf8(all).unwrap(), program.code().await)
}

// req: WCH-001: only a file that is open for writing is tried again.
#[tokio::test(start_paused = true)]
async fn a_missing_program_is_not_tried_again() {
    let begun = tokio::time::Instant::now();
    let start = Start {
        args: vec!["/nope".to_owned()],
        ..Start::default()
    };
    let started = timeout(10 * S, Program::start(start));
    assert!(started.await.unwrap().is_err());
    assert_eq!(begun.elapsed(), Duration::ZERO);
}

// req: WCH-001, ARC-6
#[tokio::test]
async fn sixty_four_are_left_at_most() {
    let _alone = alone();
    let open = || std::fs::read_dir("/proc/self/fd").unwrap().count();
    let program = Program::start(sh("sleep 1000")).await.unwrap();
    let before = open();
    for _ in 0..70 {
        program.leave();
    }
    assert_eq!(open(), before + 64);
    // Each gives its place back once nobody holds the output.
    drop(program);
    let begun = Instant::now();
    while open() >= before {
        assert!(begun.elapsed() < 60 * S, "{} are open", open());
        sleep(10 * MS).await;
    }
    let program = Program::start(sh("sleep 1000")).await.unwrap();
    let before = open();
    program.leave();
    assert_eq!(open(), before + 1);
}

/// Whether `pid` runs (`proc_pid_stat(5)`): one that nobody has reaped does not.
fn lives(pid: &str) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat
        .rsplit_once(") ")
        .and_then(|(_, rest)| rest.chars().next());
    state.is_some_and(|state| !"ZX".contains(state))
}

async fn all_end(pids: &[String]) {
    let start = Instant::now();
    while let Some(pid) = pids.iter().find(|p| lives(p)) {
        assert!(start.elapsed() < S, "{pid} lives");
        sleep(5 * MS).await;
    }
}

/// The lines of `file` when there are `count`.
async fn lines(file: &Path, count: usize) -> Vec<String> {
    let start = Instant::now();
    loop {
        let text = std::fs::read_to_string(file).unwrap_or_default();
        if text.ends_with('\n') && text.lines().count() >= count {
            return text.lines().map(str::to_owned).collect();
        }
        assert!(start.elapsed() < 10 * S, "{text}");
        sleep(5 * MS).await;
    }
}

// req: WCH-001, EXEC-001 (checks.md §6.2)
#[tokio::test]
async fn output_code_and_environment() {
    let _one = alone();
    let mut start = sh("echo \"$UNSU_TEST $HOME\"; cat; echo err >&2; exit 7");
    start.env = vec![
        ("UNSU_TEST".to_owned(), "a b".to_owned()),
        ("HOME".to_owned(), "/other".to_owned()),
    ];
    assert_eq!(
        whole(start).await,
        ("a b /other\nerr\n".to_owned(), Some(7))
    );
    assert_eq!(whole(sh("kill -9 $$")).await.1, None);
    let fails = async |args: &[&str]| {
        let args = args.iter().map(|&a| a.to_owned()).collect();
        let start = Start {
            args,
            ..Start::default()
        };
        // One that is tried again for ever fails here.
        let started = timeout(10 * S, Program::start(start));
        started.await.unwrap().err().unwrap()
    };
    assert_eq!(fails(&[]).await, "exec: no command");
    assert_eq!(fails(&[""]).await, "exec: no command");
    let none = "exec: \"unsu-none\": executable file not found in $PATH";
    assert_eq!(fails(&["unsu-none", "x"]).await, none);
    let none = "fork/exec /nope: no such file or directory";
    assert_eq!(fails(&["/nope"]).await, none);
}

// req: WCH-001
#[tokio::test]
async fn stdin_arrives_whole() {
    let _one = alone();
    let text: Vec<u8> = (b'a'..b'x').cycle().take(1 << 20).collect();
    let mut start = sh("while head -c 65536 | grep .; do sleep 0.02; done");
    start.stdin = Some(Bytes::from(text.clone()));
    let (output, _) = whole(start).await;
    assert_eq!(output.replace('\n', "").as_bytes(), text);
    // An empty one has an end.
    let mut start = sh("cat; echo end");
    start.stdin = Some(Bytes::new());
    assert_eq!(whole(start).await.0, "end\n");
}

// req: WCH-001
#[tokio::test]
async fn who_does_not_read_holds_up_nobody() {
    let _one = alone();
    for text in ["exit 3", "exec <&-; sleep 0.1; exit 3", "sleep 0.1; exit 3"] {
        let mut start = sh(text);
        start.stdin = Some(Bytes::from(vec![b'x'; 1 << 20]));
        let begun = Instant::now();
        assert_eq!(whole(start).await, (String::new(), Some(3)), "{text}");
        assert!(begun.elapsed() < 5 * S);
    }
    // Nor one that outlives the program and holds its stdin.
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pid");
    let mut start = sh(&format!(
        "setsid sh -c 'echo $$ >{}; exec sleep 20' >/dev/null 2>&1 <&0 &",
        file.display()
    ));
    start.stdin = Some(Bytes::from(vec![b'x'; 1 << 20]));
    assert_eq!(timeout(5 * S, whole(start)).await.unwrap().1, Some(0));
    let pids = lines(&file, 1).await;
    // It is this test's own.
    let _ = std::process::Command::new("kill").arg(&pids[0]).status();
}

// req: WCH-001, EXEC-001 (rulings M14-Q4 and Q8)
#[tokio::test]
async fn term_comes_before_kill() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let at = dir.path().join("log");
    let at = at.display();
    // The program and its child each have the time for an end of their own.
    let text = format!(
        "sh -c 'trap \"sleep 0.3; echo child >>{at}; exit\" TERM; echo on >>{at}; while :; do sleep 0.01; done' &
         trap 'wait; echo program >>{at}; exit 0' TERM; wait"
    );
    let program = Program::start(sh(&text)).await.unwrap();
    lines(&dir.path().join("log"), 1).await;
    let begun = Instant::now();
    program.end(10 * S).await;
    // As soon as they have ended, not after the whole grace.
    assert!(begun.elapsed() < 5 * S, "{:?}", begun.elapsed());
    let log = lines(&dir.path().join("log"), 3).await;
    assert_eq!(log, ["on", "child", "program"]);
    // One that has closed its output has the time too.
    let text = format!(
        "exec >/dev/null 2>&1; trap 'sleep 0.3; echo late >>{at}; exit' TERM; echo on >>{at}
         while :; do sleep 0.01; done"
    );
    let program = Program::start(sh(&text)).await.unwrap();
    lines(&dir.path().join("log"), 4).await;
    program.end(10 * S).await;
    let log = lines(&dir.path().join("log"), 5).await;
    assert_eq!(log[3..], ["on", "late"]);
    // One that has ended already, reaped or not.
    for reaped in [false, true] {
        let mut program = Program::start(sh("exit 0")).await.unwrap();
        if reaped {
            program.code().await;
        }
        timeout(S, program.end(10 * S)).await.unwrap();
    }
}

// req: WCH-001, EXEC-001 (rulings M14-Q4 and Q8)
#[tokio::test]
async fn one_that_ignores_term_is_killed_with_its_children() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pids");
    let at = file.display();
    let text = format!(
        "trap '' TERM; echo $$ >>{at}; sleep 60 & echo $! >>{at}; while :; do echo more; done"
    );
    let program = Program::start(sh(&text)).await.unwrap();
    let pids = lines(&file, 2).await;
    let begun = Instant::now();
    program.end(S / 2).await;
    assert!(begun.elapsed() >= S / 2 && begun.elapsed() < 3 * S);
    all_end(&pids).await;
    assert!(
        !Path::new(&format!("/proc/{}", pids[0])).exists(),
        "not reaped"
    );

    // The program obeys and its child, which holds no output, does not.
    std::fs::remove_file(&file).unwrap();
    let text = format!(
        "sh -c 'trap \"\" TERM; echo $$ >>{at}; exec sleep 60' >/dev/null 2>&1 & echo $$ >>{at}; wait"
    );
    let program = Program::start(sh(&text)).await.unwrap();
    let pids = lines(&file, 2).await;
    program.end(10 * S).await;
    all_end(&pids).await;
}

// req: WCH-001, EXEC-001 (ruling M11-Q11)
#[tokio::test]
async fn the_group_is_never_another_one() {
    let _one = alone();
    // After `code` the number is free: no signal goes to it, whoever has it then.
    let mut program = Program::start(sh("sleep 30 >/dev/null 2>&1 & echo $!"))
        .await
        .unwrap();
    let mut pid = Vec::new();
    assert!(program.read(&mut pid).await);
    let mut part = Vec::new();
    assert!(!program.read(&mut part).await && part.is_empty());
    assert_eq!(program.code().await, Some(0));
    let pid = String::from_utf8(pid).unwrap().trim().to_owned();
    program.end(S).await;
    assert!(lives(&pid));
    let _ = std::process::Command::new("kill").arg(&pid).status();

    // A neighbour that starts processes all the time notices nothing of 200 that end, by themselves too.
    let mut neighbour = tokio::process::Command::new("sh");
    neighbour.args(["-c", "while :; do (exit 0); sleep 0.001 || exit 7; done"]);
    let neighbour = neighbour.process_group(0).kill_on_drop(true).spawn();
    let mut neighbour = neighbour.unwrap();
    let mut all = JoinSet::new();
    for i in 0..200 {
        all.spawn(async move {
            let program = Program::start(sh("sleep 0.05 & exit 0")).await.unwrap();
            sleep((40 + i % 20) * MS).await;
            program.end(i % 3 * MS).await;
        });
        if all.len() >= 16 {
            all.join_next().await.unwrap().unwrap();
        }
        assert!(neighbour.try_wait().unwrap().is_none());
    }
    while let Some(one) = all.join_next().await {
        one.unwrap();
    }
    assert!(neighbour.try_wait().unwrap().is_none());
    neighbour.kill().await.unwrap();
}

// req: WCH-001, EXEC-001
#[tokio::test]
async fn dropped_is_killed() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pids");
    let text = format!(
        "trap '' TERM; sleep 60 & echo \"$$\n$!\" >{}; wait",
        file.display()
    );
    let program = Program::start(sh(&text)).await.unwrap();
    let pids = lines(&file, 2).await;
    drop(program);
    all_end(&pids).await;
    // Also in the middle of its end.
    std::fs::remove_file(&file).unwrap();
    let program = Program::start(sh(&text)).await.unwrap();
    let pids = lines(&file, 2).await;
    assert!(timeout(S / 10, program.end(60 * S)).await.is_err());
    all_end(&pids).await;
}

// req: WCH-001, EXEC-001 (SEC-004)
#[tokio::test]
async fn no_open_file_of_the_agent() {
    let _one = alone();
    // cargo-mutants gives its tests pipes that all their children get.
    let before: std::collections::BTreeSet<_> = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter_map(|what| what.to_str().map(str::to_owned))
        .collect();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let file = tempfile::tempfile().unwrap();
    // Another program, with its pipes.
    let other = Program::start(Start {
        stdin: Some(Bytes::new()),
        ..sh("sleep 60")
    })
    .await
    .unwrap();
    let mut start = sh("ls -l /proc/self/fd");
    start.stdin = Some(Bytes::new());
    let (open, _) = whole(start).await;
    for own in [listener.as_raw_fd(), file.as_raw_fd()] {
        let what = std::fs::read_link(format!("/proc/self/fd/{own}")).unwrap();
        assert!(!open.contains(what.to_str().unwrap()), "{open}");
    }
    // stdin, and one pipe for both outputs
    let pipes: std::collections::BTreeSet<_> = open.split("pipe:[").skip(1).collect();
    let own: Vec<_> = pipes.iter().filter_map(|p| p.split(']').next()).collect();
    let mut numbers = own.clone();
    numbers.retain(|n| !before.contains(&format!("pipe:[{n}]")));
    numbers.dedup();
    assert_eq!(numbers.len(), 2, "{open}");
    drop(other);
}

/// A script at `path` that says `text`.
fn write(path: &Path, text: &str) {
    let mut options = std::fs::OpenOptions::new();
    let file = options.write(true).create_new(true).mode(0o700).open(path);
    file.unwrap()
        .write_all(format!("#!/bin/sh\necho {text}\n").as_bytes())
        .unwrap();
}

// req: EXEC-001 (ruling M14-Q11)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_file_is_tried_again() {
    let _one = alone();
    let dir = TempDir::new().unwrap();
    let mut all = JoinSet::new();
    for i in 0..100 {
        let path = dir.path().join(i.to_string());
        all.spawn(async move {
            write(&path, &i.to_string());
            let args = vec![path.to_str().unwrap().to_owned()];
            let output = whole(Start {
                args,
                ..Start::default()
            })
            .await;
            assert_eq!(output, (format!("{i}\n"), Some(0)));
        });
    }
    while let Some(one) = all.join_next().await {
        one.unwrap();
    }
    // One that is held open: for a moment, and for longer than that.
    let path = dir.path().join("held");
    write(&path, "held");
    let start = Start {
        args: vec![path.to_str().unwrap().to_owned()],
        ..Start::default()
    };
    let append = || {
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
    };
    let held = append();
    let later = tokio::spawn(whole(start.clone()));
    sleep(300 * MS).await;
    assert!(!later.is_finished());
    drop(held);
    assert_eq!(later.await.unwrap(), ("held\n".to_owned(), Some(0)));
    let _held = append();
    let begun = Instant::now();
    let started = timeout(10 * S, Program::start(start));
    let why = started.await.unwrap().err().unwrap();
    assert_eq!(why, format!("fork/exec {}: text file busy", path.display()));
    assert!(begun.elapsed() >= S && begun.elapsed() < 3 * S);
}
