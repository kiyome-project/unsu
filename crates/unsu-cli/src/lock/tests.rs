use super::*;
use crate::command::tests::unsu;

// req: LOCK-001, CLI-003 (cli.md §6.5 and §6.5.4). Those that need an agent are in
// `crates/unsu/tests/lock_command.rs`.
#[test]
fn what_is_refused_before_anything_is_asked() {
    let few = "Key prefix and child command must be specified";
    for (args, want) in [
        (&["lock"][..], few),
        (&["lock", "locks/x"], few),
        (
            &["lock", "-n=0", "locks/sem", "true"],
            "Lock holder limit must be positive",
        ),
        (
            &["lock", "-n", "-1", "locks/sem", "true"],
            "Lock holder limit must be positive",
        ),
        (&["lock", "-n=4294967296", "x", "true"], "-n is too large"),
        (
            &["lock", "-timeout=-1s", "x", "true"],
            "Timeout must be positive",
        ),
        (
            &["lock", "-try", "-1s", "x", "true"],
            "Timeout must be positive",
        ),
        (
            &["lock", "-monitor-retry=-1", "x", "true"],
            "Number for 'monitor-retry' must be >= 0",
        ),
    ] {
        let want = (Exit::Error, String::new(), format!("{want}\n"));
        assert_eq!(unsu(args), want, "{args:?}");
    }
    let (exit, _, err) = unsu(&["lock", "-timeout=5", "x", "true"]);
    let want = "invalid value \"5\" for flag -timeout: parse error";
    assert_eq!((exit, err.lines().next()), (Exit::Error, Some(want)));
}

// req: LOCK-001 (cli.md §6.5.7, `fixtures/cli/more/f3-child.txt`)
#[test]
fn why_a_child_failed() {
    let none = || io::Error::from_raw_os_error(2);
    for (program, want) in [
        (
            "nosuch",
            "exec: \"nosuch\": executable file not found in $PATH",
        ),
        ("/nosuch", "fork/exec /nosuch: no such file or directory"),
    ] {
        assert_eq!(start_error(&program.into(), &none()), want);
    }
    let denied = io::Error::from_raw_os_error(13);
    let want = "fork/exec x: permission denied";
    assert_eq!(start_error(&"x".into(), &denied), want);
    for (raw, want) in [
        (0x0300, "exit status 3"),
        (9, "signal: killed"),
        (15, "signal: terminated"),
        (6, "signal: SIGABRT"),
        (40, "signal: 40"),
    ] {
        assert_eq!(status_text(ExitStatus::from_raw(raw)), want);
    }
    let Stop::Failed(why) = cannot_end(io::Error::from_raw_os_error(10)) else {
        panic!("a failure");
    };
    assert_eq!(why, "Error running handler: no child processes");
}

// req: LOCK-001: never that a command was ended if it was not.
#[test]
fn a_command_that_goes_on_is_named() {
    let why = "the command could not be ended: still running: ";
    assert_eq!(not_ended(&[7], false), format!("{why}7"));
    let want = format!("The lock was lost, but {why}7, 12");
    assert_eq!(not_ended(&[7, 12], true), want);
}
