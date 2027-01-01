//! The log file and how it turns over (ruling M13-Q15, agent-operations.md §12).

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::Clock;
use nix::fcntl::OFlag;
use tracing::{Level, error, warn};
use unsu_api::os_text;
use unsu_config::{LOG_FILE_MIN, LogFileKeys};

use crate::logging::{Form, missing};

/// How long a file is written to, if nothing else is said (agent-operations.md §12).
const DAY: Duration = Duration::from_hours(24);
/// When a turn that failed is tried again (ruling M13-Q15).
const AGAIN: Duration = Duration::from_mins(1);
/// The names of the directory are read no more often than this (unsu value).
const PRUNE: Duration = Duration::from_secs(1);

/// When a file turns over, and what stays of the full ones.
#[derive(Debug, Clone, Copy)]
struct Limits {
    bytes: Option<u64>,
    time: Duration,
    /// How many full files stay; `None` for all.
    keep: Option<usize>,
}

/// The log file. One thread writes to it.
pub(crate) struct LogFile {
    path: String,
    form: Form,
    limits: Limits,
    clock: Arc<dyn Clock>,
    /// The file, unless it is gone and cannot be made again.
    open: Option<File>,
    /// When the file was opened, as all times here on the monotonic clock.
    since: Duration,
    /// No turn before this, as the last one failed.
    again: Option<Duration>,
    pruned: Option<Duration>,
    /// The lines that are not in the file.
    missing: u64,
    /// The file ends within a line.
    torn: bool,
    /// Somebody was told that lines or a turn fail, and nothing went well since.
    told: bool,
}

/// The mode of a file that is made where there was none (ruling M13-Q15).
const MODE: u32 = 0o640;

fn open(path: &str, mode: u32) -> io::Result<File> {
    // To append, so that a tool can cut the file off while it is written (`copytruncate`).
    let mut how = OpenOptions::new();
    how.append(true).create(true).mode(mode).open(path)
}

/// Opens `path` after the start, in place of a file of the mode `mode`, if there was one. Who may write to the
/// directory can put a link there meanwhile, so none is followed: that of the start is resolved by now.
fn open_again(path: &str, mode: Option<u32>) -> io::Result<File> {
    let mut how = OpenOptions::new();
    how.append(true);
    let mode = mode.map(|m| m & 0o666);
    let new = how
        .clone()
        .create_new(true)
        .mode(mode.unwrap_or(MODE))
        .open(path);
    match (new, mode) {
        (Ok(file), Some(mode)) => {
            // The umask took some of it. Without them it is no less safe.
            let _ = file.set_permissions(fs::Permissions::from_mode(mode));
            Ok(file)
        }
        // Somebody else made it, who chose its mode.
        (Err(e), _) if e.kind() == io::ErrorKind::AlreadyExists => {
            // Nor does a pipe without a reader hold up the log.
            let flags = OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK;
            let file = how.custom_flags(flags.bits()).open(path)?;
            if !file.metadata()?.is_file() {
                // unsu text
                return Err(io::Error::other("it is no regular file"));
            }
            Ok(file)
        }
        (new, _) => new,
    }
}

/// What stands before and after the number in the path of a full file of the log `path`: the part from
/// the last point of the name on stays its end.
fn names(path: &str) -> (String, &str) {
    let name = path.rfind('/').map_or(0, |at| at + 1);
    let end = path.rfind('.').filter(|at| *at >= name);
    let (stem, end) = path.split_at(end.unwrap_or(path.len()));
    (format!("{stem}-"), end)
}

impl LogFile {
    /// Opens the file of `log`, if it names one.
    ///
    /// # Errors
    /// The recorded text (agent-operations.md §12).
    pub(crate) fn new(
        log: &LogFileKeys,
        form: Form,
        clock: Arc<dyn Clock>,
    ) -> Result<Option<Self>, String> {
        if log.file.is_empty() {
            return Ok(None);
        }
        let mut path = log.file.clone();
        if path.ends_with('/') {
            path.push_str("consul.log");
        }
        let failed =
            |e: io::Error| format!("Failed to setup logging: open {path}: {}", os_text(&e));
        let file = open(&path, MODE).map_err(failed)?;
        // A turn would else take the link away and go on beside it, on another disk perhaps.
        let is_link = fs::symlink_metadata(&path).is_ok_and(|m| m.is_symlink());
        if is_link && file.metadata().is_ok_and(|m| m.is_file()) {
            let to = fs::canonicalize(&path).map_err(failed)?;
            path = to.into_os_string().into_string().map_err(|to| {
                // unsu text
                let to = to.display();
                format!("Failed to setup logging: open {path}: {to} is no UTF-8")
            })?;
        }
        let limits = Limits {
            bytes: (log.rotate_bytes > 0)
                .then(|| log.rotate_bytes.max(LOG_FILE_MIN).unsigned_abs()),
            time: if log.rotate_duration.is_zero() {
                DAY
            } else {
                log.rotate_duration
            },
            keep: match log.rotate_max_files {
                0 => None,
                n => Some(usize::try_from(n).unwrap_or(0)),
            },
        };
        let since = clock.monotonic();
        Ok(Some(Self {
            path,
            form,
            limits,
            clock,
            open: Some(file),
            since,
            again: None,
            pruned: None,
            missing: 0,
            torn: false,
            told: false,
        }))
    }

    /// Writes `line`, before which `lost` others were lost. It can be empty: then only that is said.
    pub(crate) fn write(&mut self, lost: u64, line: &[u8]) {
        self.missing += lost;
        self.look();
        let own = u64::from(!line.is_empty());
        let Some(file) = &mut self.open else {
            self.missing += own;
            return;
        };
        let mut before = Vec::new();
        if self.torn {
            before.push(b'\n');
        }
        if self.missing > 0 {
            // unsu text
            let text = "log lines are missing here, as they could not be written";
            before.extend(&*missing(self.form, Level::ERROR, text, self.missing));
        }
        let told = before.len();
        let all = if before.is_empty() {
            line
        } else {
            before.extend(line);
            &before
        };
        let mut done = 0;
        let why = loop {
            let rest = all.get(done..).unwrap_or_default();
            if rest.is_empty() {
                break None;
            }
            match file.write(rest) {
                Ok(0) => break Some(io::ErrorKind::WriteZero.into()),
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => break Some(e),
            }
        };
        if let Some(last) = all.get(..done).and_then(<[u8]>::last) {
            self.torn = *last != b'\n';
        }
        if done >= told {
            self.missing = 0;
        }
        match why {
            None => self.told = self.again.is_some(),
            Some(e) => {
                self.missing += own;
                self.tell("write to", &e);
            }
        }
    }

    /// Says once that something failed.
    fn tell(&mut self, what: &str, e: &io::Error) {
        if !std::mem::replace(&mut self.told, true) {
            // unsu text
            error!("cannot {what} the log file {}: {}", self.path, os_text(e));
        }
    }

    /// Turns the file over if it is time, and opens it again if somebody has removed it.
    fn look(&mut self) {
        let now = self.clock.monotonic();
        let meta = self.open.as_ref().and_then(|f| f.metadata().ok());
        // Of one without a name nobody can read a line.
        let meta = meta.filter(|m| !m.is_file() || m.nlink() > 0);
        if let Some(m) = &meta {
            let full = self.limits.bytes.is_some_and(|most| m.len() >= most);
            let old = m.len() > 0 && now.saturating_sub(self.since) >= self.limits.time;
            // A device or a pipe has no second file.
            if !m.is_file() || !(full || old) {
                return;
            }
        } else {
            self.open = None;
        }
        if self.again.is_some_and(|at| now < at) {
            return;
        }
        match self.turn(meta.as_ref()) {
            Ok(file) => {
                (self.open, self.since) = (Some(file), now);
                (self.again, self.torn, self.told) = (None, false, false);
                self.prune(now);
            }
            Err(e) => {
                self.again = Some(now + AGAIN);
                self.tell("turn over", &e);
            }
        }
    }

    /// Renames the file, `own`, unless another one has its name by now, and opens a new one.
    fn turn(&self, own: Option<&Metadata>) -> io::Result<File> {
        let same = |m: &Metadata| own.is_some_and(|o| (o.dev(), o.ino()) == (m.dev(), m.ino()));
        if fs::metadata(&self.path).is_ok_and(|m| same(&m)) {
            let (stem, end) = names(&self.path);
            let mut at = self.clock.now().as_nanosecond();
            let free = loop {
                let name = format!("{stem}{at}{end}");
                if fs::symlink_metadata(&name).is_err() {
                    break name;
                }
                at += 1;
            };
            fs::rename(&self.path, free)?;
        }
        // Who made the file chose who reads it.
        open_again(&self.path, own.map(Metadata::mode))
    }

    /// Removes the oldest full files beyond those that stay.
    fn prune(&mut self, now: Duration) {
        let Some(keep) = self.limits.keep else { return };
        if self.pruned.is_some_and(|at| now.saturating_sub(at) < PRUNE) {
            return;
        }
        self.pruned = Some(now);
        if let Err(e) = self.remove_beyond(keep) {
            // unsu text
            warn!(
                "cannot remove the old files of the log {}: {}",
                self.path,
                os_text(&e)
            );
        }
    }

    fn remove_beyond(&self, keep: usize) -> io::Result<()> {
        let (stem, end) = names(&self.path);
        let (dir, stem) = stem.split_at(stem.rfind('/').map_or(0, |at| at + 1));
        let mut full = Vec::new();
        for entry in fs::read_dir(if dir.is_empty() { "." } else { dir })? {
            let entry = entry?;
            let name = entry.file_name();
            let number = name
                .to_str()
                .and_then(|n| n.strip_prefix(stem)?.strip_suffix(end));
            // All nanoseconds between 2001 and 2286 have 19 digits. So `a-1.log`, the log of another
            // agent, and `a-20270101.log` are none of ours.
            if number.is_some_and(|n| n.len() == 19 && n.bytes().all(|b| b.is_ascii_digit()))
                && entry.file_type()?.is_file()
            {
                full.push(entry.path());
            }
        }
        full.sort_unstable();
        full.truncate(full.len().saturating_sub(keep));
        remove(&full)
    }
}

/// Removes all `files`: one that cannot go keeps none of the others. The error is the first one.
fn remove(files: &[PathBuf]) -> io::Result<()> {
    let failed = files.iter().filter_map(|path| fs::remove_file(path).err());
    let failed: Vec<_> = failed.collect();
    failed.into_iter().next().map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;
    use std::os::fd::{AsFd as _, OwnedFd};
    use std::path::Path;

    use kiyome_testkit::FakeClock;
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::logging::captured::Log as Captured;

    const LINE: &[u8] = b"a line\n";
    /// More than half of the least size.
    const HALF: usize = 40_000;

    struct Fixture {
        dir: TempDir,
        clock: FakeClock,
    }

    impl Fixture {
        fn new() -> Self {
            let (dir, clock) = (tempdir().unwrap(), FakeClock::default());
            Self { dir, clock }
        }

        fn path(&self, name: &str) -> String {
            format!("{}/{name}", self.dir.path().display())
        }

        fn open(&self, name: &str, set: impl FnOnce(&mut LogFileKeys)) -> Result<LogFile, String> {
            let mut keys = LogFileKeys {
                file: self.path(name),
                ..LogFileKeys::default()
            };
            set(&mut keys);
            let clock = Arc::new(self.clock.clone());
            LogFile::new(&keys, Form::Text, clock).map(Option::unwrap)
        }

        fn log(&self, name: &str, set: impl FnOnce(&mut LogFileKeys)) -> LogFile {
            self.open(name, set).unwrap()
        }

        fn read(&self, name: &str) -> String {
            fs::read_to_string(self.path(name)).unwrap()
        }

        fn names(&self) -> Vec<String> {
            let names = fs::read_dir(self.dir.path()).unwrap();
            let names = names.map(|e| e.unwrap().file_name().into_string().unwrap());
            let mut names: Vec<String> = names.collect();
            names.sort();
            names
        }
    }

    /// The name of a full file of the log `a.log`.
    fn is_full(name: &str) -> bool {
        let number = name.strip_prefix("a-").and_then(|n| n.strip_suffix(".log"));
        number.is_some_and(|n| n.len() == 19 && n.parse::<u64>().is_ok())
    }

    fn of(size: usize) -> Vec<u8> {
        let mut line = vec![b'x'; size - 1];
        line.push(b'\n');
        line
    }

    // req: AGT-001
    #[test]
    fn the_recorded_names() {
        // agent-operations.md §12, the first table.
        let f = Fixture::new();
        fs::create_dir(f.path("d")).unwrap();
        for (name, file) in [
            ("a.log", "a.log"),
            ("agent", "agent"),
            ("d/", "d/consul.log"),
            ("a.b.log", "a.b.log"),
        ] {
            f.log(name, |_| {}).write(0, LINE);
            assert_eq!(f.read(file).as_bytes(), LINE, "{name}");
        }
        for (name, at, why) in [
            ("d", "d", "is a directory"),
            (
                "new/deep/a.log",
                "new/deep/a.log",
                "no such file or directory",
            ),
            ("new/", "new/consul.log", "no such file or directory"),
        ] {
            let want = format!("Failed to setup logging: open {}: {why}", f.path(at));
            assert_eq!(f.open(name, |_| {}).err(), Some(want));
        }
        // One that is there is added to, and the limits do nothing without one.
        f.log("a.log", |_| {}).write(0, LINE);
        assert_eq!(f.read("a.log").as_bytes(), [LINE, LINE].concat());
        let clock = Arc::new(f.clock.clone());
        let none = LogFile::new(&LogFileKeys::default(), Form::Text, clock);
        assert!(none.unwrap().is_none());

        // What a full one is called.
        for (path, before, after) in [
            ("/l/a.b.log", "/l/a.b-", ".log"),
            ("agent", "agent-", ""),
            ("x.y/agent", "x.y/agent-", ""),
            ("rel.log", "rel-", ".log"),
        ] {
            assert_eq!(names(path), (before.to_owned(), after), "{path}");
        }
    }

    // req: SEC-004
    #[test]
    fn the_file_is_0640() {
        let f = Fixture::new();
        drop(f.log("a.log", |_| {}));
        let mode = |name: &str| fs::metadata(f.path(name)).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode("a.log"), 0o640);
        // Who made it chose its mode.
        fs::set_permissions(f.path("a.log"), fs::Permissions::from_mode(0o600)).unwrap();
        let mut log = f.log("a.log", |k| k.rotate_bytes = 1);
        assert_eq!(mode("a.log"), 0o600);
        // For the files after it too, also a wider one than the umask lets through.
        for want in [0o600, 0o666] {
            fs::set_permissions(f.path("a.log"), fs::Permissions::from_mode(want)).unwrap();
            log.write(0, &of(70_000));
            log.write(0, LINE);
            let names = f.names();
            assert_eq!(f.read("a.log").as_bytes(), LINE);
            assert!(names.len() > 1 && mode("a.log") == want, "{names:?}");
        }
    }

    // req: AGT-001
    #[test]
    fn a_file_turns_over_by_size() {
        for (bytes, full) in [(70_000, 80_000), (1, 80_000), (0, 0), (-5, 0)] {
            let f = Fixture::new();
            // What was there before counts.
            fs::write(f.path("a.log"), of(HALF)).unwrap();
            let mut log = f.log("a.log", |k| k.rotate_bytes = bytes);
            log.write(0, &of(HALF));
            assert_eq!(f.names(), ["a.log"], "{bytes}");
            log.write(0, LINE);
            let names = f.names();
            if full == 0 {
                assert_eq!(names, ["a.log"], "{bytes}");
                continue;
            }
            assert_eq!(names.len(), 2, "{bytes}");
            assert!(is_full(&names[0]), "{names:?}");
            assert_eq!(names[0], format!("a-{}.log", f.clock.now().as_nanosecond()));
            assert_eq!(f.read(&names[0]).len(), full);
            assert_eq!(f.read("a.log").as_bytes(), LINE);
        }
    }

    // req: AGT-001
    #[test]
    fn by_time_and_only_when_a_line_comes() {
        // 0 is a day.
        for (given, time) in [
            (Duration::from_hours(1), Duration::from_hours(1)),
            (Duration::ZERO, DAY),
        ] {
            let f = Fixture::new();
            let mut log = f.log("a.log", |k| k.rotate_duration = given);
            // An empty file has nothing to keep.
            f.clock.advance(time);
            log.write(0, LINE);
            assert_eq!(f.names(), ["a.log"]);
            f.clock.advance(Duration::from_secs(1));
            log.write(0, LINE);
            assert_eq!(f.names().len(), 2, "counted from the start");
            f.clock.advance(time.saturating_sub(Duration::from_secs(1)));
            log.write(0, LINE);
            assert_eq!(f.names().len(), 2);
            f.clock.advance(Duration::from_secs(1));
            assert_eq!(f.names().len(), 2);
            log.write(0, LINE);
            assert_eq!(f.names().len(), 3);
        }
    }

    // req: AGT-001
    #[test]
    fn the_oldest_goes() {
        for (keep, left) in [(0, 5), (2, 2), (-1, 0)] {
            let f = Fixture::new();
            // Of an earlier start.
            fs::write(f.path("a-1700000000000000000.log"), LINE).unwrap();
            let mut log = f.log("a.log", |k| {
                (k.rotate_bytes, k.rotate_max_files) = (1, keep);
            });
            for _ in 0..5 {
                f.clock.advance(PRUNE);
                log.write(0, &of(70_000));
            }
            let mut names = f.names();
            assert_eq!(names.pop().unwrap(), "a.log");
            assert_eq!(names.len(), left, "{keep}: {names:?}");
            assert!(names.iter().all(|n| is_full(n)));
            let old = names.iter().any(|n| n == "a-1700000000000000000.log");
            assert_eq!(old, keep == 0);
        }

        // The directory is read once a second at most, and two files of one moment are two.
        let f = Fixture::new();
        let mut log = f.log("a.log", |k| (k.rotate_bytes, k.rotate_max_files) = (1, 1));
        for _ in 0..5 {
            log.write(0, &of(70_000));
        }
        assert_eq!(f.names().len(), 1 + 4);
        f.clock.advance(PRUNE);
        log.write(0, LINE);
        assert_eq!(f.names().len(), 1 + 1);
    }

    // req: AGT-001
    #[test]
    fn one_that_cannot_go_keeps_no_other() {
        let f = Fixture::new();
        let mut log = f.log("a.log", |_| {});
        let full = |n: u64| f.path(&format!("a-{}.log", 1_700_000_000_000_000_000 + n));
        // The immutable flag needs root, so a directory stands for it: `remove_file` refuses it.
        for n in 1..=4 {
            fs::write(full(n), LINE).unwrap();
        }
        fs::create_dir(full(0)).unwrap();
        let paths: Vec<_> = (0..3).map(|n| full(n).into()).collect();
        assert!(remove(&paths).is_err());
        assert_eq!(f.names().len(), 1 + 1 + 2, "{:?}", f.names());
        log.limits.keep = Some(1);
        f.clock.advance(PRUNE);
        log.prune(f.clock.monotonic());
        assert!(Path::new(&full(4)).exists() && !Path::new(&full(3)).exists());
    }

    // req: AGT-001, SEC-004
    #[test]
    fn a_link_that_comes_later_is_not_followed() {
        let f = Fixture::new();
        fs::write(f.path("other"), "other").unwrap();
        fs::set_permissions(f.path("other"), fs::Permissions::from_mode(0o600)).unwrap();
        let link = |to: &str| std::os::unix::fs::symlink(to, f.path("a.log")).unwrap();
        // As between the rename and the open of a turn.
        for to in ["other", "nothing"] {
            link(to);
            for mode in [None, Some(0o666)] {
                assert!(open_again(&f.path("a.log"), mode).is_err(), "{to}");
            }
            fs::remove_file(f.path("a.log")).unwrap();
        }
        // One that somebody put in the place of the file: the agent goes on, and counts.
        let mut log = f.log("a.log", |_| {});
        fs::remove_file(f.path("a.log")).unwrap();
        link("other");
        log.write(0, LINE);
        let meta = fs::metadata(f.path("other")).unwrap();
        assert_eq!(
            (f.read("other").as_str(), meta.mode() & 0o7777),
            ("other", 0o600)
        );
        assert!(!Path::new(&f.path("nothing")).exists());
        fs::remove_file(f.path("a.log")).unwrap();
        f.clock.advance(AGAIN);
        log.write(0, LINE);
        let text = f.read("a.log");
        assert!(text.contains("lost=1\na line\n"), "{text}");
        // A file is no link: it is used, with its mode.
        fs::write(f.path("b.log"), LINE).unwrap();
        fs::set_permissions(f.path("b.log"), fs::Permissions::from_mode(0o600)).unwrap();
        let mut file = open_again(&f.path("b.log"), Some(0o666)).unwrap();
        file.write_all(LINE).unwrap();
        assert_eq!(f.read("b.log").as_bytes(), [LINE, LINE].concat());
        assert_eq!(file.metadata().unwrap().mode() & 0o7777, 0o600);
        // No pipe, whether somebody reads it or not.
        nix::unistd::mkfifo(Path::new(&f.path("pipe")), nix::sys::stat::Mode::S_IRWXU).unwrap();
        assert!(open_again(&f.path("pipe"), None).is_err());
        let _reader = OpenOptions::new()
            .read(true)
            .write(true)
            .open(f.path("pipe"))
            .unwrap();
        let why = open_again(&f.path("pipe"), None).unwrap_err();
        assert_eq!(why.to_string(), "it is no regular file");
        // No more than reading and writing.
        let file = open_again(&f.path("c.log"), Some(0o4777)).unwrap();
        assert_eq!(file.metadata().unwrap().mode() & 0o7777, 0o666);
    }

    // req: AGT-001
    #[test]
    fn a_link_stays_and_its_target_turns_over() {
        let f = Fixture::new();
        fs::create_dir(f.path("big")).unwrap();
        // Its target need not be there.
        std::os::unix::fs::symlink("big/real.log", f.path("a.log")).unwrap();
        let mut log = f.log("a.log", |k| (k.rotate_bytes, k.rotate_max_files) = (1, 1));
        for _ in 0..3 {
            f.clock.advance(PRUNE);
            log.write(0, &of(70_000));
        }
        log.write(0, LINE);
        assert_eq!(f.names(), ["a.log", "big"]);
        assert!(fs::symlink_metadata(f.path("a.log")).unwrap().is_symlink());
        assert_eq!(f.read("a.log").as_bytes(), LINE);
        let big = fs::read_dir(f.path("big")).unwrap().count();
        // The last turn came in the second of the one before.
        assert!((2..=3).contains(&big), "{big}");
    }

    // req: AGT-001 (ruling M13-Q15)
    #[test]
    fn files_of_others_stay() {
        let f = Fixture::new();
        let others = [
            "a-b.log",
            "a2.log",
            "a-12x.log",
            "a-.log",
            "a-20270101.log",
            "a-1700000000000000000.txt",
            "a-1700000000000000000.log.gz",
            "xa-1700000000000000000.log",
        ];
        for name in others {
            fs::write(f.path(name), LINE).unwrap();
        }
        fs::create_dir(f.path("a-1700000000000000000.log")).unwrap();
        // Of another agent, in the same directory.
        let keys = |k: &mut LogFileKeys| (k.rotate_bytes, k.rotate_max_files) = (1, -1);
        let (mut log, mut other) = (f.log("a.log", keys), f.log("a-1.log", keys));
        for _ in 0..3 {
            f.clock.advance(PRUNE);
            other.write(0, &of(70_000));
            log.write(0, &of(70_000));
        }
        other.write(0, LINE);
        let mut want: Vec<&str> = others.to_vec();
        want.extend(["a-1700000000000000000.log", "a-1.log", "a.log"]);
        want.sort_unstable();
        let mut names = f.names();
        // The last of the other agent, as its directory was read in the same second.
        names.retain(|n| !(n.starts_with("a-1-") && n.len() == "a-1-.log".len() + 19));
        assert_eq!(names, want);
        assert!(f.read("a-1.log").ends_with("a line\n"));
    }

    // req: ARC-6 (ruling M13-Q15)
    #[test]
    fn a_failed_rotation_loses_no_line() {
        // Without a right to the new name: here it is too long. The lines go on into the file.
        let f = Fixture::new();
        let name = format!("{}.log", "a".repeat(245));
        let mut log = f.log(&name, |k| k.rotate_bytes = 1);
        let said = Captured::of("warn", || {
            log.write(0, &of(70_000));
            for _ in 0..70 {
                log.write(0, LINE);
                f.clock.advance(Duration::from_secs(1));
            }
        });
        assert_eq!(f.read(&name).len(), 70_000 + 70 * LINE.len());
        assert_eq!(said.lines().count(), 1, "{said}");
        assert!(said.contains(" ERROR ") && said.contains("cannot turn over the log file"));

        // Its directory is gone, then back.
        let f = Fixture::new();
        fs::create_dir(f.path("d")).unwrap();
        let mut log = f.log("d/a.log", |_| {});
        log.write(0, LINE);
        fs::remove_dir_all(f.path("d")).unwrap();
        let said = Captured::of("warn", || {
            log.write(0, LINE);
            log.write(2, LINE);
            fs::create_dir(f.path("d")).unwrap();
            // It is tried again after a minute.
            log.write(0, LINE);
            assert!(!Path::new(&f.path("d/a.log")).exists());
            f.clock.advance(AGAIN);
            log.write(0, LINE);
            log.write(0, LINE);
        });
        assert_eq!(said.lines().count(), 1, "{said}");
        let text = f.read("d/a.log");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        assert!(
            lines[0].ends_with("log lines are missing here, as they could not be written lost=5")
        );
        assert_eq!(lines[1..], ["a line", "a line"]);

        // Only the file is gone: a new one at once.
        fs::remove_file(f.path("d/a.log")).unwrap();
        log.write(0, LINE);
        assert_eq!(f.read("d/a.log").as_bytes(), LINE);
    }

    // req: ARC-6 (ruling M13-Q15)
    #[test]
    fn a_full_disk_does_not_stop_the_agent() {
        // A device that is always full.
        let f = Fixture::new();
        let mut log = f.log("a.log", |k| k.file = "/dev/full".to_owned());
        let said = Captured::of("warn", || {
            for _ in 0..3 {
                log.write(0, LINE);
            }
        });
        assert_eq!(said.lines().count(), 1, "{said}");
        assert!(
            said.contains("/dev/full: no space left on device"),
            "{said}"
        );
        log.open = Some(open(&f.path("a.log"), MODE).unwrap());
        log.write(0, LINE);
        let text = f.read("a.log");
        assert!(text.contains("lost=3\na line\n"), "{text}");
        assert!(!text.starts_with('\n'));

        // A pipe takes a part of a line, as a disk with a little room does.
        let (mut read, write) = io::pipe().unwrap();
        let flags = OFlag::O_NONBLOCK;
        nix::fcntl::fcntl(write.as_fd(), nix::fcntl::FcntlArg::F_SETFL(flags)).unwrap();
        log.open = Some(OwnedFd::from(write).into());
        let big = of(1 << 20);
        Captured::of("warn", || log.write(0, &big));
        let mut part = vec![0; 1 << 20];
        let n = read.read(&mut part).unwrap();
        assert!(n < big.len() && !part[..n].contains(&b'\n'), "{n}");
        log.write(0, LINE);
        let n = read.read(&mut part).unwrap();
        let text = String::from_utf8(part[..n].to_vec()).unwrap();
        assert!(
            text.starts_with('\n') && text.ends_with("lost=1\na line\n"),
            "{text:?}"
        );
        // Only the lines lost before it.
        log.write(7, &[]);
        let n = read.read(&mut part).unwrap();
        assert!(part[..n].ends_with(b"lost=7\n"));
    }

    // req: AGT-001 (ruling M13-Q15)
    #[test]
    fn copytruncate_works() {
        let f = Fixture::new();
        let mut log = f.log("a.log", |k| k.rotate_bytes = 1);
        log.write(0, &of(60_000));
        fs::copy(f.path("a.log"), f.path("a.log.1")).unwrap();
        fs::write(f.path("a.log"), "").unwrap();
        log.write(0, LINE);
        // Without a hole, and the size begins anew.
        assert_eq!(f.read("a.log").as_bytes(), LINE);
        log.write(0, &of(60_000));
        log.write(0, LINE);
        assert_eq!(f.names(), ["a.log", "a.log.1"]);

        // Another tool renames it: the agent goes on in the same file, until that is full.
        fs::rename(f.path("a.log"), f.path("moved")).unwrap();
        fs::write(f.path("a.log"), "new\n").unwrap();
        log.write(0, &of(10_000));
        assert_eq!(f.read("a.log"), "new\n");
        log.write(0, LINE);
        assert_eq!(f.read("a.log"), "new\na line\n");
        assert_eq!(f.names(), ["a.log", "a.log.1", "moved"]);
    }

    // req: AGT-001
    #[test]
    fn a_device_does_not_turn_over() {
        let f = Fixture::new();
        let mut log = f.log("a.log", |k| {
            (k.file, k.rotate_bytes) = ("/dev/null".to_owned(), 1);
        });
        f.clock.advance(2 * DAY);
        log.write(0, LINE);
        log.write(0, LINE);
        assert!(!fs::metadata("/dev/null").unwrap().is_file());
    }
}
