use std::io::Write as _;
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, channel};
use std::thread;

use super::*;
use crate::command::tests::{golden, request, unsu};
use crate::kv::tests::Broken;

/// The reference's own snapshot.
pub(crate) fn reference() -> Vec<u8> {
    let path = "/../../fixtures/snapshot/consul-2.1.1/snapshot.snap";
    fs::read(format!("{}{path}", env!("CARGO_MANIFEST_DIR"))).expect("the snapshot")
}

/// The first line of a request, and its body.
type Requests = Receiver<(String, Vec<u8>)>;

/// The `-http-addr` of a server that lets `answer` answer each request, by its first line, and the
/// requests.
fn serve(answer: impl Fn(&str, &mut TcpStream) + Send + 'static) -> (String, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address");
    let (tx, rx) = channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("a connection");
            let (head, body) = request(&mut stream);
            let line = head.lines().next().unwrap_or_default();
            let line = line.trim_end_matches(" HTTP/1.1").to_owned();
            let _ = tx.send((line.clone(), body));
            answer(&line, &mut stream);
        }
    });
    (format!("-http-addr={address}"), rx)
}

/// An answer that says that it has `len` bytes.
fn send(stream: &mut TcpStream, status: u16, len: usize, body: &[u8]) {
    let head =
        format!("HTTP/1.1 {status} X\r\nX-Consul-Index: 42\r\nContent-Length: {len}\r\n\r\n");
    let _ = stream.write_all(&[head.as_bytes(), body].concat());
}

/// A server that gives `body` to each request.
fn serving(status: u16, body: Vec<u8>) -> (String, Requests) {
    serve(move |_, stream| send(stream, status, body.len(), &body))
}

fn lines(requests: &Requests) -> Vec<String> {
    requests.try_iter().map(|r| r.0).collect()
}

fn names(dir: &Path) -> Vec<String> {
    let names = fs::read_dir(dir).expect("a directory");
    let names = names.map(|e| e.expect("a file").file_name().into_string().expect("UTF-8"));
    let mut names: Vec<_> = names.collect();
    names.sort();
    names
}

pub(crate) fn text(path: &Path) -> &str {
    path.to_str().expect("UTF-8")
}

pub(crate) fn gzip(tar: &[u8]) -> Vec<u8> {
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(tar).expect("packed");
    gzip.finish().expect("packed")
}

/// The reference's snapshot with one digit of the checksum of `state.bin` changed.
pub(crate) fn wrong_sum() -> Vec<u8> {
    let mut tar = Vec::new();
    let read = flate2::read::GzDecoder::new(&*reference()).read_to_end(&mut tar);
    read.expect("gzip");
    let line = tar.windows(11).rposition(|w| w == b"  state.bin");
    let digit = &mut tar[line.expect("its line") - 64];
    *digit = if *digit == b'0' { b'1' } else { b'0' };
    gzip(&tar)
}

/// A tar in which only the file `name` stands, which is empty.
fn tar_of(name: &str) -> Vec<u8> {
    let mut tar = vec![0; 1536];
    tar[..name.len()].copy_from_slice(name.as_bytes());
    tar[124..135].fill(b'0');
    tar[156] = b'0';
    sum(&mut tar[..512]);
    tar
}

/// Writes the checksum of a `header`, which counts its own place as blanks.
fn sum(header: &mut [u8]) {
    header[148..156].fill(b' ');
    let sum: u32 = header.iter().map(|&b| u32::from(b)).sum();
    header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
}

/// The reference's snapshot with `more` behind the end of its tar.
fn with_tail(more: &[u8]) -> Vec<u8> {
    let mut tar = Vec::new();
    let read = flate2::read::GzDecoder::new(&*reference()).read_to_end(&mut tar);
    read.expect("gzip");
    tar.extend(more);
    gzip(&tar)
}

/// The members of the reference's snapshot in the `order` of their places. The `link`th is a link, with all
/// its bytes.
fn members(order: [usize; 3], link: Option<usize>) -> Vec<u8> {
    let mut tar = Vec::new();
    let read = flate2::read::GzDecoder::new(&*reference()).read_to_end(&mut tar);
    read.expect("gzip");
    let (mut rest, mut all) = (&*tar, Vec::new());
    for at in 0..3 {
        let size = std::str::from_utf8(&rest[124..135]).expect("digits");
        let size = usize::from_str_radix(size, 8).expect("a size");
        let (member, next) = rest.split_at(512 + size.next_multiple_of(512));
        let mut member = member.to_vec();
        if link == Some(at) {
            member[156] = b'2';
            sum(&mut member[..512]);
        }
        all.push(member);
        rest = next;
    }
    let mut tar = order.map(|at| &*all[at]).concat();
    tar.extend([0; 1024]);
    gzip(&tar)
}

/// Snapshots that are none, and what `verify` says.
pub(crate) fn bad() -> Vec<(&'static str, Vec<u8>, &'static str)> {
    let good = reference();
    let end = good.len();
    let state = "failed to read snapshot file: failed to read or write snapshot data: \
                 unexpected EOF";
    vec![
        ("empty", Vec::new(), "failed to decompress snapshot: EOF"),
        (
            "short",
            b"garbage".to_vec(),
            "failed to decompress snapshot: unexpected EOF",
        ),
        (
            "junk",
            vec![b'x'; 5000],
            "failed to decompress snapshot: gzip: invalid header",
        ),
        (
            "its head",
            good[..10].to_vec(),
            "failed to read snapshot file: failed reading snapshot: unexpected EOF",
        ),
        ("cut in the middle", good[..end / 2].to_vec(), state),
        (
            "without its last byte",
            good[..end - 1].to_vec(),
            "unexpected EOF",
        ),
        (
            "with a byte more",
            [&*good, b"x"].concat(),
            "there are bytes behind the end of the snapshot",
        ),
        // `http-api.md` §9.26
        (
            "padded",
            with_tail(&[0; 4608]),
            "4608 unread uncompressed bytes remain",
        ),
        (
            "junk behind the tar",
            with_tail(&[b'x'; 800]),
            "800 unread uncompressed bytes remain",
        ),
        (
            "gzip of something else",
            gzip(&[b'x'; 1024]),
            "failed to read snapshot file: failed reading snapshot: archive/tar: invalid tar \
             header",
        ),
        (
            "gzip of a cut tar",
            gzip(&tar_of("meta.json")[..300]),
            "failed to read snapshot file: failed reading snapshot: unexpected EOF",
        ),
        (
            "another file in it",
            gzip(&tar_of("x")),
            "failed to read snapshot file: snapshot archive has an unexpected file \"x\"",
        ),
        (
            "its checksums first",
            members([2, 0, 1], None),
            "snapshot archive: expected the regular file meta.json, found \"SHA256SUMS\" of tar type '0'",
        ),
        (
            "a link in it",
            members([0, 1, 2], Some(1)),
            "snapshot archive: expected the regular file state.bin, found \"state.bin\" of tar type '2'",
        ),
        (
            "wrong checksum",
            wrong_sum(),
            "failed to read snapshot file: failed checking integrity of snapshot: hash check \
             failed for \"state.bin\"",
        ),
    ]
}

// req: SNAP-001, CLI-003 (`fixtures/cli/more/f14-save.txt`; ruling M7-Q24)
#[test]
fn a_cut_save_keeps_the_old_file() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    fs::write(&file, "old").expect("written");
    let fails = |what: &str, address: &str, want: &str| {
        let (exit, out, err) = unsu(&["snapshot", "save", address, text(&file)]);
        assert_eq!((exit, &*out), (Exit::Error, ""), "{what}");
        assert!(err.starts_with(want), "{what}: {err}");
        assert_eq!(fs::read(&file).expect("there"), b"old", "{what}");
        assert_eq!(names(dir.path()), ["a.snap"], "{what}");
        err
    };
    for (what, body, want) in bad() {
        let (address, _requests) = serving(200, body);
        let err = fails(what, &address, "Error verifying snapshot file: ");
        assert_eq!(err, format!("Error verifying snapshot file: {want}\n"));
    }
    let (address, _requests) = serve(|_, stream| {
        let good = reference();
        send(stream, 200, good.len(), &good[..good.len() / 2]);
    });
    let err = fails("cut", &address, "Error writing unverified snapshot file: ");
    assert!(err.ends_with(": unexpected EOF\n"), "{err}");
    let (address, _requests) = serving(500, b"boom".to_vec());
    let want = "Error saving snapshot: Unexpected response code: 500 (boom)\n";
    fails("500", &address, want);
    let closed = "-http-addr=127.0.0.1:1";
    fails("nobody there", closed, "Error saving snapshot: Get ");
    // `fixtures/cli/more/f6-errors.txt`: closed without an answer
    let (address, _requests) = serve(|_, _| {});
    let err = fails("no answer", &address, "Error saving snapshot: Get ");
    assert!(err.ends_with("/v1/snapshot\": EOF\n"), "{err}");
}

// req: SNAP-001 (ruling M7-Q24): the file is there then, but nobody knows for how long.
#[test]
fn a_directory_that_cannot_be_synced() {
    let end = |kind: io::ErrorKind| renamed(Path::new("/b/a.snap"), Err(kind.into()));
    assert_eq!(end(io::ErrorKind::InvalidInput), Ok(()));
    let why = os_text(&io::ErrorKind::StorageFull.into());
    let want = format!(
        "Error syncing the directory of /b/a.snap: {why}\n/b/a.snap is the new snapshot, but a crash \
         may undo that."
    );
    assert_eq!(end(io::ErrorKind::StorageFull), Err(Stop::Failed(want)));
    let want = format!("Error writing unverified snapshot file: {why}");
    let got = writing_io(io::ErrorKind::StorageFull.into());
    assert_eq!(got, Stop::Failed(want));
}

// req: SNAP-001: what the other one has not written yet must not become FILE.
#[test]
fn two_saves_to_one_file() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    fs::write(&file, "old").expect("written");
    let part = dir.path().join("a.snap.unverified");
    let other = part.clone();
    let (address, _requests) = serve(move |_, stream| {
        fs::remove_file(&other).expect("the first one");
        fs::write(&other, "of another save").expect("written");
        let good = reference();
        send(stream, 200, good.len(), &good);
    });
    let (exit, out, err) = unsu(&["snapshot", "save", &address, text(&file)]);
    assert_eq!((exit, &*out), (Exit::Error, ""));
    assert!(err.contains("does another save run?"), "{err}");
    assert_eq!(fs::read(&file).expect("there"), b"old");
    assert_eq!(fs::read(&part).expect("there"), b"of another save");
}

// req: SNAP-001: the first save is not disturbed, and a part of a dead one is no obstacle.
#[test]
fn a_part_that_a_save_holds() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    let part = dir.path().join("a.snap.unverified");
    fs::write(&part, "of another save").expect("written");
    let (address, requests) = serving(200, reference());
    let save = || unsu(&["snapshot", "save", &address, text(&file)]);
    let held = File::open(&part).expect("there");
    held.try_lock().expect("a lock");
    let want = format!(
        "Error writing unverified snapshot file: another save holds {}: wait for its end\n",
        text(&part)
    );
    assert_eq!(save(), (Exit::Error, String::new(), want));
    assert_eq!(fs::read(&part).expect("there"), b"of another save");
    assert_eq!(lines(&requests), [""; 0]);
    drop(held);
    assert_eq!(save().0, Exit::Ok);
    assert_eq!(names(dir.path()), ["a.snap"]);
}

// req: SNAP-001: one save at a time has the part, however they meet.
#[test]
fn only_one_holds_the_part() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join("a.snap.unverified");
    let holders = AtomicUsize::new(0);
    let taken = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..500 {
                    match Part::new(&path) {
                        Ok(part) => {
                            assert_eq!(holders.fetch_add(1, SeqCst), 0);
                            assert!(part.is_there());
                            taken.fetch_add(1, SeqCst);
                            assert_eq!(holders.fetch_sub(1, SeqCst), 1);
                        }
                        Err(Stop::Failed(why)) => {
                            let known = ["another save holds", "is another file each time"];
                            assert!(known.iter().any(|k| why.contains(k)), "{why}");
                        }
                        Err(Stop::ClosedPipe) => panic!("no pipe"),
                    }
                }
            });
        }
    });
    assert!(taken.into_inner() > 0);
    assert_eq!(names(dir.path()), [""; 0]);
}

// req: SNAP-001, SEC-004
#[test]
fn what_is_behind_the_tar() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join("a.snap");
    let mut tar = Vec::new();
    let unpacked = flate2::read::GzDecoder::new(&*reference()).read_to_end(&mut tar);
    unpacked.expect("gzip");
    let limits = Limits {
        state_bin: 22490,
        ..Limits::DEFAULT
    };
    let read_of = |tar: &[u8]| {
        fs::write(&path, gzip(tar)).expect("written");
        let file = File::open(&path).expect("there");
        read(&file, limits, |_| ()).map(drop)
    };
    assert_eq!(read_of(&tar), Ok(()));
    // Without its empty blocks a server takes it too.
    assert_eq!(read_of(&tar[..tar.len() - 1024]), Ok(()));
    let second = [&tar[..tar.len() - 512], &[b'x'; 512], &[0; 88]].concat();
    let want = "600 unread uncompressed bytes remain";
    assert_eq!(read_of(&second), Err(want.to_owned()));
    tar.resize(5 << 20, 0);
    let want = "it is larger than the limit of 4216794 bytes";
    assert_eq!(read_of(&tar), Err(want.to_owned()));
}

// req: SNAP-001
#[test]
fn what_cannot_be_replaced_says_why() {
    let dir = tempfile::tempdir().expect("a directory");
    let at = |name: &str| dir.path().join(name);
    let (address, requests) = serving(200, reference());
    let save = |file: &Path| unsu(&["snapshot", "save", &address, text(file)]);
    fs::create_dir_all(at("a.snap.unverified/x")).expect("a directory");
    let (exit, _, err) = save(&at("a.snap"));
    let want = format!(
        "remove {}: is a directory\n",
        text(&at("a.snap.unverified"))
    );
    assert!(exit == Exit::Error && err.ends_with(&want), "{err}");
    symlink(at("a.snap.unverified"), at("daily")).expect("a link");
    let (exit, _, err) = save(&at("daily"));
    assert!(
        exit == Exit::Error && err.ends_with(": file exists\n"),
        "{err}"
    );
    let link = fs::symlink_metadata(at("daily")).expect("there");
    assert!(link.is_symlink());
    assert_eq!(lines(&requests), [""; 0]);
}

// req: SNAP-001, SEC-004 (`fixtures/cli/more/f14-save.txt`; ruling M7-Q24)
#[test]
fn a_planted_link_is_not_followed() {
    let dir = tempfile::tempdir().expect("a directory");
    let at = |name: &str| dir.path().join(name);
    let (address, _requests) = serving(200, reference());
    fs::write(at("t"), "target").expect("written");
    symlink(at("t"), at("a.snap.unverified")).expect("a link");
    symlink(at("t"), at("a.snap")).expect("a link");
    let (exit, _, err) = unsu(&["snapshot", "save", &address, text(&at("a.snap"))]);
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    assert_eq!(fs::read(at("t")).expect("there"), b"target");
    let there = fs::symlink_metadata(at("a.snap")).expect("there");
    assert!(there.is_file());
    assert_eq!(names(dir.path()), ["a.snap", "t"]);
}

// req: SNAP-001, CLI-003
#[test]
fn save_replaces_and_says_the_index() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    let (address, requests) = serving(200, reference());
    let want = golden("snapshot-save.stdout").replace("<index>", "42");
    for old_mode in [None, Some(0o640), Some(0o400)] {
        if let Some(mode) = old_mode {
            fs::write(&file, "old").expect("written");
            fs::set_permissions(&file, fs::Permissions::from_mode(mode)).expect("a mode");
        }
        // Left behind by one that was killed.
        fs::write(unverified(&file), "old").expect("written");
        let got = unsu(&["snapshot", "save", &address, text(&file)]);
        assert_eq!(got, (Exit::Ok, want.clone(), String::new()));
        assert_eq!(fs::read(&file).expect("there"), reference());
        let mode = fs::metadata(&file).expect("there").permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(names(dir.path()), ["a.snap"]);
        // For the next round, which is to write over the mode 0400.
        fs::remove_file(&file).expect("there");
    }
    let args = [
        "snapshot",
        "save",
        &address,
        "-stale",
        "-datacenter=dc1",
        text(&file),
    ];
    assert_eq!(unsu(&args).0, Exit::Ok);
    assert_eq!(
        lines(&requests)[2..],
        ["GET /v1/snapshot", "GET /v1/snapshot?dc=dc1&stale="]
    );
}

// req: SNAP-001, SNAP-002, CLI-003 (golden files; ruling M7-Q24)
#[test]
fn a_wrong_file_asks_nothing() {
    let dir = tempfile::tempdir().expect("a directory");
    let dir = dir.path();
    let (address, requests) = serving(200, reference());
    let run = |command: &str, files: &[&str]| {
        let args = [&["snapshot", command, &address], files].concat();
        unsu(&args)
    };
    let failed = |why: String| (Exit::Error, String::new(), why);
    for (command, case) in [
        ("save", "snapshot-save-no-file"),
        ("restore", "snapshot-restore-no-file"),
    ] {
        let want = golden(&format!("{case}.stderr"));
        assert_eq!(run(command, &[]), failed(want.clone()));
        assert_eq!(run(command, &[""]), failed(want));
        let want = "Too many arguments (expected 1, got 2)\n";
        assert_eq!(run(command, &["a", "b"]), failed(want.to_owned()));
    }
    let want = golden("snapshot-save-dir.stderr").replace("/tmp", text(dir));
    assert_eq!(run("save", &[text(dir)]), failed(want.clone()));
    let words = "-append-filename=dc";
    assert_eq!(run("save", &[words, text(dir)]), failed(want));
    let (_, _, err) = run("save", &["/dev/null"]);
    assert!(err.ends_with(": not a regular file\n"), "{err}");
    let nowhere = dir.join("no/a.snap");
    let nowhere = text(&nowhere);
    let want = format!(
        "Error writing unverified snapshot file: open {nowhere}.unverified: no such file or \
         directory\n"
    );
    assert_eq!(run("save", &[nowhere]), failed(want));

    let want = golden("snapshot-restore-missing.stderr").replace("/tmp/nonexist.snap", nowhere);
    assert_eq!(run("restore", &[nowhere]), failed(want));
    let (_, _, err) = run("restore", &[text(dir)]);
    assert!(err.ends_with(": not a regular file\n"), "{err}");
    assert_eq!(names(dir), [""; 0]);
    assert_eq!(lines(&requests), [""; 0]);
}

// req: SNAP-001 (`fixtures/cli/more/f14-save.txt`; ruling M7-Q25)
#[test]
fn append_filename() {
    let both = ["2.1.1".to_owned(), "m7".to_owned()];
    for (name, want) in [
        ("named.snap", "named-2.1.1-m7.snap"),
        ("named", "named-2.1.1-m7"),
        ("a.b/named", "a.b/named-2.1.1-m7"),
        ("a.b.snap", "a.b-2.1.1-m7.snap"),
        ("/x/.snap", "/x/-2.1.1-m7.snap"),
        ("a.", "a-2.1.1-m7."),
        ("a./b", "a./b-2.1.1-m7"),
    ] {
        assert_eq!(named(Path::new(name), &both), Path::new(want));
    }

    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    let (address, requests) = serve(|line, stream| {
        let body = match line {
            "GET /v1/agent/self" => br#"{"Config":{"Datacenter":"m7","Version":"9"}}"#.to_vec(),
            line if line.contains("autopilot") => {
                br#"{"Leader":"b","Servers":{"a":{"Version":"1"},"b":{"Version":"2.1.1"}}}"#
                    .to_vec()
            }
            _ => reference(),
        };
        send(stream, 200, body.len(), &body);
    });
    let (state, me, get) = (
        "GET /v1/operator/autopilot/state",
        "GET /v1/agent/self",
        "GET /v1/snapshot",
    );
    for (words, name, asked) in [
        ("version,dc", "a-2.1.1-m7.snap", &[state, me, get][..]),
        ("dc,version", "a-2.1.1-m7.snap", &[state, me, get]),
        ("version,version", "a-2.1.1.snap", &[state, get]),
        ("dc", "a-m7.snap", &[me, get]),
        ("", "a.snap", &[get]),
        ("node", "a.snap", &[get]),
        ("version, dc", "a-2.1.1.snap", &[state, get]),
    ] {
        let words = format!("-append-filename={words}");
        let (exit, _, err) = unsu(&["snapshot", "save", &address, &words, text(&file)]);
        assert_eq!(exit, Exit::Ok, "{words}: {err}");
        let warns = words.contains("node") || words.contains(' ');
        assert_eq!(err.lines().count(), usize::from(warns), "{err}");
        assert!(!warns || err.contains(" has no effect"), "{err}");
        assert_eq!(names(dir.path()), [name], "{words}");
        assert_eq!(lines(&requests), asked, "{words}");
        fs::remove_file(dir.path().join(name)).expect("there");
    }

    // What the agent says must not lead to another directory.
    for dc in ["../x", "", "a\\u001b"] {
        let body = format!("{{\"Config\":{{\"Datacenter\":\"{dc}\"}}}}");
        let (address, requests) = serving(200, body.into_bytes());
        let args = [
            "snapshot",
            "save",
            &address,
            "-append-filename=dc",
            text(&file),
        ];
        let (exit, _, err) = unsu(&args);
        assert_eq!(exit, Exit::Error);
        assert!(err.ends_with(" cannot stand in a name\n"), "{err}");
        assert_eq!(lines(&requests), [me]);
    }
    let (address, _requests) = serving(500, b"boom".to_vec());
    for word in ["version", "dc"] {
        let words = format!("-append-filename={word}");
        let (_, _, err) = unsu(&["snapshot", "save", &address, &words, text(&file)]);
        let want = "Unexpected response code: 500 (boom)";
        let want = format!("Error saving snapshot: no {word} for -append-filename: {want}\n");
        assert_eq!(err, want);
    }
    assert_eq!(names(dir.path()), [""; 0]);
}

// req: SNAP-002, CLI-003 (ruling M7-Q26)
#[test]
fn a_bad_file_is_never_sent() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    let (address, requests) = serving(200, Vec::new());
    for (what, body, want) in bad() {
        fs::write(&file, body).expect("written");
        let got = unsu(&["snapshot", "restore", &address, text(&file)]);
        let want = format!("Error reading snapshot: {want}\nNothing was sent to the server.\n");
        assert_eq!(got, (Exit::Error, String::new(), want), "{what}");
    }
    assert_eq!(lines(&requests), [""; 0]);
    // The whole one is, as it is.
    fs::write(&file, reference()).expect("written");
    let got = unsu(&["snapshot", "restore", &address, "-stale", text(&file)]);
    let want = golden("snapshot-restore.stdout");
    assert_eq!(got, (Exit::Ok, want, String::new()));
    let (line, body) = requests.try_recv().expect("a request");
    assert_eq!(line, "PUT /v1/snapshot");
    assert_eq!(body, reference());
}

// req: SNAP-002, CLI-003 (rulings M7-Q12, Q15 and Q26)
#[test]
fn restore_says_whether_it_was_done() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    fs::write(&file, reference()).expect("written");
    let maybe = "The restore may still be applied: look before you try again.";
    // Lost: nothing comes back.
    let (address, requests) = serve(|_, _| {});
    let (exit, out, err) = unsu(&["snapshot", "restore", &address, text(&file)]);
    assert_eq!((exit, &*out), (Exit::Error, ""));
    assert!(err.starts_with("Error restoring snapshot: Put "), "{err}");
    assert_eq!(err.lines().nth(1), Some(maybe), "{err}");
    assert_eq!(err.lines().count(), 2, "{err}");
    // Never sent twice.
    assert_eq!(lines(&requests), ["PUT /v1/snapshot"]);
    for (text_of_500, may) in [
        ("failed to decompress snapshot: EOF", false),
        ("a snapshot restore is already running", false),
        ("the leader changed during the call", true),
    ] {
        let (address, _requests) = serving(500, text_of_500.into());
        let (exit, _, err) = unsu(&["snapshot", "restore", &address, text(&file)]);
        assert_eq!(exit, Exit::Error);
        let mut want =
            format!("Error restoring snapshot: Unexpected response code: 500 ({text_of_500})\n");
        if may {
            want = format!("{want}{maybe}\n");
        }
        assert_eq!(err, want);
    }
    // A 200 of a gateway.
    let (address, _requests) = serving(200, b"<html>".to_vec());
    let (exit, out, err) = unsu(&["snapshot", "restore", &address, text(&file)]);
    assert_eq!((exit, &*out), (Exit::Error, ""));
    assert_eq!(err.lines().nth(1), Some(maybe), "{err}");
    let (_, _, err) = unsu(&["snapshot", "restore", "-http-addr=127.0.0.1:1", text(&file)]);
    assert_eq!(err.lines().count(), 1, "{err}");
}

// req: CLI-003 (ruling M7-Q15)
#[test]
fn a_full_output_does_not_hide_the_end() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.snap");
    for (command, body, done) in [
        ("save", reference(), "The snapshot was saved."),
        ("restore", Vec::new(), "The restore was done."),
    ] {
        let ran = crate::command::tests::talk_bytes(
            &["snapshot", command, text(&file)].map(OsStr::new),
            &[],
            &mut Broken(io::ErrorKind::StorageFull),
            vec![Some((200, body))],
        );
        assert_eq!(ran.exit, Exit::Error);
        assert!(ran.err.starts_with("cannot write to standard output: "));
        assert!(ran.err.ends_with(&format!("\n{done}\n")), "{}", ran.err);
        assert_eq!(fs::read(&file).expect("there"), reference());
    }
}

#[test]
fn a_backup_too_large_for_a_restore_is_told() {
    assert_eq!(too_large(4 << 30), None);
    let warning = too_large((4 << 30) + 1).expect("a warning");
    assert!(
        warning.starts_with("[WARN] unsu cannot restore this file"),
        "{warning}"
    );
}
