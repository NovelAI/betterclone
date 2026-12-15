//! End-to-end tests that run the real binary against real directories.

mod common;

use base64::Engine as _;
use common::{
    Outcome, Rng, Sandbox, assert_same_tree, bin, is_root, random_tree, set_mtime, slow_crc32,
    snapshot, temp_files,
};
use std::ffi::OsStr;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn mkfifo(path: &Path) {
    let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: `c` is a valid C string.
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o644) }, 0);
}

/// Check every file line of the manifest against the destination with an
/// independent CRC-32.
fn assert_manifest_matches(out: &Outcome, dst: &Path) -> usize {
    let mut checked = 0;
    for line in out.manifest() {
        if line["kind"] != "file" || line["outcome"] != "copied" {
            continue;
        }
        let rel: Vec<u8> = match line.get("path_b64") {
            Some(b) => base64::engine::general_purpose::STANDARD
                .decode(b.as_str().unwrap())
                .unwrap(),
            None => line["path"].as_str().unwrap().as_bytes().to_vec(),
        };
        let data = fs::read(dst.join(OsStr::from_bytes(&rel))).unwrap();
        assert_eq!(line["size"].as_u64().unwrap(), data.len() as u64, "{line}");
        assert_eq!(
            line["crc32"].as_str().unwrap(),
            format!("{:08x}", slow_crc32(&data)),
            "{line}"
        );
        assert_eq!(line["xxh3"].as_str().unwrap().len(), 32);
        checked += 1;
    }
    checked
}

#[test]
fn copies_a_mixed_tree_and_notes_what_it_cannot_copy() {
    let sb = Sandbox::new("cli-mixed");
    sb.write("a.txt", b"hello\n");
    sb.write("zero", b"");
    sb.write("sub/deep/r.bin", &Rng::new(1).bytes(70_000));
    sb.write("big.bin", &Rng::new(2).bytes(3_000_000));
    sb.mkdir("empty");
    symlink("a.txt", sb.src().join("link")).unwrap();
    symlink("/nonexistent/target", sb.src().join("dangling")).unwrap();
    mkfifo(&sb.src().join("fifo"));
    chmod(&sb.src().join("a.txt"), 0o640);
    chmod(&sb.src().join("sub"), 0o750);
    set_mtime(&sb.src().join("a.txt"), 1_577_923_445, 123_456_789);
    set_mtime(&sb.src().join("sub/deep"), 1_577_923_445, 987_654_321);

    let out = sb.copy(&[]);
    out.expect_code(1).expect_consistent();
    let note = out.note_for("fifo");
    assert_eq!(note["outcome"], "skipped");
    assert_eq!(note["reason"], "special_file");
    assert_eq!(note["kind"], "fifo");
    assert_eq!(out.skipped().len(), 1);
    assert_same_tree(&sb.src(), &sb.dst(), &["fifo"]);
    assert_eq!(assert_manifest_matches(&out, &sb.dst()), 4);
    assert!(temp_files(&sb.dst()).is_empty());
    assert!(
        out.stderr.contains("1 entries were NOT copied"),
        "{}",
        out.stderr
    );
}

#[test]
fn a_clean_tree_exits_zero_and_a_second_run_copies_nothing() {
    let sb = Sandbox::new("cli-rerun");
    random_tree(&sb.src(), 11, 250);
    let first = sb.copy(&[]);
    first.expect_code(0).expect_consistent();
    assert!(first.skipped().is_empty());
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
    assert!(assert_manifest_matches(&first, &sb.dst()) > 100);
    let s = first.summary();
    assert_eq!(s["audit"]["ran"], true);
    assert_eq!(s["audit"]["mismatches"], 0);
    assert_eq!(s["verification"]["read_back_from_device_not_confirmed"], 0);

    let before = snapshot(&sb.dst());
    let second = sb.copy(&[]);
    second.expect_code(0).expect_consistent();
    assert_eq!(second.count("copied"), 0);
    assert_eq!(second.count("up_to_date"), second.count("seen"));
    assert_eq!(snapshot(&sb.dst()), before);

    sb.check(&[]).expect_code(0);
}

#[test]
fn random_trees_survive_any_thread_count_and_both_verify_modes() {
    for (seed, extra) in [
        (21u64, vec!["--transfers", "1", "--checkers", "1"]),
        (22, vec!["--transfers", "16", "--checkers", "16"]),
        (23, vec!["--verify", "cache"]),
    ] {
        let sb = Sandbox::new(&format!("cli-random-{seed}"));
        random_tree(&sb.src(), seed, 300);
        let out = sb.copy(&extra);
        out.expect_code(0).expect_consistent();
        assert_same_tree(&sb.src(), &sb.dst(), &[]);
        assert_manifest_matches(&out, &sb.dst());
        sb.check(&[]).expect_code(0);
    }
}

#[test]
fn file_sizes_around_buffer_boundaries() {
    let sb = Sandbox::new("cli-sizes");
    let mib = 1usize << 20;
    for (i, size) in [0, 1, mib - 1, mib, mib + 1, 2 * mib, 4 * mib, 5 * mib + 3]
        .into_iter()
        .enumerate()
    {
        sb.write(&format!("f{i}"), &Rng::new(100 + i as u64).bytes(size));
    }
    let out = sb.copy(&[]);
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
    assert_eq!(assert_manifest_matches(&out, &sb.dst()), 8);
}

#[test]
fn names_that_are_not_text_are_copied_and_recorded_exactly() {
    let sb = Sandbox::new("cli-names");
    let mut names: Vec<&[u8]> = vec![
        b"new\nline",
        b" leading and trailing ",
        b"-rf",
        b"tab\there",
    ];
    // A name that is not UTF-8, on filesystems that can hold one (not APFS).
    let raw = common::raw_names_ok(&sb.src());
    if raw {
        names.push(b"bad\xff\xfename");
    } else {
        eprintln!("this filesystem refuses names that are not UTF-8; testing the rest");
    }
    for (i, n) in names.iter().enumerate() {
        fs::write(sb.src().join(OsStr::from_bytes(n)), format!("content {i}")).unwrap();
    }
    let out = sb.copy(&[]);
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
    assert_eq!(assert_manifest_matches(&out, &sb.dst()), names.len());
    let with_bytes = out
        .manifest()
        .into_iter()
        .filter(|l| l.get("path_b64").is_some())
        .count();
    assert_eq!(
        with_bytes, raw as usize,
        "only the non-UTF-8 name needs its raw bytes recorded"
    );
}

#[test]
fn unreadable_entries_are_noted_and_everything_else_is_copied() {
    if is_root() {
        eprintln!("skipped: root can read everything");
        return;
    }
    let sb = Sandbox::new("cli-unreadable");
    sb.write("ok.txt", b"fine");
    sb.write("secret.txt", b"no access");
    sb.write("locked/inside.txt", b"hidden");
    sb.write("after/z.txt", b"also fine");
    chmod(&sb.src().join("secret.txt"), 0o000);
    chmod(&sb.src().join("locked"), 0o000);

    let out = sb.copy(&[]);
    chmod(&sb.src().join("locked"), 0o755);
    chmod(&sb.src().join("secret.txt"), 0o644);

    out.expect_code(1).expect_consistent();
    let file = out.note_for("secret.txt");
    assert_eq!(file["outcome"], "skipped");
    assert_eq!(file["reason"], "unreadable");
    let dir = out.note_for("locked");
    assert_eq!(dir["outcome"], "skipped");
    assert_eq!(dir["reason"], "unreadable");
    assert_eq!(dir["kind"], "dir");
    assert_eq!(out.skipped().len(), 2);
    assert_same_tree(&sb.src(), &sb.dst(), &["secret.txt", "locked"]);
}

#[test]
fn a_changed_file_with_unchanged_size_and_mtime_needs_checksum_to_be_seen() {
    let sb = Sandbox::new("cli-checksum");
    let f = sb.write("data.bin", b"AAAAAAAAAA");
    sb.write("other.txt", b"untouched");
    set_mtime(&f, 1_600_000_000, 0);
    sb.copy(&[]).expect_code(0);

    fs::write(&f, b"BBBBBBBBBB").unwrap();
    set_mtime(&f, 1_600_000_000, 0);

    // Same size, same mtime: trusted by default, as documented.
    let quick = sb.copy(&[]);
    quick.expect_code(0);
    assert_eq!(quick.count("copied"), 0);
    assert_eq!(fs::read(sb.dst().join("data.bin")).unwrap(), b"AAAAAAAAAA");

    // `check` reads the content and sees it.
    let check = sb.check(&[]);
    check.expect_code(1);
    assert_eq!(check.summary()["differences"]["content_differs"], 1);
    assert!(
        check.stderr.contains("content_differs: data.bin"),
        "{}",
        check.stderr
    );
    // ...unless told to look at sizes only.
    sb.check(&["--size-only"]).expect_code(0);

    let deep = sb.copy(&["--checksum"]);
    deep.expect_code(0).expect_consistent();
    assert_eq!(deep.count("files_copied"), 1);
    assert_eq!(fs::read(sb.dst().join("data.bin")).unwrap(), b"BBBBBBBBBB");
    sb.check(&[]).expect_code(0);
}

#[test]
fn metadata_only_changes_are_fixed_without_copying_the_data_again() {
    let sb = Sandbox::new("cli-meta-only");
    let f = sb.write("same.bin", &Rng::new(5).bytes(50_000));
    let g = sb.write("mode.txt", b"mode");
    sb.copy(&[]).expect_code(0);

    set_mtime(&f, 1_400_000_000, 5);
    chmod(&g, 0o600);
    let out = sb.copy(&[]);
    out.expect_code(0).expect_consistent();
    assert_eq!(
        out.count("files_copied"),
        0,
        "content is identical; no data should move"
    );
    let line = out
        .manifest()
        .into_iter()
        .find(|l| l["path"] == "same.bin")
        .unwrap();
    assert_eq!(line["matched_by"], "size+checksum");
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
}

#[test]
fn a_file_that_grew_is_copied_again() {
    let sb = Sandbox::new("cli-grew");
    let f = sb.write("log.txt", b"line 1\n");
    sb.copy(&[]).expect_code(0);
    fs::write(&f, b"line 1\nline 2\n").unwrap();
    let out = sb.copy(&[]);
    out.expect_code(0);
    assert_eq!(out.count("files_copied"), 1);
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
}

#[test]
fn nothing_at_the_destination_is_ever_removed_to_make_room() {
    let sb = Sandbox::new("cli-conflict");
    sb.write("x", b"source says x is a file");
    sb.write("y/inner.txt", b"source says y is a directory");
    sb.write("fine.txt", b"fine");
    fs::create_dir_all(sb.dst().join("x")).unwrap();
    fs::write(sb.dst().join("x/keep.txt"), b"precious").unwrap();
    fs::write(sb.dst().join("y"), b"dest says y is a file").unwrap();
    fs::write(sb.dst().join("extra.txt"), b"only here").unwrap();

    let out = sb.copy(&[]);
    out.expect_code(1).expect_consistent();
    for path in ["x", "y"] {
        let note = out.note_for(path);
        assert_eq!(note["outcome"], "failed");
        assert_eq!(note["reason"], "type_conflict");
    }
    assert_eq!(fs::read(sb.dst().join("x/keep.txt")).unwrap(), b"precious");
    assert_eq!(
        fs::read(sb.dst().join("y")).unwrap(),
        b"dest says y is a file"
    );
    assert_eq!(fs::read(sb.dst().join("extra.txt")).unwrap(), b"only here");
    assert_eq!(fs::read(sb.dst().join("fine.txt")).unwrap(), b"fine");
    // Only extra.txt: x and y are conflicts already written down, and the audit does
    // not look below them.
    assert_eq!(out.summary()["audit"]["extra_at_destination"], 1);
}

#[test]
fn writing_never_goes_through_a_symlink_at_the_destination() {
    let sb = Sandbox::new("cli-dst-symlink");
    sb.write("f", b"new content");
    sb.write("d/file.txt", b"inside d");
    symlink("target-of-s", sb.src().join("s")).unwrap();

    let outside = sb.path("outside.txt");
    fs::write(&outside, b"must not change").unwrap();
    let elsewhere = sb.path("elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    fs::create_dir_all(sb.dst()).unwrap();
    symlink(&outside, sb.dst().join("f")).unwrap();
    symlink(&elsewhere, sb.dst().join("d")).unwrap();
    fs::write(
        sb.dst().join("s"),
        b"a regular file where the source has a link",
    )
    .unwrap();

    let out = sb.copy(&[]);
    out.expect_code(1).expect_consistent();
    // The link itself was replaced by the file; what it pointed to is untouched.
    assert_eq!(fs::read(&outside).unwrap(), b"must not change");
    assert!(fs::symlink_metadata(sb.dst().join("f")).unwrap().is_file());
    assert_eq!(fs::read(sb.dst().join("f")).unwrap(), b"new content");
    // A symlinked directory is a conflict, not a door to somewhere else.
    assert_eq!(out.note_for("d")["reason"], "type_conflict");
    assert_eq!(fs::read_dir(&elsewhere).unwrap().count(), 0);
    // A file where the source has a symlink becomes the symlink.
    assert_eq!(
        fs::read_link(sb.dst().join("s")).unwrap(),
        Path::new("target-of-s")
    );
}

#[test]
fn a_destination_directory_that_cannot_be_written_is_reported() {
    if is_root() {
        eprintln!("skipped: root can write anywhere");
        return;
    }
    let sb = Sandbox::new("cli-dst-readonly");
    sb.write("ro/file.txt", b"cannot land");
    sb.write("ok.txt", b"can land");
    fs::create_dir_all(sb.dst().join("ro")).unwrap();
    chmod(&sb.dst().join("ro"), 0o555);
    let out = sb.copy(&[]);
    chmod(&sb.dst().join("ro"), 0o755);
    out.expect_code(1).expect_consistent();
    let note = out.note_for("ro/file.txt");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "dest_permission_denied");
    assert!(sb.dst().join("ok.txt").exists());
}

#[test]
fn hitting_a_file_size_limit_fails_those_files_instead_of_killing_the_run() {
    let sb = Sandbox::new("cli-fsize");
    sb.write("small.txt", b"fits");
    sb.write("medium.bin", &Rng::new(8).bytes(300_000));
    sb.write("large.bin", &Rng::new(9).bytes(5 << 20));
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg("copy")
        .arg(sb.src())
        .arg(sb.dst())
        .arg("--report-dir")
        .arg(&report);
    // SAFETY: setrlimit is async-signal-safe and the closure touches nothing else.
    unsafe {
        cmd.pre_exec(|| {
            let lim = libc::rlimit {
                rlim_cur: 100_000,
                rlim_max: 100_000,
            };
            if libc::setrlimit(libc::RLIMIT_FSIZE, &lim) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let out = Outcome::from(cmd, report);
    out.expect_code(1).expect_consistent();
    for path in ["medium.bin", "large.bin"] {
        let note = out.note_for(path);
        assert_eq!(note["outcome"], "failed");
        assert_eq!(note["reason"], "no_space", "{note}");
    }
    assert_eq!(fs::read(sb.dst().join("small.txt")).unwrap(), b"fits");
    assert!(!sb.dst().join("medium.bin").exists());
    assert!(!sb.dst().join("large.bin").exists());
    assert!(temp_files(&sb.dst()).is_empty());
}

/// Every regular file at `dst` that is not one of our temp files must be a complete,
/// identical copy of the source file of the same name.
fn assert_no_partial_files(src: &Path, dst: &Path) -> usize {
    let s = snapshot(src);
    let mut complete = 0;
    for (path, node) in snapshot(dst) {
        let name = path.rsplit(|b| *b == b'/').next().unwrap();
        if name.starts_with(b".brclone-") {
            continue;
        }
        if let common::Node::File { data, .. } = &node {
            match s.get(&path) {
                Some(common::Node::File { data: want, .. }) => assert!(
                    data == want,
                    "{} is at the destination but is not a complete copy",
                    String::from_utf8_lossy(&path)
                ),
                other => panic!(
                    "{:?} has no source file: {other:?}",
                    String::from_utf8_lossy(&path)
                ),
            }
            complete += 1;
        }
    }
    complete
}

fn big_flat_tree(sb: &Sandbox, files: usize, size: usize) {
    let mut rng = Rng::new(42);
    for i in 0..files {
        sb.write(&format!("d{}/f{i:04}.bin", i % 8), &rng.bytes(size));
    }
}

/// Start a copy and deliver `signal` once it is visibly under way.
fn copy_and_signal(sb: &Sandbox, signal: i32) -> (Option<i32>, std::path::PathBuf) {
    let report = sb.next_report();
    let mut child = Command::new(bin())
        .arg("copy")
        .arg(sb.src())
        .arg(sb.dst())
        .arg("--report-dir")
        .arg(&report)
        .args(["--transfers", "2", "-q"])
        .env("BRCLONE_STRICT", "1")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let published = common::published_files(&sb.dst().join("d0"));
        if published >= 3 {
            break;
        }
        assert!(Instant::now() < deadline, "the copy never got going");
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "the copy finished ({status}) before it could be interrupted; make the tree bigger"
            );
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    // SAFETY: signalling our own child process.
    unsafe {
        libc::kill(child.id() as i32, signal);
    }
    let status = child.wait().unwrap();
    (status.code(), report)
}

#[test]
fn an_interrupted_run_leaves_only_complete_files_and_can_be_resumed() {
    let sb = Sandbox::new("cli-sigint");
    big_flat_tree(&sb, 600, 256 * 1024);
    let (code, report) = copy_and_signal(&sb, libc::SIGINT);
    assert_eq!(code, Some(130));
    let summary: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(report.join("summary.json")).unwrap()).unwrap();
    assert_eq!(summary["interrupted"], true);
    // Usually fewer; all of them if the signal landed between the last file and the
    // end of the run, which still counts as interrupted.
    assert!(summary["counts"]["copied"].as_u64().unwrap() <= 600);
    assert!(
        temp_files(&sb.dst()).is_empty(),
        "an orderly interrupt must clean up its temporary files"
    );
    assert!(assert_no_partial_files(&sb.src(), &sb.dst()) > 0);

    let resumed = sb.copy(&[]);
    resumed.expect_code(0).expect_consistent();
    assert!(
        resumed.count("up_to_date") > 0,
        "finished files must not be copied again"
    );
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
}

#[test]
fn a_killed_run_never_exposes_a_partial_file_and_its_leftovers_are_reported() {
    let sb = Sandbox::new("cli-sigkill");
    big_flat_tree(&sb, 600, 256 * 1024);
    let (code, _) = copy_and_signal(&sb, libc::SIGKILL);
    assert_eq!(code, None, "killed by a signal");
    assert_no_partial_files(&sb.src(), &sb.dst());
    let leftovers = temp_files(&sb.dst()).len();

    let resumed = sb.copy(&[]);
    resumed.expect_code(0).expect_consistent();
    assert_eq!(resumed.count("stale_temp_files"), leftovers as u64);
    assert_eq!(
        temp_files(&sb.dst()).len(),
        leftovers,
        "never removed without being asked"
    );
    if leftovers > 0 {
        assert!(
            resumed.stderr.contains("--clean-stale-temps"),
            "{}",
            resumed.stderr
        );
    }

    let cleaned = sb.copy(&["--clean-stale-temps"]);
    cleaned.expect_code(0);
    assert!(temp_files(&sb.dst()).is_empty());
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
}

#[test]
fn a_file_being_appended_to_is_never_copied_in_a_torn_state() {
    let sb = Sandbox::new("cli-append");
    let log = sb.write("growing.log", &Rng::new(77).bytes(24 << 20));
    sb.write("still.txt", b"quiet");

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let stop = stop.clone();
        let log = log.clone();
        std::thread::spawn(move || {
            use std::io::Write;
            let mut f = fs::OpenOptions::new().append(true).open(log).unwrap();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                f.write_all(&[b'x'; 512]).unwrap();
                std::thread::sleep(Duration::from_micros(200));
            }
        })
    };
    let out = sb.copy(&["--retries", "1"]);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    writer.join().unwrap();

    out.expect_consistent();
    assert!(
        out.code == 0 || out.code == 1,
        "exit {}\n{}",
        out.code,
        out.stderr
    );
    let copied = out
        .manifest()
        .into_iter()
        .find(|l| l["path"] == "growing.log" && l["outcome"] == "copied");
    match copied {
        // If it says copied, what is at the destination must be exactly what the
        // manifest claims: one consistent snapshot.
        Some(line) => {
            let data = fs::read(sb.dst().join("growing.log")).unwrap();
            assert_eq!(line["size"].as_u64().unwrap(), data.len() as u64);
            assert_eq!(
                line["crc32"].as_str().unwrap(),
                format!("{:08x}", slow_crc32(&data))
            );
        }
        // Otherwise it must be written down, and must not exist half-copied.
        None => {
            let note = out.note_for("growing.log");
            assert_eq!(note["reason"], "changed_during_copy");
            assert!(!sb.dst().join("growing.log").exists());
            assert_eq!(out.code, 1);
        }
    }
    assert!(temp_files(&sb.dst()).is_empty());

    // Once the writer is done, a second run brings it over.
    sb.copy(&[]).expect_code(0);
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
}

#[test]
fn a_dry_run_writes_nothing() {
    let sb = Sandbox::new("cli-dry");
    random_tree(&sb.src(), 5, 60);
    let out = sb.copy(&["--dry-run"]);
    out.expect_code(0).expect_consistent();
    assert!(
        !sb.dst().exists(),
        "a dry run must not create the destination"
    );
    assert!(out.count("copied") > 30);
    assert_eq!(out.summary()["dry_run"], true);
    assert!(out.stderr.contains("dry run"), "{}", out.stderr);

    // And against an existing, partly filled destination it changes nothing either.
    sb.copy(&[]).expect_code(0);
    sb.write("new.txt", b"new");
    let before = snapshot(&sb.dst());
    let out = sb.copy(&["-n"]);
    out.expect_code(0);
    assert_eq!(out.count("copied"), 1);
    assert_eq!(snapshot(&sb.dst()), before);
}

#[test]
fn a_single_file_source_copies_just_that_file() {
    let sb = Sandbox::new("cli-single");
    sb.write("one.txt", b"only me");
    sb.write("two.txt", b"not me");
    sb.write("dir/three.txt", b"nor me");
    let src_file = sb.src().join("one.txt");
    let out = sb.run(&[
        OsStr::new("copy"),
        src_file.as_os_str(),
        sb.dst().as_os_str(),
    ]);
    out.expect_code(0).expect_consistent();
    let names: Vec<_> = fs::read_dir(sb.dst())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, vec![std::ffi::OsString::from("one.txt")]);
    assert_eq!(fs::read(sb.dst().join("one.txt")).unwrap(), b"only me");
}

#[test]
fn dangerous_source_and_destination_combinations_are_refused() {
    let sb = Sandbox::new("cli-refuse");
    sb.write("sub/a.txt", b"a");
    let inside = sb.src().join("sub/backup");
    let out = sb.run(&[OsStr::new("copy"), sb.src().as_os_str(), inside.as_os_str()]);
    out.expect_code(2);
    assert!(out.stderr.contains("inside the source"), "{}", out.stderr);
    assert!(!inside.exists());

    let out = sb.run(&[
        OsStr::new("copy"),
        sb.src().as_os_str(),
        sb.src().as_os_str(),
    ]);
    out.expect_code(2);
    assert!(out.stderr.contains("same directory"), "{}", out.stderr);

    let missing = sb.path("no-such-source");
    let out = sb.run(&[
        OsStr::new("copy"),
        missing.as_os_str(),
        sb.dst().as_os_str(),
    ]);
    out.expect_code(2);
    assert!(!sb.dst().exists());
}

#[test]
fn excluded_entries_are_left_out_and_listed() {
    let sb = Sandbox::new("cli-exclude");
    sb.write("keep.txt", b"k");
    sb.write("x.log", b"l");
    sb.write("cache/a", b"c");
    sb.write("sub/cache/b", b"c");
    sb.write("sub/keep.log.txt", b"k");
    sb.write("build/out/o.bin", b"o");
    sb.write("build/keep.c", b"k");
    sb.write("other/build/out/kept.bin", b"k");
    let list = sb.path("excludes.txt");
    fs::write(&list, "# comment\n/build/out\n\n").unwrap();
    let out = sb.copy(&[
        "--exclude",
        "*.log",
        "--exclude",
        "cache/",
        "--exclude-from",
        list.to_str().unwrap(),
    ]);
    out.expect_code(0).expect_consistent();
    let mut excluded: Vec<String> = out
        .excluded()
        .iter()
        .map(|l| l["path"].as_str().unwrap().to_string())
        .collect();
    excluded.sort();
    assert_eq!(excluded, ["build/out", "cache", "sub/cache", "x.log"]);
    assert_same_tree(
        &sb.src(),
        &sb.dst(),
        &["build/out", "cache", "sub/cache", "x.log"],
    );
    assert!(sb.dst().join("other/build/out/kept.bin").exists());
    assert!(out.skipped().is_empty());
    // `check` with the same patterns agrees; without them it reports what is missing.
    sb.check(&[
        "--exclude",
        "*.log",
        "--exclude",
        "cache/",
        "--exclude",
        "/build/out",
    ])
    .expect_code(0);
    sb.check(&[]).expect_code(1);
}

#[test]
fn copy_links_follows_links_and_survives_loops() {
    let sb = Sandbox::new("cli-copy-links");
    sb.write("real.txt", b"real content");
    sb.write("dir/inner.txt", b"inner");
    symlink("real.txt", sb.src().join("link")).unwrap();
    symlink("nope", sb.src().join("dangling")).unwrap();
    symlink("dir", sb.src().join("dirlink")).unwrap();
    symlink("..", sb.src().join("dir/loop")).unwrap();

    let out = sb.copy(&["--copy-links"]);
    out.expect_code(1).expect_consistent();
    assert_eq!(out.note_for("dangling")["reason"], "dangling_symlink");
    assert_eq!(out.note_for("dir/loop")["reason"], "directory_loop");
    assert_eq!(out.note_for("dirlink/loop")["reason"], "directory_loop");
    assert_eq!(out.skipped().len(), 3);

    let d = sb.dst();
    assert!(fs::symlink_metadata(d.join("link")).unwrap().is_file());
    assert_eq!(fs::read(d.join("link")).unwrap(), b"real content");
    assert!(fs::symlink_metadata(d.join("dirlink")).unwrap().is_dir());
    assert_eq!(fs::read(d.join("dirlink/inner.txt")).unwrap(), b"inner");
    assert_eq!(fs::read(d.join("dir/inner.txt")).unwrap(), b"inner");
    assert!(fs::symlink_metadata(d.join("dangling")).is_err());

    // Without the flag the same tree is copied as links, loops and all, cleanly.
    let sb2 = Sandbox::new("cli-links-as-links");
    sb2.write("real.txt", b"real content");
    sb2.write("dir/inner.txt", b"inner");
    symlink("real.txt", sb2.src().join("link")).unwrap();
    symlink("nope", sb2.src().join("dangling")).unwrap();
    symlink("..", sb2.src().join("dir/loop")).unwrap();
    symlink("self", sb2.src().join("self")).unwrap();
    sb2.copy(&[]).expect_code(0).expect_consistent();
    assert_same_tree(&sb2.src(), &sb2.dst(), &[]);
}

#[test]
fn hard_links_are_copied_as_complete_separate_files() {
    let sb = Sandbox::new("cli-hardlinks");
    let a = sb.write("a.bin", &Rng::new(3).bytes(10_000));
    fs::hard_link(&a, sb.src().join("b.bin")).unwrap();
    sb.copy(&[]).expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
    let ino = |p: &str| fs::metadata(sb.dst().join(p)).unwrap().ino();
    assert_ne!(ino("a.bin"), ino("b.bin"));
}

#[test]
fn temp_file_names_are_handled_on_both_sides() {
    let sb = Sandbox::new("cli-temps");
    sb.write("real.txt", b"real");
    sb.write(
        ".brclone-12345678-0000000a-1.tmp",
        b"someone copied a destination with leftovers",
    );
    fs::create_dir_all(sb.dst()).unwrap();
    fs::write(sb.dst().join(".brclone-0badc0de-0000000b-5.tmp"), b"stale").unwrap();
    fs::write(sb.dst().join(".brclone-notours.tmp"), b"not ours").unwrap();

    let out = sb.copy(&[]);
    out.expect_code(1).expect_consistent();
    let note = out.note_for(".brclone-12345678-0000000a-1.tmp");
    assert_eq!(note["reason"], "temp_file");
    assert_eq!(out.count("stale_temp_files"), 1);
    assert_eq!(
        out.summary()["stale_temp_files"][0],
        ".brclone-0badc0de-0000000b-5.tmp"
    );
    assert!(sb.dst().join(".brclone-0badc0de-0000000b-5.tmp").exists());

    sb.copy(&["--clean-stale-temps"]).expect_code(1);
    assert!(!sb.dst().join(".brclone-0badc0de-0000000b-5.tmp").exists());
    assert_eq!(
        fs::read(sb.dst().join(".brclone-notours.tmp")).unwrap(),
        b"not ours"
    );
    assert_eq!(fs::read(sb.dst().join("real.txt")).unwrap(), b"real");
}

#[test]
fn the_run_stops_before_copying_if_it_has_nowhere_to_write_its_report() {
    let sb = Sandbox::new("cli-no-report");
    sb.write("a.txt", b"a");
    let out = Outcome::from(
        {
            let mut c = Command::new(bin());
            c.arg("copy")
                .arg(sb.src())
                .arg(sb.dst())
                .args(["--report-dir", "/proc/brclone-cannot-write-here"]);
            c
        },
        sb.path("unused"),
    );
    out.expect_code(2);
    assert!(out.stderr.contains("report directory"), "{}", out.stderr);
    assert!(
        !sb.dst().join("a.txt").exists(),
        "nothing may be copied when skips could not be written down"
    );
}

#[test]
fn a_report_directory_inside_the_source_is_left_out_of_the_copy() {
    let sb = Sandbox::new("cli-report-inside");
    sb.write("a.txt", b"a");
    sb.mkdir("reports");
    let report = sb.src().join("reports/run1");
    let out = Outcome::from(
        {
            let mut c = Command::new(bin());
            c.arg("copy")
                .arg(sb.src())
                .arg(sb.dst())
                .arg("--report-dir")
                .arg(&report);
            c
        },
        report.clone(),
    );
    out.expect_code(0).expect_consistent();
    assert_eq!(out.excluded().len(), 1);
    assert_eq!(out.excluded()[0]["path"], "reports/run1");
    assert!(sb.dst().join("reports").is_dir());
    assert!(!sb.dst().join("reports/run1").exists());
}

#[test]
fn check_reports_every_kind_of_difference() {
    let sb = Sandbox::new("cli-check");
    sb.write("same.txt", b"same");
    sb.write("tampered.bin", &Rng::new(4).bytes(100_000));
    sb.write("gone.txt", b"will be deleted at the destination");
    sb.write("resized.txt", b"1234567890");
    sb.write("dir/inner.txt", b"inner");
    symlink("same.txt", sb.src().join("link")).unwrap();
    sb.copy(&[]).expect_code(0);
    sb.check(&[]).expect_code(0);

    let d = sb.dst();
    let mut data = fs::read(d.join("tampered.bin")).unwrap();
    data[50_000] ^= 0x10;
    fs::write(d.join("tampered.bin"), data).unwrap();
    fs::remove_file(d.join("gone.txt")).unwrap();
    fs::write(d.join("resized.txt"), b"12345").unwrap();
    fs::remove_file(d.join("link")).unwrap();
    symlink("elsewhere", d.join("link")).unwrap();
    fs::write(d.join("extra.txt"), b"extra").unwrap();

    let out = sb.check(&[]);
    out.expect_code(1);
    let s = out.summary();
    assert_eq!(s["differences"]["content_differs"], 1);
    assert_eq!(s["differences"]["missing"], 1);
    assert_eq!(s["differences"]["size_differs"], 1);
    assert_eq!(s["differences"]["target_differs"], 1);
    assert_eq!(s["extra_at_destination"], 1);
    let lines = out.lines("check.jsonl");
    let diff = |p: &str| {
        lines
            .iter()
            .find(|l| l["path"] == p)
            .unwrap_or_else(|| panic!("no line for {p}"))["difference"]
            .clone()
    };
    assert_eq!(diff("tampered.bin"), "content_differs");
    assert_eq!(diff("gone.txt"), "missing");
    assert_eq!(diff("resized.txt"), "size_differs");
    assert_eq!(diff("link"), "target_differs");
    assert_eq!(diff("extra.txt"), "extra");

    // A copy repairs all of it, and leaves the extra file alone.
    sb.copy(&["--checksum"]).expect_code(0);
    sb.check(&[]).expect_code(0);
    assert_eq!(fs::read(d.join("extra.txt")).unwrap(), b"extra");
}

#[test]
fn the_json_summary_is_printed_on_request() {
    let sb = Sandbox::new("cli-json");
    sb.write("a.txt", b"a");
    let out = sb.copy(&["--json", "-q"]);
    out.expect_code(0);
    let v: serde_json::Value = serde_json::from_str(out.stdout.trim()).unwrap();
    assert_eq!(v["command"], "copy");
    assert_eq!(v["counts"]["files_copied"], 1);
    assert_eq!(v["exit_code"], 0);
    assert!(
        out.stderr.trim().is_empty(),
        "quiet run printed: {}",
        out.stderr
    );
}

#[test]
fn copy_links_follows_the_source_but_never_the_destination() {
    // --copy-links is about what is read. A symlink sitting at the destination must
    // still never be written through, or files would land outside the destination.
    let sb = Sandbox::new("cli-copy-links-dst");
    sb.write("d/file.txt", b"inside d");
    sb.write("f", b"new content");
    sb.write("same", b"same content");

    let outside = sb.path("outside.txt");
    let twin = sb.path("twin.txt");
    let elsewhere = sb.path("elsewhere");
    fs::write(&outside, b"must not change").unwrap();
    fs::write(&twin, b"same content").unwrap();
    fs::create_dir_all(&elsewhere).unwrap();
    fs::create_dir_all(sb.dst()).unwrap();
    symlink(&elsewhere, sb.dst().join("d")).unwrap();
    symlink(&outside, sb.dst().join("f")).unwrap();
    // A link to a file that already has the right content and time is still not the
    // file itself.
    symlink(&twin, sb.dst().join("same")).unwrap();
    let src_same = fs::metadata(sb.src().join("same")).unwrap();
    set_mtime(&twin, src_same.mtime(), src_same.mtime_nsec() as u32);

    let out = sb.copy(&["--copy-links"]);
    out.expect_code(1).expect_consistent();
    assert_eq!(out.note_for("d")["reason"], "type_conflict");
    assert_eq!(out.skipped().len(), 1);
    assert_eq!(
        fs::read_dir(&elsewhere).unwrap().count(),
        0,
        "a file was written through a symlinked directory at the destination"
    );
    assert_eq!(fs::read(&outside).unwrap(), b"must not change");
    assert_eq!(fs::read(&twin).unwrap(), b"same content");
    for name in ["f", "same"] {
        assert!(
            fs::symlink_metadata(sb.dst().join(name)).unwrap().is_file(),
            "{name} should have been replaced by a real file"
        );
    }
    assert_eq!(fs::read(sb.dst().join("f")).unwrap(), b"new content");
    assert!(
        fs::symlink_metadata(sb.dst().join("d"))
            .unwrap()
            .is_symlink()
    );
}

#[test]
fn a_symlink_named_as_the_source_is_followed() {
    let sb = Sandbox::new("cli-src-symlink");
    sb.write("tree/a.txt", b"a");
    sb.write("tree/inner -> kept as a link", b"odd name");
    symlink("a.txt", sb.src().join("tree/link")).unwrap();
    sb.write("real.log", b"log content");
    let dir_link = sb.path("dir-link");
    let file_link = sb.path("latest.log");
    let dead_link = sb.path("dead");
    symlink(sb.src().join("tree"), &dir_link).unwrap();
    symlink(sb.src().join("real.log"), &file_link).unwrap();
    symlink("/nonexistent/anywhere", &dead_link).unwrap();

    // To a directory: its contents are copied. Links inside stay links.
    let to_dir = sb.path("out-dir");
    sb.run(&[OsStr::new("copy"), dir_link.as_os_str(), to_dir.as_os_str()])
        .expect_code(0)
        .expect_consistent();
    assert_same_tree(&sb.src().join("tree"), &to_dir, &[]);
    assert!(
        fs::symlink_metadata(to_dir.join("link"))
            .unwrap()
            .is_symlink()
    );

    // To a file: the content it leads to, under the name that was given.
    let to_file = sb.path("out-file");
    let out = sb.run(&[
        OsStr::new("copy"),
        file_link.as_os_str(),
        to_file.as_os_str(),
    ]);
    out.expect_code(0).expect_consistent();
    let landed = to_file.join("latest.log");
    assert!(fs::symlink_metadata(&landed).unwrap().is_file());
    assert_eq!(fs::read(&landed).unwrap(), b"log content");
    assert_eq!(fs::read_dir(&to_file).unwrap().count(), 1);
    // The same again is a no-op, and check agrees.
    let again = sb.run(&[
        OsStr::new("copy"),
        file_link.as_os_str(),
        to_file.as_os_str(),
    ]);
    again.expect_code(0);
    assert_eq!(again.count("files_copied"), 0);
    sb.run(&[
        OsStr::new("check"),
        file_link.as_os_str(),
        to_file.as_os_str(),
    ])
    .expect_code(0);

    // To nothing: refused before anything is created.
    let to_dead = sb.path("out-dead");
    let out = sb.run(&[
        OsStr::new("copy"),
        dead_link.as_os_str(),
        to_dead.as_os_str(),
    ]);
    out.expect_code(2);
    assert!(out.stderr.contains("leads nowhere"), "{}", out.stderr);
    assert!(!to_dead.exists());
}

#[test]
fn link_targets_are_copied_exactly_and_check_knows_the_difference() {
    let sb = Sandbox::new("cli-link-targets");
    sb.write("real.txt", b"real");
    sb.write("dir/inner.txt", b"inner");
    let outside = sb.path("outside.txt");
    fs::write(&outside, b"outside the tree").unwrap();
    let targets: [(&str, &[u8]); 5] = [
        ("relative", b"real.txt"),
        ("upward", b"../outside.txt"),
        ("to-dir", b"dir"),
        ("dangling", b"no/such/place"),
        ("odd", b"sp ace/\xff\xfe/new\nline"),
    ];
    for (name, target) in targets {
        symlink(OsStr::from_bytes(target), sb.src().join(name)).unwrap();
    }
    symlink(&outside, sb.src().join("absolute")).unwrap();

    // As links: every target arrives byte for byte, nothing is resolved or rewritten.
    sb.copy(&[]).expect_code(0).expect_consistent();
    for (name, target) in targets {
        let got = fs::read_link(sb.dst().join(name)).unwrap();
        assert_eq!(got.as_os_str().as_bytes(), target, "{name}");
    }
    assert_eq!(fs::read_link(sb.dst().join("absolute")).unwrap(), outside);
    sb.check(&[]).expect_code(0);
    // Read through the links instead, the dangling ones cannot be compared.
    sb.check(&["--copy-links"]).expect_code(1);

    // Followed: what the links lead to is copied, from outside the tree too.
    let followed = sb.path("followed");
    let out = sb.run(&[
        OsStr::new("copy"),
        sb.src().as_os_str(),
        followed.as_os_str(),
        OsStr::new("--copy-links"),
    ]);
    out.expect_code(1).expect_consistent();
    assert_eq!(out.note_for("dangling")["reason"], "dangling_symlink");
    assert_eq!(out.note_for("odd")["reason"], "dangling_symlink");
    assert_eq!(out.skipped().len(), 2);
    assert_eq!(fs::read(followed.join("relative")).unwrap(), b"real");
    assert_eq!(
        fs::read(followed.join("upward")).unwrap(),
        b"outside the tree"
    );
    assert_eq!(
        fs::read(followed.join("absolute")).unwrap(),
        b"outside the tree"
    );
    assert_eq!(
        fs::read(followed.join("to-dir/inner.txt")).unwrap(),
        b"inner"
    );
    for name in ["relative", "upward", "absolute"] {
        assert!(fs::symlink_metadata(followed.join(name)).unwrap().is_file());
    }
}

/// "Read back from the device" rests on two system calls: one that drops a file's
/// cached pages and one that counts them. Here they are checked against each other
/// and against what must be true: a file just written is in the cache, after a
/// sync and a drop it is not, and reading it puts it back. A count that could not
/// see the cache would fail the first and the last of these.
#[test]
fn dropping_a_files_cached_pages_is_what_the_count_reports() {
    use brclone::platform;
    use std::io::Read;

    let sb = Sandbox::new("cli-cache-witness");
    let path = sb.path("file");
    let data = Rng::new(9).bytes(8 << 20);
    fs::write(&path, &data).unwrap();
    let mut f = fs::File::open(&path).unwrap();
    let Some(written) = platform::cached_pages(&f) else {
        eprintln!("skipped: this kernel cannot count a file's cached pages");
        return;
    };
    assert!(written > 0, "a file just written should be in the cache");

    f.sync_all().unwrap();
    platform::drop_cache(&f).unwrap();
    assert_eq!(platform::cached_pages(&f), Some(0), "after the drop");

    let mut back = Vec::new();
    f.read_to_end(&mut back).unwrap();
    assert!(back == data, "the file read back differently");
    let read = platform::cached_pages(&f).unwrap();
    assert!(read > 0, "a file just read should be in the cache again");
}

/// A copy whose output is a log, as in a container, says where it is at the interval
/// asked for, and what it says includes the files that are still on their way: a
/// large file adds nothing to "copied" until it is verified.
#[test]
fn a_run_without_a_terminal_reports_progress_including_files_in_transfer() {
    let sb = Sandbox::new("cli-stats");
    for i in 0..4 {
        sb.write(&format!("big{i}.bin"), &Rng::new(20 + i).bytes(48 << 20));
    }
    let out = sb.copy(&["--stats", "100ms"]);
    out.expect_code(0).expect_consistent();
    let lines: Vec<&str> = out
        .stderr
        .lines()
        .filter(|l| l.contains("seen ") && l.contains("in transfer"))
        .collect();
    assert!(!lines.is_empty(), "no progress lines:\n{}", out.stderr);
    // At some point bytes were on their way before any file had been counted.
    assert!(
        lines
            .iter()
            .any(|l| l.contains("copied 0 (0 B)") && !l.contains("(0 B sent")),
        "no line showed bytes in transfer:\n{}",
        out.stderr
    );

    // Zero turns the lines off.
    let sb = Sandbox::new("cli-stats-off");
    sb.write("big.bin", &Rng::new(30).bytes(48 << 20));
    let out = sb.copy(&["--stats", "0"]);
    out.expect_code(0);
    assert!(!out.stderr.contains("in transfer"), "{}", out.stderr);
}

/// A directory large enough that its entries are looked up from several threads
/// comes out the same as any other: every entry, each with its own metadata, links
/// and unreadable names included.
#[test]
fn a_directory_with_thousands_of_entries_is_copied_whole() {
    let sb = Sandbox::new("cli-wide-dir");
    let mut rng = Rng::new(77);
    for i in 0..5000 {
        let len = rng.below(200) as usize;
        sb.write(&format!("wide/f{i:05}"), &rng.bytes(len));
    }
    for i in 0..40 {
        fs::create_dir(sb.src().join(format!("wide/d{i}"))).unwrap();
        symlink(format!("f{i:05}"), sb.src().join(format!("wide/l{i}"))).unwrap();
    }
    chmod(&sb.src().join("wide/f00007"), 0o600);
    common::set_mtime(&sb.src().join("wide/f00011"), 1_600_000_000, 123_456_789);

    let out = sb.copy(&["--transfers", "8"]);
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
    // The files, the directories, the links, `wide` itself and the root.
    assert_eq!(out.summary()["counts"]["seen"], 5000 + 40 + 40 + 2);

    // And a second run finds all of it there.
    let again = sb.copy(&["--transfers", "8"]);
    again.expect_code(0).expect_consistent();
    assert_eq!(again.summary()["counts"]["files_copied"], 0);
}

/// A small tree with every kind of extended attribute that can be made without
/// being root. `None` where the filesystem under the tests has no such attributes.
#[cfg(target_os = "linux")]
fn tree_with_attributes(sb: &Sandbox) -> Option<()> {
    use common::xattr::*;
    sb.write("plain.txt", b"no attributes at all");
    let a = sb.write("a.txt", b"one");
    let ro = sb.write("read-only.txt", b"two");
    sb.write("dir/sub/c.txt", b"three");
    let dir = sb.src().join("dir");
    // SAFETY: getuid and getgid cannot fail.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };

    if let Err(errno) = set(&a, "user.note", b"hello \0 binary \xff") {
        eprintln!("skipped: this filesystem has no extended attributes (error {errno})");
        return None;
    }
    set(&a, "user.empty", b"").unwrap();
    // user::rw-, user:<me>:r--, group::r--, mask::r--, other::---
    let access = acl(&[
        (USER_OBJ, 6, NO_ID),
        (USER, 4, uid),
        (GROUP_OBJ, 4, NO_ID),
        (MASK, 4, NO_ID),
        (OTHER, 0, NO_ID),
    ]);
    if let Err(errno) = set(&a, "system.posix_acl_access", &access) {
        eprintln!("skipped: this filesystem has no POSIX ACLs (error {errno})");
        return None;
    }
    // An attribute on a file its owner may not write to.
    set(&ro, "user.kept", b"on a read-only file").unwrap();
    chmod(&ro, 0o444);
    // A directory, with the ACL it hands down to what is created in it.
    set(&dir, "user.dirnote", b"a directory").unwrap();
    let default = acl(&[
        (USER_OBJ, 7, NO_ID),
        (GROUP_OBJ, 5, NO_ID),
        (GROUP, 7, gid),
        (MASK, 7, NO_ID),
        (OTHER, 0, NO_ID),
    ]);
    set(&dir, "system.posix_acl_default", &default).unwrap();
    Some(())
}

#[cfg(target_os = "linux")]
#[test]
fn extended_attributes_and_acls_are_copied_when_asked_for() {
    use common::xattr;
    let sb = Sandbox::new("cli-xattrs");
    if tree_with_attributes(&sb).is_none() {
        return;
    }

    // Not asked for: the files arrive, the attributes do not.
    let plain = sb.copy(&[]);
    plain.expect_code(0).expect_consistent();
    assert!(
        xattr::tree(&sb.dst())
            .iter()
            .all(|(_, _, attrs)| attrs.is_empty()),
        "attributes were copied without --xattrs"
    );

    // Asked for, with the files already there: they get their attributes, ACLs and
    // the modes that go with them, and nothing is copied a second time.
    let with = sb.copy(&["--xattrs"]);
    with.expect_code(0).expect_consistent();
    assert_eq!(with.summary()["counts"]["files_copied"], 0);
    assert_eq!(xattr::tree(&sb.src()), xattr::tree(&sb.dst()));
    assert_same_tree(&sb.src(), &sb.dst(), &[]);

    // A change at the source, an attribute gone and another altered, is followed.
    let a = sb.src().join("a.txt");
    xattr::remove(&a, "user.empty");
    xattr::set(&a, "user.note", b"changed").unwrap();
    xattr::remove(&a, "system.posix_acl_access");
    let again = sb.copy(&["--xattrs"]);
    again.expect_code(0).expect_consistent();
    assert_eq!(again.summary()["counts"]["files_copied"], 0);
    assert_eq!(xattr::tree(&sb.src()), xattr::tree(&sb.dst()));

    // And a copy that starts from nothing has them from the first moment.
    let fresh = sb.path("fresh");
    fs::create_dir_all(&fresh).unwrap();
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg("copy")
        .arg(sb.src())
        .arg(&fresh)
        .arg("--xattrs")
        .arg("--report-dir")
        .arg(&report);
    Outcome::from(cmd, report)
        .expect_code(0)
        .expect_consistent();
    assert_eq!(xattr::tree(&sb.src()), xattr::tree(&fresh));
}

/// Large files are copied in pieces, several at once. What arrives must be the same
/// file, recorded with the checksums of the whole, at every size around a piece
/// boundary. (The sizes are made small with the options that set them.)
#[test]
fn files_copied_in_pieces_arrive_whole_and_are_recorded_as_whole() {
    let sb = Sandbox::new("cli-split");
    let mib = 1 << 20;
    let mut rng = Rng::new(41);
    for (name, size) in [
        ("exact-three.bin", 3 * mib),
        ("one-over.bin", 3 * mib + 1),
        ("one-under.bin", 3 * mib - 1),
        ("at-the-threshold.bin", 2 * mib),
        ("many.bin", 17 * mib + 12345),
        ("below-the-threshold.bin", 2 * mib - 1),
        ("small.txt", 10),
    ] {
        sb.write(name, &rng.bytes(size));
    }
    let split = ["--split-from", "2", "--piece-size", "1", "--streams", "4"];
    let out = sb.copy(&split);
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
    // The manifest's CRC32s are checked against one computed here, bit by bit, from
    // the files at the destination: for a file copied in pieces that value was
    // put together from the pieces' and never computed in one go.
    assert_eq!(assert_manifest_matches(&out, &sb.dst()), 7);

    // The same files as one stream each are recorded with the same checksums.
    let whole = sb.path("whole");
    fs::create_dir_all(&whole).unwrap();
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg("copy")
        .arg(sb.src())
        .arg(&whole)
        .args(["--streams", "1", "--report-dir"])
        .arg(&report);
    let one = Outcome::from(cmd, report);
    one.expect_code(0);
    let sums = |o: &Outcome| {
        let mut v: Vec<(String, String, String)> = o
            .manifest()
            .iter()
            .filter(|l| l["kind"] == "file")
            .map(|l| {
                (
                    l["path"].as_str().unwrap().to_string(),
                    l["crc32"].as_str().unwrap().to_string(),
                    l["xxh3"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        v.sort();
        v
    };
    assert_eq!(sums(&out), sums(&one));

    // And nothing is copied again.
    let again = sb.copy(&split);
    again.expect_code(0).expect_consistent();
    assert_eq!(again.summary()["counts"]["files_copied"], 0);
}
