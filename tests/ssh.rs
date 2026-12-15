//! The ssh transport, exercised through a stand-in for the `ssh` program that runs
//! the "remote" command on this machine. Everything except ssh itself is real: the
//! greeting, the wire protocol, the connection pool, and `brclone serve`
//! verifying on its own disk.

mod common;

use common::{
    FAKE_SSH_HEAD, Outcome, Rng, Sandbox, assert_same_tree, bin, helper_file, random_tree,
    temp_files,
};
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;

/// Write the stand-in: drop the host argument and hand the command to a shell, as
/// sshd would, after some login noise.
fn fake_ssh(sb: &Sandbox) -> PathBuf {
    let path = sb.path("fakessh");
    fs::write(
        &path,
        format!("{FAKE_SSH_HEAD}echo 'Last login: some time ago'\nexec sh -c \"$*\"\n"),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn remote(path: &Path) -> String {
    format!("testhost:{}", path.display())
}

fn run(sb: &Sandbox, sub: &str, src: &str, dst: &str, extra: &[&str]) -> Outcome {
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg(sub)
        .arg(src)
        .arg(dst)
        .arg("--ssh-cmd")
        .arg(fake_ssh(sb))
        .arg("--remote-bin")
        .arg(bin())
        .arg("--report-dir")
        .arg(&report)
        .args(extra);
    Outcome::from(cmd, report)
}

#[test]
fn a_tree_goes_to_a_remote_and_comes_back_identical() {
    let sb = Sandbox::new("ssh-roundtrip");
    random_tree(&sb.src(), 31, 300);
    sb.write("big.bin", &Rng::new(6).bytes(6 << 20));
    let src = sb.src();
    let far = sb.path("far");
    let back = sb.path("back");

    let up = run(&sb, "copy", src.to_str().unwrap(), &remote(&far), &[]);
    up.expect_code(0).expect_consistent();
    assert_same_tree(&src, &far, &[]);
    assert!(temp_files(&far).is_empty());
    // The remote end verified on its own disk.
    let line = up
        .manifest()
        .into_iter()
        .find(|l| l["path"] == "big.bin")
        .unwrap();
    assert_eq!(line["verify"], "media-readback");

    let down = run(&sb, "copy", &remote(&far), back.to_str().unwrap(), &[]);
    down.expect_code(0).expect_consistent();
    assert_same_tree(&src, &back, &[]);
    // What arrived was checked against what the remote end read.
    let line = down
        .manifest()
        .into_iter()
        .find(|l| l["path"] == "big.bin")
        .unwrap();
    assert_eq!(line["source_check"], "ssh-stream");

    // Second run: nothing to do. And a remote-to-remote check agrees.
    let again = run(&sb, "copy", src.to_str().unwrap(), &remote(&far), &[]);
    again.expect_code(0);
    assert_eq!(again.count("copied"), 0);
    run(&sb, "check", &remote(&far), &remote(&back), &[]).expect_code(0);
}

#[test]
fn many_parallel_writers_do_not_collide() {
    // Each connection is its own process with its own temp-name counter; they must
    // never pick the same name in the same directory.
    let sb = Sandbox::new("ssh-parallel");
    let mut rng = Rng::new(9);
    for i in 0..400 {
        sb.write(&format!("flat/f{i:03}"), &rng.bytes(2000));
    }
    let far = sb.path("far");
    let out = run(
        &sb,
        "copy",
        sb.src().to_str().unwrap(),
        &remote(&far),
        &["--transfers", "16", "--ssh-connections", "8"],
    );
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &far, &[]);
}

#[test]
fn remote_problems_are_noted_like_local_ones() {
    let sb = Sandbox::new("ssh-problems");
    sb.write("ok.txt", b"ok");
    sb.write("conflict", b"a file here, a directory there");
    sb.write("d/inner.txt", b"inner");
    symlink("ok.txt", sb.src().join("link")).unwrap();
    let far = sb.path("far");
    fs::create_dir_all(far.join("conflict")).unwrap();
    fs::write(far.join("conflict/keep.txt"), b"precious").unwrap();

    let out = run(&sb, "copy", sb.src().to_str().unwrap(), &remote(&far), &[]);
    out.expect_code(1).expect_consistent();
    let note = out.note_for("conflict");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "type_conflict");
    assert_eq!(
        fs::read(far.join("conflict/keep.txt")).unwrap(),
        b"precious"
    );
    assert_eq!(fs::read(far.join("ok.txt")).unwrap(), b"ok");
    assert_eq!(fs::read(far.join("d/inner.txt")).unwrap(), b"inner");
    assert_eq!(
        fs::read_link(far.join("link")).unwrap(),
        Path::new("ok.txt")
    );

    // Tamper with the remote copy; a check over ssh sees it.
    fs::write(far.join("ok.txt"), b"KO").unwrap();
    let check = run(&sb, "check", sb.src().to_str().unwrap(), &remote(&far), &[]);
    check.expect_code(1);
    assert_eq!(check.summary()["differences"]["content_differs"], 1);
}

#[test]
fn a_missing_remote_binary_is_explained() {
    let sb = Sandbox::new("ssh-no-binary");
    sb.write("a.txt", b"a");
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg("copy")
        .arg(sb.src())
        .arg(remote(&sb.path("far")))
        .arg("--ssh-cmd")
        .arg(fake_ssh(&sb))
        .args(["--remote-bin", "/nonexistent/brclone"])
        .arg("--report-dir")
        .arg(&report);
    let out = Outcome::from(cmd, report);
    out.expect_code(2);
    assert!(out.stderr.contains("--remote-bin"), "{}", out.stderr);
    assert!(!sb.path("far").exists());
}

#[test]
fn the_remote_end_refuses_paths_outside_its_root() {
    // Speak the protocol directly, as a hostile client would.
    use brclone::backend::SetMeta;
    use brclone::backend::local::{LocalOpts, VerifyMode};
    use brclone::proto::{
        Frame, PROTO_VERSION, Request, Response, await_greeting, read_frame, write_msg,
    };
    use std::io::Write;
    use std::process::Stdio;

    let sb = Sandbox::new("ssh-escape");
    let root = sb.path("jail");
    fs::create_dir_all(&root).unwrap();
    fs::write(sb.path("outside.txt"), b"outside the root").unwrap();

    let mut child = Command::new(bin())
        .arg("serve")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut w = child.stdin.take().unwrap();
    let mut r = std::io::BufReader::new(child.stdout.take().unwrap());
    await_greeting(&mut r).unwrap();
    let mut call = |req: &Request| -> Response {
        write_msg(&mut w, req).unwrap();
        w.flush().unwrap();
        match read_frame::<_, Response>(&mut r).unwrap().unwrap() {
            Frame::Msg(m) => m,
            Frame::Data(_) => panic!("unexpected data"),
        }
    };
    let hello = call(&Request::Hello {
        proto: PROTO_VERSION,
        version: "test".into(),
        root: root.to_str().unwrap().as_bytes().to_vec(),
        opts: LocalOpts {
            verify: VerifyMode::Cache,
            follow_links: false,
            follow_root_entry: None,
            threads: 1,
            run_id: 1,
            fsync_each: false,
            make_parents: false,
            xattrs: false,
        },
    });
    assert!(matches!(hello, Response::Hello { .. }), "{hello:?}");

    // RelPath cannot be built with `..` through its API, so forge the bytes.
    let evil = |s: &[u8]| -> brclone::relpath::RelPath {
        postcard::from_bytes(&postcard::to_stdvec(&s.to_vec()).unwrap()).unwrap()
    };
    for path in [
        &b"../outside.txt"[..],
        b"/etc/passwd",
        b"a/../../outside.txt",
    ] {
        for req in [
            Request::Stat { path: evil(path) },
            Request::OpenRead { path: evil(path) },
            Request::Hash {
                path: evil(path),
                want_md5: false,
            },
            Request::Readlink { path: evil(path) },
            Request::List { dir: evil(path) },
            Request::Mkdir {
                path: evil(path),
                mode: None,
            },
            Request::Create {
                path: evil(path),
                size_hint: 0,
                meta: SetMeta::default(),
                replace: true,
            },
            Request::RemoveTemp { path: evil(path) },
        ] {
            let what = format!("{req:?}");
            match call(&req) {
                Response::Err(e) => {
                    assert_eq!(e.kind, brclone::error::ErrKind::InvalidName, "{what}: {e}")
                }
                other => panic!("{what} was not refused: {other:?}"),
            }
        }
    }
    // Closing its stdin is how the server learns the client is done.
    let _ = call;
    drop(w);
    child.wait().unwrap();
    assert_eq!(
        fs::read(sb.path("outside.txt")).unwrap(),
        b"outside the root"
    );
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
}

#[test]
fn an_interrupted_upload_leaves_nothing_half_written_on_the_remote() {
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let sb = Sandbox::new("ssh-sigint");
    let mut rng = Rng::new(42);
    for i in 0..600 {
        sb.write(&format!("d{}/f{i:04}.bin", i % 8), &rng.bytes(256 * 1024));
    }
    let far = sb.path("far");
    let report = sb.next_report();
    let mut child = Command::new(bin())
        .arg("copy")
        .arg(sb.src())
        .arg(remote(&far))
        .arg("--ssh-cmd")
        .arg(fake_ssh(&sb))
        .arg("--remote-bin")
        .arg(bin())
        .arg("--report-dir")
        .arg(&report)
        .args(["--transfers", "2", "-q"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let published = common::published_files(&far.join("d0"));
        if published >= 3 {
            break;
        }
        assert!(Instant::now() < deadline, "the copy never got going");
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the copy finished ({status}) before it could be interrupted");
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    // SAFETY: signalling our own child process.
    unsafe {
        libc::kill(child.id() as i32, libc::SIGINT);
    }
    assert_eq!(child.wait().unwrap().code(), Some(130));

    // The remote ends were told to abort and discard before the client exited.
    assert!(
        temp_files(&far).is_empty(),
        "temporary files were left on the remote: {:?}",
        temp_files(&far)
    );
    // Whatever is there under a final name is a complete copy.
    let src = common::snapshot(&sb.src());
    let mut complete = 0;
    for (path, node) in common::snapshot(&far) {
        if let common::Node::File { data, .. } = &node {
            match src.get(&path) {
                Some(common::Node::File { data: want, .. }) => {
                    assert!(
                        data == want,
                        "{} is partial",
                        String::from_utf8_lossy(&path)
                    )
                }
                other => panic!("unexpected file at the remote: {other:?}"),
            }
            complete += 1;
        }
    }
    assert!(complete > 0 && complete <= 600, "{complete} files");

    let resumed = run(&sb, "copy", sb.src().to_str().unwrap(), &remote(&far), &[]);
    resumed.expect_code(0).expect_consistent();
    assert!(resumed.count("up_to_date") > 0);
    assert_same_tree(&sb.src(), &far, &[]);
}

#[test]
fn copy_links_does_not_make_the_remote_destination_follow_links() {
    let sb = Sandbox::new("ssh-copy-links-dst");
    sb.write("d/file.txt", b"inside d");
    sb.write("real.txt", b"real");
    symlink("real.txt", sb.src().join("link")).unwrap();
    let far = sb.path("far");
    let elsewhere = sb.path("elsewhere");
    fs::create_dir_all(&far).unwrap();
    fs::create_dir_all(&elsewhere).unwrap();
    symlink(&elsewhere, far.join("d")).unwrap();

    let out = run(
        &sb,
        "copy",
        sb.src().to_str().unwrap(),
        &remote(&far),
        &["--copy-links"],
    );
    out.expect_code(1).expect_consistent();
    assert_eq!(out.note_for("d")["reason"], "type_conflict");
    assert_eq!(fs::read_dir(&elsewhere).unwrap().count(), 0);
    // The source side did follow: the link arrived as the file it points to.
    assert!(fs::symlink_metadata(far.join("link")).unwrap().is_file());
    assert_eq!(fs::read(far.join("link")).unwrap(), b"real");

    // And a remote source follows when asked.
    let back = sb.path("back");
    fs::remove_file(far.join("d")).unwrap();
    symlink("real.txt", far.join("again")).unwrap();
    let down = run(
        &sb,
        "copy",
        &remote(&far),
        back.to_str().unwrap(),
        &["--copy-links"],
    );
    down.expect_code(0).expect_consistent();
    assert!(fs::symlink_metadata(back.join("again")).unwrap().is_file());
    assert_eq!(fs::read(back.join("again")).unwrap(), b"real");
}

#[test]
fn files_sent_without_waiting_still_report_their_own_errors() {
    // Small files go to the remote end in a stream of requests whose replies are
    // read later. A file the remote end cannot write must still be reported, with
    // the reason, and must not take its neighbours down with it.
    if common::is_root() {
        eprintln!("skipped: root can write anywhere");
        return;
    }
    let sb = Sandbox::new("ssh-put-errors");
    for i in 0..40 {
        sb.write(&format!("ok/f{i:02}.txt"), format!("fine {i}").as_bytes());
        sb.write(
            &format!("locked/f{i:02}.txt"),
            format!("blocked {i}").as_bytes(),
        );
    }
    let far = sb.path("far");
    fs::create_dir_all(far.join("locked")).unwrap();
    fs::set_permissions(far.join("locked"), fs::Permissions::from_mode(0o555)).unwrap();

    let out = run(&sb, "copy", sb.src().to_str().unwrap(), &remote(&far), &[]);
    fs::set_permissions(far.join("locked"), fs::Permissions::from_mode(0o755)).unwrap();
    out.expect_code(1).expect_consistent();
    let notes = out.skipped();
    assert_eq!(notes.len(), 40, "{notes:?}");
    for n in &notes {
        assert_eq!(n["outcome"], "failed");
        assert_eq!(n["reason"], "dest_permission_denied", "{n}");
        assert!(n["path"].as_str().unwrap().starts_with("locked/"), "{n}");
    }
    for i in 0..40 {
        assert_eq!(
            fs::read(far.join(format!("ok/f{i:02}.txt"))).unwrap(),
            format!("fine {i}").as_bytes()
        );
    }
    assert_eq!(fs::read_dir(far.join("locked")).unwrap().count(), 0);
    assert!(temp_files(&far).is_empty());
}

#[test]
fn a_batch_of_downloads_survives_a_bad_file_in_the_middle() {
    // Small files are fetched many per request. One that cannot be read, and one
    // that cannot be written, must each fail alone.
    if common::is_root() {
        eprintln!("skipped: root can read and write anything");
        return;
    }
    let sb = Sandbox::new("ssh-batch-errors");
    for i in 0..30 {
        sb.write(&format!("f{i:02}.txt"), format!("content {i}").as_bytes());
        sb.write(
            &format!("ro/g{i:02}.txt"),
            format!("blocked {i}").as_bytes(),
        );
    }
    fs::set_permissions(sb.src().join("f13.txt"), fs::Permissions::from_mode(0o000)).unwrap();
    let back = sb.path("back");
    fs::create_dir_all(back.join("ro")).unwrap();
    fs::set_permissions(back.join("ro"), fs::Permissions::from_mode(0o555)).unwrap();

    let out = run(&sb, "copy", &remote(&sb.src()), back.to_str().unwrap(), &[]);
    fs::set_permissions(back.join("ro"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(sb.src().join("f13.txt"), fs::Permissions::from_mode(0o644)).unwrap();
    out.expect_code(1).expect_consistent();

    let unreadable = out.note_for("f13.txt");
    assert_eq!(unreadable["outcome"], "skipped");
    assert_eq!(unreadable["reason"], "unreadable");
    let notes = out.skipped();
    assert_eq!(notes.len(), 31, "{notes:?}");
    assert_eq!(
        notes
            .iter()
            .filter(|n| n["reason"] == "dest_permission_denied")
            .count(),
        30
    );
    for i in (0..30).filter(|i| *i != 13) {
        assert_eq!(
            fs::read(back.join(format!("f{i:02}.txt"))).unwrap(),
            format!("content {i}").as_bytes()
        );
    }
    assert!(!back.join("f13.txt").exists());
    assert!(temp_files(&back).is_empty());
}

#[test]
fn a_killed_client_leaves_no_temporary_files_on_the_remote() {
    // The remote end hears nothing more from a client that was killed. Whatever it
    // wrote for that client and nobody published, it removes itself.
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let sb = Sandbox::new("ssh-sigkill");
    let mut rng = Rng::new(42);
    for i in 0..3000 {
        sb.write(&format!("d{}/f{i:04}.bin", i % 8), &rng.bytes(40 * 1024));
    }
    let far = sb.path("far");
    let mut child = Command::new(bin())
        .arg("copy")
        .arg(sb.src())
        .arg(remote(&far))
        .arg("--ssh-cmd")
        .arg(fake_ssh(&sb))
        .arg("--remote-bin")
        .arg(bin())
        .arg("--report-dir")
        .arg(sb.next_report())
        .args(["--transfers", "2", "-q"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let published = common::published_files(&far.join("d0"));
        if published >= 3 {
            break;
        }
        assert!(Instant::now() < deadline, "the copy never got going");
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the copy finished ({status}) before it could be killed");
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    child.kill().unwrap();
    child.wait().unwrap();

    // The remote processes notice the closed connection on their own; give them a
    // moment to do their cleanup and go.
    let deadline = Instant::now() + Duration::from_secs(20);
    while !temp_files(&far).is_empty() {
        assert!(
            Instant::now() < deadline,
            "temporary files were left behind: {:?}",
            temp_files(&far)
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let complete = common::assert_only_complete_files(&sb.src(), &far);
    assert!(complete > 0 && complete <= 3000, "{complete} files");

    let resumed = run(&sb, "copy", sb.src().to_str().unwrap(), &remote(&far), &[]);
    resumed.expect_code(0).expect_consistent();
    assert_eq!(resumed.count("stale_temp_files"), 0);
    assert_same_tree(&sb.src(), &far, &[]);
}

#[test]
fn a_file_that_outgrows_a_single_request_is_streamed_instead() {
    // A write that was announced as small is collected for one request. If more
    // arrives than one request may carry, it has to turn into a stream without
    // losing what was collected.
    use brclone::backend::local::{LocalOpts, VerifyMode};
    use brclone::backend::ssh::{SshBackend, SshCfg};
    use brclone::backend::{Backend, SetMeta};
    use brclone::hash::Hasher;
    use brclone::relpath::RelPath;

    let sb = Sandbox::new("ssh-outgrow");
    let far = sb.path("far");
    fs::create_dir_all(&far).unwrap();
    let be = SshBackend::connect(SshCfg {
        ssh_cmd: fake_ssh(&sb).to_str().unwrap().to_string(),
        remote_bin: Some(bin().to_str().unwrap().to_string()),
        host: "testhost".into(),
        port: None,
        root: far.to_str().unwrap().to_string(),
        max_conns: 2,
        keepalive: 0,
        local: LocalOpts {
            verify: VerifyMode::Media,
            follow_links: false,
            follow_root_entry: None,
            threads: 2,
            run_id: 0x5eed,
            fsync_each: false,
            make_parents: false,
            xattrs: false,
        },
    })
    .unwrap();
    be.prepare_dest().unwrap();

    let data = Rng::new(77).bytes(700_000);
    let mut h = Hasher::new();
    h.update(&data);
    let digest = h.finish();
    let path = RelPath::from_bytes(b"new/dir/grown.bin").unwrap();

    // Announced as 10 bytes, delivered as 700,000 in uneven pieces.
    let mut w = be.create(&path, 10, &SetMeta::default(), false).unwrap();
    for chunk in data.chunks(90_001) {
        w.write(chunk).unwrap();
    }
    let pending = w.finish(&digest).unwrap();
    let results = be.commit_batch(vec![pending]);
    assert!(results[0].is_ok(), "{:?}", results[0]);
    assert!(fs::read(far.join("new/dir/grown.bin")).unwrap() == data);

    // And a genuinely small one, sent whole, into a directory nobody created.
    let small = b"small and whole";
    let mut h = Hasher::new();
    h.update(small);
    let small_digest = h.finish();
    let small_path = RelPath::from_bytes(b"another/new/small.txt").unwrap();
    let mut w = be
        .create(&small_path, small.len() as u64, &SetMeta::default(), false)
        .unwrap();
    w.write(small).unwrap();
    let pending = w.finish(&small_digest).unwrap();
    let results = be.commit_batch(vec![pending]);
    assert!(results[0].is_ok(), "{:?}", results[0]);
    assert_eq!(fs::read(far.join("another/new/small.txt")).unwrap(), small);

    // A wrong digest is refused by the remote end, and nothing is published.
    let bad_path = RelPath::from_bytes(b"bad.txt").unwrap();
    let mut w = be
        .create(&bad_path, small.len() as u64, &SetMeta::default(), false)
        .unwrap();
    w.write(b"not what was hashed").unwrap();
    let wrong = brclone::hash::Digest {
        size: 19,
        ..small_digest
    };
    let pending = w.finish(&wrong).unwrap();
    let results = be.commit_batch(vec![pending]);
    let err = results[0].as_ref().unwrap_err();
    assert_eq!(err.kind, brclone::error::ErrKind::Verify, "{err}");
    assert!(!far.join("bad.txt").exists());
    assert!(temp_files(&far).is_empty());
}

/// A stand-in for ssh written from `body`, which runs after the host argument has
/// been dropped.
fn fake_ssh_with(sb: &Sandbox, name: &str, body: &str) -> PathBuf {
    let path = sb.path(name);
    fs::write(&path, format!("{FAKE_SSH_HEAD}{body}\n")).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// A run that leaves the choice of remote program to brclone. `helper` is what it
/// has to offer the remote host, and the remote host's cache directory is inside
/// the sandbox.
fn run_unaided(
    sb: &Sandbox,
    ssh: &Path,
    helper: Option<&Path>,
    sub: &str,
    src: &str,
    dst: &str,
) -> Outcome {
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg(sub)
        .arg(src)
        .arg(dst)
        .arg("--ssh-cmd")
        .arg(ssh)
        .arg("--report-dir")
        .arg(&report)
        .env("XDG_CACHE_HOME", sb.path("remote-cache"));
    match helper {
        Some(h) => cmd.env("BRCLONE_HELPER", h),
        None => cmd.env_remove("BRCLONE_HELPER"),
    };
    Outcome::from(cmd, report)
}

/// What is in the remote host's brclone cache directory.
fn remote_cache(sb: &Sandbox) -> Vec<PathBuf> {
    match fs::read_dir(sb.path("remote-cache/brclone")) {
        Ok(entries) => entries.map(|e| e.unwrap().path()).collect(),
        Err(_) => Vec::new(),
    }
}

#[test]
fn the_helper_is_installed_on_first_use_and_then_reused() {
    let sb = Sandbox::new("ssh-helper-install");
    random_tree(&sb.src(), 77, 120);
    let src = sb.src();
    let far = sb.path("far");
    let ssh = fake_ssh(&sb);
    let helper = helper_file();

    let up = run_unaided(
        &sb,
        &ssh,
        Some(&helper),
        "copy",
        src.to_str().unwrap(),
        &remote(&far),
    );
    up.expect_code(0).expect_consistent();
    assert!(
        up.stderr
            .contains("installed the brclone helper on testhost"),
        "{}",
        up.stderr
    );
    assert_same_tree(&src, &far, &[]);

    // Exactly the helper, under a name of its own, executable by the owner only.
    let installed = remote_cache(&sb);
    assert_eq!(installed.len(), 1, "{installed:?}");
    let name = installed[0].file_name().unwrap().to_str().unwrap();
    let id = name.strip_prefix("helper-").expect(name);
    assert!(
        id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "{name}"
    );
    assert_eq!(fs::read(&installed[0]).unwrap(), fs::read(&helper).unwrap());
    let meta = fs::metadata(&installed[0]).unwrap();
    assert_eq!(meta.mode() & 0o777, 0o700);

    // The next run finds it and sends nothing.
    let check = run_unaided(
        &sb,
        &ssh,
        Some(&helper),
        "check",
        &remote(&far),
        src.to_str().unwrap(),
    );
    check.expect_code(0);
    assert!(!check.stderr.contains("installed"), "{}", check.stderr);
    assert_eq!(remote_cache(&sb), installed);
    assert_eq!(fs::metadata(&installed[0]).unwrap().ino(), meta.ino());
}

#[test]
fn with_helpers_for_several_platforms_the_host_gets_its_own() {
    let sb = Sandbox::new("ssh-helper-several");
    sb.write("a.txt", b"a");
    // Next to the real helper, one that claims to be for the other system: the
    // first bytes of such a program, and nothing that could run anywhere. An Apple
    // silicon Mac program when this is Linux, an arm64 Linux program when this is
    // a Mac.
    let other = sb.path("other-helper");
    let mut bytes = if cfg!(target_os = "macos") {
        let mut elf = vec![0u8; 64];
        elf[..6].copy_from_slice(b"\x7fELF\x02\x01");
        elf[18] = 183;
        elf
    } else {
        vec![0xcf, 0xfa, 0xed, 0xfe, 0x0c, 0x00, 0x00, 0x01]
    };
    bytes.extend_from_slice(&[0u8; 4096]);
    fs::write(&other, bytes).unwrap();
    let helper = helper_file();
    let both = std::env::join_paths([other.as_path(), helper.as_path()]).unwrap();

    let out = run_unaided(
        &sb,
        &fake_ssh(&sb),
        Some(Path::new(&both)),
        "copy",
        sb.src().to_str().unwrap(),
        &remote(&sb.path("far")),
    );
    out.expect_code(0).expect_consistent();
    let installed = remote_cache(&sb);
    assert_eq!(installed.len(), 1, "{installed:?}");
    assert_eq!(fs::read(&installed[0]).unwrap(), fs::read(&helper).unwrap());

    // Two for the same platform is a mistake in the list, said before anything runs.
    let twice = std::env::join_paths([helper.as_path(), helper.as_path()]).unwrap();
    let out = run_unaided(
        &sb,
        &fake_ssh(&sb),
        Some(Path::new(&twice)),
        "copy",
        sb.src().to_str().unwrap(),
        &remote(&sb.path("far2")),
    );
    out.expect_code(2);
    assert!(
        out.stderr.contains("more than one helper"),
        "{}",
        out.stderr
    );
}

#[test]
fn a_helper_cut_short_on_the_way_is_never_left_installed() {
    let sb = Sandbox::new("ssh-helper-truncated");
    sb.write("a.txt", b"a");
    // The connection that carries the helper delivers only its first 4096 bytes.
    let ssh = fake_ssh_with(
        &sb,
        "cutssh",
        "case \"$*\" in *brclone-helper-installed*) head -c 4096 | sh -c \"$*\"; exit $? ;; esac\n\
         exec sh -c \"$*\"",
    );
    let out = run_unaided(
        &sb,
        &ssh,
        Some(&helper_file()),
        "copy",
        sb.src().to_str().unwrap(),
        &remote(&sb.path("far")),
    );
    out.expect_code(2);
    assert!(
        out.stderr.contains("could not be written"),
        "{}",
        out.stderr
    );
    // Neither a helper nor the partial file it arrived as.
    assert_eq!(remote_cache(&sb), Vec::<PathBuf>::new());
    assert!(!sb.path("far").exists());
}

#[test]
fn a_host_of_another_kind_gets_no_helper_and_uses_an_installed_brclone() {
    let sb = Sandbox::new("ssh-helper-platform");
    sb.write("a.txt", b"a");
    sb.write("d/b.txt", b"bb");
    let src = sb.src();
    // On this "host", uname reports a machine the helper is not for, and the PATH
    // holds nothing of the user's.
    let tools = sb.path("tools");
    fs::create_dir_all(&tools).unwrap();
    fs::write(tools.join("uname"), "#!/bin/sh\necho 'Linux riscv64'\n").unwrap();
    fs::set_permissions(tools.join("uname"), fs::Permissions::from_mode(0o755)).unwrap();
    let ssh = fake_ssh_with(
        &sb,
        "otherssh",
        &format!(
            "PATH=\"{}:/usr/bin:/bin\"; export PATH\nexec sh -c \"$*\"",
            tools.display()
        ),
    );
    let helper = helper_file();

    // No brclone there: the run stops and says what kind of host it found.
    let far = sb.path("far");
    let out = run_unaided(
        &sb,
        &ssh,
        Some(&helper),
        "copy",
        src.to_str().unwrap(),
        &remote(&far),
    );
    out.expect_code(2);
    assert!(out.stderr.contains("Linux riscv64"), "{}", out.stderr);
    assert!(out.stderr.contains("--remote-bin"), "{}", out.stderr);
    assert!(!far.exists());

    // A brclone on its PATH: that one serves.
    symlink(bin(), tools.join("brclone")).unwrap();
    let out = run_unaided(
        &sb,
        &ssh,
        Some(&helper),
        "copy",
        src.to_str().unwrap(),
        &remote(&far),
    );
    out.expect_code(0).expect_consistent();
    assert_same_tree(&src, &far, &[]);
    // Nothing was sent to a host that could not have run it.
    assert_eq!(remote_cache(&sb), Vec::<PathBuf>::new());
}

#[test]
fn naming_the_remote_brclone_keeps_the_helper_at_home() {
    let sb = Sandbox::new("ssh-helper-remote-bin");
    sb.write("a.txt", b"a");
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg("copy")
        .arg(sb.src())
        .arg(remote(&sb.path("far")))
        .arg("--ssh-cmd")
        .arg(fake_ssh(&sb))
        .arg("--remote-bin")
        .arg(bin())
        .arg("--report-dir")
        .arg(&report)
        .env("XDG_CACHE_HOME", sb.path("remote-cache"))
        .env("BRCLONE_HELPER", helper_file());
    let out = Outcome::from(cmd, report);
    out.expect_code(0).expect_consistent();
    assert!(!sb.path("remote-cache").exists());
}

/// Only where the program under test has no helper built in.
#[cfg(not(brclone_helper))]
#[test]
fn without_a_helper_a_host_without_brclone_is_explained() {
    let sb = Sandbox::new("ssh-no-helper");
    sb.write("a.txt", b"a");
    let ssh = fake_ssh_with(
        &sb,
        "bare",
        "PATH=/usr/bin:/bin; export PATH\nexec sh -c \"$*\"",
    );
    let out = run_unaided(
        &sb,
        &ssh,
        None,
        "copy",
        sb.src().to_str().unwrap(),
        &remote(&sb.path("far")),
    );
    out.expect_code(2);
    assert!(out.stderr.contains("carries no helper"), "{}", out.stderr);
    assert!(out.stderr.contains("--remote-bin"), "{}", out.stderr);
    // The remote shell's own complaint is not shown: brclone looked before running.
    assert!(!out.stderr.contains("not found"), "{}", out.stderr);
    assert!(!sb.path("far").exists());
}

/// A run whose remote end has stopped answering says, when asked by signal, which
/// thread is waiting for what, and carries on when the answers come.
#[test]
fn a_signal_makes_a_stuck_run_say_what_it_is_waiting_for() {
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let sb = Sandbox::new("ssh-stuck");
    for d in 0..40 {
        sb.write(&format!("d{d}/a.txt"), b"a");
        sb.write(&format!("d{d}/b.txt"), b"b");
    }
    // This "remote" lets the greeting and the first answers through and then holds
    // everything back until the gate file appears.
    let gate = sb.path("gate");
    let ssh = fake_ssh_with(
        &sb,
        "holdssh",
        &format!(
            // dd and not head: head keeps what it has read until it has it all.
            "sh -c \"$*\" | {{ dd bs=1 count=3000 2>/dev/null; \
             while [ ! -e '{}' ]; do sleep 0.1; done; cat; }}",
            gate.display()
        ),
    );
    let log = sb.path("stderr.log");
    fs::create_dir_all(sb.dst()).unwrap();
    // If the test fails, the run must not be left waiting for a gate nobody opens.
    struct Stop(std::process::Child, PathBuf);
    impl Drop for Stop {
        fn drop(&mut self) {
            let _ = fs::write(&self.1, b"");
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let child = Command::new(bin())
        .arg("copy")
        .arg(remote(&sb.src()))
        .arg(sb.dst())
        .arg("--ssh-cmd")
        .arg(&ssh)
        .arg("--remote-bin")
        .arg(bin())
        .arg("--report-dir")
        .arg(sb.next_report())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut child = Stop(child, gate.clone());

    // Ask, until it has answered: the first requests may come before it is stuck.
    let asked_at = Instant::now();
    let said = loop {
        std::thread::sleep(Duration::from_millis(400));
        // SAFETY: a signal to a child process of this test.
        unsafe { libc::kill(child.0.id() as i32, libc::SIGUSR1) };
        std::thread::sleep(Duration::from_millis(400));
        let text = fs::read_to_string(&log).unwrap_or_default();
        if text.contains("waiting for testhost to list") {
            break text;
        }
        assert!(
            asked_at.elapsed() < Duration::from_secs(30),
            "never said what it was waiting for:\n{text}"
        );
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "the run ended early:\n{text}"
        );
    };
    assert!(said.contains("what brclone is doing now"), "{said}");
    assert!(said.contains("scan-"), "{said}");

    // The answers come; the run finishes as if nothing had been wrong.
    fs::write(&gate, b"").unwrap();
    let status = child.0.wait().unwrap();
    assert_eq!(
        status.code(),
        Some(0),
        "{}",
        fs::read_to_string(&log).unwrap()
    );
    assert_same_tree(&sb.src(), &sb.dst(), &[]);
}

/// Extended attributes and ACLs go over the wire in both directions: read by the
/// remote end for a download, written by it for an upload.
#[cfg(target_os = "linux")]
#[test]
fn extended_attributes_cross_an_ssh_connection() {
    use common::xattr::{self, *};
    let sb = Sandbox::new("ssh-xattrs");
    let a = sb.write("a.txt", b"one");
    sb.write("dir/b.txt", b"two");
    if let Err(errno) = set(&a, "user.note", b"hello \0 binary \xff") {
        eprintln!("skipped: this filesystem has no extended attributes (error {errno})");
        return;
    }
    // SAFETY: getuid cannot fail.
    let uid = unsafe { libc::getuid() };
    let access = acl(&[
        (USER_OBJ, 6, NO_ID),
        (USER, 4, uid),
        (GROUP_OBJ, 4, NO_ID),
        (MASK, 4, NO_ID),
        (OTHER, 0, NO_ID),
    ]);
    if set(&a, "system.posix_acl_access", &access).is_err() {
        eprintln!("skipped: this filesystem has no POSIX ACLs");
        return;
    }
    set(&sb.src().join("dir"), "user.dirnote", b"a directory").unwrap();
    let src = sb.src();
    let (far, back) = (sb.path("far"), sb.path("back"));

    let up = run(
        &sb,
        "copy",
        src.to_str().unwrap(),
        &remote(&far),
        &["--xattrs"],
    );
    up.expect_code(0).expect_consistent();
    assert_eq!(xattr::tree(&src), xattr::tree(&far));

    let down = run(
        &sb,
        "copy",
        &remote(&far),
        back.to_str().unwrap(),
        &["--xattrs"],
    );
    down.expect_code(0).expect_consistent();
    assert_eq!(xattr::tree(&src), xattr::tree(&back));
}

/// A large file on the remote end is fetched in pieces, each over a connection of
/// its own, and arrives as the same file.
#[test]
fn a_large_remote_file_is_fetched_in_pieces() {
    let sb = Sandbox::new("ssh-split");
    let mut rng = Rng::new(51);
    sb.write("big.bin", &rng.bytes((9 << 20) + 4321));
    sb.write("dir/also-big.bin", &rng.bytes(3 << 20));
    sb.write("small.txt", b"small");
    let near = sb.path("near");
    let out = run(
        &sb,
        "copy",
        &remote(&sb.src()),
        near.to_str().unwrap(),
        &[
            "--split-from",
            "2",
            "--piece-size",
            "1",
            "--streams",
            "4",
            "--ssh-connections",
            "4",
        ],
    );
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &near, &[]);
    // Each piece was checked on arrival against what the remote end read.
    let big = out
        .manifest()
        .into_iter()
        .find(|l| l["path"] == "big.bin")
        .unwrap();
    assert_eq!(big["source_check"], "ssh-stream", "{big}");
    assert_eq!(big["size"], (9 << 20) + 4321);
}
