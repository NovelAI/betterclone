//! S3 tests against the in-process server in `common/mock_s3.rs`.

#![cfg(feature = "s3")]

mod common;

use common::mock_s3::{MockS3, Mode, crc32};
use common::{Outcome, Rng, Sandbox, assert_same_files, bin};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

const MIB: usize = 1 << 20;

struct Lab {
    sb: Sandbox,
    s3: MockS3,
}

impl Lab {
    fn new(name: &str, mode: Mode) -> Lab {
        Lab {
            sb: Sandbox::new(name),
            s3: MockS3::start(mode),
        }
    }

    fn run(&self, sub: &str, src: &str, dst: &str, extra: &[&str]) -> Outcome {
        let report = self.sb.next_report();
        let mut cmd = Command::new(bin());
        cmd.arg(sub)
            .arg(src)
            .arg(dst)
            .arg("--s3-endpoint")
            .arg(self.s3.endpoint())
            .args(["--s3-path-style", "--s3-region", "us-east-1"])
            .arg("--report-dir")
            .arg(&report)
            .args(extra)
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "testsecret")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", "/dev/null")
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_SESSION_TOKEN");
        Outcome::from(cmd, report)
    }

    fn upload(&self, prefix: &str, extra: &[&str]) -> Outcome {
        self.run(
            "copy",
            self.sb.src().to_str().unwrap(),
            &format!("s3://bkt/{prefix}"),
            extra,
        )
    }

    fn download(&self, prefix: &str, to: &Path, extra: &[&str]) -> Outcome {
        self.run(
            "copy",
            &format!("s3://bkt/{prefix}"),
            to.to_str().unwrap(),
            extra,
        )
    }
}

fn file_lines(out: &Outcome) -> Vec<serde_json::Value> {
    out.manifest()
        .into_iter()
        .filter(|l| l["kind"] == "file" && l["outcome"] == "copied")
        .collect()
}

#[test]
fn a_validating_store_gets_a_crc32_with_every_upload_and_is_trusted() {
    let lab = Lab::new("s3-validating", Mode::Validating);
    let sb = &lab.sb;
    sb.write("a.txt", b"hello\n");
    sb.write("zero", b"");
    sb.write("sub/b.bin", &Rng::new(1).bytes(100_000));
    sb.write("sp ace/\u{fc}ni & co.txt", b"odd key");
    fs::set_permissions(sb.src().join("a.txt"), fs::Permissions::from_mode(0o640)).unwrap();
    common::set_mtime(&sb.src().join("a.txt"), 1_577_923_445, 123_456_789);

    let up = lab.upload("pre", &[]);
    up.expect_code(0).expect_consistent();
    let lines = file_lines(&up);
    assert_eq!(lines.len(), 4);
    for l in &lines {
        assert_eq!(l["verify"], "s3-crc32", "{l}");
    }
    {
        let st = lab.s3.lock();
        // The probe with the wrong checksum was refused, so it left nothing behind
        // and there was nothing to delete.
        assert_eq!(st.count("PUT bkt/pre/.brclone-probe-"), 1);
        assert!(st.objects.keys().all(|k| !k.contains(".brclone-probe")));
        assert_eq!(st.count("DELETE"), 0);
        // No object had to be downloaded to be believed.
        assert_eq!(st.count("GET bkt/pre/"), 0);

        let a = st.object("bkt/pre/a.txt");
        assert_eq!(a.data, b"hello\n");
        assert_eq!(a.crc32, Some(crc32(b"hello\n")));
        assert_eq!(a.meta["mtime"], "1577923445.123456789");
        assert_eq!(a.meta["brclone-mode"], "640");
        assert_eq!(a.meta["brclone-xxh3"].len(), 32);
        let b = st.object("bkt/pre/sub/b.bin");
        assert_eq!(b.data, fs::read(sb.src().join("sub/b.bin")).unwrap());
        assert_eq!(b.crc32, Some(crc32(&b.data)));
        assert_eq!(st.object("bkt/pre/zero").data, b"");
        assert_eq!(
            st.object("bkt/pre/sp ace/\u{fc}ni & co.txt").data,
            b"odd key"
        );
    }

    // A second run uploads nothing.
    let puts_before = lab.s3.lock().count("PUT bkt/pre/");
    let again = lab.upload("pre", &[]);
    again.expect_code(0).expect_consistent();
    assert_eq!(again.count("copied"), 0);
    // Only the probe was sent again.
    assert_eq!(lab.s3.lock().count("PUT bkt/pre/"), puts_before + 1);

    // Back to a local directory: same files, same modes, same nanoseconds.
    let back = sb.path("back");
    let down = lab.download("pre", &back, &[]);
    down.expect_code(0).expect_consistent();
    assert_same_files(&sb.src(), &back);
    for l in file_lines(&down) {
        assert_eq!(l["source_check"], "s3-crc32", "{l}");
    }
    lab.run("check", sb.src().to_str().unwrap(), "s3://bkt/pre", &[])
        .expect_code(0);
}

#[test]
fn multipart_uploads_carry_part_checksums_and_the_whole_object_checksum() {
    let lab = Lab::new("s3-multipart", Mode::Validating);
    let sb = &lab.sb;
    sb.write("one.bin", &Rng::new(1).bytes(5 * MIB));
    sb.write("two.bin", &Rng::new(2).bytes(5 * MIB + 1));
    sb.write("three.bin", &Rng::new(3).bytes(12 * MIB));
    sb.write("even.bin", &Rng::new(4).bytes(10 * MIB));

    let up = lab.upload("mp", &["--s3-part-size", "5"]);
    up.expect_code(0).expect_consistent();
    {
        let st = lab.s3.lock();
        // Exactly one part's worth goes up as a plain PutObject.
        assert_eq!(st.count("PUT bkt/mp/one.bin"), 1);
        assert_eq!(st.count("PART bkt/mp/one.bin"), 0);
        assert_eq!(st.count("PART bkt/mp/two.bin"), 2);
        assert_eq!(st.count("PART bkt/mp/three.bin"), 3);
        assert_eq!(st.count("PART bkt/mp/even.bin"), 2);
        assert_eq!(st.count("COMPLETE"), 3);
        assert_eq!(st.count("ABORT"), 0);
        assert_eq!(st.open_uploads(), 0);
        for name in ["one.bin", "two.bin", "three.bin", "even.bin"] {
            let obj = st.object(&format!("bkt/mp/{name}"));
            let want = fs::read(sb.src().join(name)).unwrap();
            assert!(obj.data == want, "{name} differs in the store");
            assert_eq!(obj.crc32, Some(crc32(&want)), "{name}");
            assert!(obj.meta.contains_key("mtime"), "{name}");
        }
    }
    for l in file_lines(&up) {
        assert_eq!(l["verify"], "s3-crc32", "{l}");
    }

    let back = sb.path("back");
    let down = lab.download("mp", &back, &[]);
    down.expect_code(0).expect_consistent();
    assert_same_files(&sb.src(), &back);
    for l in file_lines(&down) {
        assert_eq!(l["source_check"], "s3-crc32", "{l}");
    }
}

#[test]
fn damage_in_transit_is_refused_by_the_store() {
    let lab = Lab::new("s3-transit", Mode::Validating);
    let sb = &lab.sb;
    sb.write("victim.bin", &Rng::new(5).bytes(200_000));
    sb.write("fine.txt", b"fine");

    // Once: the store refuses the damaged upload, the next attempt goes through.
    lab.s3
        .lock()
        .corrupt_incoming
        .insert("bkt/t/victim.bin".into(), 1);
    let up = lab.upload("t", &[]);
    up.expect_code(0).expect_consistent();
    assert_eq!(up.count("retries"), 1);
    assert_eq!(
        lab.s3.lock().object("bkt/t/victim.bin").data,
        fs::read(sb.src().join("victim.bin")).unwrap()
    );

    // Every time: the file is reported, and no damaged object exists.
    lab.s3
        .lock()
        .corrupt_incoming
        .insert("bkt/u/victim.bin".into(), 100);
    let up = lab.upload("u", &["--retries", "1"]);
    up.expect_code(1).expect_consistent();
    let note = up.note_for("victim.bin");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "verify_mismatch");
    assert_eq!(note["attempts"], 2);
    let st = lab.s3.lock();
    assert!(!st.objects.contains_key("bkt/u/victim.bin"));
    assert_eq!(st.object("bkt/u/fine.txt").data, b"fine");
}

#[test]
fn a_store_that_only_echoes_checksums_is_found_out_and_not_trusted() {
    let lab = Lab::new("s3-echo", Mode::Echo);
    let sb = &lab.sb;
    sb.write("good.bin", &Rng::new(6).bytes(50_000));
    sb.write("bad.bin", &Rng::new(7).bytes(50_000));
    // This store damages one object after accepting it. It would happily report
    // the checksum it was given, so only reading the object back can tell.
    lab.s3
        .lock()
        .corrupt_after_store
        .insert("bkt/e/bad.bin".into());

    let up = lab.upload("e", &["--retries", "1"]);
    up.expect_code(1).expect_consistent();
    assert!(up.stderr.contains("cannot be relied on"), "{}", up.stderr);
    let good = file_lines(&up)
        .into_iter()
        .find(|l| l["path"] == "good.bin")
        .unwrap();
    assert_eq!(good["verify"], "s3-download");
    let note = up.note_for("bad.bin");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "verify_mismatch");
    assert!(
        note["detail"].as_str().unwrap().contains("NOT a good copy"),
        "{note}"
    );

    let st = lab.s3.lock();
    // The accepted probe object was this run's own and has been removed.
    assert_eq!(st.count("DELETE bkt/e/.brclone-probe-"), 1);
    assert!(st.objects.keys().all(|k| !k.contains(".brclone-probe")));
    assert!(st.count("GET bkt/e/good.bin") >= 1);
}

#[test]
fn what_a_validating_store_does_to_data_at_rest_needs_verify_download() {
    // The store checks the upload, records the checksum, then damages the object.
    // Its recorded checksum still matches what was sent. This is the limit of
    // trusting the store, and what --s3-verify-download is for.
    let lab = Lab::new("s3-at-rest", Mode::Validating);
    lab.sb.write("f.bin", &Rng::new(8).bytes(50_000));
    lab.s3
        .lock()
        .corrupt_after_store
        .insert("bkt/r/f.bin".into());
    lab.s3
        .lock()
        .corrupt_after_store
        .insert("bkt/v/f.bin".into());

    let trusting = lab.upload("r", &[]);
    trusting.expect_code(0);
    assert_eq!(file_lines(&trusting)[0]["verify"], "s3-crc32");

    let careful = lab.upload("v", &["--s3-verify-download", "--retries", "0"]);
    careful.expect_code(1).expect_consistent();
    let note = careful.note_for("f.bin");
    assert_eq!(note["reason"], "verify_mismatch", "{note}");
}

#[test]
fn a_store_without_checksum_support_gets_md5_and_a_download() {
    let lab = Lab::new("s3-reject", Mode::Reject);
    let sb = &lab.sb;
    sb.write("small.txt", b"small");
    sb.write("big.bin", &Rng::new(9).bytes(11 * MIB));
    sb.write("shaky.bin", &Rng::new(10).bytes(30_000));
    // Damage in transit is still caught, by the MD5 this time.
    lab.s3
        .lock()
        .corrupt_incoming
        .insert("bkt/n/shaky.bin".into(), 1);

    let up = lab.upload("n", &["--s3-part-size", "5"]);
    up.expect_code(0).expect_consistent();
    assert!(up.stderr.contains("cannot be relied on"), "{}", up.stderr);
    assert_eq!(up.count("retries"), 1);
    for l in file_lines(&up) {
        assert_eq!(l["verify"], "s3-download", "{l}");
    }
    let st = lab.s3.lock();
    for name in ["small.txt", "big.bin", "shaky.bin"] {
        let want = fs::read(sb.src().join(name)).unwrap();
        assert!(st.object(&format!("bkt/n/{name}")).data == want, "{name}");
    }
    assert_eq!(st.count("PART bkt/n/big.bin"), 3);
    assert!(st.objects.keys().all(|k| !k.contains(".brclone-probe")));
}

#[test]
fn listings_survive_pages_odd_keys_and_names_a_directory_cannot_hold() {
    let lab = Lab::new("s3-listing", Mode::Validating);
    {
        let mut st = lab.s3.lock();
        st.page_size = 2;
        for (key, data) in [
            ("a.txt", "a"),
            ("b&c.txt", "amp"),
            ("d<e>.txt", "angle"),
            ("dir/x.txt", "x"),
            ("dir/y.txt", "y"),
            ("dir/sub/z.txt", "z"),
            ("clash", "an object named clash"),
            ("clash/inner.txt", "under the prefix clash/"),
            ("marker/", ""),
            ("marker/m.txt", "m"),
            ("double//slash.txt", "an empty path component"),
            ("zz-last.txt", "last"),
        ] {
            st.insert_foreign(&format!("bkt/src/{key}"), data.as_bytes());
        }
        st.insert_foreign("bkt/src-other/not-mine.txt", b"a sibling prefix");
    }
    let to = lab.sb.path("down");
    let down = lab.download("src", &to, &[]);
    down.expect_code(1).expect_consistent();

    let read = |p: &str| fs::read_to_string(to.join(p)).unwrap();
    assert_eq!(read("a.txt"), "a");
    assert_eq!(read("b&c.txt"), "amp");
    assert_eq!(read("d<e>.txt"), "angle");
    assert_eq!(read("dir/x.txt"), "x");
    assert_eq!(read("dir/y.txt"), "y");
    assert_eq!(read("dir/sub/z.txt"), "z");
    assert_eq!(read("clash/inner.txt"), "under the prefix clash/");
    assert_eq!(read("marker/m.txt"), "m");
    assert_eq!(read("zz-last.txt"), "last");
    assert!(!to.join("not-mine.txt").exists());

    let notes = down.skipped();
    let reasons: Vec<&str> = notes
        .iter()
        .map(|n| n["reason"].as_str().unwrap())
        .collect();
    assert!(reasons.contains(&"name_conflict"), "{notes:?}");
    assert!(reasons.contains(&"invalid_name"), "{notes:?}");
    assert_eq!(notes.len(), 2, "{notes:?}");
    // Objects another tool uploaded have no CRC32; their MD5 ETag is used instead.
    for l in file_lines(&down) {
        assert_eq!(l["source_check"], "s3-etag-md5", "{l}");
    }
    // Paging really happened.
    assert!(lab.s3.lock().count("LIST src/") >= 4);
}

#[test]
fn a_damaged_download_is_caught_with_whatever_checksum_the_object_has() {
    let lab = Lab::new("s3-bad-get", Mode::Validating);
    let sb = &lab.sb;
    let data = Rng::new(11).bytes(300_000);
    sb.write("mine.bin", &data);
    lab.upload("d", &[]).expect_code(0);
    lab.s3.lock().insert_foreign("bkt/d/foreign.bin", &data);

    // Once each: caught (by CRC32 for ours, MD5 for the foreign one), then retried.
    lab.s3.lock().corrupt_get.insert("bkt/d/mine.bin".into(), 1);
    lab.s3
        .lock()
        .corrupt_get
        .insert("bkt/d/foreign.bin".into(), 1);
    let to = sb.path("down");
    let down = lab.download("d", &to, &[]);
    down.expect_code(0).expect_consistent();
    assert_eq!(down.count("retries"), 2);
    assert_eq!(fs::read(to.join("mine.bin")).unwrap(), data);
    assert_eq!(fs::read(to.join("foreign.bin")).unwrap(), data);

    // Always: reported, and nothing damaged is written under the final name.
    lab.s3
        .lock()
        .corrupt_get
        .insert("bkt/d/mine.bin".into(), 100);
    let to2 = sb.path("down2");
    let down = lab.download("d", &to2, &["--retries", "1"]);
    down.expect_code(1).expect_consistent();
    let note = down.note_for("mine.bin");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "source_checksum_mismatch", "{note}");
    assert!(!to2.join("mine.bin").exists());
    assert_eq!(fs::read(to2.join("foreign.bin")).unwrap(), data);
    assert!(common::temp_files(&to2).is_empty());
}

#[test]
fn a_failing_part_aborts_the_multipart_upload_and_leaves_no_object() {
    let lab = Lab::new("s3-part-fail", Mode::Validating);
    lab.sb.write("big.bin", &Rng::new(12).bytes(11 * MIB));
    lab.sb.write("ok.txt", b"ok");
    lab.s3.lock().fail_part.insert("bkt/f/big.bin".into(), 2);

    let up = lab.upload("f", &["--s3-part-size", "5", "--retries", "0"]);
    up.expect_code(1).expect_consistent();
    let note = up.note_for("big.bin");
    assert_eq!(note["outcome"], "failed");
    let st = lab.s3.lock();
    assert!(!st.objects.contains_key("bkt/f/big.bin"));
    assert!(st.count("ABORT bkt/f/big.bin") >= 1);
    assert_eq!(
        st.open_uploads(),
        0,
        "no half-finished upload may be left behind"
    );
    assert_eq!(st.object("bkt/f/ok.txt").data, b"ok");
}

#[test]
fn a_single_object_can_be_the_source_and_other_objects_are_never_touched() {
    let lab = Lab::new("s3-single", Mode::Validating);
    {
        let mut st = lab.s3.lock();
        st.insert_foreign("bkt/one/file.txt", b"just this");
        st.insert_foreign("bkt/one/other.txt", b"not this");
    }
    let to = lab.sb.path("down");
    lab.download("one/file.txt", &to, &[])
        .expect_code(0)
        .expect_consistent();
    let names: Vec<_> = fs::read_dir(&to)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["file.txt"]);

    // Uploading next to existing objects leaves them exactly as they were.
    lab.sb.write("new.txt", b"new");
    let up = lab.upload("one", &[]);
    up.expect_code(0).expect_consistent();
    assert_eq!(up.summary()["audit"]["extra_at_destination"], 2);
    let st = lab.s3.lock();
    assert_eq!(st.object("bkt/one/file.txt").data, b"just this");
    assert_eq!(st.object("bkt/one/other.txt").data, b"not this");
    assert_eq!(st.object("bkt/one/new.txt").data, b"new");
    assert_eq!(st.count("DELETE"), 0);
}

#[test]
fn what_an_object_store_cannot_hold_is_noted_and_a_dry_run_sends_nothing() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let lab = Lab::new("s3-unsupported", Mode::Validating);
    let sb = &lab.sb;
    sb.write("ok.txt", b"ok");
    sb.mkdir("empty");
    std::os::unix::fs::symlink("ok.txt", sb.src().join("link")).unwrap();
    // A name that is not UTF-8, where the source filesystem can hold one (not APFS).
    let raw = common::raw_names_ok(&sb.src());
    if raw {
        fs::write(sb.src().join(OsStr::from_bytes(b"bad\xffname")), b"x").unwrap();
    }

    let dry = lab.upload("x", &["--dry-run"]);
    dry.expect_consistent();
    assert_eq!(
        lab.s3.lock().count("PUT"),
        0,
        "a dry run must not even probe"
    );

    let up = lab.upload("x", &[]);
    up.expect_code(1).expect_consistent();
    assert_eq!(up.note_for("link")["reason"], "symlink_unsupported");
    assert_eq!(up.note_for("empty")["reason"], "empty_dir_unsupported");
    if raw {
        let odd = up
            .skipped()
            .into_iter()
            .find(|n| n["reason"] == "name_not_representable")
            .expect("the non-UTF-8 name must be noted");
        assert!(odd.get("path_b64").is_some());
    }
    assert_eq!(up.skipped().len(), 2 + raw as usize);
    assert_eq!(lab.s3.lock().object("bkt/x/ok.txt").data, b"ok");

    // --copy-links stores what the link points to instead.
    let up = lab.upload("y", &["--copy-links"]);
    up.expect_code(1);
    assert_eq!(lab.s3.lock().object("bkt/y/link").data, b"ok");
}

#[test]
fn a_remote_directory_can_be_copied_straight_into_a_bucket() {
    // Any backend to any backend: here an ssh source (through the stand-in for ssh)
    // into S3. The data is relayed through this machine and verified at both ends.
    let lab = Lab::new("s3-from-ssh", Mode::Validating);
    let sb = &lab.sb;
    sb.write("a.txt", b"from afar");
    sb.write("deep/er/b.bin", &Rng::new(13).bytes(6 * MIB));
    let fake_ssh = sb.path("fakessh");
    fs::write(
        &fake_ssh,
        format!("{}exec sh -c \"$*\"\n", common::FAKE_SSH_HEAD),
    )
    .unwrap();
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).unwrap();

    let up = lab.run(
        "copy",
        &format!("somehost:{}", sb.src().display()),
        "s3://bkt/relay",
        &[
            "--ssh-cmd",
            fake_ssh.to_str().unwrap(),
            "--remote-bin",
            bin().to_str().unwrap(),
            "--s3-part-size",
            "5",
        ],
    );
    up.expect_code(0).expect_consistent();
    for l in file_lines(&up) {
        assert_eq!(l["source_check"], "ssh-stream", "{l}");
        assert_eq!(l["verify"], "s3-crc32", "{l}");
    }
    let st = lab.s3.lock();
    assert_eq!(st.object("bkt/relay/a.txt").data, b"from afar");
    let big = st.object("bkt/relay/deep/er/b.bin");
    assert!(big.data == fs::read(sb.src().join("deep/er/b.bin")).unwrap());
    assert_eq!(big.crc32, Some(crc32(&big.data)));
}

/// Kills the server process when the test ends, however it ends.
struct Child(std::process::Child);

impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn a_real_third_party_server_rclone_serve_s3() {
    // Not this project's code on the other end: rclone's own S3 server. It happens
    // to be a store that accepts a wrong CRC32 and echoes it back, so this also
    // shows the probe catching a real implementation.
    use std::net::{TcpListener, TcpStream};
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    // `serve s3` only exists in newer rclone releases.
    let has_serve_s3 = Command::new("rclone")
        .args(["serve", "s3", "--help"])
        .output()
        .is_ok_and(|o| o.status.success());
    if !has_serve_s3 {
        eprintln!("skipped: no rclone with `serve s3` is installed");
        return;
    }
    let sb = Sandbox::new("s3-rclone");
    let root = sb.path("served");
    fs::create_dir_all(root.join("bkt")).unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr = format!("127.0.0.1:{port}");
    let _server = Child(
        Command::new("rclone")
            .args([
                "serve",
                "s3",
                "--auth-key",
                "test,testsecret",
                "--addr",
                &addr,
            ])
            .arg(&root)
            .env("RCLONE_CONFIG", "/dev/null")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(&addr).is_err() {
        assert!(Instant::now() < deadline, "rclone serve s3 did not start");
        std::thread::sleep(Duration::from_millis(50));
    }

    sb.write("a.txt", b"hello rclone\n");
    sb.write("dir/b.bin", &Rng::new(21).bytes(300_000));
    sb.write("dir/big.bin", &Rng::new(22).bytes(7 * MIB));
    common::set_mtime(&sb.src().join("a.txt"), 1_577_923_445, 123_456_789);

    let run = |sub: &str, src: &str, dst: &str, extra: &[&str]| -> Outcome {
        let report = sb.next_report();
        let mut cmd = Command::new(bin());
        cmd.arg(sub)
            .arg(src)
            .arg(dst)
            .arg("--s3-endpoint")
            .arg(format!("http://{addr}"))
            .args(["--s3-path-style", "--s3-region", "us-east-1"])
            .arg("--report-dir")
            .arg(&report)
            .args(extra)
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "testsecret")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", "/dev/null")
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_SESSION_TOKEN");
        Outcome::from(cmd, report)
    };
    let src = sb.src();
    let src = src.to_str().unwrap();

    // Single-request uploads only: rclone's server answers CreateMultipartUpload
    // with an XML document the AWS SDK for Rust does not accept, so a multipart
    // upload cannot be started there (brclone reports such a file as failed).
    let up = run("copy", src, "s3://bkt/up", &[]);
    up.expect_code(0).expect_consistent();
    assert!(up.stderr.contains("cannot be relied on"), "{}", up.stderr);
    for l in file_lines(&up) {
        assert_eq!(l["verify"], "s3-download", "{l}");
    }
    // rclone keeps the bucket as plain files, so what it holds can be read directly.
    for name in ["a.txt", "dir/b.bin", "dir/big.bin"] {
        assert!(
            fs::read(root.join("bkt/up").join(name)).unwrap()
                == fs::read(sb.src().join(name)).unwrap(),
            "{name} differs in rclone's store"
        );
    }
    // The probe object is gone.
    let leftovers: Vec<_> = fs::read_dir(root.join("bkt/up"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.contains("brclone-probe"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");

    let again = run("copy", src, "s3://bkt/up", &[]);
    again.expect_code(0);
    assert_eq!(again.count("copied"), 0);

    let back = sb.path("back");
    let down = run("copy", "s3://bkt/up", back.to_str().unwrap(), &[]);
    down.expect_code(0).expect_consistent();
    assert_same_files(&sb.src(), &back);

    run("check", src, "s3://bkt/up", &["--s3-verify-download"]).expect_code(0);
}

/// Two stores, each at its own address and turning away the other's key, as when a
/// bucket has a copy at another provider. Runs go from the old store (`s3://photos`)
/// to the new one (`s3://archive/copies/photos`), each side with its own settings.
struct TwoStores {
    sb: Sandbox,
    old: MockS3,
    new: MockS3,
}

const OLD_KEY: &str = "old-key";
const NEW_KEY: &str = "new-key";
const SRC: &str = "s3://photos";
const DST: &str = "s3://archive/copies/photos";

impl TwoStores {
    fn new(name: &str) -> TwoStores {
        let two = TwoStores {
            sb: Sandbox::new(name),
            old: MockS3::start(Mode::Validating),
            new: MockS3::start(Mode::Validating),
        };
        two.old.lock().only_key = Some(OLD_KEY.into());
        two.new.lock().only_key = Some(NEW_KEY.into());
        two
    }

    fn run(&self, sub: &str, extra: &[&str]) -> Outcome {
        self.run_with_keys([OLD_KEY, NEW_KEY], sub, extra)
    }

    fn run_with_keys(&self, keys: [&str; 2], sub: &str, extra: &[&str]) -> Outcome {
        let report = self.sb.next_report();
        let mut cmd = Command::new(bin());
        cmd.args([sub, SRC, DST])
            .arg("--src-s3-endpoint")
            .arg(self.old.endpoint())
            .arg("--dst-s3-endpoint")
            .arg(self.new.endpoint())
            .args([
                "--src-s3-region",
                "us-east-1",
                "--dst-s3-region",
                "us-west-9",
            ])
            .args(["--src-s3-path-style", "--dst-s3-path-style=true"])
            .arg("--report-dir")
            .arg(&report)
            .args(extra)
            .env("BRCLONE_SRC_S3_ACCESS_KEY_ID", keys[0])
            .env("BRCLONE_SRC_S3_SECRET_ACCESS_KEY", "old-secret")
            .env("BRCLONE_DST_S3_ACCESS_KEY_ID", keys[1])
            .env("BRCLONE_DST_S3_SECRET_ACCESS_KEY", "new-secret")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", "/dev/null")
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_SESSION_TOKEN");
        Outcome::from(cmd, report)
    }

    /// The access keys and regions each store was asked with: `(old, new)`.
    fn signers(&self) -> [(Vec<String>, Vec<String>); 2] {
        [&self.old, &self.new].map(|s| {
            let st = s.lock();
            (
                st.keys_seen.iter().cloned().collect(),
                st.regions_seen.iter().cloned().collect(),
            )
        })
    }

    fn expect_each_store_asked_with_its_own_settings(&self) {
        assert_eq!(
            self.signers(),
            [
                (vec![OLD_KEY.to_string()], vec!["us-east-1".to_string()]),
                (vec![NEW_KEY.to_string()], vec!["us-west-9".to_string()]),
            ]
        );
    }
}

/// The manifest line for one path, which must exist.
fn manifest_for(out: &Outcome, path: &str) -> serde_json::Value {
    out.manifest()
        .into_iter()
        .find(|l| l["path"] == path)
        .unwrap_or_else(|| panic!("no manifest line for {path:?}\nstderr:\n{}", out.stderr))
}

/// The paths a run copied, in order.
fn copied_paths(out: &Outcome) -> Vec<String> {
    let mut paths: Vec<String> = file_lines(out)
        .iter()
        .map(|l| l["path"].as_str().unwrap().to_string())
        .collect();
    paths.sort();
    paths
}

/// What `mtime` brclone records for an object: the one in its metadata, or else
/// when its store wrote it.
fn recorded_mtime(obj: &common::mock_s3::Object) -> String {
    obj.meta
        .get("mtime")
        .cloned()
        .unwrap_or_else(|| format!("{}.000000000", obj.last_modified))
}

#[test]
fn the_mock_store_writes_dates_as_s3_does() {
    use common::mock_s3::{http_date, iso_date};
    assert_eq!(http_date(1_735_689_600), "Wed, 01 Jan 2025 00:00:00 GMT");
    assert_eq!(iso_date(1_735_689_600), "2025-01-01T00:00:00.000Z");
    assert_eq!(http_date(951_827_696), "Tue, 29 Feb 2000 12:34:56 GMT");
    assert_eq!(iso_date(0), "1970-01-01T00:00:00.000Z");
}

/// A whole bucket copied to another provider. Each store is reached with its own
/// settings, every object is checked against what its store recorded about it where
/// it recorded anything, times are carried over, a second run copies nothing, and
/// a later run copies exactly what changed.
#[test]
fn a_bucket_is_copied_to_another_store_and_then_kept_up_to_date() {
    let two = TwoStores::new("s3-to-s3");
    let big = Rng::new(71).bytes(11 * MIB);
    {
        let mut old = two.old.lock();
        // Uploaded by brclone earlier: a CRC32 the store checked, a time, a mode.
        old.insert_with_crc32(
            "photos/ours.txt",
            b"ours",
            &[("mtime", "1577923445.123456789"), ("brclone-mode", "640")],
        );
        // Uploaded by other tools: an MD5 ETag, or in parts and with nothing usable.
        old.insert_foreign("photos/dir/theirs.txt", b"theirs");
        old.insert_foreign_multipart("photos/dir/big.bin", &big, 3);
        old.insert_foreign("photos/empty", b"");
        old.insert_foreign("photos/sp ace/\u{fc}ni & co.txt", b"odd key");
    }
    let copy = || two.run("copy", &["--s3-part-size", "5"]);

    let first = copy();
    first.expect_code(0).expect_consistent();
    assert_eq!(first.count("copied"), 5);
    for l in file_lines(&first) {
        assert_eq!(l["verify"], "s3-crc32", "{l}");
        let source_check = match l["path"].as_str().unwrap() {
            "ours.txt" => "s3-crc32".into(),
            // An ETag of parts is not the MD5 of the content: only the size is known.
            "dir/big.bin" => serde_json::Value::Null,
            _ => "s3-etag-md5".into(),
        };
        assert_eq!(l["source_check"], source_check, "{l}");
    }
    {
        let old = two.old.lock();
        let new = two.new.lock();
        for (key, obj) in &old.objects {
            let name = key.strip_prefix("photos/").unwrap();
            let there = new.object(&format!("archive/copies/photos/{name}"));
            assert!(there.data == obj.data, "{name} differs");
            assert_eq!(there.crc32, Some(crc32(&obj.data)), "{name}");
            assert_eq!(there.meta["mtime"], recorded_mtime(obj), "{name}");
        }
        assert_eq!(
            new.object("archive/copies/photos/ours.txt").meta["brclone-mode"],
            "640"
        );
        assert_eq!(new.count("PART archive/copies/photos/dir/big.bin"), 3);
        assert_eq!(new.open_uploads(), 0);
        // Nothing was written to the source, not even the probe.
        for op in ["PUT", "CREATE", "PART", "COMPLETE", "DELETE"] {
            assert_eq!(old.count(op), 0, "{op}");
        }
    }
    two.expect_each_store_asked_with_its_own_settings();

    // Again: every object is up to date by size and time, which the stores tell
    // without sending a byte of any of them. Only the probe is sent.
    two.old.lock().log.clear();
    two.new.lock().log.clear();
    let second = copy();
    second.expect_code(0).expect_consistent();
    assert_eq!(second.count("copied"), 0);
    let files: Vec<_> = second
        .manifest()
        .into_iter()
        .filter(|l| l["kind"] == "file")
        .collect();
    assert_eq!(files.len(), 5);
    for l in &files {
        assert_eq!(l["outcome"], "up_to_date", "{l}");
        assert_eq!(l["matched_by"], "size+mtime", "{l}");
    }
    assert_eq!(two.old.lock().count("GET"), 0);
    {
        let new = two.new.lock();
        assert_eq!(new.count("GET"), 0);
        assert_eq!(new.count("PUT archive/copies/photos/.brclone-probe-"), 1);
        assert_eq!(new.count("PUT") + new.count("CREATE"), 1);
    }

    // The source changes: one object is rewritten at the same size, one is added.
    {
        let mut old = two.old.lock();
        old.insert_foreign("photos/dir/theirs.txt", b"THEIRS");
        old.insert_foreign("photos/dir/new.txt", b"new");
    }
    let third = copy();
    third.expect_code(0).expect_consistent();
    assert_eq!(copied_paths(&third), ["dir/new.txt", "dir/theirs.txt"]);
    assert_eq!(
        two.new
            .lock()
            .object("archive/copies/photos/dir/theirs.txt")
            .data,
        b"THEIRS"
    );

    // `check` compares by checksum, and the object uploaded in parts by another
    // tool has none in common with its copy: it cannot be confirmed without
    // reading both sides.
    let entries = |out: &Outcome, key: &str| out.summary()[key].as_u64().unwrap();
    let check = two.run("check", &[]);
    check.expect_code(1);
    assert_eq!(entries(&check, "unverifiable"), 1);
    assert_eq!(
        entries(&check, "matched") + 1,
        entries(&check, "source_entries")
    );
    let check = two.run("check", &["--s3-verify-download"]);
    check.expect_code(0);
    assert_eq!(
        entries(&check, "matched"),
        entries(&check, "source_entries")
    );
}

/// A copy another tool made earlier. Where both sides have an MD5 the objects are
/// known to be the same and left alone. An object uploaded in parts has none, and
/// is copied once more; after that brclone's own record of the time is enough.
#[test]
fn a_copy_another_tool_made_is_recognised_where_a_checksum_allows() {
    let two = TwoStores::new("s3-to-s3-existing");
    let big = Rng::new(72).bytes(11 * MIB);
    {
        let mut old = two.old.lock();
        old.insert_foreign("photos/small.txt", b"small");
        old.insert_foreign_multipart("photos/big.bin", &big, 3);
    }
    {
        // Copied later, so with other times, and in the same three parts.
        let mut new = two.new.lock();
        new.clock += 86_400;
        new.insert_foreign("archive/copies/photos/small.txt", b"small");
        new.insert_foreign_multipart("archive/copies/photos/big.bin", &big, 3);
    }

    let first = two.run("copy", &[]);
    first.expect_code(0).expect_consistent();
    assert_eq!(
        manifest_for(&first, "small.txt")["matched_by"],
        "size+checksum"
    );
    assert_eq!(copied_paths(&first), ["big.bin"]);
    {
        let new = two.new.lock();
        assert_eq!(new.count("PUT archive/copies/photos/small.txt"), 0);
        // Nothing was downloaded to compare the small one.
        assert_eq!(two.old.lock().count("GET photos/small.txt"), 0);
        let copy = new.object("archive/copies/photos/big.bin");
        assert!(copy.data == big);
        assert_eq!(copy.crc32, Some(crc32(&big)));
    }

    let second = two.run("copy", &[]);
    second.expect_code(0).expect_consistent();
    assert_eq!(second.count("copied"), 0);
    assert_eq!(manifest_for(&second, "big.bin")["matched_by"], "size+mtime");
    assert_eq!(
        manifest_for(&second, "small.txt")["matched_by"],
        "size+checksum"
    );
}

/// Damage on the way out of the old store is caught by what that store recorded,
/// damage on the way into the new one by the new store itself, and both are
/// retried. An object whose store recorded nothing about its content is the limit:
/// only reading both sides again finds the damage, and `--checksum` repairs it.
#[test]
fn damage_between_two_stores_is_caught_where_a_checksum_exists() {
    let two = TwoStores::new("s3-to-s3-damage");
    let data = Rng::new(73).bytes(300_000);
    let big = Rng::new(74).bytes(6 * MIB);
    {
        let mut old = two.old.lock();
        old.insert_with_crc32("photos/ours.bin", &data, &[]);
        old.insert_foreign("photos/theirs.bin", &data);
        old.insert_foreign_multipart("photos/big.bin", &big, 2);
        old.corrupt_get.insert("photos/ours.bin".into(), 1);
        old.corrupt_get.insert("photos/theirs.bin".into(), 1);
    }
    two.new
        .lock()
        .corrupt_incoming
        .insert("archive/copies/photos/big.bin".into(), 1);

    let up = two.run("copy", &[]);
    up.expect_code(0).expect_consistent();
    assert_eq!(up.count("retries"), 3);
    {
        let new = two.new.lock();
        assert_eq!(new.object("archive/copies/photos/ours.bin").data, data);
        assert_eq!(new.object("archive/copies/photos/theirs.bin").data, data);
        assert!(new.object("archive/copies/photos/big.bin").data == big);
    }

    // Nothing recorded, damaged on the way out: nothing can tell.
    {
        let mut old = two.old.lock();
        old.insert_foreign_multipart("photos/blind.bin", &big, 2);
        old.corrupt_get.insert("photos/blind.bin".into(), 1);
    }
    let blind = two.run("copy", &[]);
    blind.expect_code(0).expect_consistent();
    assert_eq!(
        manifest_for(&blind, "blind.bin")["source_check"],
        serde_json::Value::Null
    );
    assert!(
        two.new
            .lock()
            .object("archive/copies/photos/blind.bin")
            .data
            != big
    );

    // Reading both sides finds it, and a copy that compares content repairs it.
    let check = two.run("check", &["--s3-verify-download"]);
    check.expect_code(1);
    assert_eq!(check.summary()["differences"]["content_differs"], 1);
    let repair = two.run("copy", &["--checksum"]);
    repair.expect_code(0).expect_consistent();
    assert!(copied_paths(&repair).contains(&"blind.bin".to_string()));
    assert!(
        two.new
            .lock()
            .object("archive/copies/photos/blind.bin")
            .data
            == big
    );
    two.run("check", &["--s3-verify-download"]).expect_code(0);
}

/// Two stores, each at its own address and with its own keys, as when buckets have
/// been copied from one provider to another by some other tool. `check` has to talk
/// to each with that store's settings, and say whether the copy is all there.
#[test]
fn two_stores_with_their_own_keys_are_checked_against_each_other() {
    let two = TwoStores::new("s3-two-stores");
    let (old, new) = (&two.old, &two.new);

    // The same objects on both, the copy under a prefix named after the source
    // bucket, and with nothing recorded about either but the MD5 of each object.
    let big = Rng::new(61).bytes(300_000);
    let objects: [(&str, &[u8]); 4] = [
        ("a.txt", b"alpha"),
        ("dir/b.bin", &big),
        ("dir/sub/empty", b""),
        ("z", b"zed"),
    ];
    for (key, data) in objects {
        old.lock().insert_foreign(&format!("photos/{key}"), data);
        new.lock()
            .insert_foreign(&format!("archive/copies/photos/{key}"), data);
    }

    let check = |keys: [&str; 2], extra: &[&str]| two.run_with_keys(keys, "check", extra);
    let right = [OLD_KEY, NEW_KEY];

    // All there, by the recorded checksums, by size alone, and by reading both.
    for extra in [&[][..], &["--size-only"], &["--s3-verify-download"]] {
        let ok = check(right, extra);
        ok.expect_code(0);
        assert_eq!(ok.summary()["differences"]["missing"], 0, "{extra:?}");
        assert_eq!(ok.summary()["matched"], ok.summary()["source_entries"]);
    }
    // Each store was spoken to with its own key and for its own region, only.
    two.expect_each_store_asked_with_its_own_settings();
    // And nothing was written to either.
    for store in [old, new] {
        let st = store.lock();
        assert_eq!(st.count("PUT") + st.count("DELETE") + st.count("PART"), 0);
    }

    // An object that is not the same any more (but the same size), and one that
    // never arrived.
    new.lock()
        .insert_foreign("archive/copies/photos/a.txt", b"alphA");
    new.lock().objects.remove("archive/copies/photos/z");
    let bad = check(right, &[]);
    bad.expect_code(1);
    assert_eq!(bad.summary()["differences"]["content_differs"], 1);
    assert_eq!(bad.summary()["differences"]["missing"], 1);
    // By size alone only the missing one shows.
    let sizes = check(right, &["--size-only"]);
    sizes.expect_code(1);
    assert_eq!(sizes.summary()["differences"]["content_differs"], 0);
    assert_eq!(sizes.summary()["differences"]["missing"], 1);

    // The keys the wrong way round get nowhere.
    let swapped = check([NEW_KEY, OLD_KEY], &[]);
    assert_ne!(swapped.code, 0, "{}", swapped.stderr);
}

/// Half a pair of keys is a mistake in the environment, said before anything runs.
#[test]
fn a_key_without_its_secret_is_refused() {
    let sb = Sandbox::new("s3-half-keys");
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.args(["check", "s3://a", "s3://b", "--report-dir"])
        .arg(&report)
        .env("BRCLONE_SRC_S3_ACCESS_KEY_ID", "only-this")
        .env_remove("BRCLONE_SRC_S3_SECRET_ACCESS_KEY")
        .env("AWS_EC2_METADATA_DISABLED", "true");
    let out = Outcome::from(cmd, report);
    out.expect_code(2);
    assert!(
        out.stderr.contains("BRCLONE_SRC_S3_SECRET_ACCESS_KEY"),
        "{}",
        out.stderr
    );
}
