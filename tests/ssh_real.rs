//! brclone over a real ssh session: a real OpenSSH client logging in to a real
//! `sshd` (started for the test, on the loopback interface) with public-key
//! authentication and host key checking.
//!
//! See `common/real_ssh.rs` for what this needs and when it is skipped.

mod common;

use common::real_ssh::RealSsh;
use common::{
    Outcome, Rng, Sandbox, assert_only_complete_files, assert_same_tree, bin, helper_file,
    interrupt_when_under_way, random_tree, temp_files,
};
use std::fs;
use std::os::unix::fs::{MetadataExt, symlink};
use std::process::Command;

fn command(
    sb: &Sandbox,
    ssh_cmd: &str,
    sub: &str,
    src: &str,
    dst: &str,
) -> (Command, std::path::PathBuf) {
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg(sub)
        .arg(src)
        .arg(dst)
        .arg("--ssh-cmd")
        .arg(ssh_cmd)
        .arg("--remote-bin")
        .arg(bin())
        .arg("--report-dir")
        .arg(&report);
    (cmd, report)
}

fn run(sb: &Sandbox, ssh: &RealSsh, sub: &str, src: &str, dst: &str, extra: &[&str]) -> Outcome {
    let (mut cmd, report) = command(sb, &ssh.ssh_cmd, sub, src, dst);
    cmd.args(extra);
    Outcome::from(cmd, report)
}

#[test]
fn a_tree_goes_through_a_real_ssh_server_and_comes_back_identical() {
    let sb = Sandbox::new("realssh-roundtrip");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    random_tree(&sb.src(), 41, 300);
    sb.write("big.bin", &Rng::new(6).bytes(20 << 20));
    let src = sb.src();
    let src_s = src.to_str().unwrap();
    let far = sb.path("far");
    let back = sb.path("back");

    // Up, addressed as ssh://user@host:port/path so the port is passed explicitly.
    let up = run(&sb, &ssh, "copy", src_s, &ssh.url(&far), &[]);
    up.expect_code(0).expect_consistent();
    assert_same_tree(&src, &far, &[]);
    assert!(temp_files(&far).is_empty());
    let big = |o: &Outcome| {
        o.manifest()
            .into_iter()
            .find(|l| l["path"] == "big.bin")
            .unwrap()
    };
    assert_eq!(big(&up)["verify"], "media-readback");
    // Real logins, and more than one connection at work.
    assert!(
        ssh.logins() >= 2,
        "only {} logins:\n{}",
        ssh.logins(),
        ssh.log()
    );

    // Down, addressed as host:path through the client configuration.
    let down = run(
        &sb,
        &ssh,
        "copy",
        &ssh.remote(&far),
        back.to_str().unwrap(),
        &[],
    );
    down.expect_code(0).expect_consistent();
    assert_same_tree(&src, &back, &[]);
    assert_eq!(big(&down)["source_check"], "ssh-stream");

    let again = run(&sb, &ssh, "copy", src_s, &ssh.remote(&far), &[]);
    again.expect_code(0);
    assert_eq!(again.count("copied"), 0);
    run(&sb, &ssh, "check", src_s, &ssh.remote(&far), &[]).expect_code(0);
    // Remote to remote, both ends over ssh.
    run(&sb, &ssh, "check", &ssh.url(&far), &ssh.remote(&back), &[]).expect_code(0);
}

#[test]
fn many_parallel_connections_to_a_real_server() {
    let sb = Sandbox::new("realssh-parallel");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    let mut rng = Rng::new(9);
    for i in 0..400 {
        sb.write(&format!("flat/f{i:03}"), &rng.bytes(2000));
    }
    let far = sb.path("far");
    let out = run(
        &sb,
        &ssh,
        "copy",
        sb.src().to_str().unwrap(),
        &ssh.remote(&far),
        &["--transfers", "16", "--ssh-connections", "8"],
    );
    out.expect_code(0).expect_consistent();
    assert_same_tree(&sb.src(), &far, &[]);
    assert!(ssh.logins() >= 4, "{} logins", ssh.logins());
}

#[test]
fn damage_on_the_remote_disk_is_found_by_check() {
    let sb = Sandbox::new("realssh-check");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    sb.write("ok.txt", b"ok");
    let victim = sb.write("victim.bin", &Rng::new(4).bytes(500_000));
    let far = sb.path("far");
    let src_s = sb.src();
    let src_s = src_s.to_str().unwrap();
    run(&sb, &ssh, "copy", src_s, &ssh.remote(&far), &[]).expect_code(0);
    run(&sb, &ssh, "check", src_s, &ssh.remote(&far), &[]).expect_code(0);

    // One bit, same size, same mtime.
    let remote_file = far.join("victim.bin");
    let md = fs::metadata(&remote_file).unwrap();
    let mut data = fs::read(&remote_file).unwrap();
    data[250_000] ^= 1;
    fs::write(&remote_file, data).unwrap();
    common::set_mtime(&remote_file, md.mtime(), md.mtime_nsec() as u32);

    let check = run(&sb, &ssh, "check", src_s, &ssh.remote(&far), &[]);
    check.expect_code(1);
    assert_eq!(check.summary()["differences"]["content_differs"], 1);

    let repair = run(&sb, &ssh, "copy", src_s, &ssh.remote(&far), &["--checksum"]);
    repair.expect_code(0).expect_consistent();
    assert_eq!(repair.count("files_copied"), 1);
    assert_eq!(fs::read(&remote_file).unwrap(), fs::read(&victim).unwrap());
}

#[test]
fn ssh_failures_are_told_apart() {
    let sb = Sandbox::new("realssh-failures");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    sb.write("a.txt", b"a");
    let far = sb.path("far");
    let src = sb.src();

    // brclone is not where --remote-bin says.
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.arg("copy")
        .arg(&src)
        .arg(ssh.remote(&far))
        .arg("--ssh-cmd")
        .arg(&ssh.ssh_cmd)
        .args(["--remote-bin", "/no/such/brclone"])
        .arg("--report-dir")
        .arg(&report);
    let out = Outcome::from(cmd, report);
    out.expect_code(2);
    assert!(
        out.stderr.contains("could not be started there"),
        "{}",
        out.stderr
    );
    assert!(out.stderr.contains("--remote-bin"), "{}", out.stderr);

    // The server is not the one the client knows: ssh refuses, nothing is sent.
    let (cmd, report) = command(
        &sb,
        &ssh.ssh_cmd_with_wrong_host_key(),
        "copy",
        src.to_str().unwrap(),
        &ssh.remote(&far),
    );
    let out = Outcome::from(cmd, report);
    out.expect_code(2);
    assert!(
        out.stderr.contains("could not connect or log in"),
        "{}",
        out.stderr
    );
    assert!(
        out.stderr.contains("Host key verification failed"),
        "{}",
        out.stderr
    );
    assert!(!far.exists());
}

#[test]
fn an_interrupted_upload_over_real_ssh_leaves_the_remote_clean() {
    let sb = Sandbox::new("realssh-sigint");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    let mut rng = Rng::new(42);
    for i in 0..600 {
        sb.write(&format!("d{}/f{i:04}.bin", i % 8), &rng.bytes(256 * 1024));
    }
    let far = sb.path("far");
    let (mut cmd, _) = command(
        &sb,
        &ssh.ssh_cmd,
        "copy",
        sb.src().to_str().unwrap(),
        &ssh.remote(&far),
    );
    cmd.args(["--transfers", "2", "-q"]);
    assert_eq!(interrupt_when_under_way(cmd, &far, "d0"), Some(130));

    assert!(
        temp_files(&far).is_empty(),
        "temporary files were left on the remote: {:?}",
        temp_files(&far)
    );
    let complete = assert_only_complete_files(&sb.src(), &far);
    assert!(complete > 0 && complete <= 600, "{complete} files");

    let resumed = run(
        &sb,
        &ssh,
        "copy",
        sb.src().to_str().unwrap(),
        &ssh.remote(&far),
        &[],
    );
    resumed.expect_code(0).expect_consistent();
    assert!(resumed.count("up_to_date") > 0);
    assert_same_tree(&sb.src(), &far, &[]);
}

#[test]
fn links_over_real_ssh() {
    let sb = Sandbox::new("realssh-links");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    sb.write("d/file.txt", b"inside d");
    sb.write("real.txt", b"real");
    symlink("real.txt", sb.src().join("link")).unwrap();
    symlink("/nonexistent", sb.src().join("dangling")).unwrap();
    let src = sb.src();
    let src_s = src.to_str().unwrap();

    // As links.
    let far = sb.path("far");
    run(&sb, &ssh, "copy", src_s, &ssh.remote(&far), &[])
        .expect_code(0)
        .expect_consistent();
    assert_same_tree(&src, &far, &[]);

    // Followed at the source; a symlinked directory at the remote destination is
    // still not written through.
    let far2 = sb.path("far2");
    let elsewhere = sb.path("elsewhere");
    fs::create_dir_all(&far2).unwrap();
    fs::create_dir_all(&elsewhere).unwrap();
    symlink(&elsewhere, far2.join("d")).unwrap();
    let out = run(
        &sb,
        &ssh,
        "copy",
        src_s,
        &ssh.remote(&far2),
        &["--copy-links"],
    );
    out.expect_code(1).expect_consistent();
    assert_eq!(out.note_for("d")["reason"], "type_conflict");
    assert_eq!(out.note_for("dangling")["reason"], "dangling_symlink");
    assert_eq!(fs::read_dir(&elsewhere).unwrap().count(), 0);
    assert!(fs::symlink_metadata(far2.join("link")).unwrap().is_file());
    assert_eq!(fs::read(far2.join("link")).unwrap(), b"real");
}

#[test]
fn the_helper_installs_itself_through_a_real_ssh_server() {
    let sb = Sandbox::new("realssh-helper");
    let Some(ssh) = RealSsh::start(&sb) else {
        return;
    };
    random_tree(&sb.src(), 43, 150);
    let src = sb.src();
    let far = sb.path("far");
    // No --remote-bin: brclone has to get itself onto the other side.
    let unaided = |sub: &str, from: &str, to: &str| {
        let report = sb.next_report();
        let mut cmd = Command::new(bin());
        cmd.arg(sub)
            .arg(from)
            .arg(to)
            .arg("--ssh-cmd")
            .arg(&ssh.ssh_cmd)
            .arg("--report-dir")
            .arg(&report)
            .env("BRCLONE_HELPER", helper_file());
        Outcome::from(cmd, report)
    };

    let up = unaided("copy", src.to_str().unwrap(), &ssh.url(&far));
    up.expect_code(0).expect_consistent();
    assert!(
        up.stderr.contains("installed the brclone helper"),
        "{}",
        up.stderr
    );
    assert_same_tree(&src, &far, &[]);
    let installed: Vec<_> = fs::read_dir(ssh.remote_cache())
        .expect("the server's cache directory")
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(installed.len(), 1, "{installed:?}");
    assert_eq!(
        fs::read(&installed[0]).unwrap(),
        fs::read(helper_file()).unwrap()
    );

    // Once is enough: the next run sends nothing and still works.
    let check = unaided("check", &ssh.remote(&far), src.to_str().unwrap());
    check.expect_code(0);
    assert!(!check.stderr.contains("installed"), "{}", check.stderr);
}
