//! Shared helpers for the integration tests.
//!
//! Test data lives under `CARGO_TARGET_TMPDIR`, which is on the real disk; `/tmp` is
//! often a tmpfs, where syncing and dropping the page cache mean nothing.

#![allow(dead_code)]

pub mod fault;
pub mod local_s3;
pub mod mock_s3;
pub mod real_ssh;

use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// How every stand-in for the `ssh` program starts: skip the options brclone
/// passes before the host, each of which takes one argument, then the host itself.
/// What is left is the command for the "remote" shell.
pub const FAKE_SSH_HEAD: &str =
    "#!/bin/sh\nwhile [ \"${1#-}\" != \"$1\" ]; do shift 2; done\nshift\n";

pub fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_brclone"))
}

/// A program to offer as the remote helper (`BRCLONE_HELPER`): the brclone under
/// test without its debugging information, which makes it a tenth of the size to
/// send. It is not static, which does not matter when the "remote" host is this
/// machine. Falls back to the program as built where there is no `strip`.
pub fn helper_file() -> PathBuf {
    static FILE: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    FILE.get_or_init(|| {
        let out = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("brclone-helper-{}", std::process::id()));
        let stripped = Command::new("strip")
            .arg("-o")
            .arg(&out)
            .arg(bin())
            .stdin(Stdio::null())
            .status();
        match stripped {
            Ok(s) if s.success() => out,
            _ => bin(),
        }
    })
    .clone()
}

/// CRC-32 (IEEE) computed bit by bit. Deliberately not the crate the program uses,
/// so that a manifest checked against it is checked against something independent.
pub fn slow_crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (!(crc & 1)).wrapping_add(1);
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

/// A deterministic pseudo-random generator, so test trees are reproducible.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    pub fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        let mut v = Vec::with_capacity(len + 8);
        while v.len() < len {
            v.extend_from_slice(&self.next().to_le_bytes());
        }
        v.truncate(len);
        v
    }
}

/// A scratch directory for one test, removed when the test passes.
pub struct Sandbox {
    pub root: PathBuf,
    runs: std::cell::Cell<u32>,
}

impl Sandbox {
    pub fn new(name: &str) -> Sandbox {
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("brclone-{name}"));
        if root.exists() {
            make_removable(&root);
            fs::remove_dir_all(&root).unwrap();
        }
        fs::create_dir_all(root.join("src")).unwrap();
        Sandbox {
            root,
            runs: std::cell::Cell::new(0),
        }
    }

    pub fn src(&self) -> PathBuf {
        self.root.join("src")
    }

    pub fn dst(&self) -> PathBuf {
        self.root.join("dst")
    }

    pub fn path(&self, rel: &str) -> PathBuf {
        self.root.join(rel)
    }

    pub fn next_report(&self) -> PathBuf {
        let n = self.runs.get() + 1;
        self.runs.set(n);
        self.root.join(format!("report-{n}"))
    }

    /// Write a file under `src/`, creating parent directories.
    pub fn write(&self, rel: &str, data: &[u8]) -> PathBuf {
        let p = self.src().join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, data).unwrap();
        p
    }

    pub fn mkdir(&self, rel: &str) -> PathBuf {
        let p = self.src().join(rel);
        fs::create_dir_all(&p).unwrap();
        p
    }

    /// `brclone copy src dst` plus extra arguments.
    pub fn copy(&self, extra: &[&str]) -> Outcome {
        let report = self.next_report();
        let mut cmd = Command::new(bin());
        cmd.arg("copy")
            .arg(self.src())
            .arg(self.dst())
            .arg("--report-dir")
            .arg(&report)
            .args(extra);
        Outcome::from(cmd, report)
    }

    /// `brclone check src dst` plus extra arguments.
    pub fn check(&self, extra: &[&str]) -> Outcome {
        let report = self.next_report();
        let mut cmd = Command::new(bin());
        cmd.arg("check")
            .arg(self.src())
            .arg(self.dst())
            .arg("--report-dir")
            .arg(&report)
            .args(extra);
        Outcome::from(cmd, report)
    }

    /// Any brclone invocation; `--report-dir` is added.
    pub fn run(&self, args: &[&OsStr]) -> Outcome {
        let report = self.next_report();
        let mut cmd = Command::new(bin());
        cmd.args(args).arg("--report-dir").arg(&report);
        Outcome::from(cmd, report)
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            make_removable(&self.root);
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

/// Undo any permission games a test played so the tree can be deleted.
pub fn make_removable(root: &Path) {
    let Ok(md) = fs::symlink_metadata(root) else {
        return;
    };
    if md.is_dir() {
        let _ = fs::set_permissions(root, fs::Permissions::from_mode(0o700));
        if let Ok(rd) = fs::read_dir(root) {
            for e in rd.flatten() {
                make_removable(&e.path());
            }
        }
    }
}

pub struct Outcome {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
    pub report: PathBuf,
}

/// How long one run of brclone in a test may take before it counts as stuck:
/// `BRCLONE_TEST_RUN_LIMIT` seconds, 180 if that is not set.
fn run_limit() -> Duration {
    std::env::var("BRCLONE_TEST_RUN_LIMIT")
        .ok()
        .and_then(|s| s.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(180))
}

type Collected = Arc<Mutex<Vec<u8>>>;

/// Read a pipe to its end in the background, keeping what has arrived where it can
/// be looked at before the end comes.
fn collect(mut pipe: impl Read + Send + 'static) -> (Collected, JoinHandle<()>) {
    let buf = Collected::default();
    let into = buf.clone();
    let reader = std::thread::spawn(move || {
        let mut chunk = [0u8; 8192];
        while let Ok(n @ 1..) = pipe.read(&mut chunk) {
            into.lock().unwrap().extend_from_slice(&chunk[..n]);
        }
    });
    (buf, reader)
}

fn text(buf: &Collected) -> String {
    String::from_utf8_lossy(&buf.lock().unwrap()).into_owned()
}

impl Outcome {
    /// Run brclone to the end. A run that takes longer than [`run_limit`] is asked
    /// what it is waiting for (SIGUSR1), then killed with everything it started,
    /// and the test fails with its answer: a hang is a failure that says where,
    /// not a CI job that waits until it is cancelled.
    pub fn from(mut cmd: Command, report: PathBuf) -> Outcome {
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("BRCLONE_STRICT", "1")
            // A process group of its own, so that the "remote" processes it starts
            // can be stopped with it.
            .process_group(0)
            .spawn()
            .expect("failed to run brclone");
        let (stdout, stdout_reader) = collect(child.stdout.take().unwrap());
        let (stderr, stderr_reader) = collect(child.stderr.take().unwrap());
        let limit = run_limit();
        let started = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > limit {
                let pid = child.id() as libc::pid_t;
                // SAFETY: signals to a child process of this test and its group.
                unsafe { libc::kill(pid, libc::SIGUSR1) };
                std::thread::sleep(Duration::from_secs(3));
                unsafe { libc::kill(-pid, libc::SIGKILL) };
                let _ = child.wait();
                std::thread::sleep(Duration::from_millis(500));
                panic!(
                    "brclone did not finish within {} s and was killed (BRCLONE_TEST_RUN_LIMIT \
                     changes the limit)\ncommand: {cmd:?}\nstdout:\n{}\nstderr, ending with \
                     what every thread was doing:\n{}",
                    limit.as_secs(),
                    text(&stdout),
                    text(&stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        stdout_reader.join().unwrap();
        stderr_reader.join().unwrap();
        Outcome {
            code: status.code().unwrap_or(-1),
            stdout: text(&stdout),
            stderr: text(&stderr),
            report,
        }
    }

    pub fn summary(&self) -> Value {
        let text = fs::read_to_string(self.report.join("summary.json"))
            .unwrap_or_else(|e| panic!("no summary.json ({e}); stderr:\n{}", self.stderr));
        serde_json::from_str(&text).unwrap()
    }

    pub fn lines(&self, file: &str) -> Vec<Value> {
        let text = fs::read_to_string(self.report.join(file)).unwrap_or_default();
        text.lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    pub fn skipped(&self) -> Vec<Value> {
        self.lines("skipped.jsonl")
    }

    pub fn manifest(&self) -> Vec<Value> {
        self.lines("manifest.jsonl")
    }

    pub fn excluded(&self) -> Vec<Value> {
        self.lines("excluded.jsonl")
    }

    pub fn count(&self, key: &str) -> u64 {
        self.summary()["counts"][key]
            .as_u64()
            .unwrap_or_else(|| panic!("no count {key}"))
    }

    /// The skipped.jsonl entry for a path, which must exist.
    pub fn note_for(&self, path: &str) -> Value {
        self.skipped()
            .into_iter()
            .find(|v| v["path"] == path)
            .unwrap_or_else(|| {
                panic!(
                    "no skipped.jsonl entry for {path:?}; have {:?}\nstderr:\n{}",
                    self.skipped(),
                    self.stderr
                )
            })
    }

    pub fn expect_code(&self, code: i32) -> &Outcome {
        assert_eq!(
            self.code, code,
            "unexpected exit code\nstdout:\n{}\nstderr:\n{}",
            self.stdout, self.stderr
        );
        self
    }

    /// Every run must account for every entry it saw, whatever else happened.
    pub fn expect_consistent(&self) -> &Outcome {
        let s = self.summary();
        assert_eq!(
            s["problems"].as_array().map(|a| a.len()),
            Some(0),
            "accounting problems: {}",
            s["problems"]
        );
        let c = &s["counts"];
        let n = |k: &str| c[k].as_u64().unwrap();
        assert_eq!(
            n("seen"),
            n("copied") + n("up_to_date") + n("excluded") + n("skipped") + n("failed"),
            "seen != sum of outcomes: {c}"
        );
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    File {
        data: Vec<u8>,
        mode: u32,
        mtime: (i64, i64),
    },
    Dir {
        mode: u32,
        mtime: (i64, i64),
    },
    Symlink {
        target: Vec<u8>,
    },
    Other,
}

/// Everything below `root`, keyed by relative path bytes. Written with nothing but
/// std so it shares no code with the program under test.
pub fn snapshot(root: &Path) -> BTreeMap<Vec<u8>, Node> {
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<Vec<u8>, Node>) {
    for e in fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let p = e.path();
        let rel = p
            .strip_prefix(root)
            .unwrap()
            .as_os_str()
            .as_bytes()
            .to_vec();
        let md = fs::symlink_metadata(&p).unwrap();
        let ft = md.file_type();
        let mtime = (md.mtime(), md.mtime_nsec());
        let mode = md.mode() & 0o7777;
        if ft.is_symlink() {
            let target = fs::read_link(&p).unwrap().as_os_str().as_bytes().to_vec();
            out.insert(rel, Node::Symlink { target });
        } else if ft.is_dir() {
            out.insert(rel, Node::Dir { mode, mtime });
            walk(root, &p, out);
        } else if ft.is_file() {
            let data = fs::read(&p).unwrap();
            out.insert(rel, Node::File { data, mode, mtime });
        } else {
            out.insert(rel, Node::Other);
        }
    }
}

fn show(path: &[u8]) -> String {
    String::from_utf8_lossy(path).into_owned()
}

/// Assert that `dst` holds exactly what `src` holds, except for source paths in
/// `missing` (and anything below them), which must be absent from `dst`.
pub fn assert_same_tree(src: &Path, dst: &Path, missing: &[&str]) {
    let s = snapshot(src);
    let d = snapshot(dst);
    let is_missing = |path: &[u8]| {
        missing.iter().any(|m| {
            let m = m.as_bytes();
            path == m || (path.starts_with(m) && path.get(m.len()) == Some(&b'/'))
        })
    };
    let mut problems = Vec::new();
    for (path, node) in &s {
        if is_missing(path) {
            if d.contains_key(path) {
                problems.push(format!("{}: should not be at the destination", show(path)));
            }
            continue;
        }
        match d.get(path) {
            None => problems.push(format!("{}: missing at the destination", show(path))),
            Some(other) if other != node => {
                let detail = match (node, other) {
                    (Node::File { data: a, .. }, Node::File { data: b, .. }) if a != b => {
                        format!("content differs ({} vs {} bytes)", a.len(), b.len())
                    }
                    (a, b) => format!("{a:?} vs {b:?}")
                        .chars()
                        .take(300)
                        .collect::<String>(),
                };
                problems.push(format!("{}: {detail}", show(path)));
            }
            Some(_) => {}
        }
    }
    for path in d.keys() {
        if !s.contains_key(path) {
            problems.push(format!("{}: only at the destination", show(path)));
        }
    }
    assert!(
        problems.is_empty(),
        "trees differ:\n  {}",
        problems.join("\n  ")
    );
}

/// Assert that every regular file and symlink below `src` is at `dst` with the same
/// content, mode and mtime, and that `dst` has no files `src` lacks. Directory
/// metadata is ignored: an object store keeps none, so a tree that went through
/// one comes back with new directories.
pub fn assert_same_files(src: &Path, dst: &Path) {
    let keep = |m: BTreeMap<Vec<u8>, Node>| -> BTreeMap<Vec<u8>, Node> {
        m.into_iter()
            .filter(|(_, n)| !matches!(n, Node::Dir { .. }))
            .collect()
    };
    let s = keep(snapshot(src));
    let d = keep(snapshot(dst));
    let mut problems = Vec::new();
    for (path, node) in &s {
        match d.get(path) {
            None => problems.push(format!("{}: missing", show(path))),
            Some(other) if other != node => problems.push(format!("{}: differs", show(path))),
            Some(_) => {}
        }
    }
    for path in d.keys() {
        if !s.contains_key(path) {
            problems.push(format!("{}: only at the destination", show(path)));
        }
    }
    assert!(
        problems.is_empty(),
        "files differ:\n  {}",
        problems.join("\n  ")
    );
}

/// No temporary file of ours may be left anywhere below `root`.
pub fn temp_files(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    fn rec(dir: &Path, found: &mut Vec<PathBuf>) {
        let Ok(rd) = fs::read_dir(dir) else { return };
        for e in rd.flatten() {
            let p = e.path();
            let name = e.file_name();
            let name = name.as_bytes();
            if name.starts_with(b".brclone-") && name.ends_with(b".tmp") {
                found.push(p.clone());
            }
            if e.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                rec(&p, found);
            }
        }
    }
    rec(root, &mut found);
    found
}

pub fn set_mtime(path: &Path, sec: i64, nsec: u32) {
    brclone::platform::set_mtime_path(path, sec, nsec).unwrap();
}

pub fn is_root() -> bool {
    // SAFETY: geteuid has no failure mode.
    unsafe { libc::geteuid() == 0 }
}

/// Whether the filesystem `dir` is on accepts names that are not valid UTF-8.
/// Linux filesystems take any bytes; APFS on macOS refuses these.
pub fn raw_names_ok(dir: &Path) -> bool {
    let probe = dir.join(OsStr::from_bytes(b"\xff\xfe-name-probe"));
    match fs::write(&probe, b"") {
        Ok(()) => {
            fs::remove_file(&probe).unwrap();
            true
        }
        Err(_) => false,
    }
}

/// Build a reproducible random tree under `root`: nested directories, files from
/// empty to a few hundred KiB, symlinks, odd names.
pub fn random_tree(root: &Path, seed: u64, entries: usize) {
    let mut rng = Rng::new(seed);
    let mut dirs = vec![root.to_path_buf()];
    fs::create_dir_all(root).unwrap();
    let odd_names: [&[u8]; 6] = [
        b"sp ace",
        b"uni\xc3\xa9",
        // Not UTF-8, where the filesystem allows that.
        if raw_names_ok(root) {
            b"bad\xff\xfe"
        } else {
            b"bad-but-text"
        },
        b"new\nline",
        b"-dash",
        b"quote'\"",
    ];
    for i in 0..entries {
        let parent = dirs[rng.below(dirs.len() as u64) as usize].clone();
        let name: Vec<u8> = if rng.below(10) == 0 {
            let mut n = odd_names[rng.below(odd_names.len() as u64) as usize].to_vec();
            n.extend_from_slice(format!("{i}").as_bytes());
            n
        } else {
            format!("e{i}").into_bytes()
        };
        let path = parent.join(OsStr::from_bytes(&name));
        match rng.below(10) {
            0 | 1 => {
                fs::create_dir(&path).unwrap();
                dirs.push(path);
            }
            2 => {
                let target = format!("e{}", rng.below(entries as u64));
                std::os::unix::fs::symlink(target, &path).unwrap();
            }
            _ => {
                let size = match rng.below(20) {
                    0 => 0,
                    1 => 1,
                    2 => (1 << 20) + rng.below(3) as usize - 1,
                    3 => rng.below(400_000) as usize,
                    _ => rng.below(20_000) as usize,
                };
                fs::write(&path, rng.bytes(size)).unwrap();
                let mode = [0o644, 0o600, 0o755, 0o444][rng.below(4) as usize];
                fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
                set_mtime(
                    &path,
                    1_500_000_000 + rng.below(200_000_000) as i64,
                    rng.below(1_000_000_000) as u32,
                );
            }
        }
    }
}

/// How many files have been published in `dir`: entries under their final names,
/// not the temporary files a copy in progress keeps next to them.
pub fn published_files(dir: &Path) -> usize {
    let Ok(rd) = fs::read_dir(dir) else { return 0 };
    rd.flatten()
        .filter(|e| !e.file_name().as_bytes().starts_with(b".brclone-"))
        .count()
}

/// Start `cmd` (a copy into `dst`), wait until it has published a few files under
/// `dst/watch`, send it SIGINT, and return its exit code.
pub fn interrupt_when_under_way(mut cmd: Command, dst: &Path, watch: &str) -> Option<i32> {
    use std::time::{Duration, Instant};
    let mut child = cmd
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let published = published_files(&dst.join(watch));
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
    child.wait().unwrap().code()
}

/// Every regular file below `dst` must be a complete copy of the file of the same
/// name below `src`. Returns how many there are.
pub fn assert_only_complete_files(src: &Path, dst: &Path) -> usize {
    let s = snapshot(src);
    let mut complete = 0;
    for (path, node) in snapshot(dst) {
        if let Node::File { data, .. } = &node {
            match s.get(&path) {
                Some(Node::File { data: want, .. }) => {
                    assert!(data == want, "{} is partial or wrong", show(&path))
                }
                other => panic!("{} has no source file: {other:?}", show(&path)),
            }
            complete += 1;
        }
    }
    complete
}

/// Extended attributes, for the tests of `--xattrs`. Linux only, like the feature.
#[cfg(target_os = "linux")]
pub mod xattr {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    fn c(path: &Path) -> CString {
        CString::new(path.as_os_str().as_bytes()).unwrap()
    }

    /// Set one attribute of `path` itself. `Err` carries the error number.
    pub fn set(path: &Path, name: &str, value: &[u8]) -> Result<(), i32> {
        let (p, n) = (c(path), CString::new(name).unwrap());
        // SAFETY: valid C strings and a buffer of the length passed.
        let ret = unsafe {
            libc::lsetxattr(
                p.as_ptr(),
                n.as_ptr(),
                value.as_ptr().cast(),
                value.len(),
                0,
            )
        };
        if ret == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
        }
    }

    pub fn remove(path: &Path, name: &str) {
        let (p, n) = (c(path), CString::new(name).unwrap());
        // SAFETY: valid C strings.
        assert_eq!(unsafe { libc::lremovexattr(p.as_ptr(), n.as_ptr()) }, 0);
    }

    /// The attributes of `path` itself that are a file's own and not the system's
    /// label for it, sorted by name. (On a system with SELinux every file has a
    /// `security.selinux` attribute, which is not copied and not looked at here.)
    pub fn all(path: &Path) -> Attrs {
        let p = c(path);
        let mut names = vec![0u8; 64 * 1024];
        // SAFETY: a live buffer of the size passed.
        let got = unsafe { libc::llistxattr(p.as_ptr(), names.as_mut_ptr().cast(), names.len()) };
        if got <= 0 {
            return Vec::new();
        }
        names.truncate(got as usize);
        let mut out = Vec::new();
        for name in names.split(|&b| b == 0).filter(|n| !n.is_empty()) {
            if !(name.starts_with(b"user.") || name.starts_with(b"system.posix_acl_")) {
                continue;
            }
            let n = CString::new(name).unwrap();
            let mut value = vec![0u8; 64 * 1024];
            // SAFETY: as above.
            let got = unsafe {
                libc::lgetxattr(
                    p.as_ptr(),
                    n.as_ptr(),
                    value.as_mut_ptr().cast(),
                    value.len(),
                )
            };
            if got >= 0 {
                value.truncate(got as usize);
                out.push((String::from_utf8_lossy(name).into_owned(), value));
            }
        }
        out.sort();
        out
    }

    /// A POSIX ACL in the form the kernel keeps it in an attribute: a version, then
    /// an entry per line of the ACL, each a tag, permission bits and an id.
    pub fn acl(entries: &[(u16, u16, u32)]) -> Vec<u8> {
        let mut blob = 2u32.to_le_bytes().to_vec();
        for (tag, perm, id) in entries {
            blob.extend_from_slice(&tag.to_le_bytes());
            blob.extend_from_slice(&perm.to_le_bytes());
            blob.extend_from_slice(&id.to_le_bytes());
        }
        blob
    }

    pub const USER_OBJ: u16 = 0x01;
    pub const USER: u16 = 0x02;
    pub const GROUP_OBJ: u16 = 0x04;
    pub const GROUP: u16 = 0x08;
    pub const MASK: u16 = 0x10;
    pub const OTHER: u16 = 0x20;
    /// The id of an entry that names nobody in particular.
    pub const NO_ID: u32 = u32::MAX;

    /// The attributes of one entry: names and values.
    pub type Attrs = Vec<(String, Vec<u8>)>;

    /// Every entry under `root`, with its mode and attributes: what two trees must
    /// agree on to have the same metadata beyond what `assert_same_tree` looks at.
    pub fn tree(root: &Path) -> Vec<(String, u32, Attrs)> {
        use std::os::unix::fs::MetadataExt;
        let mut out = Vec::new();
        let mut todo = vec![root.to_path_buf()];
        while let Some(dir) = todo.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                let md = std::fs::symlink_metadata(&path).unwrap();
                out.push((
                    path.strip_prefix(root).unwrap().display().to_string(),
                    md.mode() & 0o7777,
                    all(&path),
                ));
                if md.is_dir() {
                    todo.push(path);
                }
            }
        }
        out.sort();
        out
    }
}
