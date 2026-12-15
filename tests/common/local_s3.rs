//! A throwaway S3 server for tests: versitygw (github.com/versity/versitygw), an S3
//! gateway written by other people that checks checksums the way AWS documents. It
//! runs in a container on the loopback interface, keeps its buckets as directories
//! of the test's own, takes one access key, and is removed when the test ends.
//!
//! Needs podman or docker able to run containers; the image is pulled on first use.
//! `BRCLONE_TEST_CONTAINER` names the engine (default: podman, else docker). Where
//! none works the tests using this are skipped and say so; with
//! `BRCLONE_REQUIRE_LOCAL_S3` set they fail instead.

use super::Sandbox;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const IMAGE: &str = "docker.io/versity/versitygw:v1.12.0";

pub struct LocalS3 {
    engine: String,
    name: String,
    pub endpoint: String,
    pub key: String,
    pub secret: String,
    /// The directory the buckets are kept in, one directory per bucket.
    pub root: PathBuf,
}

impl Drop for LocalS3 {
    fn drop(&mut self) {
        let _ = Command::new(&self.engine)
            .args(["rm", "-f", &self.name])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn unavailable(why: &str) -> Option<LocalS3> {
    if std::env::var_os("BRCLONE_REQUIRE_LOCAL_S3").is_some() {
        panic!("a local S3 server is required for this test run but: {why}");
    }
    eprintln!("skipped (no local S3 server): {why}");
    None
}

fn engine() -> Option<String> {
    if let Ok(e) = std::env::var("BRCLONE_TEST_CONTAINER") {
        return Some(e);
    }
    ["podman", "docker"]
        .into_iter()
        .find(|e| {
            Command::new(e)
                .arg("--version")
                .stdin(Stdio::null())
                .output()
                .is_ok_and(|o| o.status.success())
        })
        .map(str::to_string)
}

/// Whether something answers HTTP at `addr`. A rootless port forward accepts the
/// connection before the server inside listens, so connecting is not enough.
fn answers_http(addr: &str) -> bool {
    let Ok(mut conn) = TcpStream::connect(addr) else {
        return false;
    };
    let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
    if conn
        .write_all(b"GET / HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .is_err()
    {
        return false;
    }
    let mut head = [0u8; 8];
    conn.read_exact(&mut head).is_ok() && head.starts_with(b"HTTP/1.")
}

impl LocalS3 {
    /// Start a server that holds `buckets` (empty) and accepts only `key`.
    pub fn start(sb: &Sandbox, label: &str, key: &str, buckets: &[&str]) -> Option<LocalS3> {
        let Some(engine) = engine() else {
            return unavailable("neither podman nor docker is installed");
        };
        let root = sb.path(&format!("store-{label}"));
        for b in buckets {
            fs::create_dir_all(root.join(b)).unwrap();
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let name = format!("brclone-test-{}-{nanos}-{label}", std::process::id());
        let secret = format!("{key}-secret");
        let mut cmd = Command::new(&engine);
        cmd.args(["run", "-d", "--rm", "--name", &name])
            // Any free port on the loopback interface; asked for below.
            .args(["-p", "127.0.0.1::7070"])
            .arg("-v")
            .arg(format!("{}:/data:Z", root.display()));
        if engine.ends_with("docker") {
            // Rootful docker would leave files the test cannot remove.
            cmd.arg("--user")
                .arg(format!("{}:{}", unsafe { libc::getuid() }, unsafe {
                    libc::getgid()
                }));
        }
        cmd.arg(IMAGE)
            .args(["--access", key, "--secret", &secret, "--port", ":7070"])
            .args(["posix", "/data"]);
        let started = cmd.stdin(Stdio::null()).output();
        match started {
            Ok(o) if o.status.success() => {}
            Ok(o) => {
                return unavailable(&format!(
                    "{engine} could not start {IMAGE}: {}",
                    String::from_utf8_lossy(&o.stderr).trim()
                ));
            }
            Err(e) => return unavailable(&format!("cannot run {engine}: {e}")),
        }
        let mut server = LocalS3 {
            engine,
            name,
            endpoint: String::new(),
            key: key.to_string(),
            secret,
            root,
        };
        let port = Command::new(&server.engine)
            .args(["port", &server.name, "7070/tcp"])
            .stdin(Stdio::null())
            .output()
            .ok()
            .and_then(|o| {
                let text = String::from_utf8_lossy(&o.stdout).into_owned();
                text.lines()
                    .find_map(|l| l.trim().rsplit_once(':').map(|(_, p)| p.to_string()))
            })
            .and_then(|p| p.parse::<u16>().ok());
        let Some(port) = port else {
            return unavailable("the container's port could not be found");
        };
        let addr = format!("127.0.0.1:{port}");
        let deadline = Instant::now() + Duration::from_secs(30);
        while !answers_http(&addr) {
            if Instant::now() > deadline {
                let logs = Command::new(&server.engine)
                    .args(["logs", &server.name])
                    .output()
                    .map(|o| String::from_utf8_lossy(&o.stderr).into_owned())
                    .unwrap_or_default();
                return unavailable(&format!("versitygw did not answer within 30 s:\n{logs}"));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        server.endpoint = format!("http://{addr}");
        Some(server)
    }
}
