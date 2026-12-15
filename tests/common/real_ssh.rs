//! A throwaway OpenSSH server for tests: this user only, loopback only, one freshly
//! generated key, torn down when the test ends.
//!
//! Needs `sshd` and `ssh-keygen` installed and an OpenSSH client. The client is
//! `ssh` from PATH unless `BRCLONE_TEST_SSH` names another one. Where any of
//! that is missing the tests using this are skipped and say so; with
//! `BRCLONE_REQUIRE_REAL_SSH` set they fail instead.

use super::Sandbox;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub struct RealSsh {
    dir: PathBuf,
    server: Child,
    pub port: u16,
    pub user: String,
    /// The ssh client and the options that point it at this server's key and host
    /// key, for `--ssh-cmd`.
    pub ssh_cmd: String,
}

impl Drop for RealSsh {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

fn unavailable(why: &str) -> Option<RealSsh> {
    if std::env::var_os("BRCLONE_REQUIRE_REAL_SSH").is_some() {
        panic!("a real ssh server is required for this test run but: {why}");
    }
    eprintln!("skipped (no real ssh server): {why}");
    None
}

fn output_of(cmd: &mut Command) -> Option<String> {
    let out = cmd.stdin(Stdio::null()).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Run a command, giving up after `limit`.
fn finishes_ok(mut cmd: Command, limit: Duration) -> Result<(), String> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot run it: {e}"))?;
    let deadline = Instant::now() + limit;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let mut err = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    use std::io::Read;
                    let _ = pipe.read_to_string(&mut err);
                }
                return if status.success() {
                    Ok(())
                } else {
                    Err(format!("{status}: {}", err.trim()))
                };
            }
            Ok(None) if Instant::now() > deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("timed out".to_string());
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => return Err(e.to_string()),
        }
    }
}

impl RealSsh {
    /// Start a server whose files live in the test's sandbox. `None` when that is
    /// not possible on this machine.
    pub fn start(sb: &Sandbox) -> Option<RealSsh> {
        let Some(sshd) = [
            "/usr/sbin/sshd",
            "/usr/bin/sshd",
            "/sbin/sshd",
            "/usr/local/sbin/sshd",
        ]
        .iter()
        .map(Path::new)
        .find(|p| p.exists()) else {
            return unavailable("sshd is not installed");
        };
        let client = std::env::var("BRCLONE_TEST_SSH").unwrap_or_else(|_| "ssh".to_string());
        let Some(user) = output_of(Command::new("id").arg("-un")) else {
            return unavailable("cannot determine the user name");
        };

        let dir = sb.path("sshd");
        fs::create_dir_all(&dir).unwrap();
        for key in ["host_key", "client_key"] {
            let made = Command::new("ssh-keygen")
                .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                .arg(dir.join(key))
                .stdin(Stdio::null())
                .status();
            if !matches!(made, Ok(s) if s.success()) {
                return unavailable("ssh-keygen is not installed or failed");
            }
        }
        fs::copy(dir.join("client_key.pub"), dir.join("authorized_keys")).unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let d = dir.display();
        fs::write(
            dir.join("sshd_config"),
            format!(
                "Port {port}\nListenAddress 127.0.0.1\nHostKey {d}/host_key\n\
                 PidFile {d}/sshd.pid\nAuthorizedKeysFile {d}/authorized_keys\n\
                 PubkeyAuthentication yes\nPasswordAuthentication no\n\
                 KbdInteractiveAuthentication no\nUsePAM no\nStrictModes no\n\
                 AllowUsers {user}\nMaxStartups 100:30:200\nLogLevel VERBOSE\n\
                 SetEnv XDG_CACHE_HOME={d}/cache\n"
            ),
        )
        .unwrap();
        let host_pub = fs::read_to_string(dir.join("host_key.pub")).unwrap();
        let mut fields = host_pub.split_whitespace();
        let (kind, key) = (fields.next().unwrap(), fields.next().unwrap());
        fs::write(
            dir.join("known_hosts"),
            format!("[127.0.0.1]:{port} {kind} {key}\n"),
        )
        .unwrap();
        // Host key checking stays on: the client knows exactly this server's key.
        fs::write(
            dir.join("ssh_config"),
            format!(
                "Host brclone-test\n  HostName 127.0.0.1\n  Port {port}\n  User {user}\n\
                 Host *\n  IdentityFile {d}/client_key\n  IdentitiesOnly yes\n\
                 IdentityAgent none\n  UserKnownHostsFile {d}/known_hosts\n\
                 GlobalKnownHostsFile /dev/null\n  StrictHostKeyChecking yes\n\
                 BatchMode yes\n"
            ),
        )
        .unwrap();

        let log = fs::File::create(dir.join("sshd.log")).unwrap();
        let server = match Command::new(sshd)
            .args(["-D", "-e", "-f"])
            .arg(dir.join("sshd_config"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
        {
            Ok(child) => child,
            Err(e) => return unavailable(&format!("cannot start sshd: {e}")),
        };
        let ssh = RealSsh {
            ssh_cmd: format!("{client} -F {d}/ssh_config"),
            dir,
            server,
            port,
            user,
        };
        // Wait for the server by its own word, not by connecting: connections that
        // do not log in count against the source address on newer servers.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ssh.log().contains("Server listening") {
            if Instant::now() > deadline {
                let log = ssh.log();
                return unavailable(&format!("sshd did not start: {}", log.trim()));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let mut check = Command::new(&client);
        check
            .arg("-F")
            .arg(ssh.dir.join("ssh_config"))
            .args(["brclone-test", "true"]);
        if let Err(why) = finishes_ok(check, Duration::from_secs(20)) {
            return unavailable(&format!(
                "{client:?} cannot log in to the test server ({why}); set \
                 BRCLONE_TEST_SSH to an OpenSSH client"
            ));
        }
        Some(ssh)
    }

    /// The brclone cache directory of sessions on this server, which is where a
    /// helper gets installed. The server points them here, away from the real one.
    pub fn remote_cache(&self) -> PathBuf {
        self.dir.join("cache/brclone")
    }

    /// What the server has logged so far.
    pub fn log(&self) -> String {
        fs::read_to_string(self.dir.join("sshd.log")).unwrap_or_default()
    }

    /// How many logins the server has accepted.
    pub fn logins(&self) -> usize {
        self.log().matches("Accepted publickey").count()
    }

    /// `host:path` through the alias in the client configuration.
    pub fn remote(&self, path: &Path) -> String {
        format!("brclone-test:{}", path.display())
    }

    /// `ssh://user@host:port/path`, which makes brclone pass the port itself.
    pub fn url(&self, path: &Path) -> String {
        format!(
            "ssh://{}@127.0.0.1:{}{}",
            self.user,
            self.port,
            path.display()
        )
    }

    /// A client command that knows a different host key than the server's.
    pub fn ssh_cmd_with_wrong_host_key(&self) -> String {
        let wrong = self.dir.join("wrong_known_hosts");
        fs::write(
            &wrong,
            format!(
                "[127.0.0.1]:{} ssh-ed25519 \
                 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n",
                self.port
            ),
        )
        .unwrap();
        format!("{} -o UserKnownHostsFile={}", self.ssh_cmd, wrong.display())
    }
}
