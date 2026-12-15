//! A remote directory reached over ssh.
//!
//! Each connection is an `ssh host brclone serve` process speaking the protocol
//! in `proto.rs`. Parallelism comes from a small pool of connections, which is also
//! what lets a transfer use more than one ssh cipher stream.
//!
//! The brclone that runs on the other side is normally a helper this build
//! carries (`helper.rs`): a program for the remote host's platform that needs
//! nothing from that host, installed under `~/.cache/brclone` there the first time
//! it is needed. That keeps both ends on exactly the same version and asks nothing
//! of the host but a shell. `--remote-bin` names an installed brclone to run
//! instead.

use super::local::LocalOpts;
use super::{
    Backend, Caps, Committed, LinkSpec, Listing, MTime, Meta, Pending, ReadBatch, ReadEnd,
    ReadStream, SetMeta, WriteStream, random_u32, temp_name,
};
use crate::activity;
use crate::error::{ErrKind, Error, Result};
use crate::hash::{Digest, Hasher, Hashes};
use crate::helper::Helper;
use crate::proto::{
    Frame, Greeting, PROTO_VERSION, Request, Response, await_greeting, read_frame, write_data,
    write_msg,
};
use crate::relpath::RelPath;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufReader, BufWriter, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct SshCfg {
    /// The ssh program and its options, split on whitespace.
    pub ssh_cmd: String,
    /// A brclone installed on the remote host, to run instead of the helper.
    pub remote_bin: Option<String>,
    /// `host` or `user@host`.
    pub host: String,
    pub port: Option<u16>,
    /// Remote directory; relative paths are relative to the remote home.
    pub root: String,
    pub max_conns: usize,
    /// Seconds between the keepalives ssh is asked to send, or zero to leave that
    /// to ssh and its configuration.
    pub keepalive: u32,
    /// How the remote end should behave as a local backend.
    pub local: LocalOpts,
}

/// How many keepalives may go unanswered before ssh gives the connection up.
const KEEPALIVES_MISSED: u32 = 4;

/// After the connection to a host that was reachable is lost: how many seconds to
/// pause before each further attempt to connect again. When they are used up the
/// host counts as gone for the rest of the run.
const RECONNECT_PAUSES: [u64; 5] = [1, 2, 4, 8, 15];

/// How many times a request that is safe to repeat is sent, each time on another
/// connection, when the connection (not the request) fails.
const CONNECTION_ATTEMPTS: usize = 3;

/// Files up to this size are sent whole, in one request, without waiting.
const PUT_MAX: usize = 256 * 1024;

/// How many replies a connection may owe before the sender stops to wait for them.
/// Replies are normally picked up as they arrive, without waiting; this is the
/// limit for when the remote end falls behind. The remote end keeps each reply to
/// a `Put` under 256 bytes, so this many unread ones always fit in the pipe between
/// ssh and us, and neither side can end up waiting on the other to read.
const PUT_WINDOW: usize = 200;

/// A connection's buffered `Put`s are sent on once there are this many of them or
/// this many bytes.
const PUT_FLUSH_FILES: usize = 16;
const PUT_FLUSH_BYTES: usize = 128 * 1024;

/// Directories or links per `FinishDirs` or `SymlinkMany` request.
const META_CHUNK: usize = 512;

/// How many directories one `ListMany` asks for.
const LIST_BATCH: usize = 128;

/// Listings are not fetched ahead while this many entries wait to be collected.
const LIST_AHEAD_MAX: usize = 200_000;

/// Quote a string for the remote shell, which is what ssh hands the command to.
fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

const IO_BUF: usize = 1 << 20;

/// The exit code of a process that is expected to be on its way out. Gives up after
/// a moment rather than wait on one that is not.
fn exit_code_soon(child: &mut Child) -> Option<i32> {
    for _ in 0..40 {
        if let Ok(Some(status)) = child.try_wait() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

fn flush_err(e: std::io::Error) -> Error {
    Error::remote(format!("connection write failed: {e}"))
}

/// What a connection runs on the remote host.
#[derive(Debug, Clone)]
struct Launch {
    /// The command line handed to the remote shell.
    command: String,
    /// What messages call the program it starts.
    program: String,
    /// What to tell the user to do when it cannot be started. Empty or starting
    /// with a full stop, to follow the description of what went wrong.
    advice: &'static str,
}

/// The directory helpers are installed in, in words the remote shell expands.
const HELPER_DIR: &str = "${XDG_CACHE_HOME:-$HOME/.cache}/brclone";

impl Launch {
    /// A brclone the user says is installed on the remote host.
    fn named(bin: &str) -> Launch {
        Launch {
            command: format!("{} serve", shell_quote(bin)),
            program: format!("{bin:?}"),
            advice: ". --remote-bin sets its path",
        }
    }

    /// Whatever `brclone` is on the remote `PATH`. Looking before running keeps
    /// the remote shell's "command not found" off the screen when this is only one
    /// of the things tried.
    fn on_path() -> Launch {
        Launch {
            command: remote_sh(
                "if command -v brclone >/dev/null 2>&1; then exec brclone serve; fi; \
                 echo; echo brclone-not-installed",
            ),
            program: "brclone".to_string(),
            advice: ". Install brclone on that host; --remote-bin sets its path if it is \
                     not on the PATH",
        }
    }

    /// The helper for whatever platform the host turns out to be, where
    /// `install_helper` puts it. A host that has no helper yet answers with its
    /// platform, which is what says which one to send.
    fn helpers(helpers: &[Helper]) -> Launch {
        let mut script = String::from("p=\"$(uname -sm)\"; case \"$p\" in ");
        for h in helpers {
            script.push_str(&format!("\"{}\") i={} ;; ", h.platform, h.id));
        }
        script.push_str(&format!(
            "*) i= ;; esac; h=\"{HELPER_DIR}/helper-$i\"; \
             if [ -n \"$i\" ] && [ -x \"$h\" ]; then exec \"$h\" serve; fi; \
             echo; echo \"brclone-not-installed $p\""
        ));
        Launch {
            command: remote_sh(&script),
            program: "the brclone helper".to_string(),
            advice: ", though it was when this run started",
        }
    }
}

/// A script for the remote host, as a command its login shell will hand to `sh`
/// whatever that login shell is. The script must not contain a single quote.
fn remote_sh(script: &str) -> String {
    debug_assert!(!script.contains('\''));
    format!("sh -c {}", shell_quote(script))
}

/// The ssh command that runs `remote` on the configured host, with both ends of
/// its conversation piped to this process.
fn ssh_command(cfg: &SshCfg, remote: &str) -> Result<(Command, String)> {
    let mut words = cfg.ssh_cmd.split_whitespace();
    let program = words
        .next()
        .ok_or_else(|| Error::other("the ssh command is empty"))?;
    let mut cmd = Command::new(program);
    cmd.args(words);
    // A connection that something on the way has silently dropped looks alive
    // until it is written to, and then hangs for as long as TCP keeps trying,
    // which is a quarter of an hour or more. Keepalives stop idle connections
    // from being dropped in the first place, and make ssh give a dead one up
    // within about a minute. ssh takes the first value it is given for an option,
    // so anything the user put in the ssh command wins over these.
    if cfg.keepalive > 0 {
        cmd.arg("-o")
            .arg(format!("ServerAliveInterval={}", cfg.keepalive));
        cmd.arg("-o")
            .arg(format!("ServerAliveCountMax={KEEPALIVES_MISSED}"));
    }
    if let Some(port) = cfg.port {
        cmd.arg("-p").arg(port.to_string());
    }
    cmd.arg(&cfg.host);
    cmd.arg(remote);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    // Ctrl-C reaches the whole foreground process group. If ssh died with it, the
    // cleanup this process does on interrupt (abort writes, discard unverified
    // files) could not reach the remote end. ssh honours an inherited "ignore".
    // The same goes for Ctrl-\, which here asks what the run is doing and must not
    // cost it its connections.
    // SAFETY: signal() is async-signal-safe and the closure touches nothing else.
    unsafe {
        cmd.pre_exec(|| {
            libc::signal(libc::SIGINT, libc::SIG_IGN);
            libc::signal(libc::SIGQUIT, libc::SIG_IGN);
            Ok(())
        });
    }
    Ok((cmd, program.to_string()))
}

/// How an attempt to start the remote end went, short of an error.
enum Started {
    Conn(Conn),
    /// The program that was looked for is not on that host. With the host's
    /// platform, if the remote command reported it.
    NotInstalled(Option<String>),
    /// The remote shell found the program and could not run it, or was given a
    /// path that does not exist. The text says which, without the host name.
    Refused(String),
    /// ssh could not connect or log in. The text is the whole message.
    Unreachable(String),
}

/// Whether the helper is now on the remote host; if not, why, as the end of a
/// sentence about that host.
enum Installed {
    Yes,
    No(String),
}

/// Send a helper to the remote host and put it where `Launch::helpers` looks.
///
/// The file is written under another name, its size is checked, and it is renamed
/// into place, so a transfer that is cut short never leaves a helper that looks
/// installed. Nothing is written when the host is a different kind of machine.
fn install_helper(cfg: &SshCfg, helper: &Helper) -> Result<Installed> {
    let script = format!(
        "umask 077; p=\"$(uname -sm)\"; \
         case \"$p\" in \"{platform}\") ;; \
         *) echo; echo \"brclone-helper-unsupported $p\"; exit 0 ;; esac; \
         d=\"{HELPER_DIR}\"; h=\"$d/helper-{id}\"; t=\"$d/.helper-{id}.$$\"; \
         if mkdir -p \"$d\" && cat > \"$t\" \
         && [ \"$(wc -c < \"$t\" | tr -d \"[:space:]\")\" -eq {size} ] \
         && chmod 700 \"$t\" && mv -f \"$t\" \"$h\"; \
         then echo; echo brclone-helper-installed; exit 0; fi; \
         rm -f \"$t\"; exit 1",
        platform = helper.platform,
        id = helper.id,
        size = helper.bytes.len(),
    );
    let (mut cmd, program) = ssh_command(cfg, &remote_sh(&script))?;
    let mut child = cmd
        .spawn()
        .map_err(|e| Error::remote(format!("cannot run {program:?}: {e}")))?;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let mut stdout = child.stdout.take().expect("piped stdout");
    // The script prints nothing until it has read everything, so writing first and
    // reading afterwards cannot leave each end waiting for the other. A host that
    // turns the helper down stops reading, which makes the write fail; what the
    // host printed says why, so that failure alone decides nothing.
    let sent = stdin.write_all(&helper.bytes).and_then(|_| stdin.flush());
    drop(stdin);
    let mut out = Vec::new();
    let _ = (&mut stdout)
        .take(crate::proto::MAX_NOISE as u64)
        .read_to_end(&mut out);
    drop(stdout);
    let code = child.wait().ok().and_then(|s| s.code());
    let out = String::from_utf8_lossy(&out);
    let mut lines = out.lines().map(str::trim);
    if sent.is_ok() && lines.clone().any(|l| l == "brclone-helper-installed") {
        return Ok(Installed::Yes);
    }
    if let Some(p) = lines.find_map(|l| l.strip_prefix("brclone-helper-unsupported ")) {
        return Ok(Installed::No(format!(
            "it is a {p} host, and the helper sent was for {}",
            helper.platform
        )));
    }
    if code == Some(255) {
        return Err(Error::remote(format!(
            "{}: ssh could not connect or log in (its own message is above)",
            cfg.host
        )));
    }
    Ok(Installed::No(
        "the brclone helper could not be written to ~/.cache/brclone there (the remote \
         shell's message is above)"
            .to_string(),
    ))
}

/// Decide what runs on the remote host, and open the first connection with it.
///
/// In order: the brclone `--remote-bin` names and nothing else; the helper this
/// build carries for that host's platform, installed first if it is not there; a
/// `brclone` on the remote `PATH`, when there is no such helper or that host cannot
/// use it.
fn start_remote(cfg: &SshCfg) -> Result<(Launch, Conn)> {
    if let Some(bin) = &cfg.remote_bin {
        let launch = Launch::named(bin);
        let conn = Conn::open(cfg, &launch, 0)?;
        return Ok((launch, conn));
    }
    let on_path = Launch::on_path();
    let helpers = crate::helper::load()?;
    if helpers.is_empty() {
        let conn = Conn::open(cfg, &on_path, 0).map_err(|e| {
            Error::new(
                e.kind,
                format!(
                    "{} (this build of brclone carries no helper to install there)",
                    e.msg
                ),
            )
        })?;
        return Ok((on_path, conn));
    }
    let launch = Launch::helpers(&helpers);
    let why_not = match Conn::start(cfg, &launch, 0)? {
        Started::Conn(conn) => return Ok((launch, conn)),
        Started::Unreachable(why) => return Err(Error::remote(why)),
        Started::Refused(why) => why,
        Started::NotInstalled(platform) => {
            let platform = platform.unwrap_or_else(|| "unknown".to_string());
            match helpers.iter().find(|h| h.platform == platform) {
                None => format!(
                    "it is a {platform} host, and this brclone carries {} for {} only",
                    if helpers.len() == 1 {
                        "a helper"
                    } else {
                        "helpers"
                    },
                    crate::helper::platforms(&helpers)
                ),
                Some(helper) => match install_helper(cfg, helper)? {
                    Installed::No(why) => why,
                    Installed::Yes => match Conn::start(cfg, &launch, 0)? {
                        Started::Conn(conn) => {
                            eprintln!(
                                "note: installed the brclone helper on {} \
                                 (~/.cache/brclone/helper-{}, {}, for {})",
                                cfg.host,
                                helper.id,
                                crate::ui::human_bytes(helper.bytes.len() as u64),
                                helper.platform
                            );
                            return Ok((launch, conn));
                        }
                        Started::Unreachable(why) => return Err(Error::remote(why)),
                        Started::Refused(why) => why,
                        Started::NotInstalled(_) => "the brclone helper was written to \
                                                     ~/.cache/brclone there but may not be \
                                                     run from it (a home directory mounted \
                                                     noexec does this)"
                            .to_string(),
                    },
                },
            }
        }
    };
    // This host cannot use a helper. A brclone installed there still can serve.
    match Conn::start(cfg, &on_path, 0)? {
        Started::Conn(conn) => Ok((on_path, conn)),
        Started::Unreachable(why) => Err(Error::remote(why)),
        Started::NotInstalled(_) | Started::Refused(_) => Err(Error::remote(format!(
            "{}: {why_not}, and no brclone is installed there either. Install brclone on \
             that host; --remote-bin sets its path if it is not on the PATH",
            cfg.host
        ))),
    }
}

struct Conn {
    id: usize,
    child: Child,
    w: Option<BufWriter<ChildStdin>>,
    r: BufReader<ChildStdout>,
    /// The stream is out of step or dead; this connection must not be reused.
    broken: bool,
    describe: String,
    /// Temporary names of the `Put`s sent on this connection whose replies have not
    /// been read yet, oldest first.
    owed: VecDeque<Vec<u8>>,
    /// Makes the temporary names chosen for this connection's `Put`s unique.
    writer: u32,
    seq: u64,
    /// `Put`s written into the buffer since it was last flushed.
    unflushed: usize,
}

impl Conn {
    /// Run `launch` on the remote host and greet what it started.
    fn start(cfg: &SshCfg, launch: &Launch, id: usize) -> Result<Started> {
        let (mut cmd, program) = ssh_command(cfg, &launch.command)?;
        let mut child = cmd
            .spawn()
            .map_err(|e| Error::remote(format!("cannot run {program:?}: {e}")))?;
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut conn = Conn {
            id,
            child,
            w: Some(BufWriter::with_capacity(IO_BUF, stdin)),
            r: BufReader::with_capacity(IO_BUF, stdout),
            broken: false,
            describe: String::new(),
            owed: VecDeque::new(),
            writer: random_u32(),
            seq: 0,
            unflushed: 0,
        };
        match await_greeting(&mut conn.r) {
            Ok(Greeting::Ready) => {}
            Ok(Greeting::NotInstalled(platform)) => {
                conn.broken = true;
                return Ok(Started::NotInstalled(platform));
            }
            Err(e) => {
                // How the ssh process ends says which of the usual things went wrong.
                conn.w.take();
                let code = exit_code_soon(&mut conn.child);
                conn.broken = true;
                return match code {
                    Some(255) => Ok(Started::Unreachable(format!(
                        "{}: ssh could not connect or log in (its own message is above)",
                        cfg.host
                    ))),
                    // The remote shell's own exit codes for "not found" and "found
                    // but cannot be executed".
                    Some(127) => Ok(Started::Refused(format!(
                        "{} could not be started there: it does not exist, or it was built \
                         for a different kind of system (the remote shell's message is above)",
                        launch.program
                    ))),
                    Some(126) => Ok(Started::Refused(format!(
                        "{} is there but cannot be executed (the remote shell's message is \
                         above)",
                        launch.program
                    ))),
                    _ => Err(Error::remote(format!("{}: {}", cfg.host, e.msg))),
                };
            }
        }
        let hello = conn.call(&Request::Hello {
            proto: PROTO_VERSION,
            version: env!("CARGO_PKG_VERSION").to_string(),
            root: cfg.root.as_bytes().to_vec(),
            opts: cfg.local.clone(),
        });
        match hello {
            Ok(Response::Hello {
                proto, describe, ..
            }) if proto == PROTO_VERSION => {
                conn.describe = describe;
                Ok(Started::Conn(conn))
            }
            Ok(other) => {
                conn.broken = true;
                Err(Error::protocol(format!(
                    "{}: unexpected reply to Hello: {other:?}",
                    cfg.host
                )))
            }
            Err(e) => {
                conn.broken = true;
                Err(Error::new(e.kind, format!("{}: {}", cfg.host, e.msg)))
            }
        }
    }

    /// As `start`, for a program that is expected to be there.
    fn open(cfg: &SshCfg, launch: &Launch, id: usize) -> Result<Conn> {
        match Conn::start(cfg, launch, id)? {
            Started::Conn(conn) => Ok(conn),
            Started::NotInstalled(_) => Err(Error::remote(format!(
                "{}: {} is not installed there{}",
                cfg.host, launch.program, launch.advice
            ))),
            Started::Refused(why) => Err(Error::remote(format!(
                "{}: {why}{}",
                cfg.host, launch.advice
            ))),
            Started::Unreachable(why) => Err(Error::remote(why)),
        }
    }

    /// Whether the ssh process behind this connection has ended, which it does on
    /// its own when its keepalives go unanswered.
    fn has_ended(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(Some(_)))
    }

    fn writer(&mut self) -> &mut BufWriter<ChildStdin> {
        self.w.as_mut().expect("connection already closed")
    }

    fn flush(&mut self) -> Result<()> {
        self.unflushed = 0;
        let res = self.writer().flush().map_err(flush_err);
        if res.is_err() {
            self.broken = true;
        }
        res
    }

    fn send(&mut self, req: &Request) -> Result<()> {
        let res = write_msg(self.writer(), req);
        if res.is_err() {
            self.broken = true;
        }
        res?;
        self.flush()
    }

    fn send_data(&mut self, data: &[u8]) -> Result<()> {
        let res = write_data(self.writer(), data);
        if res.is_err() {
            self.broken = true;
        }
        res
    }

    fn recv(&mut self) -> Result<Frame<Response>> {
        match read_frame::<_, Response>(&mut self.r) {
            Ok(Some(f)) => Ok(f),
            Ok(None) => {
                self.broken = true;
                Err(Error::remote("the remote end closed the connection"))
            }
            Err(e) => {
                self.broken = true;
                Err(e)
            }
        }
    }

    /// Receive a message; an error reply becomes `Err` and leaves the connection
    /// usable.
    fn recv_msg(&mut self) -> Result<Response> {
        match self.recv()? {
            Frame::Msg(Response::Err(e)) => Err(e),
            Frame::Msg(m) => Ok(m),
            Frame::Data(_) => {
                self.broken = true;
                Err(Error::protocol("unexpected data frame"))
            }
        }
    }

    fn call(&mut self, req: &Request) -> Result<Response> {
        self.send(req)?;
        self.recv_msg()
    }

    /// Whether something can be read from the remote end right now.
    fn reply_waiting(&self) -> bool {
        if !self.r.buffer().is_empty() {
            return true;
        }
        let mut fds = libc::pollfd {
            fd: self.r.get_ref().as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `fds` is one valid pollfd; a zero timeout makes this a query.
        unsafe { libc::poll(&mut fds, 1, 0) > 0 }
    }

    fn unexpected(&mut self, what: &str, got: Response) -> Error {
        self.broken = true;
        Error::protocol(format!("unexpected reply to {what}: {got:?}"))
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        // A clean goodbye tells the remote end that nothing it wrote was left
        // undecided. Without one it removes its unpublished temporary files.
        if !self.broken && self.owed.is_empty() && self.w.is_some() {
            let _ = write_msg(self.writer(), &Request::Bye);
            let _ = self.writer().flush();
        }
        // Closing stdin is how the remote end learns that we are done.
        self.w.take();
        if self.broken {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

struct PoolState {
    idle: Vec<Conn>,
    /// Connections that exist: idle, leased, or being opened.
    live: usize,
    next_id: usize,
    /// Ids of the connections that exist.
    alive: HashSet<usize>,
    /// For each `Put` that has not been answered yet: which connection carries it.
    put_conn: HashMap<Vec<u8>, usize>,
    /// `Put`s that failed, until the engine asks about them.
    put_errors: HashMap<Vec<u8>, Error>,
}

/// Lets a few callers through at a time.
struct Gate {
    inside: Mutex<usize>,
    left: Condvar,
    max: usize,
}

struct Pass<'a>(&'a Gate);

impl Gate {
    fn enter(&self) -> Pass<'_> {
        let mut n = self.inside.lock().unwrap();
        while *n >= self.max {
            n = self.left.wait(n).unwrap();
        }
        *n += 1;
        Pass(self)
    }
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        *self.0.inside.lock().unwrap() -= 1;
        self.0.left.notify_one();
    }
}

/// How many connections may be logging in at once. sshd starts refusing at ten
/// unauthenticated connections by default (`MaxStartups`), counting everyone's.
const OPENING_AT_ONCE: usize = 3;

/// Directory listings fetched before they were asked for.
#[derive(Default)]
struct ListAhead {
    ready: HashMap<RelPath, Result<Listing>>,
    /// Entries held in `ready`.
    held: usize,
    /// Directories the engine announced, in the order it did; the newest are the
    /// ones it visits next.
    announced: Vec<RelPath>,
    /// The announced directories that have not been fetched or asked for yet.
    wanted: HashSet<RelPath>,
    /// Directories some thread is fetching at this moment.
    in_flight: HashSet<RelPath>,
}

struct Inner {
    cfg: SshCfg,
    /// What every connection runs on the remote host.
    launch: Launch,
    /// The host stopped answering and did not come back within the pauses allowed
    /// for that. Nothing more is tried on it in this run.
    lost: AtomicBool,
    state: Mutex<PoolState>,
    available: Condvar,
    opening: Gate,
    caps: Mutex<Caps>,
    describe: String,
    lists: Mutex<ListAhead>,
    lists_changed: Condvar,
}

/// How far to go in reading the replies a connection owes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Catch {
    /// Every one of them, waiting as long as it takes.
    All,
    /// Only those that have already arrived.
    Arrived,
}

/// Read the replies a connection owes for its `Put`s and record the outcome.
fn drain(inner: &Inner, conn: &mut Conn, how: Catch) {
    if conn.owed.is_empty() {
        return;
    }
    // The remote end cannot answer what has not been sent.
    if how == Catch::All && conn.unflushed > 0 {
        let _ = conn.flush();
    }
    let mut settled: Vec<(Vec<u8>, Option<Error>)> = Vec::new();
    while !conn.broken && (how == Catch::All || conn.reply_waiting()) {
        let Some(token) = conn.owed.pop_front() else {
            break;
        };
        match conn.recv_msg() {
            Ok(Response::Ok) => settled.push((token, None)),
            Ok(other) => {
                let e = conn.unexpected("Put", other);
                settled.push((token, Some(e)));
            }
            // Either the remote end refused this file (the connection is fine) or
            // the connection failed (and is now marked broken).
            Err(e) => settled.push((token, Some(e))),
        }
    }
    // Replies that a dead connection still owed will never come.
    if conn.broken {
        for token in conn.owed.drain(..) {
            settled.push((
                token,
                Some(Error::remote(
                    "the connection was lost before the remote end confirmed this file",
                )),
            ));
        }
    }
    if settled.is_empty() {
        return;
    }
    let mut st = inner.state.lock().unwrap();
    for (token, error) in settled {
        st.put_conn.remove(&token);
        if let Some(e) = error {
            st.put_errors.insert(token, e);
        }
    }
    drop(st);
    inner.available.notify_all();
}

/// A connection checked out of the pool.
struct Lease {
    inner: Arc<Inner>,
    conn: Option<Conn>,
}

impl Lease {
    fn conn(&mut self) -> &mut Conn {
        self.conn.as_mut().expect("lease already returned")
    }

    fn is_broken(&self) -> bool {
        self.conn.as_ref().is_none_or(|c| c.broken)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(mut conn) = self.conn.take() else {
            return;
        };
        if conn.broken {
            // Record that its unanswered files failed before it disappears.
            drain(&self.inner, &mut conn, Catch::All);
            let mut st = self.inner.state.lock().unwrap();
            st.live -= 1;
            st.alive.remove(&conn.id);
            activity::say(&format!(
                "connection {} to {} ended; {} left",
                conn.id + 1,
                self.inner.cfg.host,
                st.live
            ));
            drop(st);
            drop(conn);
        } else {
            self.inner.state.lock().unwrap().idle.push(conn);
        }
        self.inner.available.notify_all();
    }
}

/// What a connection is wanted for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Purpose {
    /// A request whose reply is read right away: the connection must owe nothing.
    Exchange,
    /// Another `Put`: replies may stay unread up to the window.
    Put,
}

fn checkout(inner: &Arc<Inner>, purpose: Purpose) -> Result<Lease> {
    loop {
        let mut lease = checkout_any(inner)?;
        let conn = lease.conn();
        if purpose == Purpose::Exchange || conn.owed.len() >= PUT_WINDOW {
            drain(inner, conn, Catch::All);
        } else {
            // Take what has come in, so the backlog stays small without ever
            // stopping to wait for it.
            drain(inner, conn, Catch::Arrived);
        }
        if !lease.conn().broken {
            return Ok(lease);
        }
        // Draining found the connection dead; dropping the lease disposes of it.
    }
}

/// What every request gets once the host is given up on.
fn lost(inner: &Inner) -> Error {
    Error::remote(format!(
        "{}: the connection was lost and could not be made again; run the same command \
         again to continue",
        inner.cfg.host
    ))
}

/// Open another connection to a host that was reachable when the run started. If
/// ssh cannot get through, try again after each of the pauses, in case the trouble
/// passes; after the last one the host counts as lost.
fn open_patiently(inner: &Inner, id: usize) -> Result<Conn> {
    let doing = activity::doing(format!("connecting to {}", inner.cfg.host));
    let mut pauses = RECONNECT_PAUSES.iter();
    loop {
        if inner.lost.load(Ordering::SeqCst) {
            return Err(lost(inner));
        }
        let started = {
            let _pass = inner.opening.enter();
            Conn::start(&inner.cfg, &inner.launch, id)?
        };
        let why = match started {
            Started::Unreachable(why) => why,
            other => {
                return match other {
                    Started::Conn(conn) => Ok(conn),
                    Started::NotInstalled(_) => Err(Error::remote(format!(
                        "{}: {} is not installed there{}",
                        inner.cfg.host, inner.launch.program, inner.launch.advice
                    ))),
                    Started::Refused(why) => Err(Error::remote(format!(
                        "{}: {why}{}",
                        inner.cfg.host, inner.launch.advice
                    ))),
                    Started::Unreachable(_) => unreachable!("handled above"),
                };
            }
        };
        match pauses.next() {
            Some(&secs) => {
                activity::say(&format!("{why}; trying again in {secs} s"));
                doing.step(format!(
                    "pausing {secs} s before connecting to {} again",
                    inner.cfg.host
                ));
                std::thread::sleep(Duration::from_secs(secs));
                doing.step(format!("connecting to {} again", inner.cfg.host));
            }
            None => {
                // Said once, by whichever thread gets here first.
                if !inner.lost.swap(true, Ordering::SeqCst) {
                    eprintln!(
                        "note: {why}. It was reachable when this run started; giving up \
                         on it after {} more attempts",
                        RECONNECT_PAUSES.len()
                    );
                }
                return Err(lost(inner));
            }
        }
    }
}

fn checkout_any(inner: &Arc<Inner>) -> Result<Lease> {
    let mut st = inner.state.lock().unwrap();
    loop {
        if inner.lost.load(Ordering::SeqCst) {
            return Err(lost(inner));
        }
        if let Some(mut conn) = st.idle.pop() {
            drop(st);
            // A connection that died while it was idle is thrown away here, where
            // it costs nothing, and not found out by a request that then fails.
            if conn.has_ended() {
                conn.broken = true;
            }
            let lease = Lease {
                inner: inner.clone(),
                conn: Some(conn),
            };
            if !lease.is_broken() {
                return Ok(lease);
            }
            // Dropping the lease takes the dead connection out of the pool.
            drop(lease);
            st = inner.state.lock().unwrap();
            continue;
        }
        if st.live < inner.cfg.max_conns {
            st.live += 1;
            let id = st.next_id;
            st.next_id += 1;
            drop(st);
            return match open_patiently(inner, id) {
                Ok(conn) => {
                    activity::say(&format!(
                        "opened connection {} to {}",
                        id + 1,
                        inner.cfg.host
                    ));
                    inner.state.lock().unwrap().alive.insert(id);
                    Ok(Lease {
                        inner: inner.clone(),
                        conn: Some(conn),
                    })
                }
                Err(e) => {
                    inner.state.lock().unwrap().live -= 1;
                    inner.available.notify_all();
                    Err(e)
                }
            };
        }
        let _doing = activity::doing(format!(
            "waiting for a free connection to {} (all {} are in use)",
            inner.cfg.host, inner.cfg.max_conns
        ));
        st = inner.available.wait(st).unwrap();
    }
}

/// Make sure the remote end has answered every one of these `Put`s: drain each
/// connection that still owes a reply for any of them.
///
/// This is what orders a commit after the writes it commits. A commit travels on
/// whatever connection is free, and without this it could overtake a `Put` that is
/// still in flight on another one.
fn settle(inner: &Arc<Inner>, tokens: &[&[u8]]) {
    let mut st = inner.state.lock().unwrap();
    loop {
        let mut waiting_for: HashSet<usize> = HashSet::new();
        let mut orphaned: Vec<Vec<u8>> = Vec::new();
        for token in tokens {
            match st.put_conn.get(*token) {
                Some(id) if st.alive.contains(id) => {
                    waiting_for.insert(*id);
                }
                // Its connection is gone without having accounted for it.
                Some(_) => orphaned.push(token.to_vec()),
                None => {}
            }
        }
        for token in orphaned {
            st.put_conn.remove(&token);
            st.put_errors.insert(
                token,
                Error::remote("the connection was lost before the remote end confirmed this file"),
            );
        }
        if waiting_for.is_empty() {
            return;
        }
        if let Some(pos) = st.idle.iter().position(|c| waiting_for.contains(&c.id)) {
            let conn = st.idle.swap_remove(pos);
            drop(st);
            let mut lease = Lease {
                inner: inner.clone(),
                conn: Some(conn),
            };
            drain(inner, lease.conn(), Catch::All);
            drop(lease);
            st = inner.state.lock().unwrap();
        } else {
            // Another thread has it for a moment, and will either drain it or hand
            // it back. The timeout only guards against a missed wake-up.
            st = inner
                .available
                .wait_timeout(st, Duration::from_millis(20))
                .unwrap()
                .0;
        }
    }
}

pub struct SshBackend {
    inner: Arc<Inner>,
}

impl SshBackend {
    /// Open the first connection, which proves that ssh works, that brclone runs
    /// on the other side (installing the helper there if need be) and that both
    /// ends speak the same protocol.
    pub fn connect(mut cfg: SshCfg) -> Result<SshBackend> {
        // The remote end is not asked to create each directory before it is
        // written into; it makes them as needed.
        cfg.local.make_parents = true;
        let (launch, first) = start_remote(&cfg)?;
        let describe = format!("{}:{}", cfg.host, first.describe);
        let inner = Arc::new(Inner {
            cfg,
            launch,
            lost: AtomicBool::new(false),
            state: Mutex::new(PoolState {
                idle: vec![first],
                live: 1,
                next_id: 1,
                alive: HashSet::from([0]),
                put_conn: HashMap::new(),
                put_errors: HashMap::new(),
            }),
            available: Condvar::new(),
            opening: Gate {
                inside: Mutex::new(0),
                left: Condvar::new(),
                max: OPENING_AT_ONCE,
            },
            caps: Mutex::new(Caps {
                symlinks: true,
                dirs: true,
                set_meta: true,
                utf8_names: false,
                mtime_window: Duration::ZERO,
                batch_reads: true,
                lazy_dirs: true,
                xattrs: false,
                // The remote end is a local backend, which reads parts of files.
                // Writing one in pieces over this transport is not done yet.
                range_reads: true,
                split_writes: false,
            }),
            describe,
            lists: Mutex::new(ListAhead::default()),
            lists_changed: Condvar::new(),
        });
        Ok(SshBackend { inner })
    }

    /// A request with a single reply. `retry` allows it to be sent again on a new
    /// connection if the connection (not the operation) failed, which is only safe
    /// for requests that can be repeated.
    fn call(&self, what: &str, retry: bool, req: &Request) -> Result<Response> {
        let _doing = activity::doing(format!(
            "waiting for {} to answer {what}",
            self.inner.cfg.host
        ));
        let mut attempts = if retry { CONNECTION_ATTEMPTS } else { 1 };
        loop {
            attempts -= 1;
            let mut lease = checkout(&self.inner, Purpose::Exchange)?;
            match lease.conn().call(req) {
                Ok(resp) => return Ok(resp),
                Err(e) if e.kind == ErrKind::Remote && attempts > 0 => continue,
                Err(e) => {
                    return Err(match e.kind {
                        ErrKind::Remote | ErrKind::Protocol => {
                            Error::new(e.kind, format!("{what}: {}", e.msg))
                        }
                        _ => e,
                    });
                }
            }
        }
    }

    fn expect_ok(&self, what: &str, retry: bool, req: &Request) -> Result<()> {
        match self.call(what, retry, req)? {
            Response::Ok => Ok(()),
            other => Err(Error::protocol(format!(
                "unexpected reply to {what}: {other:?}"
            ))),
        }
    }

    /// Fetch the listings of several directories with one request. The outer
    /// error is the connection's; the inner ones belong to single directories.
    fn list_many_once(&self, dirs: &[RelPath]) -> Result<Vec<Result<Listing>>> {
        let mut lease = checkout(&self.inner, Purpose::Exchange)?;
        let conn = lease.conn();
        let host = &self.inner.cfg.host;
        // Said directory by directory: the remote end answers them in order, so
        // the one it has not answered yet is the one it is at.
        let waiting_for = |i: usize| {
            format!(
                "waiting for {host} to list {} ({} of {} asked for together)",
                if dirs[i].is_root() {
                    "its top directory".to_string()
                } else {
                    dirs[i].to_string()
                },
                i + 1,
                dirs.len()
            )
        };
        let doing = activity::doing(waiting_for(0));
        conn.send(&Request::ListMany {
            dirs: dirs.to_vec(),
        })?;
        let mut out = Vec::with_capacity(dirs.len());
        for i in 0..dirs.len() {
            if i > 0 {
                doing.step(waiting_for(i));
            }
            let mut listing = Listing::default();
            let one = loop {
                match conn.recv_msg() {
                    Ok(Response::Listing { entries, bad, more }) => {
                        listing.entries.extend(entries);
                        listing.bad.extend(bad);
                        if !more {
                            break Ok(listing);
                        }
                    }
                    Ok(other) => return Err(conn.unexpected("ListMany", other)),
                    // The connection is fine: this directory could not be listed.
                    Err(e) if !conn.broken => break Err(e),
                    Err(e) => return Err(e),
                }
            };
            out.push(one);
        }
        Ok(out)
    }

    /// List a directory, and with the same request as many of the directories the
    /// engine has announced as fit.
    fn list_ahead(&self, dir: &RelPath) -> Result<Listing> {
        let inner = &self.inner;
        let batch = {
            let mut la = inner.lists.lock().unwrap();
            la.wanted.remove(dir);
            loop {
                if let Some(found) = la.ready.remove(dir) {
                    if let Ok(l) = &found {
                        la.held = la.held.saturating_sub(l.entries.len());
                    }
                    return found;
                }
                if !la.in_flight.contains(dir) {
                    break;
                }
                // Another thread is fetching it as part of its batch.
                la = inner.lists_changed.wait(la).unwrap();
            }
            let mut batch = vec![dir.clone()];
            while batch.len() < LIST_BATCH && la.held < LIST_AHEAD_MAX {
                let Some(next) = la.announced.pop() else {
                    break;
                };
                // Skip what was asked for or fetched since it was announced.
                if la.wanted.remove(&next) {
                    batch.push(next);
                }
            }
            for d in &batch {
                la.in_flight.insert(d.clone());
            }
            batch
        };
        // Listing changes nothing, so when the connection fails under it the same
        // request goes out again on another one.
        let mut attempts = CONNECTION_ATTEMPTS;
        let fetched = loop {
            attempts -= 1;
            match self.list_many_once(&batch) {
                Err(e) if e.kind == ErrKind::Remote && attempts > 0 => continue,
                other => break other,
            }
        };
        let mut la = inner.lists.lock().unwrap();
        for d in &batch {
            la.in_flight.remove(d);
        }
        let mine = match fetched {
            Ok(listings) => {
                let mut pairs = batch.into_iter().zip(listings);
                let mine = pairs
                    .next()
                    .map(|(_, l)| l)
                    .unwrap_or_else(|| Err(Error::protocol("empty reply to ListMany")));
                for (d, listing) in pairs {
                    if let Ok(l) = &listing {
                        la.held += l.entries.len();
                    }
                    la.ready.insert(d, listing);
                }
                mine
            }
            // Nothing is kept; the others are fetched when they are asked for.
            Err(e) => Err(e),
        };
        drop(la);
        inner.lists_changed.notify_all();
        mine
    }
}

/// Check what was received against what the remote end says it read.
fn check_arrival(received: Digest, sent: Digest, mut end: ReadEnd) -> Result<ReadEnd> {
    if received != sent {
        return Err(Error::verify(format!(
            "data arrived different from what the remote end read ({})",
            received.diff(&sent)
        )));
    }
    end.source_check = Some("ssh-stream".to_string());
    Ok(end)
}

/// One file read over a connection of its own.
struct SshRead {
    lease: Option<Lease>,
    meta: Meta,
    hasher: Hasher,
    /// Bytes received but not yet handed to the caller.
    leftover: Vec<u8>,
    pos: usize,
    end: Option<(ReadEnd, Digest)>,
    /// The server has finished its side of the stream, one way or the other.
    stream_over: bool,
}

impl ReadStream for SshRead {
    fn meta(&self) -> &Meta {
        &self.meta
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        loop {
            if self.pos < self.leftover.len() {
                let n = (self.leftover.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&self.leftover[self.pos..self.pos + n]);
                self.pos += n;
                return Ok(n);
            }
            if self.stream_over {
                return Ok(0);
            }
            let conn = self.lease.as_mut().expect("read after finish").conn();
            match conn.recv()? {
                Frame::Data(data) => {
                    self.hasher.update(&data);
                    self.leftover = data;
                    self.pos = 0;
                }
                Frame::Msg(Response::ReadEnd { end, digest }) => {
                    self.end = Some((end, digest));
                    self.stream_over = true;
                }
                Frame::Msg(Response::Err(e)) => {
                    self.stream_over = true;
                    return Err(e);
                }
                Frame::Msg(other) => return Err(conn.unexpected("OpenRead", other)),
            }
        }
    }

    fn finish(mut self: Box<Self>) -> Result<ReadEnd> {
        let Some((end, sent)) = self.end.take() else {
            return Err(Error::protocol("read stream finished before its end"));
        };
        check_arrival(std::mem::take(&mut self.hasher).finish(), sent, end)
    }
}

impl Drop for SshRead {
    fn drop(&mut self) {
        // Abandoned in mid-stream: the connection still has file data in flight
        // and cannot be reused.
        if !self.stream_over
            && let Some(lease) = self.lease.as_mut()
        {
            lease.conn().broken = true;
        }
    }
}

/// The connection behind a `ReadMany`, shared by the batch and the file currently
/// being read from it.
struct BatchConn {
    lease: Option<Lease>,
    /// Files that have not been started yet.
    left: usize,
    /// A file's data is on the wire and has not been read to its end.
    in_file: bool,
}

impl BatchConn {
    fn conn(&mut self) -> Result<&mut Conn> {
        match self.lease.as_mut() {
            Some(lease) if !lease.is_broken() => Ok(lease.conn()),
            _ => Err(Error::remote(
                "the connection was lost during a batch of files",
            )),
        }
    }

    /// The current file is over; give the connection back after the last one.
    fn file_done(&mut self) {
        self.in_file = false;
        if self.left == 0 {
            self.lease = None;
        }
    }
}

impl Drop for BatchConn {
    fn drop(&mut self) {
        // Dropped with files unread: their data is still coming down the wire.
        if (self.left > 0 || self.in_file)
            && let Some(lease) = self.lease.as_mut()
        {
            lease.conn().broken = true;
        }
    }
}

struct SshBatch {
    shared: Arc<Mutex<BatchConn>>,
}

impl ReadBatch for SshBatch {
    fn next(&mut self) -> Option<Result<Box<dyn ReadStream>>> {
        let mut sh = self.shared.lock().unwrap();
        // Skip whatever the caller left unread of the previous file.
        while sh.in_file {
            match sh.conn().and_then(|c| c.recv()) {
                Ok(Frame::Data(_)) => {}
                Ok(Frame::Msg(Response::ReadEnd { .. })) | Ok(Frame::Msg(Response::Err(_))) => {
                    sh.file_done()
                }
                Ok(Frame::Msg(other)) => {
                    if let Ok(c) = sh.conn() {
                        let _ = c.unexpected("ReadMany", other);
                    }
                    sh.in_file = false;
                }
                Err(_) => sh.in_file = false,
            }
        }
        if sh.left == 0 {
            sh.lease = None;
            return None;
        }
        sh.left -= 1;
        let header = sh.conn().and_then(|c| c.recv());
        match header {
            Ok(Frame::Msg(Response::Opened(meta))) => {
                sh.in_file = true;
                Some(Ok(Box::new(SshBatchRead {
                    shared: self.shared.clone(),
                    meta,
                    hasher: Hasher::new(),
                    leftover: Vec::new(),
                    pos: 0,
                    end: None,
                    over: false,
                })))
            }
            // This file could not be opened; the next one follows.
            Ok(Frame::Msg(Response::Err(e))) => {
                sh.file_done();
                Some(Err(e))
            }
            Ok(Frame::Msg(other)) => {
                let e = match sh.conn() {
                    Ok(c) => c.unexpected("ReadMany", other),
                    Err(e) => e,
                };
                Some(Err(e))
            }
            Ok(Frame::Data(_)) => {
                if let Ok(c) = sh.conn() {
                    c.broken = true;
                }
                Some(Err(Error::protocol("file data without a file")))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

/// One file of a `ReadMany`.
struct SshBatchRead {
    shared: Arc<Mutex<BatchConn>>,
    meta: Meta,
    hasher: Hasher,
    leftover: Vec<u8>,
    pos: usize,
    end: Option<(ReadEnd, Digest)>,
    over: bool,
}

impl ReadStream for SshBatchRead {
    fn meta(&self) -> &Meta {
        &self.meta
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        loop {
            if self.pos < self.leftover.len() {
                let n = (self.leftover.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&self.leftover[self.pos..self.pos + n]);
                self.pos += n;
                return Ok(n);
            }
            if self.over {
                return Ok(0);
            }
            let mut sh = self.shared.lock().unwrap();
            let frame = match sh.conn().and_then(|c| c.recv()) {
                Ok(f) => f,
                Err(e) => {
                    self.over = true;
                    sh.in_file = false;
                    return Err(e);
                }
            };
            match frame {
                Frame::Data(data) => {
                    self.hasher.update(&data);
                    self.leftover = data;
                    self.pos = 0;
                }
                Frame::Msg(Response::ReadEnd { end, digest }) => {
                    self.end = Some((end, digest));
                    self.over = true;
                    sh.file_done();
                }
                Frame::Msg(Response::Err(e)) => {
                    self.over = true;
                    sh.file_done();
                    return Err(e);
                }
                Frame::Msg(other) => {
                    self.over = true;
                    sh.in_file = false;
                    return Err(match sh.conn() {
                        Ok(c) => c.unexpected("ReadMany", other),
                        Err(e) => e,
                    });
                }
            }
        }
    }

    fn finish(mut self: Box<Self>) -> Result<ReadEnd> {
        let Some((end, sent)) = self.end.take() else {
            return Err(Error::protocol("read stream finished before its end"));
        };
        check_arrival(std::mem::take(&mut self.hasher).finish(), sent, end)
    }
}

enum WriteMode {
    /// Collecting a small file to send in one request.
    Buffer(Vec<u8>),
    /// Streaming over a connection of its own.
    Stream(Lease),
    /// Finished or aborted.
    Closed,
}

struct SshWrite {
    inner: Arc<Inner>,
    path: RelPath,
    size_hint: u64,
    meta: SetMeta,
    replace: bool,
    mode: WriteMode,
}

impl SshWrite {
    /// Start a streamed write on a connection of its own.
    fn open_stream(&self) -> Result<Lease> {
        let mut lease = checkout(&self.inner, Purpose::Exchange)?;
        let conn = lease.conn();
        match conn.call(&Request::Create {
            path: self.path.clone(),
            size_hint: self.size_hint,
            meta: self.meta.clone(),
            replace: self.replace,
        })? {
            Response::Ok => Ok(lease),
            other => Err(conn.unexpected("Create", other)),
        }
    }

    /// Send a whole small file and return without waiting for the reply.
    fn put(&self, data: &[u8], expected: &Digest) -> Result<Pending> {
        let mut lease = checkout(&self.inner, Purpose::Put)?;
        let run_id = self.inner.cfg.local.run_id;
        let conn = lease.conn();
        let token = temp_name(run_id, conn.writer, conn.seq);
        conn.seq += 1;
        let header = Request::Put {
            path: self.path.clone(),
            token: token.clone(),
            meta: self.meta.clone(),
            replace: self.replace,
            expected: *expected,
            len: data.len() as u64,
        };
        let res = write_msg(conn.writer(), &header);
        if res.is_err() {
            conn.broken = true;
        }
        res?;
        if !data.is_empty() {
            conn.send_data(data)?;
        }
        // Small files leave in groups: one write and one ssh packet for several of
        // them instead of one each. Whatever stays in the buffer goes out with the
        // next group, or when the replies are collected.
        conn.unflushed += 1;
        if conn.unflushed >= PUT_FLUSH_FILES || conn.writer().buffer().len() >= PUT_FLUSH_BYTES {
            conn.flush()?;
        }
        conn.owed.push_back(token.clone());
        let id = conn.id;
        // Registered before the connection goes back to the pool, so that a commit
        // of this file always finds out where its reply is still owed.
        self.inner
            .state
            .lock()
            .unwrap()
            .put_conn
            .insert(token.clone(), id);
        drop(lease);
        Ok(Pending {
            path: self.path.clone(),
            token,
            expected: *expected,
            pieces: None,
            meta: self.meta.clone(),
            replace: self.replace,
            dev: 0,
            done: None,
        })
    }

    fn abort_on_wire(&mut self) {
        if let WriteMode::Stream(mut lease) = std::mem::replace(&mut self.mode, WriteMode::Closed) {
            let conn = lease.conn();
            if conn.broken {
                return;
            }
            match conn.call(&Request::WriteAbort) {
                Ok(Response::Ok) => {}
                _ => conn.broken = true,
            }
        }
    }
}

impl WriteStream for SshWrite {
    fn write(&mut self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if let WriteMode::Buffer(buf) = &mut self.mode {
            if buf.len() + data.len() <= PUT_MAX {
                buf.extend_from_slice(data);
                return Ok(());
            }
            // Larger than it said it would be: stream it after all.
            let held = std::mem::take(buf);
            let mut lease = self.open_stream()?;
            if !held.is_empty() {
                lease.conn().send_data(&held)?;
            }
            self.mode = WriteMode::Stream(lease);
        }
        match &mut self.mode {
            WriteMode::Stream(lease) => lease.conn().send_data(data),
            _ => Err(Error::other("write after the stream was closed")),
        }
    }

    fn finish(mut self: Box<Self>, expected: &Digest) -> Result<Pending> {
        match std::mem::replace(&mut self.mode, WriteMode::Closed) {
            WriteMode::Buffer(buf) => self.put(&buf, expected),
            WriteMode::Stream(mut lease) => {
                let conn = lease.conn();
                match conn.call(&Request::WriteFinish {
                    expected: *expected,
                })? {
                    Response::Pending(p) => Ok(p),
                    other => Err(conn.unexpected("WriteFinish", other)),
                }
            }
            WriteMode::Closed => Err(Error::other("finish called twice")),
        }
    }

    fn abort(mut self: Box<Self>) {
        self.abort_on_wire();
    }
}

impl Drop for SshWrite {
    fn drop(&mut self) {
        self.abort_on_wire();
    }
}

impl Backend for SshBackend {
    fn describe(&self) -> String {
        self.inner.describe.clone()
    }

    fn caps(&self) -> Caps {
        *self.inner.caps.lock().unwrap()
    }

    fn prepare_dest(&self) -> Result<()> {
        self.expect_ok("PrepareDest", true, &Request::PrepareDest)?;
        match self.call("Caps", true, &Request::Caps)? {
            Response::Caps(mut caps) => {
                // What the remote disk can do, plus what this transport adds.
                caps.batch_reads = true;
                caps.lazy_dirs = true;
                caps.split_writes = false;
                *self.inner.caps.lock().unwrap() = caps;
                Ok(())
            }
            other => Err(Error::protocol(format!(
                "unexpected reply to Caps: {other:?}"
            ))),
        }
    }

    fn list(&self, dir: &RelPath) -> Result<Listing> {
        let mut attempts = 3;
        loop {
            attempts -= 1;
            match self.list_ahead(dir) {
                Err(e) if e.kind == ErrKind::Remote && attempts > 0 => continue,
                other => return other,
            }
        }
    }

    fn will_list(&self, dirs: &[RelPath]) {
        let mut la = self.inner.lists.lock().unwrap();
        for d in dirs {
            if la.wanted.insert(d.clone()) {
                la.announced.push(d.clone());
            }
        }
    }

    fn stat(&self, path: &RelPath) -> Result<Option<Meta>> {
        match self.call("Stat", true, &Request::Stat { path: path.clone() })? {
            Response::Meta(m) => Ok(m),
            other => Err(Error::protocol(format!(
                "unexpected reply to Stat: {other:?}"
            ))),
        }
    }

    fn open_read(&self, path: &RelPath) -> Result<Box<dyn ReadStream>> {
        let mut lease = checkout(&self.inner, Purpose::Exchange)?;
        let conn = lease.conn();
        let meta = match conn.call(&Request::OpenRead { path: path.clone() })? {
            Response::Opened(meta) => meta,
            other => return Err(conn.unexpected("OpenRead", other)),
        };
        Ok(Box::new(SshRead {
            lease: Some(lease),
            meta,
            hasher: Hasher::new(),
            leftover: Vec::new(),
            pos: 0,
            end: None,
            stream_over: false,
        }))
    }

    fn open_read_range(
        &self,
        path: &RelPath,
        offset: u64,
        len: u64,
    ) -> Result<Box<dyn ReadStream>> {
        let mut lease = checkout(&self.inner, Purpose::Exchange)?;
        let conn = lease.conn();
        let req = Request::OpenReadRange {
            path: path.clone(),
            offset,
            len,
        };
        let meta = match conn.call(&req)? {
            Response::Opened(meta) => meta,
            other => return Err(conn.unexpected("OpenReadRange", other)),
        };
        // From here on a part is read exactly as a whole file is: data, then the
        // remote end's digest of what it read, which must match what arrived.
        Ok(Box::new(SshRead {
            lease: Some(lease),
            meta,
            hasher: Hasher::new(),
            leftover: Vec::new(),
            pos: 0,
            end: None,
            stream_over: false,
        }))
    }

    fn open_read_many(&self, paths: &[RelPath]) -> Option<Box<dyn ReadBatch>> {
        // If the request cannot even be sent, the caller opens the files one by
        // one and gets the error for each from there.
        let mut lease = checkout(&self.inner, Purpose::Exchange).ok()?;
        lease
            .conn()
            .send(&Request::ReadMany {
                paths: paths.to_vec(),
            })
            .ok()?;
        Some(Box::new(SshBatch {
            shared: Arc::new(Mutex::new(BatchConn {
                lease: Some(lease),
                left: paths.len(),
                in_file: false,
            })),
        }))
    }

    fn readlink(&self, path: &RelPath) -> Result<Vec<u8>> {
        match self.call("Readlink", true, &Request::Readlink { path: path.clone() })? {
            Response::Bytes(b) => Ok(b),
            other => Err(Error::protocol(format!(
                "unexpected reply to Readlink: {other:?}"
            ))),
        }
    }

    fn hash(&self, path: &RelPath, want_md5: bool) -> Result<Hashes> {
        let req = Request::Hash {
            path: path.clone(),
            want_md5,
        };
        match self.call("Hash", true, &req)? {
            Response::Hashes(h) => Ok(h),
            other => Err(Error::protocol(format!(
                "unexpected reply to Hash: {other:?}"
            ))),
        }
    }

    fn mkdir(&self, path: &RelPath, mode: Option<u32>) -> Result<()> {
        // Creating a directory that is already there succeeds, so this is safe to
        // repeat.
        self.expect_ok(
            "Mkdir",
            true,
            &Request::Mkdir {
                path: path.clone(),
                mode,
            },
        )
    }

    fn create(
        &self,
        path: &RelPath,
        size_hint: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn WriteStream>> {
        let mut write = SshWrite {
            inner: self.inner.clone(),
            path: path.clone(),
            size_hint,
            meta: meta.clone(),
            replace,
            mode: WriteMode::Closed,
        };
        write.mode = if size_hint as usize <= PUT_MAX {
            WriteMode::Buffer(Vec::with_capacity(size_hint as usize))
        } else {
            WriteMode::Stream(write.open_stream()?)
        };
        Ok(Box::new(write))
    }

    fn commit_batch(&self, items: Vec<Pending>) -> Vec<Result<Committed>> {
        if items.is_empty() {
            return Vec::new();
        }
        // First the writes, then the commit: every file here must have been
        // answered for by the connection it was sent on.
        let tokens: Vec<&[u8]> = items
            .iter()
            .filter(|i| i.done.is_none())
            .map(|i| i.token.as_slice())
            .collect();
        settle(&self.inner, &tokens);

        let mut results: Vec<Option<Result<Committed>>> = Vec::with_capacity(items.len());
        let mut to_commit: Vec<Pending> = Vec::new();
        {
            let mut st = self.inner.state.lock().unwrap();
            for item in items {
                match st.put_errors.remove(&item.token) {
                    // The remote end never wrote this one; there is nothing to
                    // commit, and the reason is the error it gave.
                    Some(e) => results.push(Some(Err(e))),
                    None => {
                        results.push(None);
                        to_commit.push(item);
                    }
                }
            }
        }
        let n = to_commit.len();
        // Not repeated on a connection failure: the first attempt may have
        // published some files already, and the engine copies again whatever comes
        // back as failed.
        let mut committed = if n == 0 {
            Vec::new()
        } else {
            match self.call(
                "CommitBatch",
                false,
                &Request::CommitBatch { items: to_commit },
            ) {
                Ok(Response::Committed(r)) if r.len() == n => r,
                Ok(other) => {
                    let e = Error::protocol(format!("unexpected reply to CommitBatch: {other:?}"));
                    (0..n).map(|_| Err(e.clone())).collect()
                }
                Err(e) => (0..n).map(|_| Err(e.clone())).collect(),
            }
        }
        .into_iter();
        results
            .into_iter()
            .map(|slot| {
                slot.unwrap_or_else(|| {
                    committed
                        .next()
                        .unwrap_or_else(|| Err(Error::other("no result for this file")))
                })
            })
            .collect()
    }

    fn discard(&self, item: &Pending) {
        if item.done.is_some() {
            return;
        }
        // The remote end must have finished writing before it is told to remove.
        settle(&self.inner, &[item.token.as_slice()]);
        let failed = self
            .inner
            .state
            .lock()
            .unwrap()
            .put_errors
            .remove(&item.token)
            .is_some();
        if failed {
            // It was never written.
            return;
        }
        let _ = self.call(
            "Discard",
            false,
            &Request::Discard {
                items: vec![item.clone()],
            },
        );
    }

    fn symlink(
        &self,
        path: &RelPath,
        target: &[u8],
        mtime: Option<MTime>,
        replace: bool,
    ) -> Result<()> {
        self.expect_ok(
            "Symlink",
            false,
            &Request::Symlink {
                path: path.clone(),
                target: target.to_vec(),
                mtime,
                replace,
            },
        )
    }

    fn set_meta(&self, path: &RelPath, meta: &SetMeta) -> Result<()> {
        self.expect_ok(
            "SetMeta",
            true,
            &Request::SetMeta {
                path: path.clone(),
                meta: meta.clone(),
            },
        )
    }

    fn symlink_many(&self, links: &[LinkSpec]) -> Vec<Result<()>> {
        let mut out = Vec::with_capacity(links.len());
        for chunk in links.chunks(META_CHUNK) {
            let req = Request::SymlinkMany {
                links: chunk.to_vec(),
            };
            // Not repeated if the connection fails: some links may exist by then,
            // and a second attempt at one that must not replace anything would
            // report a collision with itself.
            match self.call("SymlinkMany", false, &req) {
                Ok(Response::Results(r)) if r.len() == chunk.len() => out.extend(r),
                Ok(other) => {
                    let e = Error::protocol(format!("unexpected reply to SymlinkMany: {other:?}"));
                    out.extend(chunk.iter().map(|_| Err(e.clone())));
                }
                Err(e) => out.extend(chunk.iter().map(|_| Err(e.clone()))),
            }
        }
        out
    }

    fn finish_dirs(&self, dirs: &[(RelPath, SetMeta)]) -> Vec<Result<Option<String>>> {
        let mut out = Vec::with_capacity(dirs.len());
        for chunk in dirs.chunks(META_CHUNK) {
            let req = Request::FinishDirs {
                dirs: chunk.to_vec(),
            };
            match self.call("FinishDirs", true, &req) {
                Ok(Response::DirResults(r)) if r.len() == chunk.len() => out.extend(r),
                Ok(other) => {
                    let e = Error::protocol(format!("unexpected reply to FinishDirs: {other:?}"));
                    out.extend(chunk.iter().map(|_| Err(e.clone())));
                }
                Err(e) => out.extend(chunk.iter().map(|_| Err(e.clone()))),
            }
        }
        out
    }

    fn remove_temp(&self, path: &RelPath) -> Result<()> {
        self.expect_ok(
            "RemoveTemp",
            false,
            &Request::RemoveTemp { path: path.clone() },
        )
    }

    fn forget_fetched(&self) {
        let mut la = self.inner.lists.lock().unwrap();
        // Directories being fetched at this moment stay marked, or whoever waits
        // for them would wait forever; their results are simply current.
        la.ready.clear();
        la.held = 0;
        la.announced.clear();
        la.wanted.clear();
    }

    fn finish(&self) -> Result<()> {
        // What was fetched ahead describes the destination before this run wrote
        // to it.
        self.forget_fetched();
        self.expect_ok("Finish", true, &Request::Finish)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting_for_the_remote_shell() {
        assert_eq!(shell_quote("brclone"), "'brclone'");
        assert_eq!(shell_quote("/opt/my tools/bc"), "'/opt/my tools/bc'");
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
        assert_eq!(shell_quote("$(reboot)"), "'$(reboot)'");
    }
}
