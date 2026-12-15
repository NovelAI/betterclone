//! Command line: argument parsing, building the two backends, and printing the result.

use crate::backend::local::{LocalBackend, LocalOpts, VerifyMode};
use crate::backend::{Backend, random_u32};
use crate::engine::record::{Recorder, iso8601, run_dir_name};
use crate::engine::{self, CopyOpts, EXIT_SETUP, Filter, RunResult};
use crate::error::{ErrKind, Error, Result};
use crate::relpath::RelPath;
use crate::ui::{Ui, human_bytes};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::Value;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

/// `--version` also says whether this build can get itself onto a remote host.
#[cfg(brclone_helper)]
const LONG_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    "\nremote helpers built in: ",
    env!("BRCLONE_HELPER_PLATFORMS")
);
#[cfg(not(brclone_helper))]
const LONG_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    "\nremote helpers built in: none (ssh hosts need brclone installed)"
);

#[derive(Parser)]
#[command(
    name = "brclone",
    version,
    long_version = LONG_VERSION,
    about = "Copy files between local paths, SSH hosts and S3 without losing one silently",
    long_about = "Copies the contents of SRC into DST. Every file is verified by size, CRC32 and \
                  XXH3-128 against what was read from the source, every entry that could not be \
                  copied is written to skipped.jsonl, and nothing at the destination is ever \
                  deleted.\n\n\
                  Locations:\n  /some/path                     local\n  \
                  host:path  ssh://user@host/path  over ssh\n  \
                  s3://bucket/prefix             S3 or an S3-compatible store"
)]
pub struct Cli {
    #[command(subcommand)]
    pub cmd: Cmd,
}

#[derive(Subcommand)]
pub enum Cmd {
    /// Copy the contents of SRC into DST. Never deletes anything at DST.
    Copy(CopyArgs),
    /// Compare SRC and DST by size, CRC32 and XXH3-128 without changing either.
    Check(CheckArgs),
    /// The remote end of an ssh connection. Started by brclone itself.
    #[command(hide = true)]
    Serve,
}

#[derive(Clone, Copy, ValueEnum, PartialEq, Eq, Debug)]
pub enum VerifyArg {
    /// Sync, drop the page cache and read each file back from the device.
    Media,
    /// Read each file back through the page cache (faster, proves less).
    Cache,
}

fn default_transfers() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(4, 16)
}

#[derive(Args, Clone)]
pub struct Common {
    /// Where to copy from.
    pub src: String,
    /// Where to copy to.
    pub dst: String,

    /// Files transferred in parallel.
    #[arg(long, default_value_t = default_transfers())]
    pub transfers: usize,
    /// Directories listed and compared in parallel.
    #[arg(long, default_value_t = 8)]
    pub checkers: usize,
    /// Exclude entries matching this pattern (repeatable). `*.o` matches a name at
    /// any depth, `/build/out` a path from the root, a trailing `/` only directories.
    #[arg(long = "exclude", value_name = "PATTERN")]
    pub exclude: Vec<String>,
    /// Read exclude patterns from a file, one per line.
    #[arg(long = "exclude-from", value_name = "FILE")]
    pub exclude_from: Vec<PathBuf>,
    /// Copy what symlinks point to instead of the links themselves.
    #[arg(long)]
    pub copy_links: bool,
    /// Directory for this run's reports (default: ~/.local/state/brclone/runs/...).
    #[arg(long, value_name = "DIR")]
    pub report_dir: Option<PathBuf>,
    /// Print only problems.
    #[arg(long, short)]
    pub quiet: bool,
    /// Say more about what is going on: each part of the run as it starts, ssh
    /// connections opened and lost, and every operation that took 10 seconds or
    /// longer. (At any time, Ctrl-\ on a terminal, or the signal USR1 or QUIT, prints
    /// what every thread is doing right now, with or without this.)
    #[arg(long, short)]
    pub verbose: bool,
    /// How often to print a line of progress when the output is not a terminal, for
    /// example in a container's log: a duration such as 30s or 5m, or 0 for never.
    /// On a terminal the line is redrawn all the time instead.
    #[arg(long, value_name = "DURATION", default_value = "30s")]
    pub stats: String,
    /// Print the run summary as JSON on stdout.
    #[arg(long)]
    pub json: bool,

    /// The ssh command to run, with any options.
    #[arg(long, value_name = "CMD", default_value = "ssh", help_heading = "SSH")]
    pub ssh_cmd: String,
    /// Run this brclone, already installed on the remote host, instead of installing
    /// the helper there.
    #[arg(long, value_name = "PATH", help_heading = "SSH")]
    pub remote_bin: Option<String>,
    /// Parallel ssh connections per remote.
    #[arg(long, value_name = "N", default_value_t = 6, help_heading = "SSH")]
    pub ssh_connections: usize,
    /// Seconds between the keepalives ssh is told to send, so that idle connections
    /// are not dropped on the way and a dead one is noticed within about a minute.
    /// 0 leaves it to ssh, for an ssh command that takes no -o options.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = 15,
        help_heading = "SSH"
    )]
    pub ssh_keepalive: u32,

    /// Endpoint URL of an S3-compatible store.
    #[arg(long, value_name = "URL", help_heading = "S3")]
    pub s3_endpoint: Option<String>,
    #[arg(long, value_name = "REGION", help_heading = "S3")]
    pub s3_region: Option<String>,
    /// Named profile from the AWS config files.
    #[arg(long, value_name = "NAME", help_heading = "S3")]
    pub s3_profile: Option<String>,
    /// Address buckets as endpoint/bucket instead of bucket.endpoint.
    #[arg(long, help_heading = "S3")]
    pub s3_path_style: bool,
    /// The four settings above for the source alone, where the two sides are on
    /// different stores. Each takes the place of its --s3-... setting for that side.
    #[arg(long, value_name = "URL", help_heading = "S3")]
    pub src_s3_endpoint: Option<String>,
    #[arg(long, value_name = "REGION", help_heading = "S3")]
    pub src_s3_region: Option<String>,
    #[arg(long, value_name = "NAME", help_heading = "S3")]
    pub src_s3_profile: Option<String>,
    #[arg(
        long,
        value_name = "true|false",
        num_args = 0..=1,
        default_missing_value = "true",
        help_heading = "S3"
    )]
    pub src_s3_path_style: Option<bool>,
    /// The same for the destination alone. The keys for each side can be given in
    /// the environment: BRCLONE_SRC_S3_ACCESS_KEY_ID and
    /// BRCLONE_SRC_S3_SECRET_ACCESS_KEY, and the same with DST. A side without
    /// them uses the usual AWS variables and config files.
    #[arg(long, value_name = "URL", help_heading = "S3")]
    pub dst_s3_endpoint: Option<String>,
    #[arg(long, value_name = "REGION", help_heading = "S3")]
    pub dst_s3_region: Option<String>,
    #[arg(long, value_name = "NAME", help_heading = "S3")]
    pub dst_s3_profile: Option<String>,
    #[arg(
        long,
        value_name = "true|false",
        num_args = 0..=1,
        default_missing_value = "true",
        help_heading = "S3"
    )]
    pub dst_s3_path_style: Option<bool>,
    /// Multipart part size in MiB. Raised automatically for very large files.
    #[arg(long, value_name = "MIB", default_value_t = 16, help_heading = "S3")]
    pub s3_part_size: u64,
    /// Verify every upload by downloading the object again and hashing it, instead
    /// of trusting the CRC32 the store validated and recorded.
    #[arg(long, help_heading = "S3")]
    pub s3_verify_download: bool,
}

#[derive(Args, Clone)]
pub struct CopyArgs {
    #[command(flatten)]
    pub common: Common,

    /// Compare content hashes even when size and mtime already match.
    #[arg(long)]
    pub checksum: bool,
    /// Copy extended attributes too, which on Linux includes POSIX ACLs. Files that
    /// are already at the destination get theirs without being copied again.
    #[arg(long)]
    pub xattrs: bool,
    /// How many pieces of one large file to copy at once, each over a connection of
    /// its own where the source is an ssh host. 1 copies every file as one stream.
    #[arg(long, value_name = "N", default_value_t = 4)]
    pub streams: usize,
    /// Copy a file in pieces when it is at least this large, in MiB.
    #[arg(long, value_name = "MIB", default_value_t = 256, hide = true)]
    pub split_from: u64,
    /// The size of a piece, in MiB.
    #[arg(long, value_name = "MIB", default_value_t = 64, hide = true)]
    pub piece_size: u64,
    /// How written files are verified.
    #[arg(long, value_enum, default_value_t = VerifyArg::Media)]
    pub verify: VerifyArg,
    /// Extra attempts for a file that changed, failed verification or hit an I/O error.
    #[arg(long, default_value_t = 3)]
    pub retries: u32,
    /// Show what would be copied without writing anything.
    #[arg(long, short = 'n')]
    pub dry_run: bool,
    /// Skip the end-of-run audit that lists both sides again.
    #[arg(long)]
    pub no_audit: bool,
    /// How close two mtimes must be to count as equal: `auto` (detect what the
    /// destination can store) or a duration such as 1s, 100ms, 2s.
    #[arg(long, value_name = "auto|DURATION", default_value = "auto")]
    pub modify_window: String,
    /// Remove temporary files that earlier, killed runs left at the destination.
    #[arg(long)]
    pub clean_stale_temps: bool,
}

#[derive(Args, Clone)]
pub struct CheckArgs {
    #[command(flatten)]
    pub common: Common,

    /// Compare names, types and sizes only; do not read file content.
    #[arg(long)]
    pub size_only: bool,
}

/// A parsed SRC or DST argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    Local(PathBuf),
    Ssh {
        /// `host` or `user@host`.
        host: String,
        port: Option<u16>,
        path: String,
    },
    S3 {
        bucket: String,
        prefix: String,
    },
}

pub fn parse_location(s: &str) -> Result<Location> {
    let bad = |why: &str| Error::other(format!("cannot understand location {s:?}: {why}"));
    if let Some(rest) = s.strip_prefix("s3://") {
        let (bucket, prefix) = match rest.split_once('/') {
            Some((b, p)) => (b, p),
            None => (rest, ""),
        };
        if bucket.is_empty() {
            return Err(bad("missing bucket name"));
        }
        return Ok(Location::S3 {
            bucket: bucket.to_string(),
            prefix: prefix.trim_matches('/').to_string(),
        });
    }
    if let Some(rest) = s.strip_prefix("ssh://") {
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => return Err(bad("missing path after the host")),
        };
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => {
                let port: u16 = p.parse().map_err(|_| bad("bad port"))?;
                (h, Some(port))
            }
            _ => (authority, None),
        };
        if host.is_empty() || host.starts_with('-') {
            return Err(bad("missing host"));
        }
        return Ok(Location::Ssh {
            host: host.to_string(),
            port,
            path: path.to_string(),
        });
    }
    // rsync style: a colon before any slash means host:path.
    if let Some((host, path)) = s.split_once(':')
        && !host.is_empty()
        && !host.contains('/')
    {
        if host.starts_with('-') {
            return Err(bad("a host name cannot start with '-'"));
        }
        return Ok(Location::Ssh {
            host: host.to_string(),
            port: None,
            path: if path.is_empty() {
                ".".to_string()
            } else {
                path.to_string()
            },
        });
    }
    if s.is_empty() {
        return Err(bad("empty"));
    }
    Ok(Location::Local(PathBuf::from(s)))
}

impl Location {
    /// The location one level up and the last name, for single-file sources.
    pub fn split_last(&self) -> Option<(Location, Vec<u8>)> {
        match self {
            Location::Local(p) => {
                let name = p.file_name()?.as_bytes().to_vec();
                let parent = p.parent()?.to_path_buf();
                Some((Location::Local(parent), name))
            }
            Location::Ssh { host, port, path } => {
                let trimmed = path.trim_end_matches('/');
                let (parent, name) = trimmed.rsplit_once('/')?;
                if name.is_empty() {
                    return None;
                }
                let parent = if parent.is_empty() { "/" } else { parent };
                Some((
                    Location::Ssh {
                        host: host.clone(),
                        port: *port,
                        path: parent.to_string(),
                    },
                    name.as_bytes().to_vec(),
                ))
            }
            Location::S3 { bucket, prefix } => {
                if prefix.is_empty() {
                    return None;
                }
                let (parent, name) = match prefix.rsplit_once('/') {
                    Some((p, n)) => (p, n),
                    None => ("", prefix.as_str()),
                };
                Some((
                    Location::S3 {
                        bucket: bucket.clone(),
                        prefix: parent.to_string(),
                    },
                    name.as_bytes().to_vec(),
                ))
            }
        }
    }
}

/// `--stats`: how often a line of progress goes into a log.
fn stats_every(common: &Common) -> Result<Duration> {
    match common.stats.as_str() {
        "0" => Ok(Duration::ZERO),
        s => parse_duration(s),
    }
}

/// What `-v` and the signals that ask what the run is doing need set up.
fn watchable(common: &Common, ui: &Ui) {
    if common.verbose {
        let ui = ui.clone();
        let started = std::time::Instant::now();
        crate::activity::set_verbose(Box::new(move |msg| {
            ui.note(&format!(
                "[{:>7.1} s] {msg}",
                started.elapsed().as_secs_f64()
            ));
        }));
    }
    for sig in [signal_hook::consts::SIGQUIT, signal_hook::consts::SIGUSR1] {
        // Not being able to ask is no reason not to run.
        let _ = signal_hook::flag::register(sig, crate::activity::dump_requested());
    }
}

pub fn parse_duration(s: &str) -> Result<Duration> {
    let s = s.trim();
    let split = s
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let value: f64 = num
        .parse()
        .map_err(|_| Error::other(format!("bad duration {s:?}")))?;
    let secs = match unit.trim() {
        "" | "s" => value,
        "ms" => value / 1e3,
        "us" | "µs" => value / 1e6,
        "ns" => value / 1e9,
        "m" => value * 60.0,
        "h" => value * 3600.0,
        _ => return Err(Error::other(format!("bad duration unit in {s:?}"))),
    };
    if !secs.is_finite() || secs < 0.0 {
        return Err(Error::other(format!("bad duration {s:?}")));
    }
    Ok(Duration::from_secs_f64(secs))
}

fn canonical(path: &Path) -> Result<PathBuf> {
    crate::platform::canonical_lenient(path).map_err(|e| Error::io(e, "resolve", path.display()))
}

/// The part of `inner` below `outer`, if it is inside it.
fn inside(outer: &Path, inner: &Path) -> Option<PathBuf> {
    inner.strip_prefix(outer).ok().map(|p| p.to_path_buf())
}

struct Opened {
    backend: Arc<dyn Backend>,
    /// The resolved local root, for overlap checks.
    local_root: Option<PathBuf>,
}

struct BackendCfg<'a> {
    common: &'a Common,
    verify: VerifyMode,
    run_id: u32,
    /// Read and write extended attributes.
    xattrs: bool,
}

/// Which symlinks a backend resolves instead of treating as links.
#[derive(Clone, Default)]
struct Follow {
    /// All of them (`--copy-links`).
    all: bool,
    /// The one name directly under the root that the command line pointed at.
    root_entry: Option<Vec<u8>>,
}

/// Which end of the run a location is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Src,
    Dst,
}

/// The S3 settings of one side: its own where they were given, otherwise the ones
/// given for both.
#[cfg(feature = "s3")]
struct S3Side {
    endpoint: Option<String>,
    region: Option<String>,
    profile: Option<String>,
    path_style: bool,
    keys: Option<crate::backend::s3::Keys>,
}

#[cfg(feature = "s3")]
fn s3_side(common: &Common, side: Side) -> Result<S3Side> {
    let (endpoint, region, profile, path_style, name) = match side {
        Side::Src => (
            &common.src_s3_endpoint,
            &common.src_s3_region,
            &common.src_s3_profile,
            common.src_s3_path_style,
            "SRC",
        ),
        Side::Dst => (
            &common.dst_s3_endpoint,
            &common.dst_s3_region,
            &common.dst_s3_profile,
            common.dst_s3_path_style,
            "DST",
        ),
    };
    // Keys are read from the environment and never from the command line, where
    // every other user of the machine could read them.
    let var = |what: &str| {
        let name = format!("BRCLONE_{name}_S3_{what}");
        (std::env::var(&name).ok().filter(|v| !v.is_empty()), name)
    };
    let (id, id_name) = var("ACCESS_KEY_ID");
    let (secret, secret_name) = var("SECRET_ACCESS_KEY");
    let (token, _) = var("SESSION_TOKEN");
    let keys = match (id, secret) {
        (Some(access_key_id), Some(secret_access_key)) => Some(crate::backend::s3::Keys {
            access_key_id,
            secret_access_key,
            session_token: token,
        }),
        (None, None) => None,
        _ => {
            return Err(Error::other(format!(
                "{id_name} and {secret_name} have to be set together"
            )));
        }
    };
    Ok(S3Side {
        endpoint: endpoint.clone().or_else(|| common.s3_endpoint.clone()),
        region: region.clone().or_else(|| common.s3_region.clone()),
        profile: profile.clone().or_else(|| common.s3_profile.clone()),
        path_style: path_style.unwrap_or(common.s3_path_style),
        keys,
    })
}

fn open(loc: &Location, cfg: &BackendCfg, follow: Follow, side: Side) -> Result<Opened> {
    #[cfg(not(feature = "s3"))]
    let _ = side;
    let common = cfg.common;
    let local_opts = LocalOpts {
        verify: cfg.verify,
        follow_links: follow.all,
        follow_root_entry: follow.root_entry,
        threads: common.transfers.max(1),
        run_id: cfg.run_id,
        fsync_each: std::env::var_os("BRCLONE_FSYNC_EACH").is_some(),
        make_parents: false,
        xattrs: cfg.xattrs,
    };
    match loc {
        Location::Local(path) => {
            let root = canonical(path)?;
            Ok(Opened {
                backend: Arc::new(LocalBackend::new(root.clone(), local_opts)),
                local_root: Some(root),
            })
        }
        Location::Ssh { host, port, path } => {
            let backend = crate::backend::ssh::SshBackend::connect(crate::backend::ssh::SshCfg {
                ssh_cmd: common.ssh_cmd.clone(),
                remote_bin: common.remote_bin.clone(),
                host: host.clone(),
                port: *port,
                root: path.clone(),
                max_conns: common.ssh_connections.max(1),
                keepalive: common.ssh_keepalive,
                local: local_opts,
            })?;
            Ok(Opened {
                backend: Arc::new(backend),
                local_root: None,
            })
        }
        #[cfg(feature = "s3")]
        Location::S3 { bucket, prefix } => {
            let own = s3_side(common, side)?;
            let backend = crate::backend::s3::S3Backend::connect(crate::backend::s3::S3Cfg {
                bucket: bucket.clone(),
                prefix: prefix.clone(),
                endpoint: own.endpoint,
                region: own.region,
                profile: own.profile,
                path_style: own.path_style,
                keys: own.keys,
                part_size: common.s3_part_size.max(5) * 1024 * 1024,
                verify_download: common.s3_verify_download,
                concurrency: common.transfers.max(1),
            })?;
            Ok(Opened {
                backend: Arc::new(backend),
                local_root: None,
            })
        }
        #[cfg(not(feature = "s3"))]
        Location::S3 { .. } => Err(Error::unsupported(
            "this build of brclone was compiled without S3 support",
        )),
    }
}

/// Open the source. If it names a single file, open its parent instead and restrict
/// the run to that one name.
///
/// A symlink named as the source is followed, whether it leads to a directory or to a
/// file: the user pointed at it. Symlinks found inside the tree are followed only
/// with `--copy-links`.
fn open_source(loc: &Location, cfg: &BackendCfg, filter: &mut Filter) -> Result<Opened> {
    let all = cfg.common.copy_links;
    let opened = open(
        loc,
        cfg,
        Follow {
            all,
            root_entry: None,
        },
        Side::Src,
    )?;
    let root = RelPath::root();
    match opened.backend.stat(&root)? {
        Some(m) if m.kind == crate::backend::Kind::Dir => Ok(opened),
        Some(m) if m.kind == crate::backend::Kind::File => {
            let (parent, name) = loc
                .split_last()
                .ok_or_else(|| Error::other("the source is a file with no parent directory"))?;
            filter.only_name = Some(name.clone());
            // The name may be a link to the file. It is copied under the name that
            // was given, with the content it leads to.
            open(
                &parent,
                cfg,
                Follow {
                    all,
                    root_entry: Some(name),
                },
                Side::Src,
            )
        }
        Some(m) if m.kind == crate::backend::Kind::Symlink => Err(Error::new(
            ErrKind::NotFound,
            format!(
                "source {} is a symlink that leads nowhere",
                opened.backend.describe()
            ),
        )),
        Some(m) => Err(Error::other(format!(
            "source {} is a {}, which cannot be copied",
            opened.backend.describe(),
            m.kind.as_str()
        ))),
        None => Err(Error::new(
            ErrKind::NotFound,
            format!("source {} does not exist", opened.backend.describe()),
        )),
    }
}

fn load_filter(common: &Common) -> Result<Filter> {
    let mut patterns = common.exclude.clone();
    for file in &common.exclude_from {
        let text = std::fs::read_to_string(file)
            .map_err(|e| Error::io(e, "read exclude file", file.display()))?;
        patterns.extend(text.lines().map(|l| l.to_string()));
    }
    Filter::new(&patterns)
}

fn default_report_root() -> PathBuf {
    if let Some(state) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(state).join("brclone").join("runs");
    }
    match std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        Some(home) => PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("brclone")
            .join("runs"),
        None => std::env::temp_dir().join("brclone-runs"),
    }
}

fn report_dir(common: &Common) -> Result<PathBuf> {
    let now = crate::backend::MTime::now().sec;
    let dir = match &common.report_dir {
        Some(d) => d.clone(),
        None => default_report_root().join(run_dir_name(now)),
    };
    canonical(&dir)
}

/// Turn a path below the source root into the relative path the engine uses.
fn rel_from_path(p: &Path) -> Option<RelPath> {
    let mut rel = RelPath::root();
    for comp in p.components() {
        match comp {
            Component::Normal(name) => rel = rel.join(name.as_bytes()).ok()?,
            _ => return None,
        }
    }
    Some(rel)
}

fn install_signal_handlers(cancel: &Arc<AtomicBool>) -> Result<()> {
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        // A second signal while the first is still being handled exits at once.
        signal_hook::flag::register_conditional_shutdown(sig, 130, cancel.clone())
            .map_err(|e| Error::other(format!("cannot install signal handler: {e}")))?;
        signal_hook::flag::register(sig, cancel.clone())
            .map_err(|e| Error::other(format!("cannot install signal handler: {e}")))?;
    }
    Ok(())
}

fn write_summary(dir: &Path, summary: &Value) -> Result<()> {
    let path = dir.join("summary.json");
    let text = serde_json::to_string_pretty(summary)
        .map_err(|e| Error::other(format!("cannot encode summary: {e}")))?;
    std::fs::write(&path, text + "\n").map_err(|e| Error::io(e, "write", path.display()))
}

fn num(v: &Value, path: &[&str]) -> u64 {
    let mut cur = v;
    for key in path {
        cur = &cur[*key];
    }
    cur.as_u64().unwrap_or(0)
}

fn print_copy_summary(ui: &Ui, s: &Value, dir: &Path) {
    let secs = s["elapsed_seconds"].as_f64().unwrap_or(0.0);
    let bytes = num(s, &["counts", "bytes_copied"]);
    let rate = if secs > 0.0 { bytes as f64 / secs } else { 0.0 };
    let dry = if s["dry_run"].as_bool().unwrap_or(false) {
        " (dry run: nothing was written)"
    } else {
        ""
    };
    ui.info(&format!(
        "copied {} entries, {} files, {} in {:.2} s ({}/s){dry}",
        num(s, &["counts", "copied"]),
        num(s, &["counts", "files_copied"]),
        human_bytes(bytes),
        secs,
        human_bytes(rate as u64),
    ));
    ui.info(&format!(
        "up to date {} | excluded {} | skipped {} | failed {}",
        num(s, &["counts", "up_to_date"]),
        num(s, &["counts", "excluded"]),
        num(s, &["counts", "skipped"]),
        num(s, &["counts", "failed"]),
    ));
    let confirmed = num(s, &["verification", "read_back_from_device_confirmed"]);
    let unconfirmed = num(s, &["verification", "read_back_from_device_not_confirmed"]);
    let unknown = num(s, &["verification", "read_back_from_device_unknown"]);
    if confirmed + unconfirmed + unknown > 0 {
        ui.info(&format!(
            "read back from the device: {confirmed} confirmed, {unconfirmed} served from cache, {unknown} unknown"
        ));
    }
    if s["audit"]["ran"].as_bool().unwrap_or(false) {
        ui.info(&format!(
            "audit: {} source entries, {} lost, {} changed during the run, {} only at the destination",
            num(s, &["audit", "source_entries"]),
            num(s, &["audit", "mismatches"]),
            num(s, &["audit", "changed_during_run"]),
            num(s, &["audit", "extra_at_destination"]),
        ));
    }
    let warnings =
        num(s, &["counts", "metadata_warnings"]) + num(s, &["audit", "mtime_mismatches"]);
    if warnings > 0 {
        ui.note(&format!(
            "{warnings} entries are in place and intact, but their mode, mtime or extended \
             attributes could not all be set (manifest.jsonl says which and why)"
        ));
    }
    let stale = num(s, &["counts", "stale_temp_files"]);
    if stale > 0 {
        ui.note(&format!(
            "{stale} temporary files from earlier interrupted runs are at the destination \
             (listed in summary.json; --clean-stale-temps removes them)"
        ));
    }
    if let Some(problems) = s["problems"].as_array() {
        for p in problems {
            ui.note(&format!("INCONSISTENT: {}", p.as_str().unwrap_or("?")));
        }
    }
    let not_processed = num(s, &["counts", "not_processed"]);
    if s["interrupted"].as_bool().unwrap_or(false) {
        ui.note(&format!(
            "interrupted: {not_processed} entries that were already seen were not processed, \
             and the scan itself may be incomplete"
        ));
    }
    let not_copied = num(s, &["counts", "skipped"])
        + num(s, &["counts", "failed"])
        + num(s, &["audit", "changed_during_run"])
        + num(s, &["audit", "mismatches"]);
    if not_copied > 0 {
        ui.note(&format!(
            "{not_copied} entries were NOT copied; they are listed in {}",
            dir.join("skipped.jsonl").display()
        ));
    }
    ui.info(&format!("report: {}", dir.display()));
}

fn run_copy_cmd(args: &CopyArgs, cancel: &Arc<AtomicBool>) -> Result<i32> {
    let common = &args.common;
    let ui = Ui::new(common.quiet);
    watchable(common, &ui);
    let run_id = random_u32();
    let cfg = BackendCfg {
        common,
        verify: match args.verify {
            VerifyArg::Media => VerifyMode::Media,
            VerifyArg::Cache => VerifyMode::Cache,
        },
        run_id,
        xattrs: args.xattrs,
    };
    let modify_window = match args.modify_window.as_str() {
        "auto" => None,
        other => Some(parse_duration(other)?),
    };

    let mut filter = load_filter(common)?;
    let src_loc = parse_location(&common.src)?;
    let dst_loc = parse_location(&common.dst)?;
    let src = open_source(&src_loc, &cfg, &mut filter)?;
    // A destination never follows links, whatever --copy-links says about the source.
    let dst = open(&dst_loc, &cfg, Follow::default(), Side::Dst)?;

    if let (Some(s), Some(d)) = (&src.local_root, &dst.local_root) {
        if s == d {
            return Err(Error::other(
                "source and destination are the same directory",
            ));
        }
        if filter.only_name.is_none() && inside(s, d).is_some() {
            return Err(Error::other(format!(
                "the destination {} is inside the source {}; the copy would feed on itself",
                d.display(),
                s.display()
            )));
        }
    }

    let dir = report_dir(common)?;
    // A report directory inside the source would be copied while it is being
    // written. Leave it out, and say so in excluded.jsonl like any other exclusion.
    if let Some(s) = &src.local_root
        && let Some(rel) = inside(s, &dir).and_then(|p| rel_from_path(&p))
        && !rel.is_root()
    {
        filter.self_exclude = Some(rel);
    }
    let strict = cfg!(debug_assertions) || std::env::var_os("BRCLONE_STRICT").is_some();
    let rec = Recorder::new(&dir, ui.clone(), strict)?;

    let opts = CopyOpts {
        transfers: common.transfers.max(1),
        checkers: common.checkers.max(1),
        checksum: args.checksum,
        retries: args.retries,
        dry_run: args.dry_run,
        audit: !args.no_audit,
        modify_window,
        clean_stale_temps: args.clean_stale_temps,
        run_id,
        stats_every: stats_every(common)?,
        xattrs: args.xattrs,
        streams: args.streams.max(1),
        split_from: args.split_from << 20,
        piece_len: args.piece_size << 20,
    };
    let started = crate::backend::MTime::now().sec;
    let RunResult {
        exit_code,
        mut summary,
    } = engine::run_copy(
        src.backend.as_ref(),
        dst.backend.as_ref(),
        &opts,
        &filter,
        &rec,
        cancel,
    )?;
    summary["started"] = Value::String(iso8601(started));
    write_summary(&dir, &summary)?;
    print_copy_summary(&ui, &summary, &dir);
    if common.json {
        println!("{summary}");
    }
    Ok(exit_code)
}

fn run_check_cmd(args: &CheckArgs, cancel: &Arc<AtomicBool>) -> Result<i32> {
    let common = &args.common;
    let ui = Ui::new(common.quiet);
    watchable(common, &ui);
    let cfg = BackendCfg {
        common,
        verify: VerifyMode::Cache,
        run_id: random_u32(),
        xattrs: false,
    };
    let mut filter = load_filter(common)?;
    let src = open_source(&parse_location(&common.src)?, &cfg, &mut filter)?;
    let dst = open(
        &parse_location(&common.dst)?,
        &cfg,
        Follow::default(),
        Side::Dst,
    )?;
    let dir = report_dir(common)?;
    let s3_involved = [&common.src, &common.dst]
        .iter()
        .any(|l| l.starts_with("s3://"));
    if s3_involved && !args.size_only && !common.s3_verify_download {
        ui.info(
            "note: S3 objects are compared by the checksums recorded when they were uploaded; \
             --s3-verify-download downloads and hashes them instead",
        );
    }
    let RunResult { exit_code, summary } = engine::compare::run_check(
        src.backend.as_ref(),
        dst.backend.as_ref(),
        &engine::compare::CheckOpts {
            filter: &filter,
            threads: common.checkers.max(1),
            size_only: args.size_only,
            cancel,
            ui: &ui,
            report_dir: &dir,
            stats_every: stats_every(common)?,
        },
    )?;
    write_summary(&dir, &summary)?;
    let d = &summary["differences"];
    let differences: u64 = [
        "missing",
        "type_differs",
        "size_differs",
        "content_differs",
        "target_differs",
    ]
    .iter()
    .map(|k| d[*k].as_u64().unwrap_or(0))
    .sum();
    ui.info(&format!(
        "checked {} source entries by {}: {} match, {} differ or are missing, {} errors, {} could not be compared, {} only at the destination",
        num(&summary, &["source_entries"]),
        summary["compared"].as_str().unwrap_or("?"),
        num(&summary, &["matched"]),
        differences,
        num(&summary, &["errors"]),
        num(&summary, &["unverifiable"]) + num(&summary, &["not_copyable"]),
        num(&summary, &["extra_at_destination"]),
    ));
    ui.info(&format!("report: {}", dir.display()));
    if common.json {
        println!("{summary}");
    }
    Ok(exit_code)
}

/// Run the program and return its exit code.
pub fn main_entry() -> i32 {
    crate::platform::ignore_file_size_signal();
    let cli = Cli::parse();
    let cancel = Arc::new(AtomicBool::new(false));
    let result = match &cli.cmd {
        Cmd::Serve => crate::serve::run(),
        Cmd::Copy(args) => {
            install_signal_handlers(&cancel).and_then(|_| run_copy_cmd(args, &cancel))
        }
        Cmd::Check(args) => {
            install_signal_handlers(&cancel).and_then(|_| run_check_cmd(args, &cancel))
        }
    };
    match result {
        Ok(code) => code,
        Err(e) => {
            eprintln!("brclone: {e}");
            EXIT_SETUP
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations() {
        assert_eq!(
            parse_location("/a/b").unwrap(),
            Location::Local("/a/b".into())
        );
        assert_eq!(
            parse_location("./with:colon").unwrap(),
            Location::Local("./with:colon".into())
        );
        assert_eq!(
            parse_location("box:data/x").unwrap(),
            Location::Ssh {
                host: "box".into(),
                port: None,
                path: "data/x".into()
            }
        );
        assert_eq!(
            parse_location("ssh://me@box:2222/srv/x").unwrap(),
            Location::Ssh {
                host: "me@box".into(),
                port: Some(2222),
                path: "/srv/x".into()
            }
        );
        assert_eq!(
            parse_location("s3://bkt/a/b/").unwrap(),
            Location::S3 {
                bucket: "bkt".into(),
                prefix: "a/b".into()
            }
        );
        assert_eq!(
            parse_location("s3://bkt").unwrap(),
            Location::S3 {
                bucket: "bkt".into(),
                prefix: "".into()
            }
        );
        assert!(parse_location("s3://").is_err());
        assert!(parse_location("ssh://host").is_err());
        // An option smuggled in as a host name must not reach the ssh command line.
        assert!(parse_location("-oProxyCommand=x:path").is_err());
        assert!(parse_location("ssh://-oProxyCommand=x/path").is_err());
    }

    #[test]
    fn split_last_component() {
        let (parent, name) = parse_location("/a/b/c.txt").unwrap().split_last().unwrap();
        assert_eq!(parent, Location::Local("/a/b".into()));
        assert_eq!(name, b"c.txt");
        let (parent, name) = parse_location("s3://bkt/k").unwrap().split_last().unwrap();
        assert_eq!(
            parent,
            Location::S3 {
                bucket: "bkt".into(),
                prefix: "".into()
            }
        );
        assert_eq!(name, b"k");
        assert!(parse_location("s3://bkt").unwrap().split_last().is_none());
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("2s").unwrap(), Duration::from_secs(2));
        assert_eq!(parse_duration("100ms").unwrap(), Duration::from_millis(100));
        assert_eq!(parse_duration("1").unwrap(), Duration::from_secs(1));
        assert!(parse_duration("fast").is_err());
        assert!(parse_duration("3 parsecs").is_err());
    }
}
