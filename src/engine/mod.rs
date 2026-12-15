//! The copy engine.
//!
//! Three kinds of threads work on a run:
//!
//! - **checkers** walk the source and the destination one directory at a time and
//!   decide what to do with each entry (`scan`);
//! - **transfer workers** stream files into temporary names at the destination
//!   (`transfer`);
//! - one **committer** hands batches of written files to the destination backend,
//!   which verifies them and renames them into place.
//!
//! When all of that is done, the audit (`compare`) lists both sides again and checks
//! that every source entry really is at the destination.

pub mod compare;
pub mod queue;
pub mod record;
pub mod scan;
pub mod status;
pub mod transfer;

use crate::backend::{Backend, Caps, Kind, MTime, Meta};
use crate::error::{Error, Result};
use crate::hash::Compare;
use crate::relpath::RelPath;
use globset::{Candidate, GlobBuilder, GlobSet, GlobSetBuilder};
use record::Recorder;
use serde_json::{Value, json};
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Which end of the copy an error came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Src,
    Dst,
}

/// Exclude patterns, in the style of `.gitignore`:
///
/// - a pattern without `/` matches a name at any depth (`*.o`, `node_modules`);
/// - a pattern with `/` matches the path from the root of the copy (`build/out`,
///   `/top-only`, `docs/**/*.pdf`);
/// - a trailing `/` restricts the pattern to directories.
#[derive(Default)]
pub struct Filter {
    names: Option<GlobSet>,
    name_rules: Vec<Rule>,
    paths: Option<GlobSet>,
    path_rules: Vec<Rule>,
    /// Single-file mode: only this name, directly under the root, is copied.
    pub only_name: Option<Vec<u8>>,
    /// This run's own report directory, when it lies inside the source.
    pub self_exclude: Option<RelPath>,
}

struct Rule {
    pattern: String,
    dir_only: bool,
}

impl Filter {
    pub fn new(patterns: &[String]) -> Result<Filter> {
        let mut names = GlobSetBuilder::new();
        let mut paths = GlobSetBuilder::new();
        let mut f = Filter::default();
        for raw in patterns {
            let original = raw.trim();
            if original.is_empty() || original.starts_with('#') {
                continue;
            }
            let (body, dir_only) = match original.strip_suffix('/') {
                Some(b) => (b, true),
                None => (original, false),
            };
            let rule = Rule {
                pattern: original.to_string(),
                dir_only,
            };
            let build = |p: &str| {
                GlobBuilder::new(p)
                    .literal_separator(true)
                    .backslash_escape(true)
                    .build()
                    .map_err(|e| Error::other(format!("bad exclude pattern {original:?}: {e}")))
            };
            if body.contains('/') {
                paths.add(build(body.trim_start_matches('/'))?);
                f.path_rules.push(rule);
            } else {
                names.add(build(body)?);
                f.name_rules.push(rule);
            }
        }
        let finish = |b: GlobSetBuilder| {
            b.build()
                .map_err(|e| Error::other(format!("bad exclude patterns: {e}")))
        };
        if !f.name_rules.is_empty() {
            f.names = Some(finish(names)?);
        }
        if !f.path_rules.is_empty() {
            f.paths = Some(finish(paths)?);
        }
        Ok(f)
    }

    /// The pattern that excludes this entry, if any.
    pub fn excluded(&self, path: &RelPath, is_dir: bool) -> Option<&str> {
        if self.self_exclude.as_ref() == Some(path) {
            return Some("(this run's report directory)");
        }
        if let (Some(set), Some(name)) = (&self.names, path.file_name()) {
            let cand = Candidate::new(std::ffi::OsStr::from_bytes(name));
            for i in set.matches_candidate(&cand) {
                let rule = &self.name_rules[i];
                if is_dir || !rule.dir_only {
                    return Some(&rule.pattern);
                }
            }
        }
        if let Some(set) = &self.paths {
            let cand = Candidate::new(std::ffi::OsStr::from_bytes(path.as_bytes()));
            for i in set.matches_candidate(&cand) {
                let rule = &self.path_rules[i];
                if is_dir || !rule.dir_only {
                    return Some(&rule.pattern);
                }
            }
        }
        None
    }

    /// Whether an entry directly under the root is outside a single-file request.
    pub fn outside_request(&self, dir: &RelPath, name: &[u8]) -> bool {
        match &self.only_name {
            Some(only) => dir.is_root() && name != only.as_slice(),
            None => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CopyOpts {
    pub transfers: usize,
    pub checkers: usize,
    /// Compare content hashes even when size and mtime match.
    pub checksum: bool,
    pub retries: u32,
    pub dry_run: bool,
    pub audit: bool,
    /// Override for how close two mtimes must be to count as equal.
    pub modify_window: Option<Duration>,
    pub clean_stale_temps: bool,
    pub run_id: u32,
    /// How often to print a line of progress when the output is not a terminal
    /// (on a terminal the line is redrawn all the time). Zero for never.
    pub stats_every: Duration,
    /// Extended attributes were asked for. The backends do the work; this is here
    /// to say so when the destination cannot hold them.
    pub xattrs: bool,
    /// How many pieces of one large file are copied at once. One means never
    /// split a file.
    pub streams: usize,
    /// A file at least this large is copied in pieces, where both ends can.
    pub split_from: u64,
    /// The size of a piece.
    pub piece_len: u64,
}

/// Start a thread that has a name, which is how the list of what each thread is
/// doing tells them apart.
pub(crate) fn named<'scope, 'env>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    name: String,
    f: impl FnOnce() + Send + 'scope,
) {
    std::thread::Builder::new()
        .name(name)
        .spawn_scoped(scope, f)
        .expect("cannot start a thread");
}

/// List a directory, on record for as long as that takes.
pub(crate) fn listing<T>(side: &str, dir: &RelPath, list: impl FnOnce() -> T) -> T {
    let _doing = crate::activity::doing(if dir.is_root() {
        format!("listing the top directory of the {side}")
    } else {
        format!("listing {side} directory {dir}")
    });
    list()
}

/// The extended attributes to give the destination's copy of something whose
/// source metadata is `src`: the source's, where they were read and the
/// destination can hold them.
pub(crate) fn wanted_xattrs(ctx: &Ctx, src: &Meta) -> Option<crate::backend::Xattrs> {
    if ctx.dst_caps.xattrs {
        src.xattrs.clone()
    } else {
        None
    }
}

/// Everything the worker threads share.
pub struct Ctx<'a> {
    pub src: &'a dyn Backend,
    pub dst: &'a dyn Backend,
    pub opts: &'a CopyOpts,
    pub filter: &'a Filter,
    pub rec: &'a Recorder,
    pub cancel: &'a AtomicBool,
    pub src_caps: Caps,
    pub dst_caps: Caps,
    pub window: Duration,
}

impl Ctx<'_> {
    pub fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }

    pub fn mtime_equal(&self, a: Option<MTime>, b: Option<MTime>) -> bool {
        match (a, b) {
            (Some(a), Some(b)) => a.abs_diff(b) <= self.window,
            _ => false,
        }
    }
}

/// A compact identity of a source entry as a listing shows it: path and kind, plus
/// size and mtime for files. The scan records it for every entry it brought to the
/// destination; the audit recomputes it from a fresh listing. A source entry whose
/// fingerprint is unchanged but which is not at the destination was lost by this
/// program, as opposed to having changed while it ran.
pub fn fingerprint(path: &RelPath, meta: &Meta) -> u64 {
    let mut h = xxhash_rust::xxh3::Xxh3::new();
    h.update(path.as_bytes());
    h.update(&[0, meta.kind as u8]);
    if meta.kind == Kind::File {
        h.update(&meta.size.to_le_bytes());
        match meta.mtime {
            Some(m) => {
                h.update(&[1]);
                h.update(&m.sec.to_le_bytes());
                h.update(&m.nsec.to_le_bytes());
            }
            None => h.update(&[0]),
        }
    }
    h.digest()
}

/// Compare the content of one path on both sides by hash. If the two sides have no
/// hash in common, ask the side that can compute for MD5 and try again.
pub fn compare_content(
    src: &dyn Backend,
    dst: &dyn Backend,
    path: &RelPath,
) -> std::result::Result<Compare, (Side, Error)> {
    let hd = dst.hash(path, false).map_err(|e| (Side::Dst, e))?;
    let hs = src.hash(path, false).map_err(|e| (Side::Src, e))?;
    match hs.compare(&hd) {
        Compare::Incomparable => {
            if hd.md5.is_some() && hs.md5.is_none() {
                let hs = src.hash(path, true).map_err(|e| (Side::Src, e))?;
                Ok(hs.compare(&hd))
            } else if hs.md5.is_some() && hd.md5.is_none() {
                let hd = dst.hash(path, true).map_err(|e| (Side::Dst, e))?;
                Ok(hs.compare(&hd))
            } else {
                Ok(Compare::Incomparable)
            }
        }
        other => Ok(other),
    }
}

pub struct RunResult {
    pub exit_code: i32,
    pub summary: Value,
}

pub const EXIT_OK: i32 = 0;
pub const EXIT_INCOMPLETE: i32 = 1;
pub const EXIT_SETUP: i32 = 2;
pub const EXIT_INCONSISTENT: i32 = 3;
pub const EXIT_INTERRUPTED: i32 = 130;

fn load(a: &std::sync::atomic::AtomicU64) -> u64 {
    a.load(Ordering::Relaxed)
}

/// Copy everything from `src` into `dst`. Never deletes anything at the destination.
pub fn run_copy(
    src: &dyn Backend,
    dst: &dyn Backend,
    opts: &CopyOpts,
    filter: &Filter,
    rec: &Recorder,
    cancel: &AtomicBool,
) -> Result<RunResult> {
    let started = Instant::now();

    if !opts.dry_run {
        dst.prepare_dest()?;
    }
    let src_caps = src.caps();
    let dst_caps = dst.caps();
    if opts.xattrs && !dst_caps.xattrs {
        rec.ui()
            .note("note: the destination cannot hold extended attributes, so none are copied");
    }
    let window = opts
        .modify_window
        .unwrap_or_else(|| src_caps.mtime_window.max(dst_caps.mtime_window));
    let ctx = Ctx {
        src,
        dst,
        opts,
        filter,
        rec,
        cancel,
        src_caps,
        dst_caps,
        window,
    };

    // The thread that keeps the user told where the run is lives through every
    // phase, not only the scan: the last ones can take as long and used to be silent.
    let done = AtomicBool::new(false);
    let phases = std::thread::scope(|s| {
        named(s, "status".to_string(), || {
            status::run(
                rec.ui(),
                opts.stats_every,
                &done,
                &|| load(&rec.c.bytes_moved),
                &|rate| status::copy_line(&rec.c, rate),
            )
        });
        let out = (|| -> Result<_> {
            let scan_out = scan::run(&ctx)?;
            let interrupted = ctx.cancelled();

            // Everything is in place (or accounted for). Make it durable before
            // saying so.
            let mut finish_error = None;
            if !opts.dry_run && !interrupted {
                crate::activity::phase("final sync");
                if let Err(e) = dst.finish() {
                    rec.ui()
                        .note(&format!("final sync of the destination failed: {e}"));
                    finish_error = Some(e.msg);
                }
            }

            let mut audit_json = json!({ "ran": false });
            if opts.audit && !opts.dry_run && !interrupted {
                crate::activity::phase("audit");
                let stats = compare::audit(&ctx);
                audit_json = json!({
                    "ran": true,
                    "source_entries": stats.src_entries,
                    "matched": stats.matched,
                    "mismatches": load(&rec.c.audit_mismatch),
                    "changed_during_run": load(&rec.c.changed_during_run),
                    "mtime_mismatches": load(&rec.c.mtime_mismatch),
                    "extra_at_destination": load(&rec.c.extras_at_dest),
                });
            }
            Ok((scan_out, interrupted, finish_error, audit_json))
        })();
        done.store(true, Ordering::SeqCst);
        out
    });
    rec.ui().clear();
    let (scan_out, interrupted, finish_error, audit_json) = phases?;
    let interrupted = interrupted || ctx.cancelled();

    let problems = rec.close(interrupted);
    let c = &rec.c;
    let not_copied = load(&c.skipped) + load(&c.failed) + load(&c.changed_during_run);
    let exit_code = if interrupted {
        EXIT_INTERRUPTED
    } else if !problems.is_empty() || load(&c.audit_mismatch) > 0 || finish_error.is_some() {
        EXIT_INCONSISTENT
    } else if not_copied > 0 {
        EXIT_INCOMPLETE
    } else {
        EXIT_OK
    };

    let elapsed = started.elapsed();
    let storage_io = match crate::platform::storage_io() {
        Some((read, written)) => json!({ "read_bytes": read, "write_bytes": written }),
        None => Value::Null,
    };
    let mut counts = c.to_json();
    counts["not_processed"] = json!(load(&c.seen).saturating_sub(c.accounted()));
    let summary = json!({
        "tool": "brclone",
        "version": env!("CARGO_PKG_VERSION"),
        "command": "copy",
        "source": src.describe(),
        "destination": dst.describe(),
        "dry_run": opts.dry_run,
        "interrupted": interrupted,
        "exit_code": exit_code,
        "elapsed_seconds": elapsed.as_secs_f64(),
        "counts": counts,
        "verification": {
            "read_back_from_device_confirmed": load(&c.media_confirmed),
            "read_back_from_device_not_confirmed": load(&c.media_unconfirmed),
            "read_back_from_device_unknown": load(&c.media_unknown),
            "checked_against_source_checksum": load(&c.source_checked),
            "mtime_window_ns": window.as_nanos() as u64,
            "local_storage_io": storage_io,
        },
        "audit": audit_json,
        "stale_temp_files": scan_out.stale_temps,
        "problems": problems,
        "final_sync_error": finish_error,
        "report_dir": rec.dir.display().to_string(),
    });
    Ok(RunResult { exit_code, summary })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> RelPath {
        RelPath::from_bytes(s.as_bytes()).unwrap()
    }

    #[test]
    fn name_patterns_match_at_any_depth() {
        let f = Filter::new(&["*.o".into(), "node_modules/".into()]).unwrap();
        assert_eq!(f.excluded(&p("a.o"), false), Some("*.o"));
        assert_eq!(f.excluded(&p("x/y/a.o"), false), Some("*.o"));
        assert_eq!(f.excluded(&p("x/y/a.c"), false), None);
        assert_eq!(
            f.excluded(&p("x/node_modules"), true),
            Some("node_modules/")
        );
        // A file of that name is not a directory, so the rule does not apply.
        assert_eq!(f.excluded(&p("x/node_modules"), false), None);
    }

    #[test]
    fn path_patterns_are_anchored_at_the_root() {
        let f = Filter::new(&["/build/out".into(), "docs/**/*.pdf".into()]).unwrap();
        assert_eq!(f.excluded(&p("build/out"), true), Some("/build/out"));
        assert_eq!(f.excluded(&p("x/build/out"), true), None);
        assert_eq!(
            f.excluded(&p("docs/a/b/c.pdf"), false),
            Some("docs/**/*.pdf")
        );
        assert_eq!(f.excluded(&p("docs/c.txt"), false), None);
    }

    #[test]
    fn star_does_not_cross_directories() {
        let f = Filter::new(&["a/*.txt".into()]).unwrap();
        assert!(f.excluded(&p("a/x.txt"), false).is_some());
        assert!(f.excluded(&p("a/b/x.txt"), false).is_none());
    }

    #[test]
    fn single_file_mode_limits_the_root() {
        let f = Filter {
            only_name: Some(b"one".to_vec()),
            ..Filter::default()
        };
        assert!(f.outside_request(&RelPath::root(), b"two"));
        assert!(!f.outside_request(&RelPath::root(), b"one"));
        assert!(!f.outside_request(&p("one"), b"two"));
    }
}
