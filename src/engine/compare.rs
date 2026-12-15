//! Compares what is at the source with what is at the destination.
//!
//! Two users: the audit at the end of every copy (names, types and sizes; it shares
//! no bookkeeping with the transfer code, so it catches an entry the pipeline lost),
//! and the `check` command (the same walk, plus content hashes).

use super::queue::{Queue, Tracker};
use super::{
    Ctx, EXIT_INCOMPLETE, EXIT_INTERRUPTED, EXIT_OK, Filter, RunResult, Side, compare_content,
    fingerprint,
};
use crate::backend::{Backend, Caps, Kind, Meta, temp_run_id};
use crate::error::{ErrKind, Error, Result};
use crate::hash::Compare;
use crate::relpath::RelPath;
use crate::ui::Ui;
use serde_json::json;
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum What {
    /// Not at the destination.
    Missing,
    /// A different kind of entry at the destination.
    Type,
    Size,
    /// Same size, different modification time (metadata-only comparison).
    Mtime,
    Content,
    /// A symlink pointing somewhere else.
    Target,
    /// Present on both sides but there is no way to compare the content.
    Unverifiable,
    /// Cannot exist at the destination at all (special file, symlink on an object
    /// store, non-UTF-8 name).
    NotCopyable,
    /// Shares its name with another entry of the same source directory.
    NameConflict,
    SrcError,
    DstError,
    /// Only at the destination.
    Extra,
}

impl What {
    pub fn as_str(self) -> &'static str {
        match self {
            What::Missing => "missing",
            What::Type => "type_differs",
            What::Size => "size_differs",
            What::Mtime => "mtime_differs",
            What::Content => "content_differs",
            What::Target => "target_differs",
            What::Unverifiable => "unverifiable",
            What::NotCopyable => "not_copyable",
            What::NameConflict => "name_conflict",
            What::SrcError => "source_error",
            What::DstError => "destination_error",
            What::Extra => "extra",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Diff {
    pub path: RelPath,
    pub kind: Kind,
    pub what: What,
    pub detail: String,
    /// The source entry as this walk's listing showed it, where there is one.
    pub src_meta: Option<Meta>,
}

pub struct CompareCfg<'a> {
    pub src: &'a dyn Backend,
    pub dst: &'a dyn Backend,
    pub filter: &'a Filter,
    pub dst_caps: Caps,
    pub window: Duration,
    pub threads: usize,
    /// Compare file content by hash, not just size and mtime.
    pub content: bool,
    pub cancel: &'a AtomicBool,
    /// Paths to leave alone (and not descend into).
    pub skip: &'a (dyn Fn(&RelPath) -> bool + Sync),
}

#[derive(Debug, Default, Clone, Copy)]
pub struct CompareStats {
    pub src_entries: u64,
    pub matched: u64,
}

struct Walk<'a> {
    cfg: &'a CompareCfg<'a>,
    sink: &'a (dyn Fn(Diff) + Sync),
    q: Queue<RelPath>,
    pending: Tracker,
    src_entries: AtomicU64,
    matched: AtomicU64,
}

/// Walk both trees and report every difference to `sink`.
pub fn walk(cfg: &CompareCfg, sink: &(dyn Fn(Diff) + Sync)) -> CompareStats {
    let w = Walk {
        cfg,
        sink,
        q: Queue::new(usize::MAX),
        pending: Tracker::new(),
        src_entries: AtomicU64::new(0),
        matched: AtomicU64::new(0),
    };
    let root = RelPath::root();
    if !(cfg.skip)(&root) {
        w.pending.add();
        w.q.push_force(root);
    }
    std::thread::scope(|s| {
        for i in 0..cfg.threads.max(1) {
            super::named(s, format!("compare-{}", i + 1), || {
                while let Some(dir) = w.q.pop_newest() {
                    if !w.cfg.cancel.load(Ordering::Relaxed) {
                        let outcome =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                compare_dir(&w, &dir)
                            }));
                        if outcome.is_err() {
                            (w.sink)(Diff {
                                path: dir.clone(),
                                kind: Kind::Dir,
                                what: What::SrcError,
                                detail: "internal error while comparing this directory".into(),
                                src_meta: None,
                            });
                        }
                    }
                    w.pending.done();
                }
            });
        }
        w.pending.wait_zero();
        w.q.close();
    });
    CompareStats {
        src_entries: w.src_entries.load(Ordering::Relaxed),
        matched: w.matched.load(Ordering::Relaxed),
    }
}

fn compare_dir(w: &Walk, dir: &RelPath) {
    let cfg = w.cfg;
    let report = |path: &RelPath, kind: Kind, what: What, detail: String, meta: Option<&Meta>| {
        (w.sink)(Diff {
            path: path.clone(),
            kind,
            what,
            detail,
            src_meta: meta.cloned(),
        })
    };

    let src_list = match super::listing("source", dir, || cfg.src.list(dir)) {
        Ok(l) => l,
        Err(e) => {
            report(dir, Kind::Dir, What::SrcError, e.msg, None);
            return;
        }
    };
    let dst_list = match super::listing("destination", dir, || cfg.dst.list(dir)) {
        Ok(l) => l,
        Err(e) => {
            report(dir, Kind::Dir, What::DstError, e.msg, None);
            return;
        }
    };
    let mut dst_map: HashMap<Vec<u8>, Meta> = HashMap::new();
    let mut dst_links: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    for e in dst_list.entries {
        if temp_run_id(&e.name).is_none() {
            if let Some(target) = e.link {
                dst_links.insert(e.name.clone(), target);
            }
            dst_map.insert(e.name, e.meta);
        }
    }
    // Subdirectories to compare next. Announced together before they are queued,
    // so that a remote side can fetch their listings in one request.
    let mut next: Vec<RelPath> = Vec::new();
    for b in dst_list.bad {
        if let Ok(path) = dir.join(&b.name)
            && !(cfg.skip)(&path)
        {
            report(&path, Kind::Unknown, What::DstError, b.error.msg, None);
        }
    }

    for b in &src_list.bad {
        if cfg.filter.outside_request(dir, &b.name) {
            continue;
        }
        if b.error.kind == ErrKind::Conflict {
            // The entry it collides with is listed normally and owns the path.
            if let Ok(path) = dir.join(&b.name) {
                w.src_entries.fetch_add(1, Ordering::Relaxed);
                crate::activity::COMPARED.fetch_add(1, Ordering::Relaxed);
                report(
                    &path,
                    Kind::Unknown,
                    What::NameConflict,
                    b.error.msg.clone(),
                    None,
                );
            }
            continue;
        }
        if let Ok(path) = dir.join(&b.name) {
            dst_map.remove(&b.name);
            if !(cfg.skip)(&path) {
                w.src_entries.fetch_add(1, Ordering::Relaxed);
                crate::activity::COMPARED.fetch_add(1, Ordering::Relaxed);
                report(
                    &path,
                    Kind::Unknown,
                    What::SrcError,
                    b.error.msg.clone(),
                    None,
                );
            }
        }
    }

    for e in &src_list.entries {
        if cfg.filter.outside_request(dir, &e.name) {
            continue;
        }
        // Names that cannot form a path are reported by the scan; they cannot be
        // looked up here either.
        let Ok(path) = dir.join(&e.name) else {
            continue;
        };
        let there = dst_map.remove(&e.name);
        let kind = e.meta.kind;
        if temp_run_id(&e.name).is_some()
            || cfg.filter.excluded(&path, kind == Kind::Dir).is_some()
            || (cfg.skip)(&path)
        {
            continue;
        }
        w.src_entries.fetch_add(1, Ordering::Relaxed);
        crate::activity::COMPARED.fetch_add(1, Ordering::Relaxed);
        let ok = || {
            w.matched.fetch_add(1, Ordering::Relaxed);
        };

        if kind.is_special() {
            report(
                &path,
                kind,
                What::NotCopyable,
                format!("a {} cannot be copied", kind.as_str()),
                Some(&e.meta),
            );
            continue;
        }
        if cfg.dst_caps.utf8_names && path.as_str().is_none() {
            report(
                &path,
                kind,
                What::NotCopyable,
                "the destination requires names to be valid UTF-8".into(),
                Some(&e.meta),
            );
            continue;
        }
        let type_differs = |d: &Meta| {
            report(
                &path,
                kind,
                What::Type,
                format!("destination has a {}", d.kind.as_str()),
                Some(&e.meta),
            )
        };
        let missing = |detail: &str| {
            report(
                &path,
                kind,
                What::Missing,
                detail.to_string(),
                Some(&e.meta),
            )
        };

        match kind {
            Kind::Dir => {
                if !cfg.dst_caps.dirs {
                    // Directories are implied by the objects below them.
                    ok();
                    next.push(path);
                    continue;
                }
                match &there {
                    Some(d) if d.kind == Kind::Dir => {
                        ok();
                        next.push(path);
                    }
                    Some(d) => type_differs(d),
                    None => missing("the directory and everything in it"),
                }
            }
            Kind::Symlink => {
                if !cfg.dst_caps.symlinks {
                    report(
                        &path,
                        kind,
                        What::NotCopyable,
                        "the destination cannot hold symbolic links".into(),
                        Some(&e.meta),
                    );
                    continue;
                }
                match &there {
                    Some(d) if d.kind == Kind::Symlink => {
                        // The listings usually carry the targets already.
                        let src_target = match &e.link {
                            Some(t) => Ok(t.clone()),
                            None => cfg.src.readlink(&path),
                        };
                        let dst_target = match dst_links.get(&e.name) {
                            Some(t) => Ok(t.clone()),
                            None => cfg.dst.readlink(&path),
                        };
                        match (src_target, dst_target) {
                            (Ok(a), Ok(b)) if a == b => ok(),
                            (Ok(_), Ok(_)) => report(
                                &path,
                                kind,
                                What::Target,
                                "the links point to different targets".into(),
                                Some(&e.meta),
                            ),
                            (Err(err), _) => {
                                report(&path, kind, What::SrcError, err.msg, Some(&e.meta))
                            }
                            (_, Err(err)) => {
                                report(&path, kind, What::DstError, err.msg, Some(&e.meta))
                            }
                        }
                    }
                    Some(d) => type_differs(d),
                    None => missing(""),
                }
            }
            _ => match &there {
                None => missing(""),
                Some(d) if d.kind != Kind::File => type_differs(d),
                Some(d) if d.size != e.meta.size => report(
                    &path,
                    kind,
                    What::Size,
                    format!("source {} bytes, destination {} bytes", e.meta.size, d.size),
                    Some(&e.meta),
                ),
                Some(d) if cfg.content => match compare_content(cfg.src, cfg.dst, &path) {
                    Ok(Compare::Equal) => ok(),
                    Ok(Compare::Different) => report(
                        &path,
                        kind,
                        What::Content,
                        "same size, different checksum".into(),
                        Some(&e.meta),
                    ),
                    Ok(Compare::Incomparable) => report(
                        &path,
                        kind,
                        What::Unverifiable,
                        "the two sides have no checksum in common".into(),
                        Some(&e.meta),
                    ),
                    Err((Side::Src, err)) => {
                        report(&path, kind, What::SrcError, err.msg, Some(&e.meta))
                    }
                    Err((Side::Dst, err)) => {
                        let _ = d;
                        report(&path, kind, What::DstError, err.msg, Some(&e.meta))
                    }
                },
                Some(d) => match (e.meta.mtime, d.mtime) {
                    (Some(a), Some(b)) if a.abs_diff(b) > cfg.window => report(
                        &path,
                        kind,
                        What::Mtime,
                        format!(
                            "source mtime {}, destination mtime {}",
                            a.to_decimal(),
                            b.to_decimal()
                        ),
                        Some(&e.meta),
                    ),
                    _ => ok(),
                },
            },
        }
    }

    for (name, meta) in dst_map {
        if let Ok(path) = dir.join(&name) {
            report(&path, meta.kind, What::Extra, String::new(), None);
        }
    }

    cfg.src.will_list(&next);
    cfg.dst.will_list(&next);
    for path in next {
        w.pending.add();
        w.q.push_force(path);
    }
}

/// The check at the end of a copy: is every source entry that was not already
/// written down as skipped really at the destination?
pub fn audit(ctx: &Ctx) -> CompareStats {
    let rec = ctx.rec;
    // The audit is only worth something if it looks at both sides as they are now,
    // not at listings that were fetched while the copy was still running.
    ctx.src.forget_fetched();
    ctx.dst.forget_fetched();
    let noted = rec.noted_snapshot();
    let cfg = CompareCfg {
        src: ctx.src,
        dst: ctx.dst,
        filter: ctx.filter,
        dst_caps: ctx.dst_caps,
        window: ctx.window,
        threads: ctx.opts.checkers,
        content: false,
        cancel: ctx.cancel,
        skip: &|p| noted.contains(p),
    };
    walk(&cfg, &|d: Diff| {
        // If the source entry still looks exactly as it did when the scan marked it
        // as copied or up to date, the destination should have it: this run lost
        // it. Otherwise the entry is new or was modified after the scan passed.
        let unchanged = d
            .src_meta
            .as_ref()
            .is_some_and(|m| rec.was_delivered(fingerprint(&d.path, m)));
        let recent = !unchanged;
        let reason = if recent {
            "changed_during_run"
        } else {
            "audit_mismatch"
        };
        match d.what {
            What::Extra => {
                rec.c.extras_at_dest.fetch_add(1, Ordering::Relaxed);
            }
            // The scan reports these itself; they have no path to look up here.
            What::NameConflict => {}
            What::Mtime if !recent => {
                // Content was verified when it was written; the destination just
                // could not keep the time.
                rec.c.mtime_mismatch.fetch_add(1, Ordering::Relaxed);
            }
            what => {
                let detail = if d.detail.is_empty() {
                    what.as_str().to_string()
                } else {
                    format!("{}: {}", what.as_str(), d.detail)
                };
                rec.audit_finding(&d.path, d.kind, reason, &detail);
            }
        }
    })
}

pub struct CheckOpts<'a> {
    pub filter: &'a Filter,
    pub threads: usize,
    /// Compare names, types and sizes only.
    pub size_only: bool,
    pub cancel: &'a AtomicBool,
    pub ui: &'a Ui,
    pub report_dir: &'a Path,
    /// How often a line of progress goes into a log; zero for never.
    pub stats_every: Duration,
}

/// The `check` command: compare two trees without changing either.
pub fn run_check(src: &dyn Backend, dst: &dyn Backend, opts: &CheckOpts) -> Result<RunResult> {
    let CheckOpts {
        filter,
        threads,
        size_only,
        cancel,
        ui,
        report_dir,
        stats_every,
    } = *opts;
    let started = std::time::Instant::now();
    let root = RelPath::root();
    match src.stat(&root)? {
        Some(m) if m.kind == Kind::Dir => {}
        Some(_) => return Err(Error::other("the source is not a directory")),
        None => {
            return Err(Error::new(
                ErrKind::NotFound,
                format!("source {} does not exist", src.describe()),
            ));
        }
    }
    match dst.stat(&root)? {
        Some(m) if m.kind == Kind::Dir => {}
        Some(_) => return Err(Error::other("the destination is not a directory")),
        None => {
            return Err(Error::new(
                ErrKind::NotFound,
                format!("destination {} does not exist", dst.describe()),
            ));
        }
    }

    std::fs::create_dir_all(report_dir)
        .map_err(|e| Error::io(e, "create report directory", report_dir.display()))?;
    let out_path = report_dir.join("check.jsonl");
    let out =
        std::fs::File::create(&out_path).map_err(|e| Error::io(e, "create", out_path.display()))?;
    let out = Mutex::new(std::io::BufWriter::new(out));

    let counts: HashMap<&'static str, AtomicU64> = [
        What::Missing,
        What::Type,
        What::Size,
        What::Mtime,
        What::Content,
        What::Target,
        What::Unverifiable,
        What::NotCopyable,
        What::NameConflict,
        What::SrcError,
        What::DstError,
        What::Extra,
    ]
    .into_iter()
    .map(|w| (w.as_str(), AtomicU64::new(0)))
    .collect();
    let write_failed = AtomicBool::new(false);

    let cfg = CompareCfg {
        src,
        dst,
        filter,
        dst_caps: dst.caps(),
        window: Duration::ZERO,
        threads,
        content: !size_only,
        cancel,
        skip: &|_| false,
    };
    crate::activity::phase("check");
    let done = AtomicBool::new(false);
    let stats = std::thread::scope(|scope| {
        super::named(scope, "status".to_string(), || {
            super::status::run(ui, stats_every, &done, &|| 0, &|_| {
                format!(
                    "compared {} entries",
                    crate::activity::COMPARED.load(Ordering::Relaxed)
                )
            })
        });
        let stats = walk(&cfg, &|d: Diff| {
            // Without content comparison, differing times alone say nothing.
            if d.what == What::Mtime {
                return;
            }
            counts[d.what.as_str()].fetch_add(1, Ordering::Relaxed);
            let mut obj = serde_json::Map::new();
            super::record::path_fields(&mut obj, &d.path);
            obj.insert("kind".into(), json!(d.kind.as_str()));
            obj.insert("difference".into(), json!(d.what.as_str()));
            obj.insert("detail".into(), json!(d.detail));
            let line = serde_json::Value::Object(obj);
            let mut o = out.lock().unwrap();
            if writeln!(o, "{line}").is_err() {
                write_failed.store(true, Ordering::Relaxed);
            }
            drop(o);
            if d.detail.is_empty() {
                ui.note(&format!("{}: {}", d.what.as_str(), d.path));
            } else {
                ui.note(&format!("{}: {}: {}", d.what.as_str(), d.path, d.detail));
            }
        });
        done.store(true, Ordering::SeqCst);
        stats
    });
    ui.clear();
    if out.lock().unwrap().flush().is_err() {
        write_failed.store(true, Ordering::Relaxed);
    }

    let n = |w: What| counts[w.as_str()].load(Ordering::Relaxed);
    let differences =
        n(What::Missing) + n(What::Type) + n(What::Size) + n(What::Content) + n(What::Target);
    let errors = n(What::SrcError) + n(What::DstError);
    let unverified = n(What::Unverifiable) + n(What::NotCopyable) + n(What::NameConflict);
    let interrupted = cancel.load(Ordering::Relaxed);
    let exit_code = if interrupted {
        EXIT_INTERRUPTED
    } else if differences + errors + unverified > 0 || write_failed.load(Ordering::Relaxed) {
        EXIT_INCOMPLETE
    } else {
        EXIT_OK
    };
    let summary = json!({
        "tool": "brclone",
        "version": env!("CARGO_PKG_VERSION"),
        "command": "check",
        "source": src.describe(),
        "destination": dst.describe(),
        "compared": if size_only { "size" } else { "size+crc32+xxh3" },
        "interrupted": interrupted,
        "exit_code": exit_code,
        "elapsed_seconds": started.elapsed().as_secs_f64(),
        "source_entries": stats.src_entries,
        "matched": stats.matched,
        "differences": {
            "missing": n(What::Missing),
            "type_differs": n(What::Type),
            "size_differs": n(What::Size),
            "content_differs": n(What::Content),
            "target_differs": n(What::Target),
        },
        "errors": errors,
        "unverifiable": n(What::Unverifiable),
        "not_copyable": n(What::NotCopyable) + n(What::NameConflict),
        "extra_at_destination": n(What::Extra),
        "report_dir": report_dir.display().to_string(),
    });
    Ok(RunResult { exit_code, summary })
}
