//! Walks the source and the destination together and decides, entry by entry, what
//! has to happen. This is where every entry is first counted, so nothing in here may
//! drop one without giving it an outcome.

use super::queue::{Queue, Tracker};
use super::transfer::{self, CommitItem, FileJob};
use super::{Ctx, compare_content, fingerprint, listing, named, wanted_xattrs};
use crate::backend::{Kind, LinkSpec, Meta, SetMeta, temp_run_id};
use crate::error::{ErrKind, Error, Result};
use crate::hash::Compare;
use crate::relpath::RelPath;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// Jobs waiting for a transfer worker. Bounded so that a fast scan of millions of
/// files does not pile them all up in memory.
const FILE_QUEUE_CAP: usize = 100_000;
/// Written files waiting for the committer.
const COMMIT_QUEUE_CAP: usize = 8192;

/// What is known about the destination directory when a directory job starts.
enum DstDir {
    /// It was there before; its contents have to be listed.
    Existing,
    /// It is not there and has to be created, once the source directory has proven
    /// readable. There is nothing to list.
    Create,
    /// Nothing to create and nothing to list: a dry run, or a destination without
    /// real directories.
    Fresh,
}

/// A chain of the directories above a job, for loop detection.
struct Ancestor {
    id: (u64, u64),
    parent: Option<Arc<Ancestor>>,
}

pub(crate) struct DirJob {
    rel: RelPath,
    src_meta: Meta,
    /// Fingerprint of the source entry, for the audit.
    fp: u64,
    dst: DstDir,
    /// The destination directory did not exist before this run.
    created: bool,
    ancestors: Option<Arc<Ancestor>>,
}

/// What deciding one directory's entries produced, acted on together once all of
/// them are decided: one request for all the links, and the subdirectories announced
/// before they are queued.
#[derive(Default)]
struct Found {
    dirs: Vec<DirJob>,
    /// Symlinks to create, each with the fingerprint it is recorded under.
    links: Vec<(LinkSpec, u64)>,
}

impl DirJob {
    fn has_ancestor(&self, id: (u64, u64)) -> bool {
        let mut cur = self.ancestors.as_ref();
        while let Some(a) = cur {
            if a.id == id {
                return true;
            }
            cur = a.parent.as_ref();
        }
        false
    }
}

/// A directory whose own outcome is decided after everything below it is done,
/// because its mtime can only be set once nothing more is written into it.
struct DirFinal {
    rel: RelPath,
    src_meta: Meta,
    fp: u64,
    created: bool,
    children: usize,
}

pub(crate) struct Shared<'a> {
    pub ctx: &'a Ctx<'a>,
    dir_q: Queue<DirJob>,
    dirs: Tracker,
    pub file_q: Queue<FileJob>,
    pub files: Tracker,
    pub commit_q: Queue<CommitItem>,
    finals: Mutex<Vec<DirFinal>>,
    stale: Mutex<Vec<RelPath>>,
    pub panicked: AtomicBool,
}

impl Shared<'_> {
    /// No directory is queued or being scanned, so no new file jobs are coming.
    pub fn scan_idle(&self) -> bool {
        self.dirs.count() == 0
    }

    /// Run one unit of work. A panic in it must not leave the trackers waiting
    /// forever, so it is turned into a cancelled run that exits as inconsistent.
    pub fn guarded(&self, what: &str, f: impl FnOnce()) {
        if catch_unwind(AssertUnwindSafe(f)).is_err() {
            self.ctx
                .rec
                .ui()
                .note(&format!("internal error while {what}; stopping the run"));
            self.panicked.store(true, Ordering::SeqCst);
            self.ctx.cancel.store(true, Ordering::SeqCst);
            // Whatever the dead unit of work still held will never be released.
            self.dirs.abort();
            self.files.abort();
        }
    }
}

pub struct ScanOut {
    /// Temporary files left at the destination by earlier runs that were killed.
    pub stale_temps: Vec<String>,
}

/// Source-side errors: the entry is noted as skipped.
pub(crate) fn src_reason(e: &Error) -> &'static str {
    match e.kind {
        ErrKind::NotFound => "vanished",
        ErrKind::PermissionDenied => "unreadable",
        ErrKind::Changed => "changed_during_copy",
        ErrKind::Unsupported => "unsupported_source_entry",
        ErrKind::Verify => "source_checksum_mismatch",
        _ => "source_error",
    }
}

/// Destination-side errors: the entry is noted as failed.
pub(crate) fn dst_reason(e: &Error) -> &'static str {
    match e.kind {
        ErrKind::Verify => "verify_mismatch",
        ErrKind::NoSpace => "no_space",
        ErrKind::PermissionDenied => "dest_permission_denied",
        ErrKind::Conflict => "type_conflict",
        ErrKind::Exists => "destination_collision",
        ErrKind::InvalidName => "name_not_representable",
        ErrKind::NotFound => "dest_parent_missing",
        ErrKind::Unsupported => "unsupported_by_destination",
        _ => "dest_error",
    }
}

pub fn run(ctx: &Ctx) -> Result<ScanOut> {
    let root = RelPath::root();
    let src_meta = ctx.src.stat(&root)?.ok_or_else(|| {
        Error::new(
            ErrKind::NotFound,
            format!("source {} does not exist", ctx.src.describe()),
        )
    })?;
    if src_meta.kind != Kind::Dir {
        return Err(Error::other(format!(
            "source {} is not a directory",
            ctx.src.describe()
        )));
    }
    let (dst_state, created) = match ctx.dst.stat(&root) {
        Ok(Some(m)) if m.kind == Kind::Dir => (DstDir::Existing, false),
        Ok(Some(m)) => {
            return Err(Error::new(
                ErrKind::Conflict,
                format!(
                    "destination {} is a {}, not a directory",
                    ctx.dst.describe(),
                    m.kind.as_str()
                ),
            ));
        }
        Ok(None) if ctx.opts.dry_run => (DstDir::Fresh, true),
        Ok(None) => {
            return Err(Error::new(
                ErrKind::NotFound,
                format!("destination {} does not exist", ctx.dst.describe()),
            ));
        }
        Err(e) => return Err(e),
    };

    let sh = Shared {
        ctx,
        dir_q: Queue::new(usize::MAX),
        dirs: Tracker::new(),
        file_q: Queue::new(FILE_QUEUE_CAP),
        files: Tracker::new(),
        commit_q: Queue::new(COMMIT_QUEUE_CAP),
        finals: Mutex::new(Vec::new()),
        stale: Mutex::new(Vec::new()),
        panicked: AtomicBool::new(false),
    };

    ctx.rec.seen(&root);
    sh.dirs.add();
    sh.dir_q.push_force(DirJob {
        ancestors: src_meta
            .id
            .map(|id| Arc::new(Ancestor { id, parent: None })),
        fp: fingerprint(&root, &src_meta),
        rel: root,
        src_meta,
        dst: dst_state,
        created,
    });

    crate::activity::phase("scan");
    std::thread::scope(|s| {
        for i in 0..ctx.opts.checkers.max(1) {
            named(s, format!("scan-{}", i + 1), || checker_loop(&sh));
        }
        for i in 0..ctx.opts.transfers.max(1) {
            named(s, format!("copy-{}", i + 1), || transfer::worker_loop(&sh));
        }
        named(s, "commit".to_string(), || transfer::committer_loop(&sh));

        // The scan is complete once no directory is queued or being processed; only
        // then is the number of file jobs final.
        sh.dirs.wait_zero();
        crate::activity::say("every directory has been scanned");
        sh.dir_q.close();
        sh.files.wait_zero();
        sh.file_q.close();
        sh.commit_q.close();
    });

    if sh.panicked.load(Ordering::SeqCst) {
        return Err(Error::other(
            "internal error (a worker panicked); the run was stopped and is incomplete",
        ));
    }

    crate::activity::phase("finishing directories");
    finalize_dirs(&sh);

    let mut stale: Vec<RelPath> = std::mem::take(&mut *sh.stale.lock().unwrap());
    stale.sort();
    Ok(ScanOut {
        stale_temps: stale.iter().map(|p| p.to_string()).collect(),
    })
}

fn checker_loop(sh: &Shared) {
    while let Some(job) = sh.dir_q.pop_newest() {
        if !sh.ctx.cancelled() {
            sh.guarded("scanning a directory", || process_dir(sh, job));
        }
        sh.dirs.done();
    }
}

fn process_dir(sh: &Shared, job: DirJob) {
    let ctx = sh.ctx;
    let rec = ctx.rec;

    let src_list = match listing("source", &job.rel, || ctx.src.list(&job.rel)) {
        Ok(l) => l,
        Err(e) => {
            let reason = match e.kind {
                ErrKind::NotFound => "vanished",
                ErrKind::PermissionDenied => "unreadable",
                _ => "list_failed",
            };
            rec.skipped(
                &job.rel,
                Kind::Dir,
                reason,
                &format!("{e}; nothing below this directory was examined"),
                0,
            );
            return;
        }
    };

    // Where directories come into being with their content (`lazy_dirs`), creating
    // each one first would only cost a round trip.
    if matches!(job.dst, DstDir::Create)
        && !ctx.dst_caps.lazy_dirs
        && let Err(e) = ctx.dst.mkdir(&job.rel, job.src_meta.mode)
    {
        rec.failed(
            &job.rel,
            Kind::Dir,
            dst_reason(&e),
            &format!("{e}; nothing below this directory was copied"),
            0,
        );
        return;
    }

    let mut dst_map: HashMap<Vec<u8>, Meta> = HashMap::new();
    let mut dst_links: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut dst_bad: HashMap<Vec<u8>, String> = HashMap::new();
    if matches!(job.dst, DstDir::Existing) {
        match listing("destination", &job.rel, || ctx.dst.list(&job.rel)) {
            Ok(l) => {
                for e in l.entries {
                    if let Some(run) = temp_run_id(&e.name) {
                        if run != ctx.opts.run_id {
                            note_stale_temp(sh, &job.rel, &e.name);
                        }
                        continue;
                    }
                    if let Some(target) = e.link {
                        dst_links.insert(e.name.clone(), target);
                    }
                    dst_map.insert(e.name, e.meta);
                }
                for b in l.bad {
                    dst_bad.insert(b.name, b.error.msg);
                }
            }
            Err(e) => {
                rec.failed(
                    &job.rel,
                    Kind::Dir,
                    "dest_list_failed",
                    &format!("{e}; nothing below this directory was copied"),
                    0,
                );
                return;
            }
        }
    }

    let mut children = 0usize;
    let mut found = Found::default();
    for b in &src_list.bad {
        if ctx.filter.outside_request(&job.rel, &b.name) {
            continue;
        }
        children += 1;
        if b.error.kind == ErrKind::Conflict {
            // Two entries of one directory with the same name (an object and a key
            // prefix in a bucket). The other one keeps the path.
            rec.skipped_unnamed(&job.rel, &b.name, "name_conflict", &b.error.msg);
            continue;
        }
        match job.rel.join(&b.name) {
            Ok(path) => {
                rec.seen(&path);
                let reason = match b.error.kind {
                    ErrKind::NotFound => "vanished",
                    ErrKind::Unsupported => "dangling_symlink",
                    ErrKind::PermissionDenied => "unreadable",
                    _ => "stat_failed",
                };
                rec.skipped(&path, Kind::Unknown, reason, &b.error.msg, 0);
            }
            Err(e) => rec.skipped_unnamed(
                &job.rel,
                &b.name,
                "invalid_name",
                &format!("{}; {}", b.error.msg, e.msg),
            ),
        }
    }
    for e in src_list.entries {
        if ctx.cancelled() {
            // Interrupted: this directory gets no outcome, which is what marks
            // the run as incomplete.
            return;
        }
        if ctx.filter.outside_request(&job.rel, &e.name) {
            continue;
        }
        children += 1;
        let path = match job.rel.join(&e.name) {
            Ok(p) => p,
            Err(err) => {
                rec.skipped_unnamed(&job.rel, &e.name, "invalid_name", &err.msg);
                continue;
            }
        };
        rec.seen(&path);
        process_entry(
            sh,
            &job,
            path,
            &e.name,
            e.meta,
            Links {
                src: e.link,
                dst: dst_links.get(&e.name),
            },
            dst_map.get(&e.name),
            dst_bad.get(&e.name),
            &mut found,
        );
    }

    // All the links of this directory in one request.
    if !found.links.is_empty() {
        let specs: Vec<LinkSpec> = found.links.iter().map(|(s, _)| s.clone()).collect();
        let mut results = ctx.dst.symlink_many(&specs).into_iter();
        for (spec, fp) in found.links {
            let result = results
                .next()
                .unwrap_or_else(|| Err(Error::other("no result for this link")));
            match result {
                Ok(()) => rec.copied(
                    &spec.path,
                    Kind::Symlink,
                    fp,
                    None,
                    spec.mtime,
                    "target-readback",
                    None,
                    &[],
                ),
                Err(e) => rec.failed(&spec.path, Kind::Symlink, dst_reason(&e), &e.msg, 0),
            }
        }
    }

    // Say which directories come next before queueing them, so that a backend for
    // which every listing is a round trip can fetch them together.
    let src_next: Vec<RelPath> = found.dirs.iter().map(|d| d.rel.clone()).collect();
    let dst_next: Vec<RelPath> = found
        .dirs
        .iter()
        .filter(|d| matches!(d.dst, DstDir::Existing))
        .map(|d| d.rel.clone())
        .collect();
    ctx.src.will_list(&src_next);
    ctx.dst.will_list(&dst_next);
    for dir in found.dirs {
        sh.dirs.add();
        sh.dir_q.push_force(dir);
    }

    sh.finals.lock().unwrap().push(DirFinal {
        rel: job.rel,
        src_meta: job.src_meta,
        fp: job.fp,
        created: job.created,
        children,
    });
}

fn note_stale_temp(sh: &Shared, dir: &RelPath, name: &[u8]) {
    let ctx = sh.ctx;
    let Ok(path) = dir.join(name) else { return };
    ctx.rec.c.stale_temps.fetch_add(1, Ordering::Relaxed);
    if ctx.opts.clean_stale_temps && !ctx.opts.dry_run {
        match ctx.dst.remove_temp(&path) {
            Ok(()) => ctx
                .rec
                .ui()
                .info(&format!("removed stale temporary file {path}")),
            Err(e) => ctx.rec.ui().note(&format!(
                "could not remove stale temporary file {path}: {e}"
            )),
        }
    }
    sh.stale.lock().unwrap().push(path);
}

/// Where a symlink points on each side, as far as the listings said.
struct Links<'a> {
    src: Option<Vec<u8>>,
    dst: Option<&'a Vec<u8>>,
}

#[allow(clippy::too_many_arguments)]
fn process_entry(
    sh: &Shared,
    job: &DirJob,
    path: RelPath,
    name: &[u8],
    meta: Meta,
    links: Links,
    dst: Option<&Meta>,
    dst_bad: Option<&String>,
    found: &mut Found,
) {
    let ctx = sh.ctx;
    let rec = ctx.rec;
    let kind = meta.kind;

    if temp_run_id(name).is_some() {
        rec.skipped(
            &path,
            kind,
            "temp_file",
            "a leftover brclone temporary file in the source",
            0,
        );
        return;
    }
    if let Some(pattern) = ctx.filter.excluded(&path, kind == Kind::Dir) {
        rec.excluded(&path, kind, pattern);
        return;
    }
    if kind.is_special() {
        rec.skipped(
            &path,
            kind,
            "special_file",
            &format!("a {} cannot be copied", kind.as_str()),
            0,
        );
        return;
    }
    if ctx.dst_caps.utf8_names && path.as_str().is_none() {
        rec.skipped(
            &path,
            kind,
            "name_not_representable",
            "the destination requires names to be valid UTF-8",
            0,
        );
        return;
    }
    if let Some(err) = dst_bad {
        rec.failed(&path, kind, "dest_stat_failed", err, 0);
        return;
    }
    let fp = fingerprint(&path, &meta);
    match kind {
        Kind::Dir => entry_dir(sh, job, path, meta, fp, dst, found),
        Kind::Symlink => entry_symlink(sh, path, meta, fp, dst, links, found),
        _ => entry_file(sh, path, meta, fp, dst),
    }
}

fn conflict(sh: &Shared, path: &RelPath, kind: Kind, there: Kind) {
    sh.ctx.rec.failed(
        path,
        kind,
        "type_conflict",
        &format!(
            "the destination has a {} under this name; brclone never removes it",
            there.as_str()
        ),
        0,
    );
}

fn entry_dir(
    sh: &Shared,
    job: &DirJob,
    path: RelPath,
    meta: Meta,
    fp: u64,
    dst: Option<&Meta>,
    found: &mut Found,
) {
    let ctx = sh.ctx;
    let rec = ctx.rec;
    if let Some(id) = meta.id
        && job.has_ancestor(id)
    {
        rec.skipped(
            &path,
            Kind::Dir,
            "directory_loop",
            "this directory is one of its own ancestors",
            0,
        );
        return;
    }
    let (dst_state, created) = match dst {
        Some(d) if d.kind == Kind::Dir => (DstDir::Existing, false),
        Some(d) => {
            conflict(sh, &path, Kind::Dir, d.kind);
            return;
        }
        // No real directories (object stores): nothing to create, and a prefix that
        // did not show up in the parent listing has nothing under it.
        None if !ctx.dst_caps.dirs => (DstDir::Fresh, true),
        None if ctx.opts.dry_run => (DstDir::Fresh, true),
        None => (DstDir::Create, true),
    };
    let ancestors = match meta.id {
        Some(id) => Some(Arc::new(Ancestor {
            id,
            parent: job.ancestors.clone(),
        })),
        None => job.ancestors.clone(),
    };
    found.dirs.push(DirJob {
        rel: path,
        src_meta: meta,
        fp,
        dst: dst_state,
        created,
        ancestors,
    });
}

fn entry_symlink(
    sh: &Shared,
    path: RelPath,
    meta: Meta,
    fp: u64,
    dst: Option<&Meta>,
    links: Links,
    found: &mut Found,
) {
    let ctx = sh.ctx;
    let rec = ctx.rec;
    if !ctx.dst_caps.symlinks {
        rec.skipped(
            &path,
            Kind::Symlink,
            "symlink_unsupported",
            "the destination cannot hold symbolic links (--copy-links copies what they point to)",
            0,
        );
        return;
    }
    let target = match links.src {
        Some(t) => t,
        None => match ctx.src.readlink(&path) {
            Ok(t) => t,
            Err(e) => {
                rec.skipped(&path, Kind::Symlink, src_reason(&e), &e.msg, 0);
                return;
            }
        },
    };
    let replace = match dst {
        None => false,
        Some(d) if d.kind == Kind::Dir => {
            conflict(sh, &path, Kind::Symlink, d.kind);
            return;
        }
        Some(d) if d.kind == Kind::Symlink => {
            let there = match links.dst {
                Some(t) => Some(t.clone()),
                None => ctx.dst.readlink(&path).ok(),
            };
            if there.as_deref() == Some(&target[..]) {
                rec.up_to_date(&path, Kind::Symlink, fp, 0, "target");
                return;
            }
            true
        }
        Some(_) => true,
    };
    if ctx.opts.dry_run {
        rec.copied(
            &path,
            Kind::Symlink,
            fp,
            None,
            meta.mtime,
            "dry-run",
            None,
            &[],
        );
        return;
    }
    // Created together with the other links of this directory.
    found.links.push((
        LinkSpec {
            path,
            target,
            mtime: meta.mtime,
            replace,
        },
        fp,
    ));
}

fn entry_file(sh: &Shared, path: RelPath, meta: Meta, fp: u64, dst: Option<&Meta>) {
    let ctx = sh.ctx;
    let rec = ctx.rec;
    let replace = match dst {
        None => false,
        Some(d) if d.kind == Kind::Dir => {
            conflict(sh, &path, Kind::File, d.kind);
            return;
        }
        Some(d) if d.kind == Kind::File => {
            if d.size == meta.size
                && let Some(how) = already_there(ctx, &path, &meta, d)
            {
                rec.up_to_date(&path, Kind::File, fp, meta.size, how);
                return;
            }
            true
        }
        Some(_) => true,
    };
    if ctx.opts.dry_run {
        rec.copied(
            &path,
            Kind::File,
            fp,
            None,
            meta.mtime,
            "dry-run",
            None,
            &[],
        );
        return;
    }
    sh.files.add();
    sh.file_q.push(FileJob {
        path,
        size: meta.size,
        fp,
        replace,
        attempt: 0,
    });
}

/// Decide whether a destination file of the same size already holds the source's
/// content. Returns how that was established, or `None` if it has to be copied.
fn already_there(ctx: &Ctx, path: &RelPath, src: &Meta, dst: &Meta) -> Option<&'static str> {
    // Listings of some backends do not carry the mtime; ask for it.
    let stat_mtime =
        |b: &dyn crate::backend::Backend| b.stat(path).ok().flatten().and_then(|m| m.mtime);
    let src_mtime = src.mtime.or_else(|| stat_mtime(ctx.src));
    let dst_mtime = dst.mtime.or_else(|| stat_mtime(ctx.dst));
    let mtime_equal = ctx.mtime_equal(src_mtime, dst_mtime);

    let how = if mtime_equal && !ctx.opts.checksum {
        "size+mtime"
    } else {
        // Either the user asked for a content comparison, or the times differ and
        // reading both sides is still cheaper than copying and verifying.
        match compare_content(ctx.src, ctx.dst, path) {
            Ok(Compare::Equal) if mtime_equal => "size+mtime+checksum",
            Ok(Compare::Equal) => "size+checksum",
            // Different, not comparable, or unreadable: let the transfer decide,
            // which reports any error against the right side.
            _ => return None,
        }
    };

    // Same content; bring the metadata in line where the destination allows it.
    if ctx.dst_caps.set_meta && !ctx.opts.dry_run {
        let mut fix = SetMeta::default();
        if !mtime_equal {
            fix.mtime = src_mtime;
        }
        if let (Some(s), Some(d)) = (src.mode, dst.mode)
            && s != d
        {
            fix.mode = Some(s);
        }
        // Extended attributes that differ are put right without copying the file
        // again. This is also how they reach files that were copied without them.
        if ctx.dst_caps.xattrs
            && let (Some(s), Some(d)) = (&src.xattrs, &dst.xattrs)
            && s != d
        {
            fix.xattrs = Some(s.clone());
        }
        if fix != SetMeta::default()
            && let Err(e) = ctx.dst.set_meta(path, &fix)
        {
            ctx.rec.metadata_warning(path, Kind::File, &e.msg);
        }
    }
    Some(how)
}

/// Give every scanned directory its outcome, deepest first, applying mode and mtime
/// now that nothing more will be written inside.
fn finalize_dirs(sh: &Shared) {
    let ctx = sh.ctx;
    let rec = ctx.rec;
    if ctx.cancelled() {
        return;
    }
    let mut finals = std::mem::take(&mut *sh.finals.lock().unwrap());
    finals.sort_by(|a, b| b.rel.depth().cmp(&a.rel.depth()).then(a.rel.cmp(&b.rel)));

    // Finish all directories in one go: over a network that is one request instead
    // of one per directory. Where directories are created lazily this is also what
    // creates the ones nothing was written into, so none may be left out.
    let real_dirs = !ctx.opts.dry_run && ctx.dst_caps.dirs;
    let lazy = ctx.dst_caps.lazy_dirs;
    let needs_finishing = |want: &SetMeta| lazy || *want != SetMeta::default();
    let wanted: Vec<(RelPath, SetMeta)> = if real_dirs {
        finals
            .iter()
            .map(|f| {
                (
                    f.rel.clone(),
                    SetMeta {
                        mode: f.src_meta.mode,
                        mtime: f.src_meta.mtime,
                        xattrs: wanted_xattrs(ctx, &f.src_meta),
                    },
                )
            })
            .filter(|(_, want)| needs_finishing(want))
            .collect()
    } else {
        Vec::new()
    };
    let mut finished = ctx.dst.finish_dirs(&wanted).into_iter();

    for f in finals {
        if ctx.opts.dry_run {
            if f.created {
                rec.copied(
                    &f.rel,
                    Kind::Dir,
                    f.fp,
                    None,
                    f.src_meta.mtime,
                    "dry-run",
                    None,
                    &[],
                );
            } else {
                rec.up_to_date(&f.rel, Kind::Dir, f.fp, 0, "exists");
            }
            continue;
        }
        if !ctx.dst_caps.dirs {
            if f.children == 0 && !f.rel.is_root() {
                rec.skipped(
                    &f.rel,
                    Kind::Dir,
                    "empty_dir_unsupported",
                    "the destination has no directories, so an empty one cannot be stored",
                    0,
                );
            } else {
                rec.up_to_date(&f.rel, Kind::Dir, f.fp, 0, "implicit");
            }
            continue;
        }
        let want = SetMeta {
            mode: f.src_meta.mode,
            mtime: f.src_meta.mtime,
            xattrs: wanted_xattrs(ctx, &f.src_meta),
        };
        let mut warnings = Vec::new();
        if needs_finishing(&want) {
            // Same order and same filter as `wanted` above.
            let result = finished
                .next()
                .unwrap_or_else(|| Err(Error::other("no result for this directory")));
            match result {
                Ok(None) => {}
                Ok(Some(why)) => warnings.push(format!("directory metadata not set: {why}")),
                // The directory itself is not there.
                Err(e) => {
                    rec.failed(&f.rel, Kind::Dir, dst_reason(&e), &e.msg, 0);
                    continue;
                }
            }
        }
        if f.created {
            rec.copied(
                &f.rel,
                Kind::Dir,
                f.fp,
                None,
                f.src_meta.mtime,
                "created",
                None,
                &warnings,
            );
        } else {
            for warning in &warnings {
                rec.metadata_warning(&f.rel, Kind::Dir, warning);
            }
            rec.up_to_date(&f.rel, Kind::Dir, f.fp, 0, "exists");
        }
    }
}
