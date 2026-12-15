//! Moves file content: workers stream each file to a temporary name while hashing
//! it, and the committer has the destination verify and publish what was written.

use super::scan::{Shared, dst_reason, src_reason};
use super::{Side, wanted_xattrs};
use crate::backend::local::BUF_SIZE;
use crate::backend::{Kind, Pending, Pieces, ReadStream, SetMeta};
use crate::error::{ErrKind, Error};
use crate::hash::Hasher;
use crate::relpath::RelPath;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// How many written files the committer verifies in one batch at most.
const MAX_BATCH: usize = 4096;

/// A batch is worth committing once it holds this many files or bytes, or once
/// nothing more is on its way; and in any case after this long. Each commit costs a
/// filesystem sync, and over a network two round trips, so a few large batches beat
/// many small ones.
const GATHER_FILES: usize = 256;
const GATHER_BYTES: u64 = 64 << 20;
const GATHER_WAIT: Duration = Duration::from_millis(100);

/// Where the source can hand over many files for one request, files up to this size
/// are fetched in batches of at most this many files and about this many bytes.
const BATCH_FILE_MAX: u64 = 256 * 1024;
const BATCH_MAX_FILES: usize = 64;
const BATCH_MAX_BYTES: u64 = 8 << 20;

pub(crate) struct FileJob {
    pub path: RelPath,
    /// Size the scan saw. Only used to decide how to fetch the file.
    pub size: u64,
    /// Fingerprint of the source entry as the scan saw it, for the audit.
    pub fp: u64,
    /// Whether the destination already has an entry that may be replaced.
    pub replace: bool,
    /// How many attempts have failed so far.
    pub attempt: u32,
}

pub(crate) struct CommitItem {
    pending: Pending,
    job: FileJob,
    source_check: Option<String>,
}

/// A first attempt at a small file can share a request with others.
fn batchable(job: &FileJob) -> bool {
    job.attempt == 0 && job.size <= BATCH_FILE_MAX
}

pub(crate) fn worker_loop(sh: &Shared) {
    let mut buf = vec![0u8; BUF_SIZE];
    let batching = sh.ctx.src_caps.batch_reads;
    while let Some(job) = sh.file_q.pop() {
        if sh.ctx.cancelled() {
            sh.files.done();
            continue;
        }
        if batching && batchable(&job) {
            // Take whatever small files are waiting right behind it.
            let mut bytes = job.size;
            let mut jobs = vec![job];
            while jobs.len() < BATCH_MAX_FILES && bytes < BATCH_MAX_BYTES {
                match sh.file_q.pop_if(batchable) {
                    Some(next) => {
                        bytes += next.size;
                        jobs.push(next);
                    }
                    None => break,
                }
            }
            sh.guarded("copying a batch of files", || {
                handle_batch(sh, jobs, &mut buf)
            });
        } else {
            sh.guarded("copying a file", || handle_job(sh, job, &mut buf));
        }
    }
}

/// Fetch several small files with one request to the source and copy each.
fn handle_batch(sh: &Shared, jobs: Vec<FileJob>, buf: &mut [u8]) {
    let mut batch = if jobs.len() > 1 {
        let paths: Vec<RelPath> = jobs.iter().map(|j| j.path.clone()).collect();
        sh.ctx.src.open_read_many(&paths)
    } else {
        None
    };
    for mut job in jobs {
        if sh.ctx.cancelled() {
            sh.files.done();
            continue;
        }
        let opened = match batch.as_mut().map(|b| b.next()) {
            Some(Some(opened)) => opened,
            // No batch, or it ended early: fetch this one the ordinary way.
            _ => {
                batch = None;
                handle_job(sh, job, buf);
                continue;
            }
        };
        let result = match opened {
            Ok(rs) => transfer_stream(sh, &job, rs, buf),
            Err(e) => Err((Side::Src, e)),
        };
        match result {
            Ok((pending, source_check)) => sh.commit_q.push(CommitItem {
                pending,
                job,
                source_check,
            }),
            Err((_, e)) if e.kind == ErrKind::Cancelled => sh.files.done(),
            Err((side, e)) => {
                if e.kind.retryable() && job.attempt < sh.ctx.opts.retries {
                    // Again, on its own this time. It keeps its tracker count.
                    job.attempt += 1;
                    sh.ctx.rec.c.retries.fetch_add(1, Ordering::Relaxed);
                    sh.file_q.push_force(job);
                } else {
                    record_failure(sh, &job, side, &e);
                    sh.files.done();
                }
            }
        }
    }
}

fn handle_job(sh: &Shared, mut job: FileJob, buf: &mut [u8]) {
    // If this panics, the tracker must still be released; the guard in the caller
    // stops the run, and this makes sure it can wind down.
    struct Release<'a, 'b>(&'a Shared<'b>, bool);
    impl Drop for Release<'_, '_> {
        fn drop(&mut self) {
            if self.1 {
                self.0.files.done();
            }
        }
    }
    let mut release = Release(sh, true);

    loop {
        let transferred = if splits(sh.ctx, job.size) {
            transfer_split(sh, &job, buf)
        } else {
            transfer_one(sh, &job, buf)
        };
        match transferred {
            Ok((pending, source_check)) => {
                // The committer now owns this job and its tracker count.
                release.1 = false;
                sh.commit_q.push(CommitItem {
                    pending,
                    job,
                    source_check,
                });
                return;
            }
            Err((_, e)) if e.kind == ErrKind::Cancelled => return,
            Err((side, e)) => {
                if e.kind.retryable() && job.attempt < sh.ctx.opts.retries {
                    job.attempt += 1;
                    sh.ctx.rec.c.retries.fetch_add(1, Ordering::Relaxed);
                    if !backoff(sh, job.attempt) {
                        return;
                    }
                    continue;
                }
                record_failure(sh, &job, side, &e);
                return;
            }
        }
    }
}

/// Wait before another attempt. Returns false if the run was cancelled meanwhile.
fn backoff(sh: &Shared, attempt: u32) -> bool {
    let total = Duration::from_millis(250 * (1u64 << attempt.min(4)));
    let step = Duration::from_millis(50);
    let mut waited = Duration::ZERO;
    while waited < total {
        if sh.ctx.cancelled() {
            return false;
        }
        std::thread::sleep(step);
        waited += step;
    }
    !sh.ctx.cancelled()
}

fn record_failure(sh: &Shared, job: &FileJob, side: Side, e: &Error) {
    let attempts = job.attempt + 1;
    match side {
        Side::Src => match e.kind {
            // The source could not give us this file: it had to be skipped.
            ErrKind::NotFound
            | ErrKind::PermissionDenied
            | ErrKind::Changed
            | ErrKind::Unsupported => {
                sh.ctx
                    .rec
                    .skipped(&job.path, Kind::File, src_reason(e), &e.msg, attempts)
            }
            _ => sh
                .ctx
                .rec
                .failed(&job.path, Kind::File, src_reason(e), &e.msg, attempts),
        },
        Side::Dst => sh
            .ctx
            .rec
            .failed(&job.path, Kind::File, dst_reason(e), &e.msg, attempts),
    }
}

/// Whether a file of this size is copied in pieces: it is large enough, more than
/// one piece at a time is allowed, and both ends can do their part.
fn splits(ctx: &super::Ctx, size: u64) -> bool {
    let o = ctx.opts;
    o.streams > 1
        && o.piece_len > 0
        && size >= o.split_from
        && size > o.piece_len
        && ctx.src_caps.range_reads
        && ctx.dst_caps.split_writes
}

/// Copy one large file in pieces, several at a time, each over a connection of its
/// own where the source is remote. One stream is as fast as one connection; this
/// is as fast as several.
///
/// Every piece is hashed as it is read. The file is then checked like any other,
/// by reading it back at the destination: there each piece must match its XXH3,
/// and the whole file the CRC32 that the pieces' CRC32s add up to.
fn transfer_split(
    sh: &Shared,
    job: &FileJob,
    buf: &mut [u8],
) -> Result<(Pending, Option<String>), (Side, Error)> {
    let ctx = sh.ctx;
    let src_err = |e| (Side::Src, e);
    let before = match ctx.src.stat(&job.path).map_err(src_err)? {
        Some(m) if m.kind == Kind::File => m,
        Some(_) => {
            return Err(src_err(Error::changed(format!(
                "{} is no longer a regular file",
                job.path
            ))));
        }
        None => {
            return Err(src_err(Error::new(
                ErrKind::NotFound,
                format!("{} is no longer there", job.path),
            )));
        }
    };
    // It was large when it was scanned. If it is not any more, it is copied the
    // ordinary way, which also deals with whatever else changed.
    if !splits(ctx, before.size) {
        return transfer_one(sh, job, buf);
    }
    let size = before.size;
    let piece_len = ctx.opts.piece_len;
    let count = size.div_ceil(piece_len) as usize;
    let streams = ctx.opts.streams.min(count);
    let set = SetMeta {
        mode: before.mode,
        mtime: before.mtime,
        xattrs: wanted_xattrs(ctx, &before),
    };
    let _in_transfer = InTransfer::begin(&ctx.rec.c.in_transfer);
    let _doing = crate::activity::doing(format!(
        "copying {} ({}) in {count} pieces, {streams} at a time",
        job.path,
        crate::ui::human_bytes(size)
    ));
    let out = ctx
        .dst
        .create_split(&job.path, size, &set, job.replace)
        .map_err(|e| (Side::Dst, e))?;

    // (CRC32, XXH3) of each piece, once it is across.
    let done: Vec<Mutex<Option<(u32, u128)>>> = (0..count).map(|_| Mutex::new(None)).collect();
    let next = AtomicU64::new(0);
    let failed: Mutex<Option<(Side, Error)>> = Mutex::new(None);
    let source_check: Mutex<Option<String>> = Mutex::new(None);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let me = std::thread::current();
    let my_name = me.name().unwrap_or("copy");

    let one_piece = |i: usize, buf: &mut [u8]| -> Result<(u32, u128), (Side, Error)> {
        let offset = i as u64 * piece_len;
        let len = piece_len.min(size - offset);
        let _doing = crate::activity::doing(format!(
            "copying piece {} of {count} of {}",
            i + 1,
            job.path
        ));
        let mut rs = ctx
            .src
            .open_read_range(&job.path, offset, len)
            .map_err(src_err)?;
        let mut hasher = Hasher::new();
        let mut at = 0u64;
        loop {
            if ctx.cancelled() || stop.load(Ordering::Relaxed) {
                return Err(src_err(Error::cancelled()));
            }
            let n = rs.read(buf).map_err(src_err)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            out.write_at(offset + at, &buf[..n])
                .map_err(|e| (Side::Dst, e))?;
            at += n as u64;
            ctx.rec.c.bytes_moved.fetch_add(n as u64, Ordering::Relaxed);
        }
        let end = rs.finish().map_err(src_err)?;
        // The piece must be whole, and the file the same file as when the copy
        // began: a file that changed under it may be a mix of two versions.
        let after = &end.meta_after;
        if at != len || after.size != size || after.mtime != before.mtime {
            return Err(src_err(Error::changed(format!(
                "{} changed while it was being read (size {} -> {}, piece {} gave {} of {} bytes)",
                job.path,
                size,
                after.size,
                i + 1,
                at,
                len
            ))));
        }
        if let Some(check) = end.source_check {
            *source_check.lock().unwrap() = Some(check);
        }
        let digest = hasher.finish();
        Ok((digest.crc32, digest.xxh3))
    };
    let pieces_loop = |buf: &mut [u8]| {
        loop {
            let i = next.fetch_add(1, Ordering::Relaxed) as usize;
            if i >= count || stop.load(Ordering::Relaxed) {
                return;
            }
            // A piece that fails on the way (a connection lost, a read error, data
            // that arrived damaged) is fetched again on its own; the pieces that are
            // across stay. A file that changed is another matter: its pieces no
            // longer belong together, and the whole file starts over.
            let mut attempt = 0;
            let outcome = loop {
                match one_piece(i, buf) {
                    Err((_, e))
                        if matches!(e.kind, ErrKind::Remote | ErrKind::Io | ErrKind::Verify)
                            && attempt < ctx.opts.retries
                            && !stop.load(Ordering::Relaxed) =>
                    {
                        attempt += 1;
                        ctx.rec.c.retries.fetch_add(1, Ordering::Relaxed);
                        crate::activity::say(&format!(
                            "piece {} of {count} of {} failed ({}); fetching it again",
                            i + 1,
                            job.path,
                            e.msg
                        ));
                        if !backoff(sh, attempt) {
                            break Err((Side::Src, Error::cancelled()));
                        }
                    }
                    other => break other,
                }
            };
            match outcome {
                Ok(sums) => *done[i].lock().unwrap() = Some(sums),
                Err(e) => {
                    // The first failure is the one reported; the rest are stops.
                    stop.store(true, Ordering::Relaxed);
                    failed.lock().unwrap().get_or_insert(e);
                    return;
                }
            }
        }
    };
    std::thread::scope(|scope| {
        for n in 1..streams {
            super::named(scope, format!("{my_name}.{}", n + 1), || {
                let mut buf = vec![0u8; BUF_SIZE];
                pieces_loop(&mut buf);
            });
        }
        // This thread is one of the streams.
        pieces_loop(buf);
    });

    if let Some(e) = failed.into_inner().unwrap() {
        out.abort();
        return Err(e);
    }
    if ctx.cancelled() {
        out.abort();
        return Err(src_err(Error::cancelled()));
    }
    let mut crcs = Vec::with_capacity(count);
    let mut xxh3 = Vec::with_capacity(count);
    for (i, slot) in done.into_iter().enumerate() {
        let Some((crc, xxh)) = slot.into_inner().unwrap() else {
            out.abort();
            return Err(src_err(Error::other(format!(
                "{}: piece {} was never copied",
                job.path,
                i + 1
            ))));
        };
        crcs.push((crc, piece_len.min(size - i as u64 * piece_len)));
        xxh3.push(xxh);
    }
    let crc32 = crate::hash::crc32_of_pieces(crcs);
    let pending = out
        .finish(
            size,
            crc32,
            Pieces {
                len: piece_len,
                xxh3,
            },
        )
        .map_err(|e| (Side::Dst, e))?;
    Ok((pending, source_check.into_inner().unwrap()))
}

/// Stream one file from the source into a pending file at the destination.
fn transfer_one(
    sh: &Shared,
    job: &FileJob,
    buf: &mut [u8],
) -> Result<(Pending, Option<String>), (Side, Error)> {
    let rs = sh
        .ctx
        .src
        .open_read(&job.path)
        .map_err(|e| (Side::Src, e))?;
    transfer_stream(sh, job, rs, buf)
}

/// Counts a file as being transferred for as long as this lives.
struct InTransfer<'a>(&'a AtomicU64);

impl<'a> InTransfer<'a> {
    fn begin(count: &'a AtomicU64) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        InTransfer(count)
    }
}

impl Drop for InTransfer<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Copy one opened source file into a pending file at the destination.
fn transfer_stream(
    sh: &Shared,
    job: &FileJob,
    mut rs: Box<dyn ReadStream>,
    buf: &mut [u8],
) -> Result<(Pending, Option<String>), (Side, Error)> {
    let ctx = sh.ctx;
    let _in_transfer = InTransfer::begin(&ctx.rec.c.in_transfer);
    let before = rs.meta().clone();
    let _doing = crate::activity::doing(format!(
        "copying {} ({})",
        job.path,
        crate::ui::human_bytes(before.size)
    ));
    if before.kind != Kind::File {
        return Err((
            Side::Src,
            Error::changed(format!("{} is no longer a regular file", job.path)),
        ));
    }
    let set = SetMeta {
        mode: before.mode,
        mtime: before.mtime,
        xattrs: wanted_xattrs(ctx, &before),
    };
    let mut ws = ctx
        .dst
        .create(&job.path, before.size, &set, job.replace)
        .map_err(|e| (Side::Dst, e))?;

    let mut hasher = Hasher::new();
    loop {
        if ctx.cancelled() {
            ws.abort();
            return Err((Side::Src, Error::cancelled()));
        }
        let n = match rs.read(buf) {
            Ok(n) => n,
            Err(e) => {
                ws.abort();
                return Err((Side::Src, e));
            }
        };
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        if let Err(e) = ws.write(&buf[..n]) {
            ws.abort();
            return Err((Side::Dst, e));
        }
        ctx.rec.c.bytes_moved.fetch_add(n as u64, Ordering::Relaxed);
    }
    let end = match rs.finish() {
        Ok(end) => end,
        Err(e) => {
            ws.abort();
            return Err((Side::Src, e));
        }
    };
    let digest = hasher.finish();

    // The file must be the same file, byte for byte, as when it was opened. If its
    // size or mtime moved, what we read may be a mix of two versions.
    let after = &end.meta_after;
    if digest.size != before.size || after.size != before.size || after.mtime != before.mtime {
        ws.abort();
        return Err((
            Side::Src,
            Error::changed(format!(
                "{} changed while it was being read (size {} -> {}, {} bytes read)",
                job.path, before.size, after.size, digest.size
            )),
        ));
    }

    let pending = ws.finish(&digest).map_err(|e| (Side::Dst, e))?;
    Ok((pending, end.source_check))
}

pub(crate) fn committer_loop(sh: &Shared) {
    let worthwhile = |items: &VecDeque<CommitItem>| {
        sh.ctx.cancelled()
            || items.len() >= GATHER_FILES
            || items.iter().map(|i| i.pending.expected.size).sum::<u64>() >= GATHER_BYTES
            // Every file still outstanding is already waiting here.
            || (sh.scan_idle() && sh.files.count() == items.len())
    };
    while let Some(batch) = sh
        .commit_q
        .drain_gathered(MAX_BATCH, GATHER_WAIT, worthwhile)
    {
        if sh.ctx.cancelled() {
            for item in batch {
                sh.ctx.dst.discard(&item.pending);
                sh.files.done();
            }
            continue;
        }
        sh.guarded("verifying written files", || commit(sh, batch));
    }
}

fn commit(sh: &Shared, batch: Vec<CommitItem>) {
    let ctx = sh.ctx;
    let rec = ctx.rec;
    let pendings: Vec<Pending> = batch.iter().map(|i| i.pending.clone()).collect();
    let mut results = ctx.dst.commit_batch(pendings).into_iter();
    for item in batch {
        let res = results.next().unwrap_or_else(|| {
            Err(Error::other(
                "the destination returned no result for this file",
            ))
        });
        match res {
            Ok(done) => {
                if done.verify.starts_with("media") {
                    rec.media(done.media_confirmed);
                }
                rec.copied(
                    &item.job.path,
                    Kind::File,
                    item.job.fp,
                    // A file copied in pieces has its whole XXH3 only from the
                    // read-back; for any other the two are the same.
                    Some(done.read_back.as_ref().unwrap_or(&item.pending.expected)),
                    item.pending.meta.mtime,
                    &done.verify,
                    item.source_check.as_deref(),
                    &done.warnings,
                );
                sh.files.done();
            }
            Err(e) => {
                let mut job = item.job;
                if e.kind.retryable() && job.attempt < ctx.opts.retries && !ctx.cancelled() {
                    // Copy it again from the source. The job keeps its tracker
                    // count; push_force because this thread is what drains the
                    // pipeline and must never wait on it.
                    job.attempt += 1;
                    rec.c.retries.fetch_add(1, Ordering::Relaxed);
                    sh.file_q.push_force(job);
                } else {
                    record_failure(sh, &job, Side::Dst, &e);
                    sh.files.done();
                }
            }
        }
    }
}
