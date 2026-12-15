//! A backend wrapper that misbehaves on request, to prove that every kind of failure
//! is caught and written down rather than passed over.

use brclone::backend::{
    Backend, Caps, Committed, Listing, MTime, Meta, Pending, ReadEnd, ReadStream, SetMeta,
    WriteStream,
};
use brclone::error::{ErrKind, Error, Result};
use brclone::hash::{Digest, Hashes};
use brclone::relpath::RelPath;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

type Counted = Mutex<HashMap<Vec<u8>, u32>>;

#[derive(Default)]
pub struct Faults {
    /// Flip a bit in the data written for this path, this many times.
    pub corrupt_write: Counted,
    /// Drop the last byte of the data written for this path.
    pub truncate_write: Counted,
    /// Report that the source file changed while it was read.
    pub change_during_read: Counted,
    /// Fail reading this path part-way with an I/O error.
    pub read_error: Counted,
    /// Listing this directory fails.
    pub fail_list: Mutex<HashSet<Vec<u8>>>,
    /// Opening this path fails as if it had been deleted.
    pub vanish: Mutex<HashSet<Vec<u8>>>,
    /// Committing this path fails with the given kind.
    pub fail_commit: Mutex<HashMap<Vec<u8>, ErrKind>>,
    /// Committing this path silently does nothing and reports success: a bug in
    /// the pipeline that only an independent audit can catch.
    pub lose_on_commit: Mutex<HashSet<Vec<u8>>>,
    /// Let files be read and written in pieces through this backend. Off unless a
    /// test is about that: the faults above are for whole-file reads and writes.
    pub pieces: std::sync::atomic::AtomicBool,
    /// Reading the piece of this path that starts at this offset fails, this many
    /// times, as a lost connection would.
    pub fail_piece: Mutex<HashMap<(Vec<u8>, u64), u32>>,
    /// Reading the piece of this path that starts at this offset ends with the
    /// report that the file changed meanwhile, this many times.
    pub change_during_piece: Mutex<HashMap<(Vec<u8>, u64), u32>>,
    /// How many times each piece was asked for, by path and offset.
    pub piece_opens: Mutex<HashMap<(Vec<u8>, u64), u32>>,
}

fn take(map: &Counted, path: &RelPath) -> bool {
    let mut m = map.lock().unwrap();
    match m.get_mut(path.as_bytes()) {
        Some(n) if *n > 0 => {
            *n -= 1;
            true
        }
        _ => false,
    }
}

impl Faults {
    pub fn times(map: &Counted, path: &str, n: u32) {
        map.lock().unwrap().insert(path.as_bytes().to_vec(), n);
    }

    pub fn set(set: &Mutex<HashSet<Vec<u8>>>, path: &str) {
        set.lock().unwrap().insert(path.as_bytes().to_vec());
    }
}

pub struct FaultBackend {
    inner: Arc<dyn Backend>,
    pub faults: Arc<Faults>,
}

impl FaultBackend {
    pub fn new(inner: Arc<dyn Backend>, faults: Arc<Faults>) -> Self {
        FaultBackend { inner, faults }
    }
}

struct FaultyRead {
    inner: Box<dyn ReadStream>,
    change: bool,
    fail: bool,
    reads: u32,
}

impl ReadStream for FaultyRead {
    fn meta(&self) -> &Meta {
        self.inner.meta()
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        self.reads += 1;
        if self.fail && self.reads > 1 {
            return Err(Error::new(ErrKind::Io, "injected read error"));
        }
        // Hand out small pieces so that a failure can land in the middle of a file.
        let cap = if self.fail {
            buf.len().min(16)
        } else {
            buf.len()
        };
        self.inner.read(&mut buf[..cap])
    }

    fn finish(self: Box<Self>) -> Result<ReadEnd> {
        let mut end = self.inner.finish()?;
        if self.change {
            end.meta_after.size += 1;
        }
        Ok(end)
    }
}

struct FaultyWrite {
    inner: Box<dyn WriteStream>,
    corrupt: bool,
    truncate: bool,
}

impl WriteStream for FaultyWrite {
    fn write(&mut self, buf: &[u8]) -> Result<()> {
        if self.corrupt && !buf.is_empty() {
            self.corrupt = false;
            let mut bad = buf.to_vec();
            let mid = bad.len() / 2;
            bad[mid] ^= 0x01;
            return self.inner.write(&bad);
        }
        if self.truncate && !buf.is_empty() {
            self.truncate = false;
            return self.inner.write(&buf[..buf.len() - 1]);
        }
        self.inner.write(buf)
    }

    fn finish(self: Box<Self>, expected: &Digest) -> Result<Pending> {
        self.inner.finish(expected)
    }

    fn abort(self: Box<Self>) {
        self.inner.abort()
    }
}

impl Backend for FaultBackend {
    fn describe(&self) -> String {
        format!("faulty:{}", self.inner.describe())
    }

    fn caps(&self) -> Caps {
        // The faults are injected into whole-file reads and writes, so files are
        // not read or written in pieces behind this.
        let inner = self.inner.caps();
        let pieces = self.faults.pieces.load(std::sync::atomic::Ordering::SeqCst);
        Caps {
            range_reads: pieces && inner.range_reads,
            split_writes: pieces && inner.split_writes,
            ..inner
        }
    }

    fn open_read_range(
        &self,
        path: &RelPath,
        offset: u64,
        len: u64,
    ) -> Result<Box<dyn ReadStream>> {
        let key = (path.as_bytes().to_vec(), offset);
        *self
            .faults
            .piece_opens
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_insert(0) += 1;
        let due = |map: &Mutex<HashMap<(Vec<u8>, u64), u32>>| {
            let mut map = map.lock().unwrap();
            match map.get_mut(&key) {
                Some(left) if *left > 0 => {
                    *left -= 1;
                    true
                }
                _ => false,
            }
        };
        if due(&self.faults.fail_piece) {
            return Err(Error::remote(format!(
                "injected: the connection was lost reading {path} at {offset}"
            )));
        }
        let inner = self.inner.open_read_range(path, offset, len)?;
        Ok(Box::new(FaultyRead {
            inner,
            change: due(&self.faults.change_during_piece),
            fail: false,
            reads: 0,
        }))
    }

    fn create_split(
        &self,
        path: &RelPath,
        size: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn brclone::backend::SplitWrite>> {
        self.inner.create_split(path, size, meta, replace)
    }

    fn prepare_dest(&self) -> Result<()> {
        self.inner.prepare_dest()
    }

    fn list(&self, dir: &RelPath) -> Result<Listing> {
        if self
            .faults
            .fail_list
            .lock()
            .unwrap()
            .contains(dir.as_bytes())
        {
            return Err(Error::new(
                ErrKind::Io,
                format!("injected: cannot list {dir}"),
            ));
        }
        self.inner.list(dir)
    }

    fn stat(&self, path: &RelPath) -> Result<Option<Meta>> {
        self.inner.stat(path)
    }

    fn open_read(&self, path: &RelPath) -> Result<Box<dyn ReadStream>> {
        if self.faults.vanish.lock().unwrap().contains(path.as_bytes()) {
            return Err(Error::new(
                ErrKind::NotFound,
                format!("injected: {path} is gone"),
            ));
        }
        let inner = self.inner.open_read(path)?;
        Ok(Box::new(FaultyRead {
            inner,
            change: take(&self.faults.change_during_read, path),
            fail: take(&self.faults.read_error, path),
            reads: 0,
        }))
    }

    fn readlink(&self, path: &RelPath) -> Result<Vec<u8>> {
        self.inner.readlink(path)
    }

    fn hash(&self, path: &RelPath, want_md5: bool) -> Result<Hashes> {
        self.inner.hash(path, want_md5)
    }

    fn mkdir(&self, path: &RelPath, mode: Option<u32>) -> Result<()> {
        self.inner.mkdir(path, mode)
    }

    fn create(
        &self,
        path: &RelPath,
        size_hint: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn WriteStream>> {
        let inner = self.inner.create(path, size_hint, meta, replace)?;
        Ok(Box::new(FaultyWrite {
            inner,
            corrupt: take(&self.faults.corrupt_write, path),
            truncate: take(&self.faults.truncate_write, path),
        }))
    }

    fn commit_batch(&self, items: Vec<Pending>) -> Vec<Result<Committed>> {
        // Decide per item, then let the real backend commit the rest in one batch so
        // the order of results is preserved.
        let mut verdicts: Vec<Option<Result<Committed>>> = Vec::with_capacity(items.len());
        let mut real = Vec::new();
        for item in &items {
            let key = item.path.as_bytes();
            if let Some(kind) = self.faults.fail_commit.lock().unwrap().get(key).copied() {
                self.inner.discard(item);
                verdicts.push(Some(Err(Error::new(kind, "injected commit failure"))));
            } else if self.faults.lose_on_commit.lock().unwrap().contains(key) {
                self.inner.discard(item);
                verdicts.push(Some(Ok(Committed {
                    verify: "media-readback".into(),
                    media_confirmed: Some(true),
                    warnings: Vec::new(),
                    read_back: None,
                })));
            } else {
                verdicts.push(None);
                real.push(item.clone());
            }
        }
        let mut real_results = self.inner.commit_batch(real).into_iter();
        verdicts
            .into_iter()
            .map(|v| v.unwrap_or_else(|| real_results.next().expect("one result per item")))
            .collect()
    }

    fn discard(&self, item: &Pending) {
        self.inner.discard(item)
    }

    fn symlink(
        &self,
        path: &RelPath,
        target: &[u8],
        mtime: Option<MTime>,
        replace: bool,
    ) -> Result<()> {
        self.inner.symlink(path, target, mtime, replace)
    }

    fn set_meta(&self, path: &RelPath, meta: &SetMeta) -> Result<()> {
        self.inner.set_meta(path, meta)
    }

    fn remove_temp(&self, path: &RelPath) -> Result<()> {
        self.inner.remove_temp(path)
    }

    fn finish(&self) -> Result<()> {
        self.inner.finish()
    }
}
