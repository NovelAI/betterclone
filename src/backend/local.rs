//! Local filesystem backend.
//!
//! Writes go to a temporary name in the target directory. `commit_batch` then syncs
//! the filesystem once for the whole batch, drops each file's page cache, reads the
//! file back from the device, compares it with the digest of what was sent, and only
//! then renames it into place.

use super::{
    Backend, BadEntry, Caps, Committed, Entry, Kind, Listing, MTime, Meta, Pending, Pieces,
    ReadEnd, ReadStream, SetMeta, SplitWrite, WriteStream, temp_name, temp_run_id,
};
use crate::error::{ErrKind, Error, Result};
use crate::hash::{Digest, Hasher, Hashes};
use crate::platform::{self, XattrPart};
use crate::relpath::RelPath;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

/// Read and write buffer size.
pub const BUF_SIZE: usize = 1 << 20;

/// Files at least this large get their space reserved up front.
const PREALLOC_MIN: u64 = 4 << 20;

/// A directory with at least this many entries has them looked up from several
/// threads. Below it, starting threads costs more than it saves.
const LIST_PARALLEL_FROM: usize = 2048;

/// How many entries a listing thread takes at a time.
const LIST_STRIDE: usize = 256;

/// At most this many threads look up the entries of one directory.
const LIST_THREADS_MAX: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VerifyMode {
    /// Sync, drop the page cache, and read back from the device.
    Media,
    /// Read back through the page cache. Proves the bytes passed through the
    /// filesystem intact, not that they reached the disk.
    Cache,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalOpts {
    pub verify: VerifyMode,
    /// Follow symlinks instead of copying them as links. Only ever set for a
    /// source: a destination that followed links would write outside itself.
    pub follow_links: bool,
    /// Follow this one name directly under the root even when `follow_links` is off.
    /// Set when the source named on the command line is itself a symlink to a file.
    pub follow_root_entry: Option<Vec<u8>>,
    /// Threads used to read files back during a commit.
    pub threads: usize,
    /// Identifies this run's temporary files.
    pub run_id: u32,
    /// Sync each file on its own instead of one filesystem sync per batch.
    pub fsync_each: bool,
    /// Create missing directories above whatever is written, and in `ensure_dir`.
    /// Set for the remote end of an ssh copy, which is not told to create each
    /// directory first (that would be a round trip per directory).
    #[serde(default)]
    pub make_parents: bool,
    /// Read extended attributes (POSIX ACLs among them) along with the rest of the
    /// metadata, and write them where metadata is set.
    pub xattrs: bool,
}

/// How the filesystem sync before a batch of read-backs went.
enum Synced {
    Yes,
    /// Not available here; every file has to be synced individually.
    PerFile,
    Failed(Error),
}

pub struct LocalBackend {
    root: PathBuf,
    opts: LocalOpts,
    /// Distinguishes this backend's temporary files from those of other processes
    /// working on the same run.
    writer: u32,
    seq: AtomicU64,
    window: Mutex<Duration>,
    /// One directory per filesystem that received files, for the final sync.
    synced_devs: Mutex<HashMap<u64, PathBuf>>,
    /// The process umask, for entries whose source has no mode (S3 objects).
    umask: u32,
}

fn process_umask() -> u32 {
    // umask can only be read by setting it. This runs once, at startup, before any
    // worker thread exists.
    // SAFETY: umask has no failure mode and no memory effects.
    unsafe {
        let old = libc::umask(0o022);
        libc::umask(old);
        old as u32
    }
}

fn kind_of(ft: &fs::FileType) -> Kind {
    if ft.is_file() {
        Kind::File
    } else if ft.is_dir() {
        Kind::Dir
    } else if ft.is_symlink() {
        Kind::Symlink
    } else if ft.is_fifo() {
        Kind::Fifo
    } else if ft.is_socket() {
        Kind::Socket
    } else if ft.is_char_device() {
        Kind::CharDevice
    } else if ft.is_block_device() {
        Kind::BlockDevice
    } else {
        Kind::Unknown
    }
}

fn meta_of(md: &fs::Metadata) -> Meta {
    let kind = kind_of(&md.file_type());
    Meta {
        kind,
        size: if kind == Kind::File { md.len() } else { 0 },
        mtime: Some(MTime {
            sec: md.mtime(),
            nsec: md.mtime_nsec() as u32,
        }),
        mode: Some(md.mode() & 0o7777),
        id: Some((md.dev(), md.ino())),
        xattrs: None,
    }
}

fn read_some(f: &mut File, buf: &mut [u8], what: &str, path: &Path) -> Result<usize> {
    loop {
        match f.read(buf) {
            Ok(n) => return Ok(n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Error::io(e, what, path.display())),
        }
    }
}

/// Hash a whole open file.
/// Hash a whole open file, and each `piece` bytes of it on their own as well (the
/// last piece is whatever is left). Returns the file's digest and the XXH3-128 of
/// every piece, in order.
fn digest_file_in_pieces(
    f: &mut File,
    buf: &mut [u8],
    path: &Path,
    piece: u64,
) -> Result<(Digest, Vec<u128>)> {
    let mut whole = Hasher::new();
    let mut pieces = Vec::new();
    let mut current = xxhash_rust::xxh3::Xxh3::new();
    let mut in_current = 0u64;
    loop {
        let n = read_some(f, buf, "read", path)?;
        if n == 0 {
            break;
        }
        whole.update(&buf[..n]);
        let mut data = &buf[..n];
        while !data.is_empty() {
            let take = data.len().min((piece - in_current) as usize);
            current.update(&data[..take]);
            in_current += take as u64;
            data = &data[take..];
            if in_current == piece {
                pieces.push(current.digest128());
                current = xxhash_rust::xxh3::Xxh3::new();
                in_current = 0;
            }
        }
    }
    if in_current > 0 {
        pieces.push(current.digest128());
    }
    Ok((whole.finish(), pieces))
}

fn digest_file(f: &mut File, buf: &mut [u8], path: &Path) -> Result<Digest> {
    let mut h = Hasher::new();
    loop {
        let n = read_some(f, buf, "read", path)?;
        if n == 0 {
            return Ok(h.finish());
        }
        h.update(&buf[..n]);
    }
}

impl LocalBackend {
    pub fn new(root: PathBuf, opts: LocalOpts) -> Self {
        LocalBackend {
            root,
            opts,
            writer: super::random_u32(),
            seq: AtomicU64::new(0),
            window: Mutex::new(Duration::ZERO),
            synced_devs: Mutex::new(HashMap::new()),
            umask: process_umask(),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn next_temp(&self) -> Vec<u8> {
        temp_name(
            self.opts.run_id,
            self.writer,
            self.seq.fetch_add(1, Ordering::Relaxed),
        )
    }

    fn abs(&self, path: &RelPath) -> PathBuf {
        path.to_path(&self.root)
    }

    /// Whether a symlink at `path` is to be resolved rather than treated as a link.
    fn follows(&self, path: &RelPath) -> bool {
        self.opts.follow_links
            || (path.depth() == 1 && self.opts.follow_root_entry.as_deref() == path.file_name())
    }

    /// Open a regular file for reading without blocking on a FIFO and without
    /// following a symlink that replaced it since the listing.
    fn open_regular(&self, path: &RelPath) -> Result<(File, fs::Metadata, PathBuf)> {
        let p = self.abs(path);
        let follow = self.follows(path);
        let mut flags = libc::O_NONBLOCK | libc::O_NOCTTY;
        if !follow {
            flags |= libc::O_NOFOLLOW;
        }
        let open = |extra: i32| {
            OpenOptions::new()
                .read(true)
                .custom_flags(flags | extra)
                .open(&p)
        };
        // O_NOATIME is refused for files we do not own; it is only a courtesy, and
        // one that only Linux has.
        #[cfg(target_os = "linux")]
        const NOATIME: i32 = libc::O_NOATIME;
        #[cfg(not(target_os = "linux"))]
        const NOATIME: i32 = 0;
        let file = match open(NOATIME) {
            Ok(f) => f,
            Err(e) if e.raw_os_error() == Some(libc::EPERM) => {
                open(0).map_err(|e| Self::open_err(e, &p, follow))?
            }
            Err(e) => return Err(Self::open_err(e, &p, follow)),
        };
        let md = file
            .metadata()
            .map_err(|e| Error::io(e, "stat", p.display()))?;
        if !md.is_file() {
            return Err(Error::changed(format!(
                "{} is no longer a regular file",
                p.display()
            )));
        }
        Ok((file, md, p))
    }

    fn open_err(e: std::io::Error, p: &Path, follow: bool) -> Error {
        if e.raw_os_error() == Some(libc::ELOOP) && !follow {
            return Error::changed(format!("{} became a symlink", p.display()));
        }
        Error::io(e, "open", p.display())
    }

    /// Find out how precisely this filesystem stores modification times.
    fn probe_mtime_window(&self) -> Result<Duration> {
        let name = self.next_temp();
        let p = self.root.join(OsStr::from_bytes(&name));
        let f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&p)
            .map_err(|e| Error::io(e, "create probe file in", self.root.display()))?;
        let want = MTime {
            sec: 1_234_567_891,
            nsec: 123_456_789,
        };
        let result = (|| {
            platform::set_mtime_fd(&f, want.sec, want.nsec)?;
            f.metadata()
        })();
        let _ = fs::remove_file(&p);
        let md = match result {
            Ok(md) => md,
            // Times cannot be set here at all; treat mtimes as second-granular.
            Err(_) => return Ok(Duration::from_secs(2)),
        };
        let got = MTime {
            sec: md.mtime(),
            nsec: md.mtime_nsec() as u32,
        };
        let diff = want.abs_diff(got);
        if diff.is_zero() {
            return Ok(Duration::ZERO);
        }
        for step in [
            Duration::from_nanos(100),
            Duration::from_micros(1),
            Duration::from_millis(1),
            Duration::from_millis(10),
            Duration::from_secs(1),
        ] {
            if diff < step {
                return Ok(step);
            }
        }
        Ok(Duration::from_secs(2))
    }

    /// What one name in a directory is: its metadata, through the link if links
    /// are followed here, and the link's target if it stays a link.
    fn look_at(
        &self,
        de: &fs::DirEntry,
        root_follow: Option<&[u8]>,
    ) -> std::result::Result<Entry, BadEntry> {
        let name = de.file_name().into_vec();
        let md = match de.metadata() {
            Ok(md) => md,
            Err(e) => {
                return Err(BadEntry {
                    error: Error::io(e, "stat", de.path().display()),
                    name,
                });
            }
        };
        let mut meta = meta_of(&md);
        let follow = self.opts.follow_links || root_follow == Some(&name[..]);
        if follow && meta.kind == Kind::Symlink {
            match fs::metadata(de.path()) {
                Ok(target) => meta = meta_of(&target),
                Err(e) => {
                    return Err(BadEntry {
                        error: Error::new(
                            ErrKind::Unsupported,
                            format!("cannot follow symlink {}: {e}", de.path().display()),
                        ),
                        name,
                    });
                }
            }
        }
        if let Err(e) = self.add_xattrs(&mut meta, &de.path(), follow) {
            return Err(BadEntry { error: e, name });
        }
        let link = if meta.kind == Kind::Symlink {
            fs::read_link(de.path())
                .ok()
                .map(|t| t.into_os_string().into_vec())
        } else {
            None
        };
        Ok(Entry { name, meta, link })
    }

    /// Where extended attributes were asked for, read those of a file or directory
    /// into its metadata. Links have none that are copied. `follow` says whether
    /// `path` may be a link that was followed to get here.
    fn add_xattrs(&self, meta: &mut Meta, path: &Path, follow: bool) -> Result<()> {
        if self.opts.xattrs && matches!(meta.kind, Kind::File | Kind::Dir) {
            meta.xattrs =
                Some(platform::xattrs_of(path, follow).map_err(|e| {
                    Error::io(e, "read the extended attributes of", path.display())
                })?);
        }
        Ok(())
    }

    /// Create the temporary file a new `path` is written to, with space reserved
    /// for `size` bytes where the filesystem can do that. Returns the file, its
    /// path, its name and the filesystem it is on.
    fn start_temp(&self, path: &RelPath, size: u64) -> Result<(File, PathBuf, Vec<u8>, u64)> {
        let final_path = self.abs(path);
        let dir = final_path.parent().unwrap_or(&self.root).to_path_buf();
        let token = self.next_temp();
        let tmp = dir.join(OsStr::from_bytes(&token));
        let file = self
            .create_temp(&dir, &tmp)
            .map_err(|e| Error::io(e, "create", tmp.display()))?;
        let dev = match file.metadata() {
            Ok(md) => md.dev(),
            Err(e) => {
                drop(file);
                let _ = fs::remove_file(&tmp);
                return Err(Error::io(e, "stat", tmp.display()));
            }
        };
        if size >= PREALLOC_MIN
            && let Err(e) = platform::preallocate(&file, size)
        {
            let kind = crate::error::kind_of_io(&e);
            // Running out of space is worth knowing before writing gigabytes.
            // Anything else just means this filesystem cannot preallocate.
            if kind == ErrKind::NoSpace {
                drop(file);
                let _ = fs::remove_file(&tmp);
                return Err(Error::io(e, "reserve space for", final_path.display()));
            }
        }
        self.remember_dev(dev, &dir);
        Ok((file, tmp, token, dev))
    }

    fn remember_dev(&self, dev: u64, dir: &Path) {
        let mut devs = self.synced_devs.lock().unwrap();
        devs.entry(dev).or_insert_with(|| dir.to_path_buf());
    }

    /// Sync every filesystem that holds one of `items`.
    fn sync_batch(&self, items: &[Pending]) -> Synced {
        let mut seen: Vec<u64> = Vec::new();
        let mut outcome = Synced::Yes;
        for item in items {
            if item.done.is_some() || seen.contains(&item.dev) {
                continue;
            }
            // Any file on the filesystem will do as a handle to it. One that cannot
            // be opened fails on its own later; try the next.
            let Ok(tmp) = self.temp_path(item) else {
                continue;
            };
            let Ok(f) = File::open(&tmp) else { continue };
            seen.push(item.dev);
            if let Err(e) = platform::syncfs(&f) {
                if platform::is_unsupported(&e) {
                    // This filesystem has no syncfs; each file is synced on its own.
                    outcome = Synced::PerFile;
                } else {
                    // The sync itself failed: some of what was written did not reach
                    // the device. Nothing in this batch can be trusted, and a later
                    // fsync of the same files would not report the error again.
                    return Synced::Failed(Error::io(e, "sync the filesystem of", tmp.display()));
                }
            }
        }
        outcome
    }

    /// Create `dir` and whatever is missing above it, private to the owner until
    /// the run sets the real modes at its end.
    fn make_dirs(&self, dir: &Path) -> std::io::Result<()> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    }

    /// Create a temporary file, making its directory first if that is allowed and
    /// needed.
    fn create_temp(&self, dir: &Path, tmp: &Path) -> std::io::Result<File> {
        let open = || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(tmp)
        };
        match open() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && self.opts.make_parents => {
                self.make_dirs(dir)?;
                open()
            }
            other => other,
        }
    }

    /// Make sure a directory exists and carries `meta`. `Err` if it is not there
    /// and cannot be made; `Ok(Some(text))` if only the metadata could not be set.
    pub fn ensure_dir(&self, path: &RelPath, meta: &SetMeta) -> Result<Option<String>> {
        let p = self.abs(path);
        match fs::symlink_metadata(&p) {
            Ok(md) if md.is_dir() => {}
            Ok(_) => {
                return Err(Error::new(
                    ErrKind::Conflict,
                    format!("{} exists and is not a directory", p.display()),
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.make_dirs(&p)
                    .map_err(|e| Error::io(e, "mkdir", p.display()))?;
            }
            Err(e) => return Err(Error::io(e, "stat", p.display())),
        }
        Ok(self.set_meta(path, meta).err().map(|e| e.msg))
    }

    /// The run this backend's temporary files belong to.
    pub fn run_id(&self) -> u32 {
        self.opts.run_id
    }

    /// The writer id in the names of the temporary files this backend creates.
    pub fn writer_id(&self) -> u32 {
        self.writer
    }

    /// Write a whole small file to the temporary name `token`. The caller chose the
    /// name, so it knows the pending file without being told; that is what lets a
    /// remote client send many of these without waiting for each reply.
    pub fn put_small(
        &self,
        path: &RelPath,
        token: &[u8],
        meta: &SetMeta,
        replace: bool,
        expected: &Digest,
        data: &[u8],
    ) -> Result<Pending> {
        if temp_run_id(token) != Some(self.opts.run_id) {
            return Err(Error::protocol(format!(
                "not a temporary file name of this run: {:?}",
                String::from_utf8_lossy(token)
            )));
        }
        let mut h = Hasher::new();
        h.update(data);
        let arrived = h.finish();
        if arrived != *expected {
            return Err(Error::verify(format!(
                "{path}: data arrived different from what was sent ({})",
                arrived.diff(expected)
            )));
        }
        let final_path = self.abs(path);
        let dir = final_path.parent().unwrap_or(&self.root).to_path_buf();
        let tmp = dir.join(OsStr::from_bytes(token));
        let mut file = self
            .create_temp(&dir, &tmp)
            .map_err(|e| Error::io(e, "create", tmp.display()))?;
        let fsync = self.opts.verify == VerifyMode::Media && self.opts.fsync_each;
        let written = (|| {
            file.write_all(data)?;
            if fsync {
                file.sync_all()?;
            }
            Ok::<u64, std::io::Error>(file.metadata()?.dev())
        })();
        drop(file);
        match written {
            Ok(dev) => {
                self.remember_dev(dev, &dir);
                Ok(Pending {
                    path: path.clone(),
                    token: token.to_vec(),
                    expected: *expected,
                    pieces: None,
                    meta: meta.clone(),
                    replace,
                    dev,
                    done: None,
                })
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                Err(Error::io(e, "write", tmp.display()))
            }
        }
    }

    fn temp_path(&self, item: &Pending) -> Result<PathBuf> {
        if temp_run_id(&item.token).is_none() {
            return Err(Error::protocol(format!(
                "not a temporary file name: {:?}",
                String::from_utf8_lossy(&item.token)
            )));
        }
        let final_path = self.abs(&item.path);
        let dir = final_path.parent().unwrap_or(&self.root);
        Ok(dir.join(OsStr::from_bytes(&item.token)))
    }

    /// Verify one written file and move it into place.
    fn commit_one(&self, item: &Pending, synced: bool, buf: &mut [u8]) -> Result<Committed> {
        if let Some(done) = &item.done {
            return Ok(done.clone());
        }
        let tmp = self.temp_path(item)?;
        let result = self.verify_and_publish(item, &tmp, synced, buf);
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }

    fn verify_and_publish(
        &self,
        item: &Pending,
        tmp: &Path,
        synced: bool,
        buf: &mut [u8],
    ) -> Result<Committed> {
        let final_path = self.abs(&item.path);
        let mut f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(tmp)
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    // Something removed it between the write and now. Copying the
                    // file again is the cure, so this must count as retryable.
                    Error::new(
                        ErrKind::Io,
                        format!(
                            "{}: the written file was gone before it could be verified",
                            tmp.display()
                        ),
                    )
                } else {
                    Error::io(e, "reopen", tmp.display())
                }
            })?;

        let media = self.opts.verify == VerifyMode::Media;
        let mut media_confirmed = None;
        if media {
            if !synced {
                f.sync_all()
                    .map_err(|e| Error::io(e, "sync", tmp.display()))?;
            }
            if platform::drop_cache(&f).is_ok() {
                media_confirmed = platform::cached_pages(&f).map(|pages| pages == 0);
            } else {
                media_confirmed = Some(false);
            }
        }

        let md = f
            .metadata()
            .map_err(|e| Error::io(e, "stat", tmp.display()))?;
        if !md.is_file() {
            return Err(Error::verify(format!(
                "{}: temporary file is no longer a regular file",
                tmp.display()
            )));
        }
        if md.len() != item.expected.size {
            return Err(Error::verify(format!(
                "{}: size on disk {} != {} sent",
                item.path,
                md.len(),
                item.expected.size
            )));
        }
        let got = match &item.pieces {
            None => {
                let got = digest_file(&mut f, buf, tmp)?;
                if got != item.expected {
                    return Err(Error::verify(format!(
                        "{}: read back differs from what was sent ({})",
                        item.path,
                        got.diff(&item.expected)
                    )));
                }
                got
            }
            // Written in pieces: each piece must read back as it was read from the
            // source, and so must the CRC32 of the whole. The whole file's XXH3 is
            // not known until now, and is taken from this reading.
            Some(pieces) => {
                let (got, read_pieces) = digest_file_in_pieces(&mut f, buf, tmp, pieces.len)?;
                if got.crc32 != item.expected.crc32 || got.size != item.expected.size {
                    return Err(Error::verify(format!(
                        "{}: read back differs from what was sent ({})",
                        item.path,
                        Digest {
                            xxh3: item.expected.xxh3,
                            ..got
                        }
                        .diff(&item.expected)
                    )));
                }
                if read_pieces != pieces.xxh3 {
                    let bad: Vec<String> = (0..read_pieces.len().max(pieces.xxh3.len()))
                        .filter(|&i| read_pieces.get(i) != pieces.xxh3.get(i))
                        .take(5)
                        .map(|i| (i + 1).to_string())
                        .collect();
                    return Err(Error::verify(format!(
                        "{}: read back differs from what was sent in piece {} of {} \
                         ({} bytes each)",
                        item.path,
                        bad.join(", "),
                        pieces.xxh3.len(),
                        pieces.len
                    )));
                }
                got
            }
        };

        // The content is proven. Metadata failures are reported, not fatal: some
        // filesystems (FAT, SMB) cannot store modes or precise times.
        let mut warnings = Vec::new();
        // Extended attributes go on in two parts, around the mode: the ordinary
        // ones while the file is still writable by its owner, which setting them
        // takes, and the ACL after the mode, which would otherwise rewrite it.
        if let Some(x) = &item.meta.xattrs {
            warnings.extend(platform::apply_xattrs(tmp, x, XattrPart::AllButAcls));
        }
        let mode = item.meta.mode.unwrap_or(0o666 & !self.umask);
        if let Err(e) = f.set_permissions(fs::Permissions::from_mode(mode & 0o7777)) {
            warnings.push(format!("mode not set: {e}"));
        }
        if let Some(x) = &item.meta.xattrs {
            warnings.extend(platform::apply_xattrs(tmp, x, XattrPart::Acls));
        }
        if let Some(mt) = item.meta.mtime
            && let Err(e) = platform::set_mtime_fd(&f, mt.sec, mt.nsec)
        {
            warnings.push(format!("mtime not set: {e}"));
        }
        drop(f);

        let renamed = if item.replace {
            fs::rename(tmp, &final_path)
        } else {
            platform::rename_noreplace(tmp, &final_path)
        };
        renamed.map_err(|e| {
            let mut err = Error::io(e, "rename into place", final_path.display());
            if err.kind == ErrKind::Exists {
                err.msg = format!(
                    "{}: something appeared under this name during the run (two source \
                     names that the destination treats as the same?); not overwritten",
                    final_path.display()
                );
            }
            err
        })?;

        Ok(Committed {
            verify: if media {
                "media-readback".to_string()
            } else {
                "cache-readback".to_string()
            },
            media_confirmed,
            warnings,
            read_back: Some(got),
        })
    }
}

struct LocalRead {
    file: File,
    meta: Meta,
    path: PathBuf,
    /// How many more bytes to give out, for a read of a part of the file.
    left: Option<u64>,
}

impl ReadStream for LocalRead {
    fn meta(&self) -> &Meta {
        &self.meta
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        let Some(left) = self.left else {
            return read_some(&mut self.file, buf, "read", &self.path);
        };
        let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        if want == 0 {
            return Ok(0);
        }
        let n = read_some(&mut self.file, &mut buf[..want], "read", &self.path)?;
        self.left = Some(left - n as u64);
        Ok(n)
    }

    fn finish(self: Box<Self>) -> Result<ReadEnd> {
        let md = self
            .file
            .metadata()
            .map_err(|e| Error::io(e, "stat", self.path.display()))?;
        Ok(ReadEnd {
            meta_after: meta_of(&md),
            source_check: None,
        })
    }
}

struct LocalWrite {
    file: Option<File>,
    tmp: PathBuf,
    token: Vec<u8>,
    path: RelPath,
    meta: SetMeta,
    replace: bool,
    written: u64,
    fsync: bool,
    dev: u64,
}

impl WriteStream for LocalWrite {
    fn write(&mut self, buf: &[u8]) -> Result<()> {
        let f = self.file.as_mut().expect("write after finish");
        f.write_all(buf)
            .map_err(|e| Error::io(e, "write", self.tmp.display()))?;
        self.written += buf.len() as u64;
        Ok(())
    }

    fn finish(mut self: Box<Self>, expected: &Digest) -> Result<Pending> {
        let f = self.file.take().expect("finish called twice");
        if self.written != expected.size {
            drop(f);
            let _ = fs::remove_file(&self.tmp);
            return Err(Error::verify(format!(
                "{}: wrote {} bytes but {} were read from the source",
                self.path, self.written, expected.size
            )));
        }
        if self.fsync
            && let Err(e) = f.sync_all()
        {
            drop(f);
            let _ = fs::remove_file(&self.tmp);
            return Err(Error::io(e, "sync", self.tmp.display()));
        }
        drop(f);
        Ok(Pending {
            path: self.path.clone(),
            token: self.token.clone(),
            expected: *expected,
            pieces: None,
            meta: self.meta.clone(),
            replace: self.replace,
            dev: self.dev,
            done: None,
        })
    }

    fn abort(mut self: Box<Self>) {
        self.file.take();
        let _ = fs::remove_file(&self.tmp);
    }
}

impl Drop for LocalWrite {
    fn drop(&mut self) {
        // Still holding the file means neither finish nor abort ran (an early
        // return or a panic): do not leave the temporary file behind.
        if self.file.take().is_some() {
            let _ = fs::remove_file(&self.tmp);
        }
    }
}

/// A temporary file that is written at any offsets, from several threads.
struct LocalSplit {
    file: File,
    tmp: PathBuf,
    token: Vec<u8>,
    path: RelPath,
    meta: SetMeta,
    replace: bool,
    fsync: bool,
    dev: u64,
    /// `finish` ran: the temporary file is the caller's now.
    kept: std::sync::atomic::AtomicBool,
}

impl SplitWrite for LocalSplit {
    fn write_at(&self, offset: u64, data: &[u8]) -> Result<()> {
        use std::os::unix::fs::FileExt;
        self.file
            .write_all_at(data, offset)
            .map_err(|e| Error::io(e, "write", self.tmp.display()))
    }

    fn finish(self: Box<Self>, size: u64, crc32: u32, pieces: Pieces) -> Result<Pending> {
        // Space may have been reserved beyond what was written, or pieces may
        // have ended short of the end; the file is exactly as long as its source.
        self.file
            .set_len(size)
            .map_err(|e| Error::io(e, "set the length of", self.tmp.display()))?;
        if self.fsync {
            self.file
                .sync_all()
                .map_err(|e| Error::io(e, "sync", self.tmp.display()))?;
        }
        self.kept.store(true, Ordering::SeqCst);
        Ok(Pending {
            path: self.path.clone(),
            token: self.token.clone(),
            expected: Digest {
                size,
                crc32,
                xxh3: 0,
            },
            pieces: Some(pieces),
            meta: self.meta.clone(),
            replace: self.replace,
            dev: self.dev,
            done: None,
        })
    }

    fn abort(self: Box<Self>) {}
}

impl Drop for LocalSplit {
    fn drop(&mut self) {
        // Aborted, failed in `finish`, or dropped on the way: nothing is left behind.
        if !self.kept.load(Ordering::SeqCst) {
            let _ = fs::remove_file(&self.tmp);
        }
    }
}

impl Backend for LocalBackend {
    fn describe(&self) -> String {
        self.root.display().to_string()
    }

    fn caps(&self) -> Caps {
        Caps {
            symlinks: true,
            dirs: true,
            set_meta: true,
            utf8_names: false,
            mtime_window: *self.window.lock().unwrap(),
            batch_reads: false,
            lazy_dirs: false,
            xattrs: self.opts.xattrs && platform::XATTRS_SUPPORTED,
            range_reads: true,
            split_writes: true,
        }
    }

    fn prepare_dest(&self) -> Result<()> {
        fs::create_dir_all(&self.root)
            .map_err(|e| Error::io(e, "create destination", self.root.display()))?;
        let md = fs::metadata(&self.root).map_err(|e| Error::io(e, "stat", self.root.display()))?;
        if !md.is_dir() {
            return Err(Error::new(
                ErrKind::Conflict,
                format!("destination {} is not a directory", self.root.display()),
            ));
        }
        let window = self.probe_mtime_window()?;
        *self.window.lock().unwrap() = window;
        Ok(())
    }

    fn list(&self, dir: &RelPath) -> Result<Listing> {
        let p = self.abs(dir);
        let rd = fs::read_dir(&p).map_err(|e| Error::io(e, "list", p.display()))?;
        // The names first. An error here means the directory could not be read to
        // the end. A partial listing would look complete, so the whole listing
        // fails.
        let names: Vec<fs::DirEntry> = rd
            .collect::<std::io::Result<_>>()
            .map_err(|e| Error::io(e, "list", p.display()))?;

        // Then what each name is, which costs a question to the filesystem per
        // entry. On network storage every one of them is a round trip, and a
        // directory of a million files asked one after the other takes many
        // minutes; asked from several threads it takes that much less.
        let root_follow = dir
            .is_root()
            .then_some(self.opts.follow_root_entry.as_deref())
            .flatten();
        let look = |de: &fs::DirEntry| self.look_at(de, root_follow);
        let looked: Vec<std::result::Result<Entry, BadEntry>> = if names.len() < LIST_PARALLEL_FROM
            || self.opts.threads < 2
        {
            names.iter().map(look).collect()
        } else {
            let threads = self.opts.threads.min(LIST_THREADS_MAX);
            let next = AtomicUsize::new(0);
            let mut parts: Vec<(usize, Vec<std::result::Result<Entry, BadEntry>>)> =
                std::thread::scope(|scope| {
                    let workers: Vec<_> = (0..threads)
                        .map(|_| {
                            scope.spawn(|| {
                                let mut mine = Vec::new();
                                loop {
                                    let from = next.fetch_add(LIST_STRIDE, Ordering::Relaxed);
                                    if from >= names.len() {
                                        break;
                                    }
                                    let to = (from + LIST_STRIDE).min(names.len());
                                    mine.push((from, names[from..to].iter().map(look).collect()));
                                }
                                mine
                            })
                        })
                        .collect();
                    workers
                        .into_iter()
                        .flat_map(|w| w.join().expect("a listing thread panicked"))
                        .collect()
                });
            // Back into the order the directory gave the names in.
            parts.sort_by_key(|(from, _)| *from);
            parts.into_iter().flat_map(|(_, part)| part).collect()
        };

        let mut listing = Listing::default();
        for one in looked {
            match one {
                Ok(entry) => listing.entries.push(entry),
                Err(bad) => listing.bad.push(bad),
            }
        }
        Ok(listing)
    }

    fn stat(&self, path: &RelPath) -> Result<Option<Meta>> {
        let p = self.abs(path);
        let res = if self.follows(path) {
            fs::metadata(&p)
        } else {
            fs::symlink_metadata(&p)
        };
        match res {
            Ok(md) => {
                let mut meta = meta_of(&md);
                self.add_xattrs(&mut meta, &p, self.follows(path))?;
                Ok(Some(meta))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::io(e, "stat", p.display())),
        }
    }

    fn open_read(&self, path: &RelPath) -> Result<Box<dyn ReadStream>> {
        let (file, md, p) = self.open_regular(path)?;
        platform::advise_sequential(&file);
        let mut meta = meta_of(&md);
        // The file that was opened is a regular one, reached through a link or not.
        self.add_xattrs(&mut meta, &p, true)?;
        Ok(Box::new(LocalRead {
            file,
            meta,
            path: p,
            left: None,
        }))
    }

    fn open_read_range(
        &self,
        path: &RelPath,
        offset: u64,
        len: u64,
    ) -> Result<Box<dyn ReadStream>> {
        use std::io::{Seek, SeekFrom};
        let (mut file, md, p) = self.open_regular(path)?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| Error::io(e, "seek in", p.display()))?;
        Ok(Box::new(LocalRead {
            file,
            meta: meta_of(&md),
            path: p,
            left: Some(len),
        }))
    }

    fn create_split(
        &self,
        path: &RelPath,
        size: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn SplitWrite>> {
        let (file, tmp, token, dev) = self.start_temp(path, size)?;
        Ok(Box::new(LocalSplit {
            file,
            tmp,
            token,
            path: path.clone(),
            meta: meta.clone(),
            replace,
            fsync: self.opts.verify == VerifyMode::Media && self.opts.fsync_each,
            dev,
            kept: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    fn readlink(&self, path: &RelPath) -> Result<Vec<u8>> {
        let p = self.abs(path);
        fs::read_link(&p)
            .map(|t| t.into_os_string().into_vec())
            .map_err(|e| Error::io(e, "readlink", p.display()))
    }

    fn hash(&self, path: &RelPath, want_md5: bool) -> Result<Hashes> {
        let (mut file, before, p) = self.open_regular(path)?;
        platform::advise_sequential(&file);
        let mut buf = vec![0u8; BUF_SIZE];
        let mut h = Hasher::new();
        let mut md5 = want_md5.then(crate::md5::Md5::new);
        loop {
            let n = read_some(&mut file, &mut buf, "read", &p)?;
            if n == 0 {
                break;
            }
            h.update(&buf[..n]);
            if let Some(m) = md5.as_mut() {
                m.update(&buf[..n]);
            }
        }
        let d = h.finish();
        let after = file
            .metadata()
            .map_err(|e| Error::io(e, "stat", p.display()))?;
        if after.len() != before.len()
            || after.mtime() != before.mtime()
            || after.mtime_nsec() != before.mtime_nsec()
            || d.size != before.len()
        {
            return Err(Error::changed(format!(
                "{} changed while it was being hashed",
                p.display()
            )));
        }
        let mut hashes = Hashes::from_digest(&d);
        hashes.md5 = md5.map(|m| m.finish());
        Ok(hashes)
    }

    fn mkdir(&self, path: &RelPath, mode: Option<u32>) -> Result<()> {
        let p = self.abs(path);
        // Never wider than the final mode, but owner-writable while it is being
        // filled; the exact mode is applied once everything below it is written.
        let mode = (mode.unwrap_or(0o777 & !self.umask) & 0o7777) | 0o700;
        match fs::DirBuilder::new().mode(mode).create(&p) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                match fs::symlink_metadata(&p) {
                    Ok(md) if md.is_dir() => Ok(()),
                    _ => Err(Error::new(
                        ErrKind::Conflict,
                        format!("{} exists and is not a directory", p.display()),
                    )),
                }
            }
            Err(e) => Err(Error::io(e, "mkdir", p.display())),
        }
    }

    fn create(
        &self,
        path: &RelPath,
        size_hint: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn WriteStream>> {
        let (file, tmp, token, dev) = self.start_temp(path, size_hint)?;
        Ok(Box::new(LocalWrite {
            file: Some(file),
            tmp,
            token,
            path: path.clone(),
            meta: meta.clone(),
            replace,
            written: 0,
            fsync: self.opts.verify == VerifyMode::Media && self.opts.fsync_each,
            dev,
        }))
    }

    fn commit_batch(&self, items: Vec<Pending>) -> Vec<Result<Committed>> {
        if items.is_empty() {
            return Vec::new();
        }
        let media = self.opts.verify == VerifyMode::Media;
        // One sync for the whole batch, where the filesystem can do that.
        let synced = if !media || self.opts.fsync_each {
            // Nothing to sync, or each file was synced when it was finished.
            true
        } else {
            let _doing = crate::activity::doing(format!(
                "syncing the destination filesystem ({} files written)",
                items.len()
            ));
            match self.sync_batch(&items) {
                Synced::Yes => true,
                Synced::PerFile => false,
                Synced::Failed(e) => {
                    for item in &items {
                        self.discard(item);
                    }
                    return items.iter().map(|_| Err(e.clone())).collect();
                }
            }
        };

        let _doing =
            crate::activity::doing(format!("reading back {} files to verify them", items.len()));
        let threads = self.opts.threads.clamp(1, items.len());
        let next = AtomicUsize::new(0);
        let slots: Vec<Mutex<Option<Result<Committed>>>> =
            items.iter().map(|_| Mutex::new(None)).collect();
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    let mut buf = vec![0u8; BUF_SIZE];
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= items.len() {
                            break;
                        }
                        let res = self.commit_one(&items[i], synced, &mut buf);
                        *slots[i].lock().unwrap() = Some(res);
                    }
                });
            }
        });
        slots
            .into_iter()
            .map(|slot| {
                slot.into_inner()
                    .unwrap()
                    .unwrap_or_else(|| Err(Error::other("commit did not run")))
            })
            .collect()
    }

    fn discard(&self, item: &Pending) {
        if item.done.is_some() {
            return;
        }
        if let Ok(tmp) = self.temp_path(item) {
            let _ = fs::remove_file(tmp);
        }
    }

    fn symlink(
        &self,
        path: &RelPath,
        target: &[u8],
        mtime: Option<MTime>,
        replace: bool,
    ) -> Result<()> {
        let final_path = self.abs(path);
        let dir = final_path.parent().unwrap_or(&self.root);
        let tmp = dir.join(OsStr::from_bytes(&self.next_temp()));
        let make = || std::os::unix::fs::symlink(OsStr::from_bytes(target), &tmp);
        let made = match make() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && self.opts.make_parents => {
                self.make_dirs(dir).and_then(|_| make())
            }
            other => other,
        };
        made.map_err(|e| Error::io(e, "create symlink", tmp.display()))?;
        let result = (|| {
            let back = fs::read_link(&tmp).map_err(|e| Error::io(e, "readlink", tmp.display()))?;
            if back.as_os_str().as_bytes() != target {
                return Err(Error::verify(format!(
                    "{path}: symlink target read back differs from what was written"
                )));
            }
            if let Some(mt) = mtime {
                // Not every filesystem can set times on a symlink; the link itself
                // is what matters.
                let _ = platform::set_mtime_path(&tmp, mt.sec, mt.nsec);
            }
            let renamed = if replace {
                fs::rename(&tmp, &final_path)
            } else {
                platform::rename_noreplace(&tmp, &final_path)
            };
            renamed.map_err(|e| Error::io(e, "rename into place", final_path.display()))
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }

    fn set_meta(&self, path: &RelPath, meta: &SetMeta) -> Result<()> {
        let p = self.abs(path);
        let md = fs::symlink_metadata(&p).map_err(|e| Error::io(e, "stat", p.display()))?;
        if md.file_type().is_symlink() {
            return Err(Error::new(
                ErrKind::Conflict,
                format!("{} is a symlink; metadata not changed", p.display()),
            ));
        }
        // The same order as for a new file: ordinary attributes, mode, ACL, time.
        let mut problems = Vec::new();
        if let Some(x) = &meta.xattrs {
            problems.extend(platform::apply_xattrs(&p, x, XattrPart::AllButAcls));
        }
        if let Some(mode) = meta.mode
            && md.mode() & 0o7777 != mode & 0o7777
        {
            fs::set_permissions(&p, fs::Permissions::from_mode(mode & 0o7777))
                .map_err(|e| Error::io(e, "chmod", p.display()))?;
        }
        if let Some(x) = &meta.xattrs {
            problems.extend(platform::apply_xattrs(&p, x, XattrPart::Acls));
        }
        // Setting attributes does not touch the modification time, but the time is
        // set last all the same, so that nothing done here can leave it changed.
        if let Some(mt) = meta.mtime
            && (md.mtime() != mt.sec || md.mtime_nsec() as u32 != mt.nsec)
        {
            platform::set_mtime_path(&p, mt.sec, mt.nsec)
                .map_err(|e| Error::io(e, "set mtime of", p.display()))?;
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(Error::new(
                ErrKind::Unsupported,
                format!("{}: {}", p.display(), problems.join("; ")),
            ))
        }
    }

    fn remove_temp(&self, path: &RelPath) -> Result<()> {
        let name = path.file_name().unwrap_or_default();
        if temp_run_id(name).is_none() {
            return Err(Error::other(format!(
                "refusing to remove {path}: not a brclone temporary file"
            )));
        }
        let p = self.abs(path);
        let md = fs::symlink_metadata(&p).map_err(|e| Error::io(e, "stat", p.display()))?;
        if md.is_dir() {
            return Err(Error::other(format!(
                "refusing to remove {path}: it is a directory"
            )));
        }
        fs::remove_file(&p).map_err(|e| Error::io(e, "remove", p.display()))
    }

    fn finish(&self) -> Result<()> {
        if self.opts.verify != VerifyMode::Media {
            return Ok(());
        }
        // The renames and directory metadata happened after the per-batch syncs.
        // Where the filesystem cannot be synced as a whole, syncing the directory
        // itself is what is left.
        let sync = |f: &File, dir: &Path| {
            let _doing =
                crate::activity::doing(format!("syncing the filesystem of {}", dir.display()));
            match platform::syncfs(f) {
                Err(e) if platform::is_unsupported(&e) => f.sync_all(),
                other => other,
            }
            .map_err(|e| Error::io(e, "sync filesystem of", dir.display()))
        };
        let devs: Vec<PathBuf> = self.synced_devs.lock().unwrap().values().cloned().collect();
        for dir in devs {
            match File::open(&dir) {
                Ok(f) => sync(&f, &dir)?,
                // The directory may have been replaced since; the root covers the
                // common single-filesystem case below.
                Err(_) => continue,
            }
        }
        if let Ok(f) = File::open(&self.root) {
            sync(&f, &self.root)?;
        }
        Ok(())
    }
}
