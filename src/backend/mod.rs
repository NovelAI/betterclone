//! The storage interface the engine copies between.
//!
//! A backend is rooted at one directory (or bucket prefix) and addresses everything
//! below it by `RelPath`. Writing is split in two so that verification can be batched:
//! `create` + `WriteStream::finish` put the bytes somewhere that is not yet visible
//! under the final name, and `commit_batch` verifies them and publishes them.

pub mod local;
#[cfg(feature = "s3")]
pub mod s3;
pub mod ssh;

use crate::error::Result;
use crate::hash::{Digest, Hashes};
pub use crate::platform::Xattrs;
use crate::relpath::RelPath;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// A modification time with nanosecond resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MTime {
    pub sec: i64,
    pub nsec: u32,
}

impl MTime {
    pub fn now() -> MTime {
        let d = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        MTime {
            sec: d.as_secs() as i64,
            nsec: d.subsec_nanos(),
        }
    }

    pub fn abs_diff(self, other: MTime) -> Duration {
        let a = self.sec as i128 * 1_000_000_000 + self.nsec as i128;
        let b = other.sec as i128 * 1_000_000_000 + other.nsec as i128;
        let d = (a - b).unsigned_abs();
        Duration::new((d / 1_000_000_000) as u64, (d % 1_000_000_000) as u32)
    }

    /// Decimal seconds since the epoch, the form rclone stores in S3 metadata.
    pub fn to_decimal(self) -> String {
        if self.sec >= 0 {
            format!("{}.{:09}", self.sec, self.nsec)
        } else if self.nsec == 0 {
            format!("{}", self.sec)
        } else {
            // -1.25 s is stored as sec = -2, nsec = 750_000_000.
            let whole = self.sec + 1;
            let frac = 1_000_000_000 - self.nsec;
            if whole == 0 {
                format!("-0.{frac:09}")
            } else {
                format!("{whole}.{frac:09}")
            }
        }
    }

    pub fn from_decimal(s: &str) -> Option<MTime> {
        let s = s.trim();
        let (neg, body) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s),
        };
        let (whole, frac) = match body.split_once('.') {
            Some((w, f)) => (w, f),
            None => (body, ""),
        };
        if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        if !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let whole: i64 = whole.parse().ok()?;
        let mut digits = frac.to_string();
        digits.truncate(9);
        while digits.len() < 9 {
            digits.push('0');
        }
        let nanos: u32 = digits.parse().ok()?;
        if !neg {
            Some(MTime {
                sec: whole,
                nsec: nanos,
            })
        } else if nanos == 0 {
            Some(MTime {
                sec: -whole,
                nsec: 0,
            })
        } else {
            Some(MTime {
                sec: -whole - 1,
                nsec: 1_000_000_000 - nanos,
            })
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Kind {
    File,
    Dir,
    Symlink,
    Fifo,
    Socket,
    CharDevice,
    BlockDevice,
    Unknown,
}

impl Kind {
    pub fn is_special(self) -> bool {
        !matches!(self, Kind::File | Kind::Dir | Kind::Symlink)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Kind::File => "file",
            Kind::Dir => "dir",
            Kind::Symlink => "symlink",
            Kind::Fifo => "fifo",
            Kind::Socket => "socket",
            Kind::CharDevice => "char_device",
            Kind::BlockDevice => "block_device",
            Kind::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    pub kind: Kind,
    pub size: u64,
    /// `None` when a listing does not carry it and `Backend::stat` must be asked.
    pub mtime: Option<MTime>,
    pub mode: Option<u32>,
    /// Device and inode, where the backend has them; used to detect directory loops.
    pub id: Option<(u64, u64)>,
    /// The extended attributes that are copied, POSIX ACLs among them, sorted by
    /// name. `None` when they were not asked for or the backend has none to give,
    /// which is different from having looked and found none.
    pub xattrs: Option<Xattrs>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub name: Vec<u8>,
    pub meta: Meta,
    /// For a symlink, where it points, when the listing already knows. Saves asking
    /// for each link separately.
    #[serde(default)]
    pub link: Option<Vec<u8>>,
}

/// A symlink to create at the destination.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkSpec {
    pub path: RelPath,
    pub target: Vec<u8>,
    pub mtime: Option<MTime>,
    /// Whether an existing destination entry may be replaced.
    pub replace: bool,
}

/// A directory entry that is there but could not be examined.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BadEntry {
    pub name: Vec<u8>,
    pub error: crate::error::Error,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Listing {
    pub entries: Vec<Entry>,
    pub bad: Vec<BadEntry>,
}

/// Metadata to apply to something written at the destination.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetMeta {
    pub mode: Option<u32>,
    pub mtime: Option<MTime>,
    /// What the copied extended attributes are to be, all of them: any other is
    /// removed. `None` leaves them alone.
    pub xattrs: Option<Xattrs>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Caps {
    /// Can hold symbolic links.
    pub symlinks: bool,
    /// Has real directories, so empty ones survive.
    pub dirs: bool,
    /// Can change the metadata of something that already exists.
    pub set_meta: bool,
    /// Names must be valid UTF-8.
    pub utf8_names: bool,
    /// Two mtimes closer than this are the same as far as this backend can tell.
    pub mtime_window: Duration,
    /// `open_read_many` fetches several files for the price of one request.
    pub batch_reads: bool,
    /// Directories need not be created before they are written into: writing a
    /// file creates the directories above it, and `finish_dirs` creates the rest.
    pub lazy_dirs: bool,
    /// Reads and writes extended attributes (and was asked to).
    pub xattrs: bool,
    /// `open_read_range` works: a file can be read in pieces, several at once.
    pub range_reads: bool,
    /// `create_split` works: a file can be written in pieces, several at once.
    pub split_writes: bool,
}

/// What a source stream reports once it has been read to the end.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadEnd {
    /// Metadata taken after the last byte was read, to detect a file that changed.
    pub meta_after: Meta,
    /// Which source-side checksum the stream itself was verified against, if any.
    pub source_check: Option<String>,
}

pub trait ReadStream: Send {
    /// Metadata taken when the file was opened.
    fn meta(&self) -> &Meta;
    /// Read some bytes; 0 means end of file.
    fn read(&mut self, buf: &mut [u8]) -> Result<usize>;
    fn finish(self: Box<Self>) -> Result<ReadEnd>;
}

/// Several files opened with one request, to be read one after the other.
pub trait ReadBatch: Send {
    /// The next file, in the order they were asked for. Whatever was left unread of
    /// the previous one is skipped. `None` after the last.
    fn next(&mut self) -> Option<Result<Box<dyn ReadStream>>>;
}

pub trait WriteStream: Send {
    fn write(&mut self, buf: &[u8]) -> Result<()>;
    /// All bytes are written. `expected` is the digest of what the engine sent.
    fn finish(self: Box<Self>, expected: &Digest) -> Result<Pending>;
    /// Give up and remove whatever was written.
    fn abort(self: Box<Self>);
}

/// A file being written in pieces, at any offsets and from several threads at once.
pub trait SplitWrite: Send + Sync {
    fn write_at(&self, offset: u64, data: &[u8]) -> Result<()>;
    /// Every piece is written. `size` and `crc32` are the whole file's, `pieces`
    /// the checksum of each piece as it was read from the source.
    fn finish(self: Box<Self>, size: u64, crc32: u32, pieces: Pieces) -> Result<Pending>;
    /// Give up and remove whatever was written.
    fn abort(self: Box<Self>);
}

/// The checksums of a file that was copied in pieces of `len` bytes each (the last
/// may be shorter): the XXH3-128 of every piece, in order.
///
/// Pieces arrive in any order, so the XXH3 of the whole file cannot be computed as
/// they pass, and unlike a CRC32 it cannot be worked out from the pieces'. What is
/// compared when the file is read back is therefore each piece's XXH3 and the whole
/// file's CRC32; if those agree, the file is what was read from the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pieces {
    pub len: u64,
    pub xxh3: Vec<u128>,
}

/// A file that has been written but not yet verified and published.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pending {
    pub path: RelPath,
    /// Name of the temporary file next to the final one.
    pub token: Vec<u8>,
    /// What the file must read back as. For a file written in pieces (`pieces`),
    /// only the size and the CRC32 are known here and the XXH3 is zero.
    pub expected: Digest,
    /// Set for a file that was written in pieces: what each must read back as.
    pub pieces: Option<Pieces>,
    pub meta: SetMeta,
    /// Whether an existing destination entry may be replaced.
    pub replace: bool,
    /// Filesystem the temporary file is on.
    pub dev: u64,
    /// Set by backends that verify and publish inside `finish`.
    pub done: Option<Committed>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Committed {
    /// How the written data was verified, for the manifest.
    pub verify: String,
    /// Whether the read-back is known to have come from the device rather than the
    /// page cache; `None` when that cannot be determined.
    pub media_confirmed: Option<bool>,
    /// Metadata that could not be applied. The content is intact.
    pub warnings: Vec<String>,
    /// What the file read back as, where the backend read it back. For a file
    /// written in pieces this is the only place its whole XXH3 comes from.
    pub read_back: Option<Digest>,
}

pub trait Backend: Send + Sync {
    /// Human-readable location, for messages and the summary.
    fn describe(&self) -> String;
    fn caps(&self) -> Caps;

    /// Make sure the root exists and learn what the destination can do.
    fn prepare_dest(&self) -> Result<()>;

    /// One directory level. Fails as a whole if the directory cannot be read to the
    /// end; a partial listing is never returned.
    fn list(&self, dir: &RelPath) -> Result<Listing>;
    /// A hint that these directories are going to be listed soon. A backend where
    /// every listing is a round trip can use it to fetch several at once.
    fn will_list(&self, _dirs: &[RelPath]) {}
    /// Forget whatever was fetched ahead of being asked for. Called between the
    /// copy and the audit, which must see both sides as they are then.
    fn forget_fetched(&self) {}
    fn stat(&self, path: &RelPath) -> Result<Option<Meta>>;
    fn open_read(&self, path: &RelPath) -> Result<Box<dyn ReadStream>>;
    /// Read `len` bytes of a regular file from `offset` on (`Caps::range_reads`). The
    /// stream's metadata is the whole file's.
    fn open_read_range(
        &self,
        path: &RelPath,
        _offset: u64,
        _len: u64,
    ) -> Result<Box<dyn ReadStream>> {
        Err(crate::error::Error::new(
            crate::error::ErrKind::Unsupported,
            format!("{path}: this backend cannot read a part of a file"),
        ))
    }
    /// Start a file of `size` bytes that is written in pieces (`Caps::split_writes`).
    /// The rest is as for `create`.
    fn create_split(
        &self,
        path: &RelPath,
        _size: u64,
        _meta: &SetMeta,
        _replace: bool,
    ) -> Result<Box<dyn SplitWrite>> {
        Err(crate::error::Error::new(
            crate::error::ErrKind::Unsupported,
            format!("{path}: this backend cannot write a file in pieces"),
        ))
    }
    /// Open several files at once, where that saves round trips (`Caps::batch_reads`).
    /// `None` means: open them one by one.
    fn open_read_many(&self, _paths: &[RelPath]) -> Option<Box<dyn ReadBatch>> {
        None
    }
    fn readlink(&self, path: &RelPath) -> Result<Vec<u8>>;
    /// Content hashes of a file. `want_md5` asks for MD5 as well, for comparing with
    /// objects that carry nothing else.
    fn hash(&self, path: &RelPath, want_md5: bool) -> Result<Hashes>;

    /// Create a directory. `mode` is the mode it will end up with, if known; the
    /// backend keeps it writable for the owner until `set_meta` is called.
    fn mkdir(&self, path: &RelPath, mode: Option<u32>) -> Result<()>;
    fn create(
        &self,
        path: &RelPath,
        size_hint: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn WriteStream>>;
    /// Verify and publish. Returns one result per item, in order.
    fn commit_batch(&self, items: Vec<Pending>) -> Vec<Result<Committed>>;
    /// Remove a pending file that will not be committed.
    fn discard(&self, item: &Pending);
    fn symlink(
        &self,
        path: &RelPath,
        target: &[u8],
        mtime: Option<MTime>,
        replace: bool,
    ) -> Result<()>;
    /// Create several symlinks, in one request where the backend can.
    fn symlink_many(&self, links: &[LinkSpec]) -> Vec<Result<()>> {
        links
            .iter()
            .map(|l| self.symlink(&l.path, &l.target, l.mtime, l.replace))
            .collect()
    }
    fn set_meta(&self, path: &RelPath, meta: &SetMeta) -> Result<()>;
    /// Called once at the end with every directory of the run: make sure each one
    /// exists (see `Caps::lazy_dirs`) and carries this metadata. `Err` means the
    /// directory is not there; `Ok(Some(text))` that it is but its metadata could
    /// not be set.
    fn finish_dirs(&self, dirs: &[(RelPath, SetMeta)]) -> Vec<Result<Option<String>>> {
        dirs.iter()
            .map(|(path, meta)| match self.set_meta(path, meta) {
                Ok(()) => Ok(None),
                Err(e) => Ok(Some(e.msg)),
            })
            .collect()
    }
    /// Remove a leftover temporary file. Refuses any other name.
    fn remove_temp(&self, path: &RelPath) -> Result<()>;
    /// Make everything committed so far durable.
    fn finish(&self) -> Result<()>;
}

const TEMP_PREFIX: &[u8] = b".brclone-";
const TEMP_SUFFIX: &[u8] = b".tmp";

/// Name for a temporary file: `.brclone-<run id>-<writer id>-<sequence>.tmp`.
///
/// The run id ties the file to one invocation, so leftovers of other runs can be
/// told apart. The writer id keeps the several processes that serve one run over
/// ssh, each with its own sequence counter, from choosing the same name.
pub fn temp_name(run_id: u32, writer: u32, seq: u64) -> Vec<u8> {
    let mut name = temp_prefix(run_id, writer);
    name.extend_from_slice(format!("{seq}.tmp").as_bytes());
    name
}

/// What the names of all temporary files of one writer in one run start with.
pub fn temp_prefix(run_id: u32, writer: u32) -> Vec<u8> {
    format!(".brclone-{run_id:08x}-{writer:08x}-").into_bytes()
}

/// A number that differs between processes and between backends in one process.
pub fn random_u32() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    // std seeds its hash maps from the OS; that is all the randomness needed.
    let h = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    (h ^ (h >> 32)) as u32
}

/// If `name` is one of our temporary file names, the run id it belongs to.
pub fn temp_run_id(name: &[u8]) -> Option<u32> {
    temp_ids(name).map(|(run, _)| run)
}

/// If `name` is one of our temporary file names, its run id and writer id.
pub fn temp_ids(name: &[u8]) -> Option<(u32, u32)> {
    let body = name.strip_prefix(TEMP_PREFIX)?.strip_suffix(TEMP_SUFFIX)?;
    let body = std::str::from_utf8(body).ok()?;
    let mut parts = body.split('-');
    let (run, writer, seq) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let is_id = |s: &str| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit());
    if !is_id(run) || !is_id(writer) {
        return None;
    }
    if seq.is_empty() || !seq.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((
        u32::from_str_radix(run, 16).ok()?,
        u32::from_str_radix(writer, 16).ok()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temp_names_round_trip() {
        let n = temp_name(0xdead_beef, 0x0000_00a1, 42);
        assert_eq!(n, b".brclone-deadbeef-000000a1-42.tmp");
        assert_eq!(temp_run_id(&n), Some(0xdead_beef));
        assert_eq!(temp_ids(&n), Some((0xdead_beef, 0xa1)));
        assert!(n.starts_with(&temp_prefix(0xdead_beef, 0xa1)));
        for not_temp in [
            &b".brclone-deadbeef-000000a1-.tmp"[..],
            b".brclone-deadbee-000000a1-1.tmp",
            b".brclone-deadbeef-000000a1-1.tmp.bak",
            b"brclone-deadbeef-000000a1-1.tmp",
            b".brclone-deadbeef-000000a1-1x.tmp",
            b".brclone-deadbeef-1.tmp",
            b".brclone-deadbeef-000000a1-1-2.tmp",
            b"notes.tmp",
        ] {
            assert_eq!(temp_run_id(not_temp), None, "{not_temp:?}");
        }
    }

    #[test]
    fn mtime_decimal_round_trip() {
        for m in [
            MTime { sec: 0, nsec: 0 },
            MTime {
                sec: 1_700_000_000,
                nsec: 123_456_789,
            },
            MTime { sec: -1, nsec: 0 },
            MTime {
                sec: -2,
                nsec: 750_000_000,
            },
            MTime {
                sec: -1,
                nsec: 500_000_000,
            },
        ] {
            let s = m.to_decimal();
            assert_eq!(MTime::from_decimal(&s), Some(m), "{s}");
        }
        assert_eq!(
            MTime::from_decimal("1700000000.5"),
            Some(MTime {
                sec: 1_700_000_000,
                nsec: 500_000_000
            })
        );
        assert_eq!(MTime::from_decimal("abc"), None);
        assert_eq!(MTime::from_decimal("1.2.3"), None);
    }

    #[test]
    fn mtime_abs_diff() {
        let a = MTime { sec: 10, nsec: 5 };
        let b = MTime {
            sec: 9,
            nsec: 999_999_999,
        };
        assert_eq!(a.abs_diff(b), Duration::new(0, 6));
        assert_eq!(b.abs_diff(a), Duration::new(0, 6));
    }
}
