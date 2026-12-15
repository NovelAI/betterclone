//! One error type for every backend, so the engine can decide what to do with a
//! failure (retry, note as skipped, note as failed) without knowing where it came from.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrKind {
    /// The entry is gone.
    NotFound,
    PermissionDenied,
    /// The source changed while it was being read.
    Changed,
    /// Data read back from the destination does not match what was sent.
    Verify,
    /// The backend cannot represent this entry or perform this operation.
    Unsupported,
    /// Something of another type is in the way at the destination.
    Conflict,
    /// The destination name already exists where it must not.
    Exists,
    NoSpace,
    InvalidName,
    /// An I/O error that may be transient.
    Io,
    /// The remote end or the connection to it failed.
    Remote,
    Protocol,
    Cancelled,
    Other,
}

impl ErrKind {
    /// Whether trying the same operation again can reasonably succeed.
    pub fn retryable(self) -> bool {
        matches!(
            self,
            ErrKind::Changed | ErrKind::Verify | ErrKind::Io | ErrKind::Remote
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ErrKind::NotFound => "not_found",
            ErrKind::PermissionDenied => "permission_denied",
            ErrKind::Changed => "changed_during_copy",
            ErrKind::Verify => "verify_mismatch",
            ErrKind::Unsupported => "unsupported",
            ErrKind::Conflict => "type_conflict",
            ErrKind::Exists => "destination_collision",
            ErrKind::NoSpace => "no_space",
            ErrKind::InvalidName => "invalid_name",
            ErrKind::Io => "io_error",
            ErrKind::Remote => "remote_error",
            ErrKind::Protocol => "protocol_error",
            ErrKind::Cancelled => "cancelled",
            ErrKind::Other => "error",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Error {
    pub kind: ErrKind,
    pub msg: String,
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub fn new(kind: ErrKind, msg: impl Into<String>) -> Self {
        Error {
            kind,
            msg: msg.into(),
        }
    }

    /// Wrap an OS error with what was being done and to which path.
    pub fn io(e: io::Error, what: &str, path: impl fmt::Display) -> Self {
        Error {
            kind: kind_of_io(&e),
            msg: format!("{what} {path}: {e}"),
        }
    }

    pub fn verify(msg: impl Into<String>) -> Self {
        Error::new(ErrKind::Verify, msg)
    }

    pub fn changed(msg: impl Into<String>) -> Self {
        Error::new(ErrKind::Changed, msg)
    }

    pub fn unsupported(msg: impl Into<String>) -> Self {
        Error::new(ErrKind::Unsupported, msg)
    }

    pub fn protocol(msg: impl Into<String>) -> Self {
        Error::new(ErrKind::Protocol, msg)
    }

    pub fn remote(msg: impl Into<String>) -> Self {
        Error::new(ErrKind::Remote, msg)
    }

    pub fn cancelled() -> Self {
        Error::new(ErrKind::Cancelled, "cancelled")
    }

    pub fn other(msg: impl Into<String>) -> Self {
        Error::new(ErrKind::Other, msg)
    }
}

pub fn kind_of_io(e: &io::Error) -> ErrKind {
    match e.raw_os_error() {
        Some(libc::ENOENT) => ErrKind::NotFound,
        Some(libc::EACCES) | Some(libc::EPERM) | Some(libc::EROFS) => ErrKind::PermissionDenied,
        Some(libc::ENOSPC) | Some(libc::EDQUOT) | Some(libc::EFBIG) => ErrKind::NoSpace,
        Some(libc::EEXIST) => ErrKind::Exists,
        Some(libc::ENOTDIR) | Some(libc::EISDIR) | Some(libc::ENOTEMPTY) => ErrKind::Conflict,
        Some(libc::EINVAL) | Some(libc::ENAMETOOLONG) | Some(libc::EILSEQ) => ErrKind::InvalidName,
        Some(libc::ELOOP) => ErrKind::Unsupported,
        Some(_) => ErrKind::Io,
        None => match e.kind() {
            io::ErrorKind::NotFound => ErrKind::NotFound,
            io::ErrorKind::PermissionDenied => ErrKind::PermissionDenied,
            io::ErrorKind::UnexpectedEof | io::ErrorKind::BrokenPipe => ErrKind::Remote,
            _ => ErrKind::Io,
        },
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}
