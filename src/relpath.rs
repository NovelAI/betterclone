//! Paths relative to a backend root.
//!
//! Names are bytes, not UTF-8: a Unix file name is any byte string without `/` or NUL,
//! and losing one because it is not valid UTF-8 would break the completeness guarantee.
//! Every `RelPath` is validated, so a hostile or buggy peer cannot make either end step
//! outside its root with `..` or an absolute path.

use crate::error::{ErrKind, Error, Result};
use serde::{Deserialize, Serialize};
use std::ffi::OsStr;
use std::fmt;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

/// A validated relative path: components joined by `/`, none of them empty, `.` or
/// `..`, and no NUL bytes. The empty path is the root itself.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct RelPath(Vec<u8>);

/// Check a single path component.
pub fn validate_name(name: &[u8]) -> Result<()> {
    let bad = |why: &str| {
        Err(Error::new(
            ErrKind::InvalidName,
            format!("invalid name {:?}: {why}", String::from_utf8_lossy(name)),
        ))
    };
    if name.is_empty() {
        return bad("empty");
    }
    if name == b"." || name == b".." {
        return bad("reserved");
    }
    if name.contains(&b'/') {
        return bad("contains '/'");
    }
    if name.contains(&0) {
        return bad("contains NUL");
    }
    Ok(())
}

impl RelPath {
    pub fn root() -> Self {
        RelPath(Vec::new())
    }

    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    /// Parse and validate a whole relative path.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            return Ok(RelPath::root());
        }
        for comp in bytes.split(|b| *b == b'/') {
            validate_name(comp)?;
        }
        Ok(RelPath(bytes.to_vec()))
    }

    /// Re-check a path that arrived over the wire; deserialization alone does not
    /// run the validation.
    pub fn validated(self) -> Result<Self> {
        RelPath::from_bytes(&self.0)
    }

    pub fn join(&self, name: &[u8]) -> Result<RelPath> {
        validate_name(name)?;
        let mut v = Vec::with_capacity(self.0.len() + 1 + name.len());
        if !self.0.is_empty() {
            v.extend_from_slice(&self.0);
            v.push(b'/');
        }
        v.extend_from_slice(name);
        Ok(RelPath(v))
    }

    pub fn parent(&self) -> Option<RelPath> {
        if self.0.is_empty() {
            return None;
        }
        match self.0.iter().rposition(|b| *b == b'/') {
            Some(i) => Some(RelPath(self.0[..i].to_vec())),
            None => Some(RelPath::root()),
        }
    }

    pub fn file_name(&self) -> Option<&[u8]> {
        if self.0.is_empty() {
            return None;
        }
        match self.0.iter().rposition(|b| *b == b'/') {
            Some(i) => Some(&self.0[i + 1..]),
            None => Some(&self.0),
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.0).ok()
    }

    pub fn depth(&self) -> usize {
        if self.0.is_empty() {
            0
        } else {
            1 + self.0.iter().filter(|b| **b == b'/').count()
        }
    }

    /// The path on a local filesystem under `root`.
    pub fn to_path(&self, root: &Path) -> PathBuf {
        if self.0.is_empty() {
            root.to_path_buf()
        } else {
            root.join(OsStr::from_bytes(&self.0))
        }
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return f.write_str(".");
        }
        // For people, not for machines: control characters are escaped so that a
        // file name cannot garble the terminal or fake a line of output. Reports
        // carry the exact bytes separately.
        for c in String::from_utf8_lossy(&self.0).chars() {
            if c.is_control() {
                write!(f, "{}", c.escape_default())?;
            } else {
                write!(f, "{c}")?;
            }
        }
        Ok(())
    }
}

impl fmt::Debug for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", String::from_utf8_lossy(&self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_escapes() {
        for bad in [
            &b"../x"[..],
            b"a/../b",
            b"/abs",
            b"a//b",
            b"a/",
            b".",
            b"a/./b",
            b"a\0b",
        ] {
            assert!(
                RelPath::from_bytes(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn accepts_odd_but_legal_names() {
        for ok in [
            &b"a"[..],
            b"a/b/c",
            b"...",
            b"a b/\xff\xfe",
            b"line\nbreak",
            b"..a/b..",
        ] {
            assert!(RelPath::from_bytes(ok).is_ok(), "{ok:?} must be accepted");
        }
    }

    #[test]
    fn display_escapes_control_characters() {
        let p = RelPath::from_bytes(b"a/new\nline\x1b[31m").unwrap();
        assert_eq!(p.to_string(), "a/new\\nline\\u{1b}[31m");
        assert_eq!(RelPath::root().to_string(), ".");
    }

    #[test]
    fn join_parent_name() {
        let p = RelPath::root().join(b"a").unwrap().join(b"b").unwrap();
        assert_eq!(p.as_bytes(), b"a/b");
        assert_eq!(p.file_name(), Some(&b"b"[..]));
        assert_eq!(p.parent().unwrap().as_bytes(), b"a");
        assert_eq!(p.parent().unwrap().parent().unwrap(), RelPath::root());
        assert_eq!(RelPath::root().parent(), None);
        assert_eq!(p.depth(), 2);
        assert!(p.join(b"..").is_err());
        assert!(p.join(b"x/y").is_err());
    }
}
