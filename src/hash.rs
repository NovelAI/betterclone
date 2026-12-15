//! File digests: size, CRC32 and XXH3-128.
//!
//! CRC32 is the IEEE polynomial, the same value `cksum -a crc32`, gzip, rclone's
//! `crc32` hash and S3's `x-amz-checksum-crc32` produce, so it can be cross-checked with
//! other tools. At 32 bits it lets one random corruption in four billion through, which
//! is why every file is also hashed with XXH3-128.

use serde::{Deserialize, Serialize};
use std::fmt;

/// The full digest of a byte stream that this program computed itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digest {
    pub size: u64,
    pub crc32: u32,
    pub xxh3: u128,
}

impl Digest {
    pub fn crc32_hex(&self) -> String {
        format!("{:08x}", self.crc32)
    }

    /// Canonical XXH3-128 hex, as printed by `xxh128sum`.
    pub fn xxh3_hex(&self) -> String {
        format!("{:032x}", self.xxh3)
    }

    /// Describe every field that differs from `other`.
    pub fn diff(&self, other: &Digest) -> String {
        let mut parts = Vec::new();
        if self.size != other.size {
            parts.push(format!("size {} != {}", self.size, other.size));
        }
        if self.crc32 != other.crc32 {
            parts.push(format!(
                "crc32 {} != {}",
                self.crc32_hex(),
                other.crc32_hex()
            ));
        }
        if self.xxh3 != other.xxh3 {
            parts.push(format!("xxh3 {} != {}", self.xxh3_hex(), other.xxh3_hex()));
        }
        parts.join(", ")
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "size={} crc32={} xxh3={}",
            self.size,
            self.crc32_hex(),
            self.xxh3_hex()
        )
    }
}

/// The CRC32 of pieces laid end to end, from the CRC32 and the length of each, in
/// order. This is what lets a file that was read in pieces, out of order, still
/// have its whole-file CRC32 known without reading it again.
pub fn crc32_of_pieces(pieces: impl IntoIterator<Item = (u32, u64)>) -> u32 {
    let mut whole = crc32fast::Hasher::new();
    for (crc, len) in pieces {
        whole.combine(&crc32fast::Hasher::new_with_initial_len(crc, len));
    }
    whole.finalize()
}

/// Hashes one stream with both algorithms and counts its bytes.
pub struct Hasher {
    size: u64,
    crc: crc32fast::Hasher,
    xxh: xxhash_rust::xxh3::Xxh3,
}

impl Default for Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Hasher {
    pub fn new() -> Self {
        Hasher {
            size: 0,
            crc: crc32fast::Hasher::new(),
            xxh: xxhash_rust::xxh3::Xxh3::new(),
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        self.size += data.len() as u64;
        self.crc.update(data);
        self.xxh.update(data);
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn finish(self) -> Digest {
        Digest {
            size: self.size,
            crc32: self.crc.finalize(),
            xxh3: self.xxh.digest128(),
        }
    }
}

/// What a backend knows about a file's content. A local disk can compute everything;
/// an object store may only have what was recorded at upload time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hashes {
    pub size: u64,
    pub crc32: Option<u32>,
    pub xxh3: Option<u128>,
    pub md5: Option<[u8; 16]>,
    /// True when the values were computed from the bytes just now, false when they are
    /// values recorded earlier (object metadata).
    pub computed: bool,
}

/// The result of comparing two sets of hashes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compare {
    /// Sizes match and so does every hash both sides have (at least one).
    Equal,
    Different,
    /// Sizes match but the two sides have no hash in common.
    Incomparable,
}

impl Hashes {
    pub fn from_digest(d: &Digest) -> Self {
        Hashes {
            size: d.size,
            crc32: Some(d.crc32),
            xxh3: Some(d.xxh3),
            md5: None,
            computed: true,
        }
    }

    pub fn compare(&self, other: &Hashes) -> Compare {
        if self.size != other.size {
            return Compare::Different;
        }
        let mut common = 0;
        if let (Some(a), Some(b)) = (self.crc32, other.crc32) {
            if a != b {
                return Compare::Different;
            }
            common += 1;
        }
        if let (Some(a), Some(b)) = (self.xxh3, other.xxh3) {
            if a != b {
                return Compare::Different;
            }
            common += 1;
        }
        if let (Some(a), Some(b)) = (self.md5, other.md5) {
            if a != b {
                return Compare::Different;
            }
            common += 1;
        }
        if common == 0 {
            Compare::Incomparable
        } else {
            Compare::Equal
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(data: &[u8]) -> Digest {
        let mut h = Hasher::new();
        h.update(data);
        h.finish()
    }

    #[test]
    fn crc32_check_value() {
        // The standard CRC-32/ISO-HDLC check value.
        assert_eq!(digest(b"123456789").crc32, 0xcbf4_3926);
        assert_eq!(digest(b"").crc32, 0);
    }

    #[test]
    fn xxh3_128_known_values() {
        // Reference values from the xxHash test suite (seed 0).
        assert_eq!(digest(b"").xxh3_hex(), "99aa06d3014798d86001c324468d497f");
        assert_eq!(digest(b"a").xxh3_hex(), "a96faf705af16834e6c632b61e964e1f");
    }

    #[test]
    fn chunking_does_not_change_the_digest() {
        let data: Vec<u8> = (0..200_000u32).map(|i| (i * 31 + 7) as u8).collect();
        let whole = digest(&data);
        let mut h = Hasher::new();
        for chunk in data.chunks(4099) {
            h.update(chunk);
        }
        assert_eq!(h.finish(), whole);
        assert_eq!(whole.size, data.len() as u64);
    }

    #[test]
    fn compare_uses_common_hashes_only() {
        let d = digest(b"hello");
        let full = Hashes::from_digest(&d);
        let crc_only = Hashes {
            size: d.size,
            crc32: Some(d.crc32),
            xxh3: None,
            md5: None,
            computed: false,
        };
        let md5_only = Hashes {
            size: d.size,
            crc32: None,
            xxh3: None,
            md5: Some([0; 16]),
            computed: false,
        };
        assert_eq!(full.compare(&crc_only), Compare::Equal);
        assert_eq!(full.compare(&md5_only), Compare::Incomparable);
        let mut wrong = crc_only.clone();
        wrong.crc32 = Some(d.crc32 ^ 1);
        assert_eq!(full.compare(&wrong), Compare::Different);
        let mut wrong_size = crc_only;
        wrong_size.size += 1;
        assert_eq!(full.compare(&wrong_size), Compare::Different);
    }

    #[test]
    fn the_crc32_of_a_whole_is_found_from_its_pieces() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i * 7 + i / 13) as u8).collect();
        let mut whole = Hasher::new();
        whole.update(&data);
        let whole = whole.finish();
        for cuts in [
            vec![100_000],
            vec![1, 99_999],
            vec![33_333, 33_333, 33_334],
            vec![0, 100_000],
        ] {
            let mut at = 0;
            let pieces: Vec<(u32, u64)> = cuts
                .iter()
                .map(|&len| {
                    let mut h = Hasher::new();
                    h.update(&data[at..at + len]);
                    at += len;
                    (h.finish().crc32, len as u64)
                })
                .collect();
            assert_eq!(crc32_of_pieces(pieces), whole.crc32, "{cuts:?}");
        }
    }
}
