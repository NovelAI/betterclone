//! MD5, used only to compare against S3 objects whose sole checksum is an MD5 ETag.

use md5::Digest as _;

pub struct Md5(md5::Md5);

impl Default for Md5 {
    fn default() -> Self {
        Self::new()
    }
}

impl Md5 {
    pub fn new() -> Self {
        Md5(md5::Md5::new())
    }

    pub fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    pub fn finish(self) -> [u8; 16] {
        self.0.finalize().into()
    }
}

pub fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Parse a 32-digit hex MD5, as found in a plain S3 ETag.
pub fn from_hex(s: &str) -> Option<[u8; 16]> {
    let s = s.as_bytes();
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, pair) in s.chunks(2).enumerate() {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out[i] = (hi * 16 + lo) as u8;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc1321_vectors() {
        let md5 = |d: &[u8]| {
            let mut m = Md5::new();
            m.update(d);
            to_hex(&m.finish())
        };
        assert_eq!(md5(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
    }

    #[test]
    fn hex_round_trip() {
        let h = "900150983cd24fb0d6963f7d28e17f72";
        assert_eq!(to_hex(&from_hex(h).unwrap()), h);
        assert_eq!(from_hex("xyz"), None);
        assert_eq!(from_hex(&h[..30]), None);
    }
}
