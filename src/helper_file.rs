//! What kind of host a helper file is for, read from the file itself.
//!
//! Shared by the program and its build script, so it uses nothing but std.

/// The platform a program file runs on, in the words `uname -sm` prints there.
pub fn platform_of(b: &[u8]) -> Result<&'static str, String> {
    // ELF: the magic number, the class (2 = 64-bit) and byte order (1 = little
    // endian), and the machine type in bytes 18 and 19.
    if b.len() >= 20 && &b[..4] == b"\x7fELF" {
        if b[4] != 2 || b[5] != 1 {
            return Err("it is not a 64-bit little-endian program".into());
        }
        return match u16::from_le_bytes([b[18], b[19]]) {
            62 => Ok("Linux x86_64"),
            183 => Ok("Linux aarch64"),
            other => Err(format!("it is for an unknown machine type ({other})")),
        };
    }
    // Mach-O, 64-bit and little endian: the magic number, then the CPU type.
    if b.len() >= 8 && b[..4] == [0xcf, 0xfa, 0xed, 0xfe] {
        return match u32::from_le_bytes([b[4], b[5], b[6], b[7]]) {
            0x0100_0007 => Ok("Darwin x86_64"),
            0x0100_000c => Ok("Darwin arm64"),
            other => Err(format!("it is for an unknown CPU type ({other:#x})")),
        };
    }
    Err("it is neither a Linux nor a macOS program".into())
}

/// Whether a Linux program asks the host for a program loader, which is to say
/// whether it is dynamically linked. Such a helper fails on exactly the hosts a
/// helper exists for: those with a different C library. (A macOS program always
/// links to the system library, which every macOS has.)
pub fn needs_loader(b: &[u8]) -> bool {
    if b.len() < 64 || &b[..4] != b"\x7fELF" {
        return false;
    }
    let u16_at = |o: usize| u16::from_le_bytes([b[o], b[o + 1]]) as usize;
    let phoff = u64::from_le_bytes(b[32..40].try_into().unwrap()) as usize;
    let (phentsize, phnum) = (u16_at(54), u16_at(56));
    (0..phnum).any(|i| {
        let at = phoff + i * phentsize;
        // PT_INTERP is program header type 3.
        b.get(at..at + 4)
            .is_some_and(|kind| u32::from_le_bytes(kind.try_into().unwrap()) == 3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn elf(machine: u16) -> Vec<u8> {
        let mut b = vec![0u8; 64];
        b[..4].copy_from_slice(b"\x7fELF");
        b[4] = 2;
        b[5] = 1;
        b[18..20].copy_from_slice(&machine.to_le_bytes());
        b
    }

    fn macho(cpu: u32) -> Vec<u8> {
        let mut b = vec![0u8; 32];
        b[..4].copy_from_slice(&[0xcf, 0xfa, 0xed, 0xfe]);
        b[4..8].copy_from_slice(&cpu.to_le_bytes());
        b
    }

    #[test]
    fn the_platform_is_read_from_the_program() {
        assert_eq!(platform_of(&elf(62)).unwrap(), "Linux x86_64");
        assert_eq!(platform_of(&elf(183)).unwrap(), "Linux aarch64");
        assert_eq!(platform_of(&macho(0x0100_0007)).unwrap(), "Darwin x86_64");
        assert_eq!(platform_of(&macho(0x0100_000c)).unwrap(), "Darwin arm64");
    }

    #[test]
    fn something_that_is_not_a_known_program_is_refused() {
        assert!(platform_of(b"#!/bin/sh\necho hello, this is a script\n").is_err());
        assert!(platform_of(&elf(40)).is_err());
        assert!(platform_of(&macho(7)).is_err());
        assert!(platform_of(b"").is_err());
    }

    #[test]
    fn a_program_that_asks_for_a_loader_is_recognised() {
        // One program header at offset 64, 56 bytes long, of type PT_INTERP.
        let mut b = elf(62);
        b[32..40].copy_from_slice(&64u64.to_le_bytes());
        b[54..56].copy_from_slice(&56u16.to_le_bytes());
        b[56..58].copy_from_slice(&1u16.to_le_bytes());
        b.extend_from_slice(&[0u8; 56]);
        assert!(!needs_loader(&b));
        b[64..68].copy_from_slice(&3u32.to_le_bytes());
        assert!(needs_loader(&b));
        // This test program itself is dynamically linked.
        let me = std::fs::read(std::env::current_exe().unwrap()).unwrap();
        assert!(needs_loader(&me) || platform_of(&me).unwrap().starts_with("Darwin"));
    }
}
