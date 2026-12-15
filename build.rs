//! Puts the remote helpers into the program when `BRCLONE_EMBED_HELPER` names them.
//!
//! A helper is a build of brclone itself for one kind of remote host (see
//! `src/helper.rs`). The variable lists their files, separated by colons like
//! `PATH`, at most one per platform:
//!
//!   cargo build --release --no-default-features --target x86_64-unknown-linux-musl
//!   BRCLONE_EMBED_HELPER=target/x86_64-unknown-linux-musl/release/brclone \
//!       cargo build --release
//!
//! Without the variable the build carries no helper, and remote hosts need brclone
//! installed.

#[path = "src/helper_file.rs"]
#[allow(dead_code)]
mod helper_file;

use std::fmt::Write;
use std::path::PathBuf;

fn main() {
    println!("cargo::rerun-if-env-changed=BRCLONE_EMBED_HELPER");
    println!("cargo::rerun-if-changed=src/helper_file.rs");
    println!("cargo::rustc-check-cfg=cfg(brclone_helper)");

    let mut platforms: Vec<&'static str> = Vec::new();
    let mut table = String::from("pub static EMBEDDED: &[&[u8]] = &[\n");
    let list = std::env::var_os("BRCLONE_EMBED_HELPER").unwrap_or_default();
    for path in std::env::split_paths(&list).filter(|p| !p.as_os_str().is_empty()) {
        let path = path
            .canonicalize()
            .unwrap_or_else(|e| panic!("BRCLONE_EMBED_HELPER: {}: {e}", path.display()));
        let refuse = |why: &str| -> ! {
            panic!(
                "BRCLONE_EMBED_HELPER: {} cannot be a remote helper: {why}",
                path.display()
            )
        };
        println!("cargo::rerun-if-changed={}", path.display());
        let bytes = std::fs::read(&path).unwrap_or_else(|e| refuse(&e.to_string()));
        let platform = helper_file::platform_of(&bytes).unwrap_or_else(|why| refuse(&why));
        // Found out here rather than on the hosts it would fail on.
        if helper_file::needs_loader(&bytes) {
            refuse("it is dynamically linked; build it for a musl target, which links statically");
        }
        if platforms.contains(&platform) {
            refuse(&format!("there is already a helper for {platform} hosts"));
        }
        platforms.push(platform);
        let literal = path
            .to_str()
            .unwrap_or_else(|| refuse("its path is not valid UTF-8"));
        writeln!(table, "    include_bytes!({literal:?}),").unwrap();
    }
    table.push_str("];\n");

    let out = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR")).join("helpers.rs");
    std::fs::write(&out, table).unwrap_or_else(|e| panic!("cannot write {}: {e}", out.display()));
    if !platforms.is_empty() {
        println!(
            "cargo::rustc-env=BRCLONE_HELPER_PLATFORMS={}",
            platforms.join(", ")
        );
        println!("cargo::rustc-cfg=brclone_helper");
    }
}
