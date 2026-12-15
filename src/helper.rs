//! The static brclone programs that this build carries for remote hosts.
//!
//! The remote end of an ssh copy is brclone itself, so it has to be able to start
//! on the other machine. A normal build cannot be relied on for that: it needs the
//! C library it was linked against, and a host with another one (Alpine, for
//! example) refuses to run it, as does a host with another kind of processor or
//! operating system. A helper is a build of brclone for one platform that needs
//! nothing from the host: statically linked on Linux. Helpers are put into the
//! program at build time (see `build.rs`), one per platform, and the ssh backend
//! installs the one that fits the remote host the first time it is needed.

use crate::error::{Error, Result};
use crate::helper_file::platform_of;
use std::borrow::Cow;

/// Names files to use as the helpers instead of the ones built in, separated by
/// colons like `PATH`.
pub const HELPER_ENV: &str = "BRCLONE_HELPER";

// `EMBEDDED: &[&[u8]]`, written by the build script.
include!(concat!(env!("OUT_DIR"), "/helpers.rs"));

pub struct Helper {
    pub bytes: Cow<'static, [u8]>,
    /// Part of the installed file's name, so that different builds never share one.
    pub id: String,
    /// What `uname -sm` prints on a host that can run it.
    pub platform: &'static str,
}

impl Helper {
    fn new(bytes: Cow<'static, [u8]>, origin: &str) -> Result<Helper> {
        let platform = platform_of(&bytes).map_err(|why| {
            Error::other(format!("{origin} cannot be used as a remote helper: {why}"))
        })?;
        let id = format!("{:016x}", xxhash_rust::xxh3::xxh3_64(&bytes));
        Ok(Helper {
            bytes,
            id,
            platform,
        })
    }
}

/// The helpers to offer remote hosts: the files `BRCLONE_HELPER` names, or else the
/// ones built in. Empty when this build has neither. No two are for the same
/// platform.
pub fn load() -> Result<Vec<Helper>> {
    let mut helpers: Vec<Helper> = Vec::new();
    match std::env::var_os(HELPER_ENV) {
        Some(list) if !list.is_empty() => {
            for path in std::env::split_paths(&list).filter(|p| !p.as_os_str().is_empty()) {
                let bytes = std::fs::read(&path)
                    .map_err(|e| Error::io(e, "read the remote helper", path.display()))?;
                let helper = Helper::new(Cow::Owned(bytes), &path.display().to_string())?;
                if helpers.iter().any(|h| h.platform == helper.platform) {
                    return Err(Error::other(format!(
                        "{HELPER_ENV} names more than one helper for {} hosts",
                        helper.platform
                    )));
                }
                helpers.push(helper);
            }
        }
        _ => {
            for bytes in EMBEDDED {
                helpers.push(Helper::new(Cow::Borrowed(bytes), "a built-in file")?);
            }
        }
    }
    Ok(helpers)
}

/// The platforms of `helpers`, as a phrase for messages.
pub fn platforms(helpers: &[Helper]) -> String {
    helpers
        .iter()
        .map(|h| h.platform)
        .collect::<Vec<_>>()
        .join(", ")
}
