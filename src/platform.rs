//! The system calls the local backend needs that std does not expose, for Linux and
//! for macOS. Where the two differ, each function says what it does on each.

use std::ffi::CString;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

fn cstr(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))
}

fn check(ret: libc::c_int) -> io::Result<()> {
    if ret == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("brclone runs on Linux and macOS only");

/// Whether an error says that the system or the filesystem does not have the
/// operation at all, as opposed to having tried it and failed.
pub fn is_unsupported(e: &io::Error) -> bool {
    e.raw_os_error().is_some_and(|n| {
        n == libc::ENOSYS
            || n == libc::EINVAL
            || n == libc::EOPNOTSUPP
            || n == libc::ENOTSUP
            || n == libc::ENOTTY
    })
}

/// Flush every dirty page of the filesystem `f` lives on, and wait for it.
#[cfg(target_os = "linux")]
pub fn syncfs(f: &File) -> io::Result<()> {
    // SAFETY: plain syscall on a file descriptor we own.
    check(unsafe { libc::syncfs(f.as_raw_fd()) })
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    /// fsync_volume_np(2): sync the volume a descriptor is on. The libc crate does
    /// not declare it.
    fn fsync_volume_np(fd: libc::c_int, flags: libc::c_int) -> libc::c_int;
}

/// From `<sys/fsctl.h>`: also have the drive empty its write cache, and wait.
#[cfg(target_os = "macos")]
const SYNC_VOLUME_FULLSYNC: libc::c_int = 0x01;
#[cfg(target_os = "macos")]
const SYNC_VOLUME_WAIT: libc::c_int = 0x02;

/// Flush every dirty page of the volume `f` lives on, wait for it, and have the
/// drive write out its own cache. On macOS an ordinary sync stops short of that
/// last step; this is the volume-wide form of `F_FULLFSYNC`.
#[cfg(target_os = "macos")]
pub fn syncfs(f: &File) -> io::Result<()> {
    // SAFETY: plain call on a file descriptor we own.
    check(unsafe { fsync_volume_np(f.as_raw_fd(), SYNC_VOLUME_FULLSYNC | SYNC_VOLUME_WAIT) })
}

/// Ask the kernel to drop the cached pages of a file, so the next read comes from the
/// device. Only clean pages are dropped, which is why a sync has to come first.
#[cfg(target_os = "linux")]
pub fn drop_cache(f: &File) -> io::Result<()> {
    // SAFETY: plain syscall on a file descriptor we own.
    let ret = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    // posix_fadvise returns the error number instead of setting errno.
    if ret == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(ret))
    }
}

/// A shared read-only mapping of a whole file. macOS has no calls that drop or
/// count a file's cached pages by descriptor; it has ones that work on a mapping.
/// Mapping a file reads none of it.
#[cfg(target_os = "macos")]
struct Mapping {
    addr: *mut libc::c_void,
    len: usize,
}

#[cfg(target_os = "macos")]
impl Mapping {
    /// `None` for an empty file, which cannot be mapped and has no pages.
    fn of(f: &File) -> io::Result<Option<Mapping>> {
        let len = f.metadata()?.len();
        if len == 0 {
            return Ok(None);
        }
        let len = usize::try_from(len).map_err(|_| io::Error::from_raw_os_error(libc::EFBIG))?;
        // SAFETY: a new mapping at an address the kernel chooses, of a descriptor
        // we own. Nothing is ever read or written through it.
        let addr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            )
        };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Some(Mapping { addr, len }))
    }
}

#[cfg(target_os = "macos")]
impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: exactly the range `mmap` returned, unmapped once.
        unsafe {
            libc::munmap(self.addr, self.len);
        }
    }
}

/// Ask the kernel to drop the cached pages of a file, so the next read comes from the
/// device. Only clean pages are dropped, which is why a sync has to come first.
/// On macOS this is `msync(MS_INVALIDATE)` on a mapping of the file.
#[cfg(target_os = "macos")]
pub fn drop_cache(f: &File) -> io::Result<()> {
    let Some(map) = Mapping::of(f)? else {
        return Ok(());
    };
    // SAFETY: the range is the live mapping.
    check(unsafe { libc::msync(map.addr, map.len, libc::MS_INVALIDATE) })
}

/// Tell the kernel the file will be read from start to end.
#[cfg(target_os = "linux")]
pub fn advise_sequential(f: &File) {
    // SAFETY: plain syscall on a file descriptor we own. Purely a hint.
    unsafe {
        libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_SEQUENTIAL);
    }
}

/// Tell the kernel the file will be read from start to end.
#[cfg(target_os = "macos")]
pub fn advise_sequential(f: &File) {
    // SAFETY: plain call on a file descriptor we own. Purely a hint.
    unsafe {
        libc::fcntl(f.as_raw_fd(), libc::F_RDAHEAD, 1);
    }
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct CachestatRange {
    off: u64,
    len: u64,
}

#[cfg(target_os = "linux")]
#[repr(C)]
#[derive(Default)]
struct Cachestat {
    nr_cache: u64,
    nr_dirty: u64,
    nr_writeback: u64,
    nr_evicted: u64,
    nr_recently_evicted: u64,
}

/// cachestat(2) has had the same number on every architecture since it was added in
/// Linux 6.5; the libc crate does not export it yet.
#[cfg(target_os = "linux")]
const SYS_CACHESTAT: libc::c_long = 451;

/// How many pages of the file are in the page cache, or `None` where the kernel
/// cannot say (cachestat needs Linux 6.5).
#[cfg(target_os = "linux")]
pub fn cached_pages(f: &File) -> Option<u64> {
    let range = CachestatRange { off: 0, len: 0 };
    let mut out = Cachestat::default();
    // SAFETY: both pointers refer to live, correctly laid out structs for the
    // duration of the call.
    let ret = unsafe {
        libc::syscall(
            SYS_CACHESTAT,
            f.as_raw_fd(),
            &range as *const CachestatRange,
            &mut out as *mut Cachestat,
            0 as libc::c_uint,
        )
    };
    if ret == 0 { Some(out.nr_cache) } else { None }
}

/// How many pages of the file are in the page cache, or `None` where the kernel
/// cannot say. On macOS this is `mincore` on a mapping of the file, which reports
/// the pages the system holds for the file, not only those this process touched.
#[cfg(target_os = "macos")]
pub fn cached_pages(f: &File) -> Option<u64> {
    let map = match Mapping::of(f) {
        Ok(Some(map)) => map,
        Ok(None) => return Some(0),
        Err(_) => return None,
    };
    // SAFETY: sysconf with a constant name.
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .ok()
        .filter(|&p| p > 0)?;
    // The answer is one byte per page. It is asked for in pieces, so that a huge
    // file does not need a huge buffer.
    const PAGES_PER_CALL: usize = 1 << 16;
    let mut answer = vec![0 as libc::c_char; PAGES_PER_CALL];
    let mut cached = 0u64;
    let mut done = 0usize;
    while done < map.len {
        let len = (map.len - done).min(PAGES_PER_CALL * page);
        // SAFETY: the range lies inside the live mapping, and `answer` has a byte
        // for each of its pages.
        let ret = unsafe {
            libc::mincore(
                map.addr.cast::<u8>().add(done).cast(),
                len,
                answer.as_mut_ptr(),
            )
        };
        if ret != 0 {
            return None;
        }
        cached += answer[..len.div_ceil(page)]
            .iter()
            .filter(|&&b| b as libc::c_int & libc::MINCORE_INCORE != 0)
            .count() as u64;
        done += len;
    }
    Some(cached)
}

/// Reserve space for `len` bytes. Returns the error so that a full disk is noticed
/// before any data is written; callers ignore "not supported".
#[cfg(target_os = "linux")]
pub fn preallocate(f: &File, len: u64) -> io::Result<()> {
    // SAFETY: plain syscall on a file descriptor we own.
    check(unsafe { libc::fallocate(f.as_raw_fd(), 0, 0, len as libc::off_t) })
}

/// Reserve space for `len` bytes. Returns the error so that a full disk is noticed
/// before any data is written; callers ignore "not supported". On macOS the space
/// is reserved past the end of the file, whose size does not change.
#[cfg(target_os = "macos")]
pub fn preallocate(f: &File, len: u64) -> io::Result<()> {
    let mut store = libc::fstore_t {
        fst_flags: libc::F_ALLOCATECONTIG | libc::F_ALLOCATEALL,
        fst_posmode: libc::F_PEOFPOSMODE,
        fst_offset: 0,
        fst_length: len as libc::off_t,
        fst_bytesalloc: 0,
    };
    // SAFETY: `store` is a live, correctly laid out struct for both calls.
    if unsafe { libc::fcntl(f.as_raw_fd(), libc::F_PREALLOCATE, &mut store) } == 0 {
        return Ok(());
    }
    // Not in one piece, then. In several will do.
    store.fst_flags = libc::F_ALLOCATEALL;
    check(unsafe { libc::fcntl(f.as_raw_fd(), libc::F_PREALLOCATE, &mut store) })
}

fn times(sec: i64, nsec: u32) -> [libc::timespec; 2] {
    [
        // Leave the access time alone.
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: sec as _,
            tv_nsec: nsec as libc::c_long,
        },
    ]
}

pub fn set_mtime_fd(f: &File, sec: i64, nsec: u32) -> io::Result<()> {
    let ts = times(sec, nsec);
    // SAFETY: `ts` is a valid array of two timespecs.
    check(unsafe { libc::futimens(f.as_raw_fd(), ts.as_ptr()) })
}

/// Set the mtime of a path without following a final symlink.
pub fn set_mtime_path(path: &Path, sec: i64, nsec: u32) -> io::Result<()> {
    let c = cstr(path)?;
    let ts = times(sec, nsec);
    // SAFETY: `c` is a valid C string and `ts` a valid array of two timespecs.
    check(unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            c.as_ptr(),
            ts.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    })
}

/// The rename that refuses to replace, as the system provides it.
#[cfg(target_os = "linux")]
fn rename_excl(from: &CString, to: &CString) -> io::Result<()> {
    // The system call is made directly: the C library a static build links against
    // (musl) has no `renameat2` wrapper.
    // SAFETY: both paths are valid C strings and the other arguments are plain numbers.
    let ret = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if ret == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// The rename that refuses to replace, as the system provides it.
#[cfg(target_os = "macos")]
fn rename_excl(from: &CString, to: &CString) -> io::Result<()> {
    // SAFETY: both paths are valid C strings.
    check(unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) })
}

/// Rename `from` to `to`, failing with `EEXIST` if `to` is already there.
///
/// This is what keeps two source names that map to the same destination name (a
/// case-insensitive filesystem) from silently overwriting each other.
pub fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    // Which file `from` is, so that it can be recognised under its new name.
    let ours = identity(from)?;
    // "Already exists" is not always the whole truth. On network storage an
    // operation can be carried out while its answer is lost; when it is then sent
    // again, the answer is that the name exists, and what exists is this very
    // file. That is a file in place, not a collision.
    let exists = |e: io::Error| {
        if arrived(from, to, ours) {
            crate::activity::say(&format!(
                "{} was reported as already existing, but it is the file just written \
                 there; taken as put in place",
                to.display()
            ));
            Ok(())
        } else {
            Err(e)
        }
    };
    match rename_excl(&cstr(from)?, &cstr(to)?) {
        Ok(()) => return Ok(()),
        Err(e) if e.raw_os_error() == Some(libc::EEXIST) => return exists(e),
        // The filesystem does not implement the flag: fall back to link + unlink,
        // which is also atomic and also refuses to replace.
        Err(e) if is_unsupported(&e) => {}
        Err(e) => return Err(e),
    }
    match std::fs::hard_link(from, to) {
        Ok(()) => std::fs::remove_file(from),
        Err(e) if e.raw_os_error() == Some(libc::EEXIST) => exists(e),
        Err(_) => {
            // No hard links either (FAT, some network mounts). Check, then rename:
            // there is a small window, but nothing better is available here.
            match std::fs::symlink_metadata(to) {
                Ok(_) => Err(io::Error::from_raw_os_error(libc::EEXIST)),
                Err(e) if e.kind() == io::ErrorKind::NotFound => std::fs::rename(from, to),
                Err(e) => Err(e),
            }
        }
    }
}

/// What makes a file itself and no other: the filesystem it is on and its number
/// there. Two names with the same identity are the same file.
fn identity(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let md = std::fs::symlink_metadata(path)?;
    Ok((md.dev(), md.ino()))
}

/// Whether the file under `to` is the one that was to be put there from `from`.
/// If it is, `from` is removed where it still exists (after a link it does, after a
/// rename it does not), which completes the move.
fn arrived(from: &Path, to: &Path, ours: (u64, u64)) -> bool {
    if !identity(to).is_ok_and(|theirs| theirs == ours) {
        return false;
    }
    // If the old name cannot be removed, the file is in place all the same; the
    // leftover is one of the temporary names a later run reports.
    let _ = std::fs::remove_file(from);
    true
}

/// Extended attributes as a list of names and values, sorted by name.
pub type Xattrs = Vec<(Vec<u8>, Vec<u8>)>;

/// The two attributes Linux keeps a POSIX ACL in: the access list of a file or
/// directory, and the list a directory hands down to what is created in it.
pub fn is_acl(name: &[u8]) -> bool {
    name == b"system.posix_acl_access" || name == b"system.posix_acl_default"
}

/// Which extended attributes are copied: the ones that are the user's data
/// (`user.`, and `trusted.`, which only root sees), POSIX ACLs, and file
/// capabilities. Left alone are attributes that describe the machine the file is
/// on and mean something else, or nothing, on another: SELinux labels, integrity
/// measurements, and whatever a filesystem keeps for itself.
pub fn xattr_wanted(name: &[u8]) -> bool {
    name.starts_with(b"user.")
        || name.starts_with(b"trusted.")
        || name == b"security.capability"
        || is_acl(name)
}

/// Whether this system's extended attributes are handled at all.
pub const XATTRS_SUPPORTED: bool = cfg!(target_os = "linux");

/// The extended attributes of `path` that are copied (see `xattr_wanted`), without
/// following a final symlink unless `follow` says so. A filesystem that has no
/// extended attributes has none: that is an empty list, not an error.
#[cfg(target_os = "linux")]
pub fn xattrs_of(path: &Path, follow: bool) -> io::Result<Xattrs> {
    let c = cstr(path)?;
    let no_attrs = |e: &io::Error| {
        matches!(
            e.raw_os_error(),
            Some(libc::ENOTSUP) | Some(libc::ENOSYS) | Some(libc::ENODATA)
        )
    };
    // The names, as one block of NUL-terminated strings. The size is asked for
    // first; if the list grows in between, ERANGE says so and it is asked again.
    let names = loop {
        // SAFETY: a null buffer of size zero asks for the size needed.
        let need = unsafe {
            if follow {
                libc::listxattr(c.as_ptr(), std::ptr::null_mut(), 0)
            } else {
                libc::llistxattr(c.as_ptr(), std::ptr::null_mut(), 0)
            }
        };
        if need < 0 {
            let e = io::Error::last_os_error();
            return if no_attrs(&e) { Ok(Vec::new()) } else { Err(e) };
        }
        if need == 0 {
            return Ok(Vec::new());
        }
        let mut buf = vec![0u8; need as usize];
        // SAFETY: `buf` is a live buffer of the size passed.
        let got = unsafe {
            if follow {
                libc::listxattr(c.as_ptr(), buf.as_mut_ptr().cast(), buf.len())
            } else {
                libc::llistxattr(c.as_ptr(), buf.as_mut_ptr().cast(), buf.len())
            }
        };
        if got >= 0 {
            buf.truncate(got as usize);
            break buf;
        }
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ERANGE) {
            return if no_attrs(&e) { Ok(Vec::new()) } else { Err(e) };
        }
    };
    let mut out = Xattrs::new();
    for name in names.split(|&b| b == 0).filter(|n| !n.is_empty()) {
        if !xattr_wanted(name) {
            continue;
        }
        let cname = CString::new(name).expect("split on NUL");
        let value = loop {
            // SAFETY: as above, first for the size and then into a live buffer.
            let need = unsafe {
                if follow {
                    libc::getxattr(c.as_ptr(), cname.as_ptr(), std::ptr::null_mut(), 0)
                } else {
                    libc::lgetxattr(c.as_ptr(), cname.as_ptr(), std::ptr::null_mut(), 0)
                }
            };
            if need < 0 {
                let e = io::Error::last_os_error();
                // Removed since it was listed, or not kept by this filesystem.
                if no_attrs(&e) {
                    break None;
                }
                return Err(e);
            }
            let mut buf = vec![0u8; need as usize];
            let got = unsafe {
                if follow {
                    libc::getxattr(
                        c.as_ptr(),
                        cname.as_ptr(),
                        buf.as_mut_ptr().cast(),
                        buf.len(),
                    )
                } else {
                    libc::lgetxattr(
                        c.as_ptr(),
                        cname.as_ptr(),
                        buf.as_mut_ptr().cast(),
                        buf.len(),
                    )
                }
            };
            if got >= 0 {
                buf.truncate(got as usize);
                break Some(buf);
            }
            let e = io::Error::last_os_error();
            if e.raw_os_error() == Some(libc::ERANGE) {
                continue;
            }
            if no_attrs(&e) {
                break None;
            }
            return Err(e);
        };
        if let Some(value) = value {
            out.push((name.to_vec(), value));
        }
    }
    out.sort();
    Ok(out)
}

/// Extended attributes are not handled on macOS yet: it has them, under other
/// names and with ACLs kept elsewhere, and none of that has been written.
#[cfg(target_os = "macos")]
pub fn xattrs_of(_path: &Path, _follow: bool) -> io::Result<Xattrs> {
    Ok(Vec::new())
}

/// Set one extended attribute of `path` itself (a final symlink is not followed).
#[cfg(target_os = "linux")]
fn set_xattr(path: &Path, name: &[u8], value: &[u8]) -> io::Result<()> {
    let (c, cname) = (cstr(path)?, CString::new(name)?);
    // SAFETY: valid C strings, and a buffer of the length passed.
    check(unsafe {
        libc::lsetxattr(
            c.as_ptr(),
            cname.as_ptr(),
            value.as_ptr().cast(),
            value.len(),
            0,
        )
    })
}

#[cfg(target_os = "linux")]
fn remove_xattr(path: &Path, name: &[u8]) -> io::Result<()> {
    let (c, cname) = (cstr(path)?, CString::new(name)?);
    // SAFETY: valid C strings.
    match check(unsafe { libc::lremovexattr(c.as_ptr(), cname.as_ptr()) }) {
        // Already gone is what was wanted.
        Err(e) if e.raw_os_error() == Some(libc::ENODATA) => Ok(()),
        other => other,
    }
}

/// Which attributes `apply_xattrs` is to deal with in one call. ACLs are done
/// apart from the rest because they have to come after the mode is set: setting a
/// mode on a file that has an ACL rewrites part of the ACL.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum XattrPart {
    AllButAcls,
    Acls,
}

/// Make the copied extended attributes of `path` those in `want`, as far as `part`
/// goes: set what differs or is missing, remove what should not be there. Returns
/// what could not be done, one line each; the rest is done regardless.
#[cfg(target_os = "linux")]
pub fn apply_xattrs(path: &Path, want: &Xattrs, part: XattrPart) -> Vec<String> {
    use std::os::unix::fs::PermissionsExt;
    let in_part = |name: &[u8]| is_acl(name) == (part == XattrPart::Acls);
    let have = match xattrs_of(path, false) {
        Ok(have) => have,
        Err(e) => return vec![format!("extended attributes could not be read: {e}")],
    };
    let shown = |name: &[u8]| String::from_utf8_lossy(name).into_owned();
    let mut todo: Vec<(&[u8], Option<&[u8]>)> = Vec::new();
    for (name, value) in want.iter().filter(|(n, _)| in_part(n)) {
        if !have.iter().any(|(n, v)| n == name && v == value) {
            todo.push((name, Some(value)));
        }
    }
    for (name, _) in have.iter().filter(|(n, _)| in_part(n)) {
        if !want.iter().any(|(n, _)| n == name) {
            todo.push((name, None));
        }
    }
    let mut problems = Vec::new();
    // Writing a `user.` attribute takes write permission on the file, which the
    // owner of a read-only file does not have. For as long as it takes, the owner
    // is given it; the mode is put back afterwards.
    let mut opened_up: Option<std::fs::Permissions> = None;
    for (name, value) in todo {
        let change = || match value {
            Some(value) => set_xattr(path, name, value),
            None => remove_xattr(path, name),
        };
        let mut result = change();
        if matches!(&result, Err(e) if e.raw_os_error() == Some(libc::EACCES))
            && opened_up.is_none()
            && let Ok(md) = std::fs::symlink_metadata(path)
            && !md.file_type().is_symlink()
        {
            let was = md.permissions();
            let open = std::fs::Permissions::from_mode(was.mode() | 0o200);
            if std::fs::set_permissions(path, open).is_ok() {
                opened_up = Some(was);
                result = change();
            }
        }
        if let Err(e) = result {
            problems.push(match value {
                Some(_) => format!("extended attribute {} not set: {e}", shown(name)),
                None => format!("extended attribute {} not removed: {e}", shown(name)),
            });
        }
    }
    if let Some(was) = opened_up
        && let Err(e) = std::fs::set_permissions(path, was)
    {
        problems.push(format!("mode not put back after setting attributes: {e}"));
    }
    problems
}

#[cfg(target_os = "macos")]
pub fn apply_xattrs(_path: &Path, want: &Xattrs, _part: XattrPart) -> Vec<String> {
    if want.is_empty() {
        Vec::new()
    } else {
        vec!["extended attributes are not handled on macOS".to_string()]
    }
}

/// Writing past a file size limit (`ulimit -f`, a quota on some filesystems) raises
/// SIGXFSZ, which kills the process by default. Ignoring it turns that into an
/// ordinary EFBIG error on the one file, which can be reported like any other.
pub fn ignore_file_size_signal() {
    // SAFETY: setting a signal disposition to "ignore" has no preconditions.
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
    }
}

/// Bytes this process caused to be read from and written to storage, as the kernel
/// accounts them (`/proc/self/io`). Reads served from the page cache do not count,
/// which makes this an independent witness that a read-back reached the device.
#[cfg(target_os = "linux")]
pub fn storage_io() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/self/io").ok()?;
    let field = |name: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.trim().parse::<u64>().ok())
    };
    Some((field("read_bytes:")?, field("write_bytes:")?))
}

/// Bytes this process caused to be read from and written to storage, as the kernel
/// accounts them. On macOS they come from `proc_pid_rusage`, which is where
/// Activity Monitor gets the same figures.
#[cfg(target_os = "macos")]
pub fn storage_io() -> Option<(u64, u64)> {
    // SAFETY: an all-zero rusage_info_v2 is a valid value (it is plain numbers), and
    // the call fills in exactly that struct for the flavor asked for.
    unsafe {
        let mut info: libc::rusage_info_v2 = std::mem::zeroed();
        let ret = libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            (&mut info as *mut libc::rusage_info_v2).cast(),
        );
        (ret == 0).then_some((info.ri_diskio_bytesread, info.ri_diskio_byteswritten))
    }
}

/// Resolve a path that may not exist yet: the deepest existing ancestor is made
/// canonical and the rest is appended.
pub fn canonical_lenient(path: &Path) -> io::Result<std::path::PathBuf> {
    let abs = std::path::absolute(path)?;
    let mut existing = abs.clone();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        match std::fs::canonicalize(&existing) {
            Ok(mut canon) => {
                for part in tail.iter().rev() {
                    canon.push(part);
                }
                return Ok(canon);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match (existing.parent(), existing.file_name()) {
                    (Some(parent), Some(name)) => {
                        tail.push(name.to_os_string());
                        existing = parent.to_path_buf();
                    }
                    _ => return Ok(abs),
                }
            }
            Err(e) => return Err(e),
        }
    }
}

/// Whether stderr is a terminal, for deciding on a progress line.
pub fn stderr_is_tty() -> bool {
    // SAFETY: isatty on a constant descriptor.
    unsafe { libc::isatty(2) == 1 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("brclone-platform-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_file_that_arrived_despite_the_error_counts_as_put_in_place() {
        // What a lost answer leaves behind after a link that worked: both names,
        // one file. Asking again says "exists", and that must not be a failure.
        let dir = scratch("arrived-link");
        let (tmp, name) = (dir.join("tmp"), dir.join("name"));
        std::fs::write(&tmp, b"verified content").unwrap();
        std::fs::hard_link(&tmp, &name).unwrap();
        rename_noreplace(&tmp, &name).unwrap();
        assert!(!tmp.exists());
        assert_eq!(std::fs::read(&name).unwrap(), b"verified content");

        // And after a rename that worked: only the new name. The call itself
        // cannot be made to lie here, so the check behind it is asked directly.
        let ours = identity(&name).unwrap();
        assert!(arrived(&dir.join("gone"), &name, ours));
        assert_eq!(std::fs::read(&name).unwrap(), b"verified content");

        // Somebody else's file under that name is still a collision.
        let other = dir.join("other");
        std::fs::write(&other, b"someone else").unwrap();
        assert!(!arrived(&dir.join("gone"), &other, ours));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn noreplace_refuses_existing_target() {
        let dir = scratch("noreplace");
        let a = dir.join("a");
        let b = dir.join("b");
        std::fs::write(&a, b"a").unwrap();
        std::fs::write(&b, b"b").unwrap();
        let err = rename_noreplace(&a, &b).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EEXIST));
        assert_eq!(std::fs::read(&b).unwrap(), b"b");
        let c = dir.join("c");
        rename_noreplace(&a, &c).unwrap();
        assert_eq!(std::fs::read(&c).unwrap(), b"a");
        assert!(!a.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn mtime_is_set_with_nanoseconds() {
        use std::os::unix::fs::MetadataExt;
        let dir = scratch("mtime");
        let p = dir.join("f");
        let f = File::create(&p).unwrap();
        set_mtime_fd(&f, 1_600_000_000, 123_000_000).unwrap();
        let md = std::fs::metadata(&p).unwrap();
        assert_eq!(md.mtime(), 1_600_000_000);
        set_mtime_path(&p, 1_500_000_000, 0).unwrap();
        assert_eq!(std::fs::metadata(&p).unwrap().mtime(), 1_500_000_000);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
