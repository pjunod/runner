//! Descriptor-relative filesystem operations. Payload paths never act as authority.
use super::{Error, FileEntry, Identity, Result};
use std::fs::{self, File};
use std::path::{Component, Path};

#[cfg(test)]
type UnlinkHook = Box<dyn FnOnce(&File, &Path)>;

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_UNLINK: std::cell::RefCell<Option<UnlinkHook>> = const { std::cell::RefCell::new(None) };
    pub(crate) static RENAME_FAILURE: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
    pub(crate) static CREATE_DIR_FAILURE: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

/// Create one transform-owned directory (a workspace scratch or one of its
/// attempts). Tests inject the errno a full volume returns here.
pub(crate) fn create_owned_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    if let Some(code) = CREATE_DIR_FAILURE.with(|failure| failure.take()) {
        return Err(std::io::Error::from_raw_os_error(code));
    }
    fs::create_dir(path)
}

/// Plan M3 (a) / IMPL §7.6 test support: per-inventory counts of the payload
/// operations a publication performs — `rename` (one per payload file moved
/// into a publication), `copy_bytes` (bytes streamed by a cross-volume copy),
/// `hash_bytes` (bytes read only to compute a digest) and `manifest_write`.
/// Keyed by the inventory's installation id rather than thread-local,
/// because post-processing runs publication on a blocking worker thread.
#[cfg(any(test, feature = "test-support"))]
static FS_OPS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<(String, &'static str), u64>>,
> = std::sync::LazyLock::new(Default::default);

#[inline]
pub(crate) fn count_op(scope: &str, kind: &'static str, amount: u64) {
    #[cfg(any(test, feature = "test-support"))]
    {
        *FS_OPS
            .lock()
            .unwrap()
            .entry((scope.to_owned(), kind))
            .or_default() += amount;
    }
    #[cfg(not(any(test, feature = "test-support")))]
    let _ = (scope, kind, amount);
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn fs_ops_snapshot(scope: &str) -> std::collections::HashMap<&'static str, u64> {
    FS_OPS
        .lock()
        .unwrap()
        .iter()
        .filter(|((owner, _), _)| owner == scope)
        .map(|((_, kind), count)| (*kind, *count))
        .collect()
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn fs_ops_reset(scope: &str) {
    FS_OPS
        .lock()
        .unwrap()
        .retain(|(owner, _), _| owner != scope);
}

pub fn identity(meta: &fs::Metadata) -> Identity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Identity {
            device: meta.dev(),
            inode: meta.ino(),
            mount_id: String::new(),
            bytes: meta.len(),
            modified: format!("{}:{}", meta.mtime(), meta.mtime_nsec()),
            changed: format!("{}:{}", meta.ctime(), meta.ctime_nsec()),
            directory: meta.is_dir(),
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        Identity {
            device: 0,
            inode: meta.creation_time(),
            mount_id: String::new(),
            bytes: meta.len(),
            modified: meta.last_write_time().to_string(),
            changed: meta.last_write_time().to_string(),
            directory: meta.is_dir(),
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        Identity {
            device: 0,
            inode: 0,
            mount_id: String::new(),
            bytes: meta.len(),
            modified: format!("{:?}", meta.modified()),
            changed: String::new(),
            directory: meta.is_dir(),
        }
    }
}

/// Stable mount source/type/root identity for the filesystem containing this
/// descriptor. Device numbers and `f_fsid` are deliberately not authority:
/// both can be reused or change across a remount.
#[cfg(target_os = "linux")]
pub fn mount_id(dir: &File) -> Result<String> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
    linux_mount_id(dir, &mountinfo)
}

#[cfg(target_os = "linux")]
fn linux_mount_id(dir: &File, mountinfo: &str) -> Result<String> {
    use std::os::fd::AsRawFd;
    let fd = dir.as_raw_fd();
    let fdinfo = std::fs::read_to_string(format!("/proc/self/fdinfo/{fd}"))?;
    let mount_id = fdinfo
        .lines()
        .find_map(|line| line.strip_prefix("mnt_id:").map(str::trim))
        .ok_or_else(|| Error::Conflict("descriptor has no mount id".into()))?;
    let descriptor_path = std::fs::read_link(format!("/proc/self/fd/{fd}"))?;
    let descriptor_path = descriptor_path.to_string_lossy();
    for line in mountinfo.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            continue;
        };
        let fields: Vec<_> = before.split_ascii_whitespace().collect();
        let fs_fields: Vec<_> = after.split_ascii_whitespace().collect();
        if fields.len() < 5 || fs_fields.len() < 2 || fields[0] != mount_id {
            continue;
        }
        let root = decode_mountinfo(fields[3])?;
        let mount_point = decode_mountinfo(fields[4])?;
        let source = decode_mountinfo(fs_fields[1])?;
        let fs_type = fs_fields[0];
        let is_prefix = descriptor_path == mount_point
            || descriptor_path
                .strip_prefix(&mount_point)
                .is_some_and(|suffix| mount_point == "/" || suffix.starts_with('/'));
        if !is_prefix {
            return Err(Error::Conflict(
                "descriptor path does not match its mounted filesystem".into(),
            ));
        }
        return Ok(format!(
            "linux\n{}:{}\n{}:{}\n{}:{}\n{}:{}",
            fs_type.len(),
            fs_type,
            source.len(),
            source,
            root.len(),
            root,
            mount_point.len(),
            mount_point
        ));
    }
    Err(Error::Conflict(
        "could not identify descriptor mount source".into(),
    ))
}

#[cfg(target_os = "linux")]
fn identity_for_file_with_mountinfo(file: &File, mountinfo: &str) -> Result<Identity> {
    let mut identity = identity(&file.metadata()?);
    identity.mount_id = linux_mount_id(file, mountinfo)?;
    Ok(identity)
}

#[cfg(target_os = "macos")]
pub fn mount_id(dir: &File) -> Result<String> {
    use std::ffi::CStr;
    use std::os::fd::AsRawFd;
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::fstatfs(dir.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let stat = unsafe { stat.assume_init() };
    let fs_type = unsafe { CStr::from_ptr(stat.f_fstypename.as_ptr()) }.to_string_lossy();
    let source = unsafe { CStr::from_ptr(stat.f_mntfromname.as_ptr()) }.to_string_lossy();
    let mount_root = unsafe { CStr::from_ptr(stat.f_mntonname.as_ptr()) }.to_string_lossy();
    Ok(format!(
        "macos\n{}:{}\n{}:{}\n{}:{}",
        fs_type.len(),
        fs_type,
        source.len(),
        source,
        mount_root.len(),
        mount_root
    ))
}
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
pub fn mount_id(_: &File) -> Result<String> {
    // Fail closed for remount recovery on platforms where we cannot identify
    // the mount source. Same-device comparisons remain available for legacy use.
    Ok(String::new())
}
#[cfg(not(unix))]
pub fn mount_id(_: &File) -> Result<String> {
    Ok(String::new())
}

#[cfg(target_os = "linux")]
fn decode_mountinfo(value: &str) -> Result<String> {
    let mut decoded = Vec::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if i + 3 >= bytes.len()
                || !bytes[i + 1..i + 4]
                    .iter()
                    .all(|byte| (b'0'..=b'7').contains(byte))
            {
                return Err(Error::Conflict("invalid mountinfo escape".into()));
            }
            let octal =
                (bytes[i + 1] - b'0') * 64 + (bytes[i + 2] - b'0') * 8 + (bytes[i + 3] - b'0');
            decoded.push(octal);
            i += 4;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| Error::Conflict("non-UTF8 mount identity".into()))
}

pub fn identity_for_file(file: &File) -> Result<Identity> {
    let mut identity = identity(&file.metadata()?);
    identity.mount_id = mount_id(file)?;
    Ok(identity)
}

fn ensure_same_mount(root_mount: &str, child_mount: &str, path: &str) -> Result<()> {
    if !root_mount.is_empty() && child_mount != root_mount {
        return Err(Error::Conflict(format!(
            "nested mount or volume boundary at {path}; inspect manually"
        )));
    }
    Ok(())
}

pub fn absolute(path: &Path) -> Result<()> {
    if !path.is_absolute()
        || path
            .components()
            .any(|p| matches!(p, Component::ParentDir | Component::CurDir))
    {
        return Err(Error::Conflict(
            "an absolute path without dot components is required".into(),
        ));
    }
    Ok(())
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::ffi::{CStr, CString};
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;

    fn name(path: &Path) -> Result<CString> {
        CString::new(path.as_os_str().as_bytes()).map_err(|_| Error::Conflict("NUL in path".into()))
    }
    pub fn open_at(parent: &File, path: &Path, directory: bool) -> Result<File> {
        let n = name(path)?;
        let flags = libc::O_RDONLY
            | libc::O_NOFOLLOW
            | libc::O_CLOEXEC
            | if directory {
                libc::O_DIRECTORY
            } else {
                libc::O_NONBLOCK
            };
        // SAFETY: n is NUL terminated; parent owns its live descriptor. The
        // returned descriptor is transferred exactly once to File.
        let fd = unsafe { libc::openat(parent.as_raw_fd(), n.as_ptr(), flags) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    pub(crate) fn create_dir_exclusive_at(parent: &File, path: &Path) -> Result<()> {
        let n = name(path)?;
        // SAFETY: the parent descriptor is live and owns this child name.
        let result = unsafe { libc::mkdirat(parent.as_raw_fd(), n.as_ptr(), 0o700) };
        if result < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
    }
    pub fn create_file_exclusive_at(parent: &File, path: &Path) -> Result<File> {
        let n = name(path)?;
        let flags =
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let fd = unsafe { libc::openat(parent.as_raw_fd(), n.as_ptr(), flags, 0o600) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    pub fn open_dir(path: &Path) -> Result<File> {
        absolute(path)?;
        // macOS system aliases are not payload links. Normalize these fixed
        // OS roots, then require no-follow for every operator-owned component.
        #[cfg(target_os = "macos")]
        let normalized = if path.starts_with("/var") {
            Path::new("/private/var").join(path.strip_prefix("/var").unwrap())
        } else if path.starts_with("/tmp") {
            Path::new("/private/tmp").join(path.strip_prefix("/tmp").unwrap())
        } else {
            path.to_path_buf()
        };
        #[cfg(target_os = "macos")]
        let path = normalized.as_path();
        let mut dir = File::open("/")?;
        for c in path.components() {
            if let Component::Normal(n) = c {
                dir = open_at(&dir, Path::new(n), true)?;
            }
        }
        Ok(dir)
    }
    pub fn names(dir: &File) -> Result<Vec<std::ffi::OsString>> {
        // fdopendir owns the duplicate, never the caller's descriptor.
        let fd = unsafe { libc::dup(dir.as_raw_fd()) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let stream = unsafe { libc::fdopendir(fd) };
        if stream.is_null() {
            unsafe {
                libc::close(fd);
            }
            return Err(std::io::Error::last_os_error().into());
        }
        // rewind because dup shares the underlying directory offset.
        unsafe {
            libc::rewinddir(stream);
        }
        let mut out = Vec::new();
        let result = loop {
            #[cfg(target_os = "linux")]
            unsafe {
                *libc::__errno_location() = 0;
            }
            #[cfg(any(target_os = "macos", target_os = "freebsd"))]
            unsafe {
                *libc::__error() = 0;
            }
            let entry = unsafe { libc::readdir(stream) };
            if entry.is_null() {
                let err = std::io::Error::last_os_error();
                break if err.raw_os_error() == Some(0) {
                    Ok(out)
                } else {
                    Err(err.into())
                };
            }
            let bytes = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
            if bytes != b"." && bytes != b".." {
                if out.len() >= 100_001 {
                    break Err(Error::Conflict(
                        "directory enumeration limit reached".into(),
                    ));
                }
                out.push(std::ffi::OsStr::from_bytes(bytes).to_os_string());
            }
        };
        unsafe {
            libc::closedir(stream);
        }
        result
    }
    pub fn unlink(parent: &File, path: &Path, directory: bool) -> Result<()> {
        #[cfg(test)]
        if let Some(hook) = BEFORE_UNLINK.with(|hook| hook.borrow_mut().take()) {
            hook(parent, path);
        }
        let n = name(path)?;
        let rc = unsafe {
            libc::unlinkat(
                parent.as_raw_fd(),
                n.as_ptr(),
                if directory { libc::AT_REMOVEDIR } else { 0 },
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        parent.sync_all()?;
        Ok(())
    }

    /// Prefix of a too-deep directory moved up to the root by
    /// [`remove_tree_contents`] so its fds stay bounded.
    const DEEP_PREFIX: &str = ".nzbd-remove-deep-";
    /// Depth after which a subtree is moved up to the root and removed from
    /// there (each level holds a descriptor).
    const MAX_HELD_DEPTH: usize = 48;

    /// Which mount a directory is on: its device, plus the kernel's mount
    /// id where available (statx `STATX_MNT_ID`, Linux 5.8+). A bind mount
    /// of the same filesystem shares the device and differs only here.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct MountScope {
        device: u64,
        mount: Option<u64>,
    }

    #[cfg(test)]
    thread_local! {
        /// Inodes the tests present as a different mount of the same device
        /// (a bind mount needs privileges a test may not have).
        pub(super) static FAKE_BIND_MOUNTS: std::cell::RefCell<Vec<u64>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }

    /// The mount id of `name` in `dir` (not followed), or of `dir` itself
    /// when `name` is empty. None where statx or the field is unavailable.
    fn mount_id_at(dir: &File, name: &CStr) -> Option<u64> {
        mount_id_or_reason(dir, name).ok()
    }

    /// [`mount_id_at`], with why the id is unavailable.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn mount_id_or_reason(dir: &File, name: &CStr) -> std::result::Result<u64, String> {
        let mut buf = std::mem::MaybeUninit::<libc::statx>::zeroed();
        let flags = libc::AT_SYMLINK_NOFOLLOW
            | if name.to_bytes().is_empty() {
                libc::AT_EMPTY_PATH
            } else {
                0
            };
        // SAFETY: name is NUL terminated; buf is written on success only.
        let rc = unsafe {
            libc::statx(
                dir.as_raw_fd(),
                name.as_ptr(),
                flags,
                libc::STATX_MNT_ID | libc::STATX_INO,
                buf.as_mut_ptr(),
            )
        };
        if rc != 0 {
            return Err(format!("statx failed: {}", std::io::Error::last_os_error()));
        }
        let stat = unsafe { buf.assume_init() };
        if stat.stx_mask & libc::STATX_MNT_ID == 0 {
            return Err("statx did not report STATX_MNT_ID (kernel older than 5.8?)".into());
        }
        #[cfg(test)]
        if FAKE_BIND_MOUNTS.with(|fake| fake.borrow().contains(&stat.stx_ino)) {
            return Ok(stat.stx_mnt_id ^ (1 << 62));
        }
        Ok(stat.stx_mnt_id)
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    fn mount_id_or_reason(_: &File, _: &CStr) -> std::result::Result<u64, String> {
        Err("statx mount id is not available on this target".into())
    }

    /// The remover's scope falls back to the device alone (bind mounts of
    /// the same filesystem are then indistinguishable): say so, once.
    fn warn_device_only_scope(reason: &str) {
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            tracing::warn!(
                reason,
                "tree remover: mount id unavailable; scoping removals by device only \
                 (a bind mount of the same filesystem inside a removed tree is not detected)"
            );
        });
    }

    impl MountScope {
        fn of(root: &File) -> Result<Self> {
            use std::os::unix::fs::MetadataExt;
            let mount = match mount_id_or_reason(root, c"") {
                Ok(mount) => Some(mount),
                Err(reason) => {
                    warn_device_only_scope(&reason);
                    None
                }
            };
            Ok(Self {
                device: root.metadata()?.dev(),
                mount,
            })
        }
        /// `name` in `dir` (a directory with device `device`) is on this
        /// mount. With a root mount id known, an entry whose id cannot be
        /// read is treated as another mount: never descended into.
        fn contains(&self, device: u64, dir: &File, name: &CStr) -> bool {
            device == self.device
                && self
                    .mount
                    .is_none_or(|mount| mount_id_at(dir, name) == Some(mount))
        }
    }

    /// A fresh name for a subtree moved up to the root: unique across runs
    /// and processes (pid 1 in every container restart), so a crash mid
    /// removal never leaves a name a later move collides with.
    fn deep_name(deep: &mut u64) -> Result<CString> {
        use std::hash::{BuildHasher, Hasher};
        *deep += 1;
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u64(*deep);
        hasher.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        );
        CString::new(format!(
            "{DEEP_PREFIX}{}-{deep}-{:016x}",
            std::process::id(),
            hasher.finish()
        ))
        .map_err(|_| Error::Conflict("NUL in name".into()))
    }

    /// Every name in `dir`, raw (no UTF-8 requirement, no count limit).
    fn all_names(dir: &File) -> Result<Vec<CString>> {
        let fd = unsafe { libc::dup(dir.as_raw_fd()) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let stream = unsafe { libc::fdopendir(fd) };
        if stream.is_null() {
            unsafe {
                libc::close(fd);
            }
            return Err(std::io::Error::last_os_error().into());
        }
        unsafe {
            libc::rewinddir(stream);
        }
        let mut out = Vec::new();
        let result = loop {
            #[cfg(target_os = "linux")]
            unsafe {
                *libc::__errno_location() = 0;
            }
            #[cfg(any(target_os = "macos", target_os = "freebsd"))]
            unsafe {
                *libc::__error() = 0;
            }
            let entry = unsafe { libc::readdir(stream) };
            if entry.is_null() {
                let err = std::io::Error::last_os_error();
                break if err.raw_os_error() == Some(0) {
                    Ok(out)
                } else {
                    Err(err.into())
                };
            }
            let bytes = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
            if bytes.to_bytes() != b"." && bytes.to_bytes() != b".." {
                out.push(bytes.to_owned());
            }
        };
        unsafe {
            libc::closedir(stream);
        }
        result
    }

    /// Whether `name` is absent directly under `dir`: `fstatat` relative to
    /// the directory descriptor, not following a symlink. `Ok(true)` only on
    /// ENOENT; any other failure is an error, never "absent".
    pub fn entry_missing_at(dir: &File, name: &std::ffi::OsStr) -> Result<bool> {
        let name = std::ffi::CString::new(name.as_bytes())
            .map_err(|_| Error::Conflict("name contains NUL".into()))?;
        match lstat_at(dir, &name) {
            Ok(_) => Ok(false),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
            Err(error) => Err(error.into()),
        }
    }

    fn lstat_at(dir: &File, name: &CStr) -> std::io::Result<libc::stat> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: name is NUL terminated; stat is written on success only.
        let rc = unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { stat.assume_init() })
    }

    fn unlink_name(dir: &File, name: &CStr, directory: bool) -> std::io::Result<()> {
        let rc = unsafe {
            libc::unlinkat(
                dir.as_raw_fd(),
                name.as_ptr(),
                if directory { libc::AT_REMOVEDIR } else { 0 },
            )
        };
        if rc != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(error);
            }
        }
        Ok(())
    }

    fn open_dir_at(dir: &File, name: &CStr) -> std::io::Result<File> {
        let flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_DIRECTORY;
        let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    /// What [`remove_tree_contents`] did.
    #[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
    pub struct TreeRemoval {
        /// Names unlinked (files, links, special files, directories).
        pub removed: usize,
        /// Directories on another device (a mount inside the tree): not
        /// entered and not removed, nor are their ancestors.
        pub foreign_mounts: usize,
    }

    /// Remove everything under `root` (not `root` itself) by raw name: each
    /// name is examined with `fstatat(AT_SYMLINK_NOFOLLOW)`; every
    /// non-directory (regular file, symlink, fifo, socket, device) is
    /// unlinked by name, never followed; directories on the root's device are
    /// emptied and removed bottom-up; a directory on another device (a
    /// mount) is left with its ancestors — and so is a directory on another
    /// mount of the same device (a bind mount), told apart by mount id.
    /// No name is refused for its bytes, its depth or the number of entries
    /// — closed-scope cleanup must not block on names a manifest cannot
    /// describe. Subtrees moved up for depth carry unique names, and any a
    /// crashed run left at the root are emptied like the rest.
    pub fn remove_tree_contents(root: &File) -> Result<TreeRemoval> {
        let device = MountScope::of(root)?;
        let mut report = TreeRemoval::default();
        let mut deep = 0u64;
        empty_dir(root, root, device, 0, &mut deep, &mut report)?;
        // Subtrees moved up for depth; each pass empties what it moved.
        loop {
            let moved = all_names(root)?
                .into_iter()
                .filter(|name| name.to_bytes().starts_with(DEEP_PREFIX.as_bytes()))
                .collect::<Vec<_>>();
            if moved.is_empty() {
                break;
            }
            let before = report.removed;
            for name in moved {
                remove_entry_named(root, root, &name, device, 0, &mut deep, &mut report)?;
            }
            if report.removed == before {
                break; // only foreign mounts remain under the moved names
            }
        }
        root.sync_all()?;
        Ok(report)
    }

    fn empty_dir(
        root: &File,
        dir: &File,
        device: MountScope,
        depth: usize,
        deep: &mut u64,
        report: &mut TreeRemoval,
    ) -> Result<bool> {
        let mut complete = true;
        for name in all_names(dir)? {
            complete &= remove_entry_named(root, dir, &name, device, depth, deep, report)?;
        }
        Ok(complete)
    }

    /// Remove one name; false when a foreign mount below it keeps it.
    #[allow(clippy::unnecessary_cast)] // st_dev width varies across Unix targets
    fn remove_entry_named(
        root: &File,
        dir: &File,
        name: &CStr,
        device: MountScope,
        depth: usize,
        deep: &mut u64,
        report: &mut TreeRemoval,
    ) -> Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let stat = match lstat_at(dir, name) {
            Ok(stat) => stat,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error.into()),
        };
        if stat.st_mode & libc::S_IFMT != libc::S_IFDIR {
            unlink_name(dir, name, false)?;
            report.removed += 1;
            return Ok(true);
        }
        if !device.contains(stat.st_dev as u64, dir, name) {
            report.foreign_mounts += 1;
            return Ok(false);
        }
        if depth >= MAX_HELD_DEPTH {
            let mut attempts = 0;
            loop {
                let target = deep_name(deep)?;
                let rc = unsafe {
                    libc::renameat(
                        dir.as_raw_fd(),
                        name.as_ptr(),
                        root.as_raw_fd(),
                        target.as_ptr(),
                    )
                };
                if rc == 0 {
                    return Ok(true);
                }
                let error = std::io::Error::last_os_error();
                attempts += 1;
                if attempts >= 8
                    || !matches!(error.raw_os_error(), Some(libc::EEXIST | libc::ENOTEMPTY))
                {
                    return Err(error.into());
                }
            }
        }
        let child = match open_dir_at(dir, name) {
            Ok(child) => child,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            // Swapped for a non-directory since the lstat: unlink that name.
            Err(error) if matches!(error.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) => {
                unlink_name(dir, name, false)?;
                report.removed += 1;
                return Ok(true);
            }
            Err(error) => return Err(error.into()),
        };
        if !device.contains(child.metadata()?.dev(), &child, c"") {
            report.foreign_mounts += 1;
            return Ok(false);
        }
        if !empty_dir(root, &child, device, depth + 1, deep, report)? {
            return Ok(false);
        }
        drop(child);
        unlink_name(dir, name, true)?;
        report.removed += 1;
        Ok(true)
    }
}

#[cfg(unix)]
pub use unix::{
    create_file_exclusive_at, entry_missing_at, names, open_at, open_dir, remove_tree_contents,
    unlink,
};

#[cfg(unix)]
pub(crate) use unix::create_dir_exclusive_at;
#[cfg(not(unix))]
pub(crate) fn create_dir_exclusive_at(_: &File, _: &Path) -> Result<()> {
    Err(Error::Conflict(
        "descriptor-relative directory creation unavailable".into(),
    ))
}

// Windows retains ordinary queue/PP operation and cached inspection. Checked
// destructive ownership remains unavailable until a handle-relative unlink
// implementation exists; admission on this platform creates unowned records.
#[cfg(windows)]
mod windows {
    use super::*;
    use std::os::windows::{
        ffi::OsStringExt,
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        GetFinalPathNameByHandleW, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT,
    };
    fn handle_path(dir: &File) -> Result<std::path::PathBuf> {
        let mut buf = vec![0u16; 32768];
        let n = unsafe {
            GetFinalPathNameByHandleW(dir.as_raw_handle(), buf.as_mut_ptr(), buf.len() as u32, 0)
        };
        if n == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if n as usize >= buf.len() {
            return Err(Error::Conflict("handle path too long".into()));
        }
        Ok(std::ffi::OsString::from_wide(&buf[..n as usize]).into())
    }
    fn open(path: &Path) -> Result<File> {
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(Error::Conflict("reparse point requires review".into()));
        }
        Ok(file)
    }
    pub fn open_dir(path: &Path) -> Result<File> {
        absolute(path)?;
        let mut current = std::path::PathBuf::new();
        for part in path.components() {
            current.push(part.as_os_str());
            if matches!(part, Component::Normal(_)) {
                let file = open(&current)?;
                if !file.metadata()?.is_dir() {
                    return Err(Error::Conflict("not a directory".into()));
                }
            }
        }
        open(path)
    }
    pub fn open_at(dir: &File, path: &Path, directory: bool) -> Result<File> {
        if path.components().count() != 1
            || !matches!(path.components().next(), Some(Component::Normal(_)))
        {
            return Err(Error::Conflict("invalid child name".into()));
        }
        let file = open(&handle_path(dir)?.join(path))?;
        if directory && !file.metadata()?.is_dir() {
            return Err(Error::Conflict("not a directory".into()));
        }
        Ok(file)
    }
    pub fn create_file_exclusive_at(_: &File, _: &Path) -> Result<File> {
        Err(Error::Conflict(
            "descriptor-relative exclusive creation unavailable".into(),
        ))
    }
    pub fn names(dir: &File) -> Result<Vec<std::ffi::OsString>> {
        let entries = fs::read_dir(handle_path(dir)?)?
            .take(100002)
            .map(|entry| entry.map(|e| e.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        if entries.len() > 100001 {
            return Err(Error::Conflict(
                "directory enumeration limit reached".into(),
            ));
        }
        Ok(entries)
    }
}
#[cfg(windows)]
pub use windows::{create_file_exclusive_at, names, open_at, open_dir};
#[cfg(not(any(unix, windows)))]
pub fn open_dir(_: &Path) -> Result<File> {
    Err(Error::Conflict("filesystem access unsupported".into()))
}
#[cfg(not(any(unix, windows)))]
pub fn open_at(_: &File, _: &Path, _: bool) -> Result<File> {
    open_dir(Path::new("/"))
}
#[cfg(not(any(unix, windows)))]
pub fn create_file_exclusive_at(_: &File, _: &Path) -> Result<File> {
    Err(Error::Conflict("filesystem access unsupported".into()))
}
#[cfg(not(any(unix, windows)))]
pub fn names(_: &File) -> Result<Vec<std::ffi::OsString>> {
    Err(Error::Conflict("enumeration unsupported".into()))
}
#[cfg(not(unix))]
pub fn entry_missing_at(_: &File, _: &std::ffi::OsStr) -> Result<bool> {
    Err(Error::Conflict(
        "descriptor-relative absence proof unavailable".into(),
    ))
}
#[cfg(not(unix))]
pub fn unlink(_: &File, _: &Path, _: bool) -> Result<()> {
    Err(Error::Conflict("descriptor deletion unavailable".into()))
}
#[cfg(not(unix))]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TreeRemoval {
    pub removed: usize,
    pub foreign_mounts: usize,
}
#[cfg(not(unix))]
pub fn remove_tree_contents(_: &File) -> Result<TreeRemoval> {
    Err(Error::Conflict("descriptor deletion unavailable".into()))
}

pub fn sync_directory(dir: &File) -> Result<()> {
    #[cfg(unix)]
    dir.sync_all()?;
    // Windows cannot flush a read-only directory handle. No destructive
    // ownership is granted there; each written regular file is still flushed.
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

pub fn manifest(dir: &File, limit: usize) -> Result<Vec<FileEntry>> {
    #[cfg(target_os = "linux")]
    let mountinfo = Some(std::fs::read_to_string("/proc/self/mountinfo")?);
    #[cfg(not(target_os = "linux"))]
    let mountinfo: Option<String> = None;
    #[cfg(target_os = "linux")]
    let mount_id = linux_mount_id(dir, mountinfo.as_deref().unwrap())?;
    #[cfg(not(target_os = "linux"))]
    let mount_id = mount_id(dir)?;
    fn walk(
        dir: &File,
        prefix: &Path,
        mount_id: &str,
        _mountinfo: Option<&str>,
        out: &mut Vec<FileEntry>,
        limit: usize,
        depth: usize,
    ) -> Result<()> {
        if depth > 64 {
            return Err(Error::Conflict(
                "directory depth exceeds 64; inspect manually".into(),
            ));
        }
        for n in names(dir)? {
            // A space probe's scratch file is never payload (W5a); a killed
            // run's leftover is swept at startup.
            if n.as_encoded_bytes()
                .starts_with(crate::artifacts::SPACE_PROBE_PREFIX.as_bytes())
            {
                continue;
            }
            if out.len() >= limit {
                return Err(Error::Conflict(
                    "file inventory limit reached; no changes made".into(),
                ));
            }
            let path = prefix.join(&n);
            let display = path
                .to_str()
                .ok_or_else(|| Error::Conflict("non-UTF8 filename requires manual review".into()))?
                .to_owned();
            // Opening a directory as a regular descriptor is allowed. Symlinks
            // are refused by O_NOFOLLOW, special files by the metadata check.
            let child = match open_at(dir, Path::new(&n), false) {
                // A single relative component plus O_NOFOLLOW makes ELOOP a
                // refused symlink, not a transient storage failure. Classify
                // it like other unsupported namespace entries so closed-scope
                // disposal can unlink the name without following its target.
                #[cfg(unix)]
                Err(Error::Io(error)) if error.raw_os_error() == Some(libc::ELOOP) => {
                    return Err(Error::Conflict(format!("symlink: {display}")));
                }
                result => result?,
            };
            let meta = child.metadata()?;
            if !meta.is_file() && !meta.is_dir() {
                return Err(Error::Conflict(format!("special file: {display}")));
            }
            #[cfg(target_os = "linux")]
            let identity = identity_for_file_with_mountinfo(
                &child,
                _mountinfo.ok_or_else(|| Error::Conflict("mount table unavailable".into()))?,
            )?;
            #[cfg(not(target_os = "linux"))]
            let identity = identity_for_file(&child)?;
            ensure_same_mount(mount_id, &identity.mount_id, &display)?;
            out.push(FileEntry {
                path: display,
                identity,
                digest: None,
            });
            if meta.is_dir() {
                walk(&child, &path, mount_id, _mountinfo, out, limit, depth + 1)?;
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(
        dir,
        Path::new(""),
        &mount_id,
        mountinfo.as_deref(),
        &mut out,
        limit,
        0,
    )?;
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

#[cfg(test)]
mod mount_tests {
    use super::*;

    #[test]
    fn nested_mount_boundary_is_rejected() {
        let error = ensure_same_mount("ext4:/source:/", "tmpfs:tmpfs:/", "Season 1").unwrap_err();
        assert!(error
            .to_string()
            .contains("nested mount or volume boundary"));
        assert!(ensure_same_mount("ext4:/source:/", "ext4:/source:/", "Season 1").is_ok());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn descriptor_mount_id_selects_visible_stacked_mount() {
        use std::os::fd::AsRawFd;
        let dir = tempfile::tempdir().unwrap();
        let file = File::open(dir.path()).unwrap();
        let fd = file.as_raw_fd();
        let fdinfo = std::fs::read_to_string(format!("/proc/self/fdinfo/{fd}")).unwrap();
        let id: u64 = fdinfo
            .lines()
            .find_map(|line| {
                line.strip_prefix("mnt_id:")
                    .and_then(|id| id.trim().parse().ok())
            })
            .unwrap();
        let mountinfo = format!(
            "{id} 1 0:1 / / rw - ext4 /dev/visible rw\n{} 1 0:2 / / rw - ext4 /dev/hidden rw\n",
            id + 1
        );
        let key = linux_mount_id(&file, &mountinfo).unwrap();
        assert!(key.contains("/dev/visible"));
        assert!(!key.contains("/dev/hidden"));
    }
}

pub fn open_relative(root: &File, path: &str) -> Result<File> {
    let path = Path::new(path);
    if path.is_absolute()
        || path
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(Error::Conflict("invalid relative file path".into()));
    }
    let mut dir = root.try_clone()?;
    let mut parts = path.components().peekable();
    while let Some(c) = parts.next() {
        dir = open_at(&dir, Path::new(c.as_os_str()), parts.peek().is_some())?;
    }
    Ok(dir)
}

pub fn remove_entry(root: &File, entry: &FileEntry) -> Result<()> {
    let path = Path::new(&entry.path);
    let parent_path = path.parent().unwrap_or(Path::new(""));
    let parent = if parent_path.as_os_str().is_empty() {
        root.try_clone()?
    } else {
        open_relative(root, parent_path.to_str().unwrap())?
    };
    let n = path
        .file_name()
        .ok_or_else(|| Error::Conflict("empty file path".into()))?;
    let child = open_at(&parent, Path::new(n), entry.identity.directory)?;
    let observed = identity_for_file(&child)?;
    if !entry.identity.same_object(&observed) || (!observed.directory && observed != entry.identity)
    {
        return Err(Error::Conflict(format!("identity changed: {}", entry.path)));
    }
    unlink(&parent, Path::new(n), entry.identity.directory)
}

#[cfg(unix)]
#[allow(clippy::unnecessary_cast)] // statvfs field widths differ across Unix targets.
pub fn available_bytes(dir: &File) -> Result<u64> {
    use std::os::fd::AsRawFd;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::fstatvfs(dir.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let stat = unsafe { stat.assume_init() };
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}
#[cfg(not(unix))]
pub fn available_bytes(_: &File) -> Result<u64> {
    Err(Error::Conflict("free space is unavailable".into()))
}

/// Atomic publication must never replace an unrelated empty directory.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn rename_exclusive(from: &Path, to: &Path) -> Result<()> {
    rename_exclusive_impl(from, to, false, None)
}

/// Transfer an existing source-name guard into the rename, keeping the inode
/// pinned until a verified target-name handle can replace it.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn rename_exclusive_from_open(from: &Path, to: &Path, guard: File) -> Result<()> {
    rename_exclusive_impl(from, to, false, Some(guard))
}

/// Compatibility for callers without an owning content journal. Native rename
/// remains metadata-only; the link fallback verifies content once at each edge.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn rename_exclusive_verified(from: &Path, to: &Path) -> Result<()> {
    rename_exclusive_impl(from, to, true, None)
}

/// Content-verified rename for callers that still hold the verified source
/// handle: the guard keeps the inode pinned and is closed with the other
/// old-name handles before unlink.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn rename_exclusive_verified_from_open(from: &Path, to: &Path, guard: File) -> Result<()> {
    rename_exclusive_impl(from, to, true, Some(guard))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_exclusive_impl(
    from: &Path,
    to: &Path,
    verify_content: bool,
    guard: Option<File>,
) -> Result<()> {
    use std::ffi::CString;
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    let source = open_dir(
        from.parent()
            .ok_or_else(|| Error::Conflict("missing source parent".into()))?,
    )?;
    let target = open_dir(
        to.parent()
            .ok_or_else(|| Error::Conflict("missing target parent".into()))?,
    )?;
    let a = CString::new(
        from.file_name()
            .ok_or_else(|| Error::Conflict("missing source name".into()))?
            .as_bytes(),
    )
    .map_err(|_| Error::Conflict("invalid source".into()))?;
    let b = CString::new(
        to.file_name()
            .ok_or_else(|| Error::Conflict("missing target name".into()))?
            .as_bytes(),
    )
    .map_err(|_| Error::Conflict("invalid target".into()))?;
    if a == b {
        let src = identity(&source.metadata()?);
        let dst = identity(&target.metadata()?);
        if src.device == dst.device && src.inode == dst.inode {
            return Ok(());
        }
    }
    #[cfg(test)]
    let injected = RENAME_FAILURE.with(|e| e.take());
    #[cfg(not(test))]
    let injected: Option<i32> = None;
    #[cfg(target_os = "linux")]
    let rc = if injected.is_some() {
        -1
    } else {
        unsafe {
            libc::renameat2(
                source.as_raw_fd(),
                a.as_ptr(),
                target.as_raw_fd(),
                b.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        }
    };
    #[cfg(target_os = "macos")]
    let rc = if injected.is_some() {
        -1
    } else {
        unsafe {
            libc::renameatx_np(
                source.as_raw_fd(),
                a.as_ptr(),
                target.as_raw_fd(),
                b.as_ptr(),
                libc::RENAME_EXCL,
            )
        }
    };
    let error = injected
        .map(std::io::Error::from_raw_os_error)
        .or_else(|| (rc != 0).then(std::io::Error::last_os_error));
    if let Some(error) = error {
        if !matches!(
            error.raw_os_error(),
            Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP | libc::EEXIST)
        ) {
            return Err(error.into());
        }
        // Hard-link creation has atomic no-replacement semantics on NFS and
        // FUSE too. Restrict the fallback to regular files: POSIX offers no
        // equivalent directory primitive, and check-then-rename is racy.
        let name = Path::new(from.file_name().unwrap());
        let input = open_at(&source, name, false)?;
        let original = identity(&input.metadata()?);
        if let Some(guard) = &guard {
            if !rename_identity_matches(&identity(&guard.metadata()?), &original) {
                return Err(Error::Conflict("guarded rename source was replaced".into()));
            }
        }
        if !input.metadata()?.is_file() {
            return Err(error.into());
        }
        let original_digest = verify_content.then(|| digest_file(&input)).transpose()?;
        input.sync_all()?;
        if unsafe {
            libc::linkat(
                source.as_raw_fd(),
                a.as_ptr(),
                target.as_raw_fd(),
                b.as_ptr(),
                0,
            )
        } != 0
        {
            let link_error = std::io::Error::last_os_error();
            if link_error.raw_os_error() != Some(libc::EEXIST) {
                return Err(link_error.into());
            }
            // Resume only the two-name state left by link-before-unlink.
            // Equal bytes in a different inode do not authorize deletion.
            let existing = open_at(&target, Path::new(to.file_name().unwrap()), false)?;
            if !rename_identity_matches(&original, &identity(&existing.metadata()?)) {
                return Err(link_error.into());
            }
        }
        target.sync_all()?;
        let linked = open_at(&target, Path::new(to.file_name().unwrap()), false)?;
        let current = open_at(&source, name, false)?;
        if !rename_identity_matches(&original, &identity(&linked.metadata()?))
            || !rename_identity_matches(&original, &identity(&current.metadata()?))
        {
            return Err(Error::Conflict(
                "source changed during exclusive file rename; both names retained for review"
                    .into(),
            ));
        }
        // NFS can silly-rename an open old name and remove it asynchronously
        // on close, changing the target inode's ctime after we return. Keep
        // the verified target handle, but close every old-name handle before
        // unlink so the publication identity observes the final mutation.
        drop(current);
        drop(input);
        drop(guard);
        unlink(&source, name, false)?;
        if let Some(expected) = original_digest {
            let final_file = open_at(&target, Path::new(to.file_name().unwrap()), false)?;
            if !rename_identity_matches(&original, &identity(&final_file.metadata()?))
                || digest_file(&final_file)? != expected
            {
                return Err(Error::Conflict(
                    "renamed content changed; target retained for review".into(),
                ));
            }
        }
    }
    target.sync_all()?;
    source.sync_all()?;
    Ok(())
}

fn rename_identity_matches(before: &Identity, after: &Identity) -> bool {
    before.same_object(after) && before.bytes == after.bytes && before.modified == after.modified
}

fn digest_file(file: &File) -> Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let before = identity(&file.metadata()?);
    let mut input = file.try_clone()?;
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = input.read(&mut buffer)?;
        crate::fileops::payload_read(count);
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    if before != identity(&file.metadata()?) {
        return Err(Error::Conflict(
            "file changed while hashing rename input".into(),
        ));
    }
    Ok(format!("{:x}", digest.finalize()))
}
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub fn rename_exclusive(_: &Path, _: &Path) -> Result<()> {
    Err(Error::Conflict(
        "exclusive directory publication unavailable on this platform".into(),
    ))
}

#[cfg(windows)]
pub fn rename_exclusive(from: &Path, to: &Path) -> Result<()> {
    // Windows rename fails if a destination directory already exists.
    std::fs::rename(from, to)?;
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn assert_name_not_open_for_test(path: &Path) {
    let expected = path.canonicalize().unwrap();
    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        let observed = std::fs::read_link(entry.path()).ok();
        assert_ne!(
            observed.as_deref(),
            Some(expected.as_path()),
            "old-name handle would defer NFS unlink"
        );
    }
}

/// The verified target handle must still pin the inode when the old name is
/// unlinked; dropping it early reopens the inode-reuse gap.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn assert_name_open_for_test(path: &Path) {
    use std::os::unix::fs::MetadataExt;
    let expected = path.canonicalize().unwrap();
    let inode = std::fs::metadata(&expected).unwrap().ino();
    let pinned = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .flatten()
        .any(|entry| {
            std::fs::read_link(entry.path()).ok().as_deref() == Some(expected.as_path())
                && std::fs::metadata(entry.path()).is_ok_and(|meta| meta.ino() == inode)
        });
    assert!(
        pinned,
        "target inode is not pinned by an open handle at unlink"
    );
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod exclusive_tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn exclusive_fallback_closes_old_name_before_unlink() {
        let tmp = tempfile::tempdir().unwrap();
        let from = tmp.path().join("source");
        let to = tmp.path().join("target");
        for verified in [false, true] {
            fs::write(&from, b"preserved payload").unwrap();
            let old_name = from.clone();
            let new_name = to.clone();
            BEFORE_UNLINK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move |_, _| {
                    assert_name_not_open_for_test(&old_name);
                    assert_name_open_for_test(&new_name);
                }));
            });
            RENAME_FAILURE.with(|value| value.set(Some(libc::EOPNOTSUPP)));
            rename_exclusive_impl(&from, &to, verified, Some(File::open(&from).unwrap())).unwrap();
            assert!(
                BEFORE_UNLINK.with(|hook| hook.borrow().is_none()),
                "the fallback unlink hook never ran"
            );
            assert_eq!(fs::read(&to).unwrap(), b"preserved payload");
            assert!(!from.exists());
            fs::remove_file(&to).unwrap();
        }
    }

    #[test]
    fn guarded_fallback_rejects_replaced_source() {
        let tmp = tempfile::tempdir().unwrap();
        let from = tmp.path().join("source");
        let retained = tmp.path().join("retained");
        let to = tmp.path().join("target");
        fs::write(&from, b"original").unwrap();
        let guard = File::open(&from).unwrap();
        fs::rename(&from, &retained).unwrap();
        fs::write(&from, b"replaced").unwrap();
        RENAME_FAILURE.with(|value| value.set(Some(libc::EOPNOTSUPP)));
        assert!(rename_exclusive_from_open(&from, &to, guard).is_err());
        assert_eq!(fs::read(&from).unwrap(), b"replaced");
        assert_eq!(fs::read(&retained).unwrap(), b"original");
        assert!(!to.exists());
    }

    #[test]
    fn unsupported_file_rename_and_crash_replay_preserve_identity() {
        let tmp = tempfile::tempdir().unwrap();
        let from = tmp.path().join("source");
        let to = tmp.path().join("target");
        for code in [libc::EINVAL, libc::ENOSYS, libc::EOPNOTSUPP] {
            fs::write(&from, b"payload").unwrap();
            let before = identity(&fs::metadata(&from).unwrap());
            RENAME_FAILURE.with(|v| v.set(Some(code)));
            crate::fileops::PAYLOAD_READ_BYTES.with(|total| total.set(0));
            rename_exclusive(&from, &to).unwrap();
            assert_eq!(
                crate::fileops::PAYLOAD_READ_BYTES.with(|total| total.get()),
                0,
                "namespace primitive must not scan payload"
            );
            assert!(!from.exists());
            let after = identity(&fs::metadata(&to).unwrap());
            assert!(before.same_object(&after));
            assert_eq!(fs::read(&to).unwrap(), b"payload");
            fs::hard_link(&to, &from).unwrap();
            rename_exclusive(&from, &to).unwrap();
            assert!(!from.exists());
            assert_eq!(fs::read(&to).unwrap(), b"payload");
            rename_exclusive(&to, &to).unwrap();
            assert!(to.exists());
            fs::remove_file(&to).unwrap();
        }
    }

    #[test]
    fn exclusive_fallback_never_replaces_conflicts_or_moves_directories() {
        let tmp = tempfile::tempdir().unwrap();
        let from = tmp.path().join("source");
        let to = tmp.path().join("target");
        fs::write(&from, b"same bytes different inode").unwrap();
        fs::write(&to, b"same bytes different inode").unwrap();
        for code in [libc::EINVAL, libc::EEXIST, libc::EIO] {
            RENAME_FAILURE.with(|v| v.set(Some(code)));
            assert!(rename_exclusive(&from, &to).is_err());
            assert_eq!(fs::read(&from).unwrap(), fs::read(&to).unwrap());
        }
        fs::remove_file(&from).unwrap();
        fs::remove_file(&to).unwrap();
        fs::create_dir(&from).unwrap();
        RENAME_FAILURE.with(|v| v.set(Some(libc::EINVAL)));
        assert!(rename_exclusive(&from, &to).is_err());
        assert!(from.is_dir());
        assert!(!to.exists());
    }
}

#[cfg(all(test, unix))]
mod remove_tree_tests {
    #[test]
    fn manifest_classifies_a_lone_symlink_as_a_namespace_conflict() {
        let tmp = tempfile::tempdir().unwrap();
        let tree = tmp.path().join("tree");
        std::fs::create_dir(&tree).unwrap();
        let outside = tmp.path().join("outside");
        std::fs::write(&outside, b"never follow this").unwrap();
        std::os::unix::fs::symlink(&outside, tree.join("link")).unwrap();
        let dir = super::open_dir(&tree).unwrap();
        assert!(matches!(
            super::manifest(&dir, 100),
            Err(super::Error::Conflict(_))
        ));
        assert_eq!(std::fs::read(&outside).unwrap(), b"never follow this");
        assert!(tree
            .join("link")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink());
    }

    use super::*;
    use std::os::unix::ffi::OsStrExt;

    fn root() -> (tempfile::TempDir, tempfile::TempDir, File) {
        let outside = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("tree")).unwrap();
        let file = open_dir(&dir.path().join("tree")).unwrap();
        (outside, dir, file)
    }

    fn empty(dir: &tempfile::TempDir) -> bool {
        std::fs::read_dir(dir.path().join("tree"))
            .unwrap()
            .next()
            .is_none()
    }

    /// Finding 4: symlinks (to files and directories, dangling or looping)
    /// are unlinked by name and never followed; their targets survive.
    #[test]
    fn symlinks_are_unlinked_never_followed() {
        let (outside, dir, file) = root();
        let tree = dir.path().join("tree");
        std::fs::write(outside.path().join("keep.bin"), b"payload").unwrap();
        std::fs::create_dir(outside.path().join("keepdir")).unwrap();
        std::fs::write(outside.path().join("keepdir/inner"), b"x").unwrap();
        std::os::unix::fs::symlink(outside.path().join("keep.bin"), tree.join("to-file")).unwrap();
        std::os::unix::fs::symlink(outside.path().join("keepdir"), tree.join("to-dir")).unwrap();
        std::os::unix::fs::symlink(tree.join("loop"), tree.join("loop")).unwrap();
        std::os::unix::fs::symlink("/nonexistent/x", tree.join("dangling")).unwrap();
        assert!(manifest(&file, 100).is_err(), "the manifest refuses these");
        let report = remove_tree_contents(&file).unwrap();
        assert_eq!(report.removed, 4);
        assert!(empty(&dir));
        assert_eq!(
            std::fs::read(outside.path().join("keep.bin")).unwrap(),
            b"payload"
        );
        assert!(outside.path().join("keepdir/inner").exists());
    }

    #[test]
    fn special_files_are_removed() {
        let (_outside, dir, file) = root();
        let tree = dir.path().join("tree");
        let fifo = std::ffi::CString::new(tree.join("pipe").as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        let socket = std::os::unix::net::UnixListener::bind(tree.join("sock")).unwrap();
        assert!(manifest(&file, 100).is_err());
        remove_tree_contents(&file).unwrap();
        drop(socket);
        assert!(empty(&dir));
    }

    // Linux filesystems admit raw non-UTF-8 names; APFS refuses creation.
    #[cfg(target_os = "linux")]
    #[test]
    fn non_utf8_names_are_removed() {
        let (_outside, dir, file) = root();
        let tree = dir.path().join("tree");
        let odd = tree.join(std::ffi::OsStr::from_bytes(b"bad-\xff-name"));
        std::fs::create_dir(&odd).unwrap();
        std::fs::write(odd.join(std::ffi::OsStr::from_bytes(b"\xfe.mkv")), b"x").unwrap();
        assert!(manifest(&file, 100).is_err());
        remove_tree_contents(&file).unwrap();
        assert!(empty(&dir));
    }

    /// Deeper than the manifest's 64 and than the held-descriptor bound.
    #[test]
    fn deep_trees_are_removed_bottom_up() {
        let (_outside, dir, file) = root();
        let mut path = dir.path().join("tree");
        for level in 0..150 {
            path = path.join(format!("d{level}"));
        }
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("leaf.bin"), b"x").unwrap();
        assert!(manifest(&file, 1_000).is_err());
        let report = remove_tree_contents(&file).unwrap();
        assert_eq!(report.removed, 151);
        assert!(empty(&dir));
    }

    /// Finding 8: a directory that is another mount of the same device (a
    /// bind mount: same st_dev) is neither entered nor emptied; it and its
    /// ancestors stay. Exercised with a real bind mount where this process
    /// may mount, and always with an inode presented as another mount.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_bind_mount_on_the_same_device_is_never_emptied() {
        use std::os::unix::fs::MetadataExt;
        // Presented as another mount.
        let (_outside, dir, file) = root();
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(tree.join("sub/bound")).unwrap();
        std::fs::write(tree.join("sub/bound/keep.mkv"), b"payload").unwrap();
        std::fs::write(tree.join("sub/other.bin"), b"x").unwrap();
        let inode = std::fs::metadata(tree.join("sub/bound")).unwrap().ino();
        super::unix::FAKE_BIND_MOUNTS.with(|fake| fake.borrow_mut().push(inode));
        let report = remove_tree_contents(&file).unwrap();
        super::unix::FAKE_BIND_MOUNTS.with(|fake| fake.borrow_mut().clear());
        assert_eq!(report.foreign_mounts, 1);
        assert_eq!(
            std::fs::read(tree.join("sub/bound/keep.mkv")).unwrap(),
            b"payload"
        );
        assert!(!tree.join("sub/other.bin").exists());

        // A real bind mount, where permitted.
        let (outside, dir, file) = root();
        let tree = dir.path().join("tree");
        std::fs::write(outside.path().join("keep.mkv"), b"payload").unwrap();
        std::fs::create_dir(tree.join("bound")).unwrap();
        let source = std::ffi::CString::new(outside.path().as_os_str().as_bytes()).unwrap();
        let target = std::ffi::CString::new(tree.join("bound").as_os_str().as_bytes()).unwrap();
        // SAFETY: plain mount(2) on NUL-terminated paths.
        let mounted = unsafe {
            libc::mount(
                source.as_ptr(),
                target.as_ptr(),
                std::ptr::null(),
                libc::MS_BIND,
                std::ptr::null(),
            )
        } == 0;
        struct Unmount(std::ffi::CString);
        impl Drop for Unmount {
            fn drop(&mut self) {
                unsafe { libc::umount2(self.0.as_ptr(), libc::MNT_DETACH) };
            }
        }
        if mounted {
            let _unmount = Unmount(target.clone());
            assert_eq!(
                std::fs::metadata(tree.join("bound")).unwrap().dev(),
                std::fs::metadata(&tree).unwrap().dev(),
                "same device: only the mount id tells them apart"
            );
            let report = remove_tree_contents(&file).unwrap();
            assert_eq!(report.foreign_mounts, 1);
            assert_eq!(
                std::fs::read(outside.path().join("keep.mkv")).unwrap(),
                b"payload"
            );
        }
    }

    /// Finding 8: a crash mid deep-tree removal leaves a moved subtree at
    /// the root under the old `<pid>-<n>` naming (pid 1 in a container
    /// restarts n at 1 too). The next removal neither collides with it nor
    /// leaves it.
    #[test]
    fn a_crashed_deep_removal_is_resumed_without_collisions() {
        let (_outside, dir, file) = root();
        let tree = dir.path().join("tree");
        let leftover = tree.join(format!(".nzbd-remove-deep-{}-1", std::process::id()));
        let mut path = leftover.clone();
        for level in 0..60 {
            path = path.join(format!("l{level}"));
        }
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("leaf"), b"x").unwrap();
        let mut path = tree.join("fresh");
        for level in 0..120 {
            path = path.join(format!("d{level}"));
        }
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("leaf"), b"x").unwrap();
        remove_tree_contents(&file).unwrap();
        assert!(empty(&dir));
    }

    #[test]
    fn more_entries_than_a_manifest_allows() {
        let (_outside, dir, file) = root();
        let tree = dir.path().join("tree");
        for index in 0..100_005 {
            File::create(tree.join(format!("{index}"))).unwrap();
        }
        assert!(manifest(&file, 1_000_000).is_err());
        let report = remove_tree_contents(&file).unwrap();
        assert_eq!(report.removed, 100_005);
        assert!(empty(&dir));
    }
}

#[cfg(all(test, windows))]
mod windows_boundaries {
    use super::*;

    #[test]
    fn unsupported_absence_and_deletion_refuse_without_touching_payload() {
        let temporary = tempfile::tempdir().unwrap();
        let payload = temporary.path().join("payload.bin");
        std::fs::write(&payload, b"preserve owned work").unwrap();
        let root = open_dir(temporary.path()).unwrap();
        assert!(entry_missing_at(&root, std::ffi::OsStr::new("missing")).is_err());
        assert!(remove_tree_contents(&root).is_err());
        assert_eq!(std::fs::read(payload).unwrap(), b"preserve owned work");
    }
}
