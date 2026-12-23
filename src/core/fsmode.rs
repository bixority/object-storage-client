//! File-mode rules, the staging-file guard and the directory sync shared by
//! the `file://` writer and the CLI download. The commit sequences of the two
//! stay separate: their steps, order and messages differ on purpose.
#![cfg_attr(not(unix), allow(dead_code))]

use std::path::{Path, PathBuf};

/// Removes a file when dropped, unless disarmed: covers an error and a
/// cancelled write alike.
pub struct RemoveOnDrop(Option<PathBuf>);

impl RemoveOnDrop {
    pub const fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    pub fn path(&self) -> &Path {
        self.0.as_deref().unwrap_or_else(|| Path::new(""))
    }

    /// Keeps the file: nothing is removed when this is dropped.
    pub fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            // Inline, so the file is gone when the write returns or is
            // dropped, also during shutdown.
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Opens for reading without blocking (a FIFO would otherwise wait for a
/// writer). Symbolic links are followed.
#[cfg(feature = "encryption")]
pub fn open_nonblocking(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(
        &mut options,
        rustix::fs::OFlags::NONBLOCK.bits().cast_signed(),
    );
    options.open(path)
}

/// Makes a rename into `path` durable by syncing its directory (Unix only).
/// It takes the path by value and cuts it down to the directory in place, so
/// it allocates nothing. On failure the directory comes back with the error,
/// for the message (empty if the blocking task itself failed).
pub async fn sync_parent(path: PathBuf) -> Result<(), (std::io::Error, PathBuf)> {
    #[cfg(unix)]
    {
        let mut path = path;
        if !path.pop() || path.as_os_str().is_empty() {
            path = PathBuf::from(".");
        }
        tokio::task::spawn_blocking(move || {
            std::fs::File::open(&path)
                .and_then(|dir| dir.sync_all())
                .map_err(|e| (e, path))
        })
        .await
        .map_err(|e| (std::io::Error::other(e), PathBuf::new()))??;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// The process umask, or `None` when it cannot be read. It is read from
/// `/proc/self/status`, which avoids the racy set-and-restore of `umask(2)`,
/// so it is available on Linux only: on other platforms, and where `/proc` is
/// not mounted, this is `None`. [`umask_near`] then learns it from a probe.
#[cfg_attr(
    not(target_os = "linux"),
    expect(clippy::missing_const_for_fn, reason = "the body is Linux only")
)]
fn current_umask() -> Option<u32> {
    #[cfg(target_os = "linux")]
    {
        use std::io::Read;
        // `Umask:` is the second line, right after a name of at most 64
        // escaped bytes: one short read holds it.
        let mut head = [0_u8; 256];
        let n = std::fs::File::open("/proc/self/status")
            .and_then(|mut f| f.read(&mut head))
            .ok()?;
        head[..n]
            .split(|b| *b == b'\n')
            .find_map(|l| l.strip_prefix(b"Umask:"))
            .and_then(|v| std::str::from_utf8(v).ok())
            .and_then(|v| u32::from_str_radix(v.trim(), 8).ok())
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Destinations whose umask is learned from the probe even where `/proc`
/// would answer, for tests.
#[cfg(all(test, unix))]
pub static PROBE_ONLY: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// Destinations whose probe fails, for tests.
#[cfg(all(test, unix))]
pub static PROBE_FAULTS: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// The umask for a file about to be created at `path`, or `None` when it
/// cannot be learned.
///
/// It is read from `/proc` where that exists, unless the directory has a
/// default ACL (Linux), which the umask does not govern. Elsewhere (macOS, other Unix)
/// it is learned from a probe: an empty file is created with mode `0o666` in
/// the nearest existing directory of `path`, its mode is read, and it is
/// removed again. `umask(2)` is never called, because it is process-wide and
/// races with other threads.
pub fn umask_near(path: &std::path::Path) -> Option<u32> {
    #[cfg(all(test, unix))]
    let skip_proc = PROBE_ONLY
        .lock()
        .is_ok_and(|set| set.iter().any(|p| p == path));
    #[cfg(not(all(test, unix)))]
    let skip_proc = false;
    if !skip_proc
        && !has_default_acl(path)
        && let Some(umask) = current_umask()
    {
        return Some(umask);
    }
    probe_umask(path)
}

/// The nearest existing directory above `path`; the empty path stands for
/// the current directory.
#[cfg(unix)]
fn nearest_dir(path: &std::path::Path) -> Option<&std::path::Path> {
    let dir = path
        .ancestors()
        .skip(1)
        .find(|p| p.as_os_str().is_empty() || p.is_dir())?;
    Some(if dir.as_os_str().is_empty() {
        std::path::Path::new(".")
    } else {
        dir
    })
}

/// Whether the directory a file at `path` will be created in has a default
/// POSIX ACL. The kernel then ignores the umask, so `/proc` cannot say what
/// mode a new file gets and the probe must.
#[cfg_attr(
    not(target_os = "linux"),
    expect(clippy::missing_const_for_fn, reason = "the body is Linux only")
)]
fn has_default_acl(path: &std::path::Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Some(dir) = nearest_dir(path) else {
            return false;
        };
        // A one-byte buffer: a short ACL fits (`Ok`) and a longer one gives `ERANGE`;
        // either way it is present.
        match rustix::fs::getxattr(dir, "system.posix_acl_default", &mut [0_u8; 1]) {
            Ok(_) => true,
            Err(e) => e == rustix::io::Errno::RANGE,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        false
    }
}

#[cfg(unix)]
fn probe_umask(path: &std::path::Path) -> Option<u32> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    #[cfg(test)]
    if PROBE_FAULTS
        .lock()
        .is_ok_and(|set| set.iter().any(|p| p == path))
    {
        return None;
    }
    let dir = nearest_dir(path)?;
    for _ in 0..4 {
        let mut suffix = [0_u8; 8];
        aws_lc_rs::rand::fill(&mut suffix).ok()?;
        let probe = dir.join(format!(".osc-umask-{}", crate::hex::encode(&suffix)));
        let created = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o666)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed())
            .open(&probe);
        match created {
            Ok(file) => {
                let mode = file.metadata().map(|m| m.permissions().mode() & 0o777);
                drop(file);
                let _ = std::fs::remove_file(&probe);
                return mode.ok().map(|mode| !mode & 0o777);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(_) => return None,
        }
    }
    None
}

#[cfg(not(unix))]
const fn probe_umask(_path: &std::path::Path) -> Option<u32> {
    None
}

/// The permission bits (`0o777`, never setuid, setgid or sticky) of the
/// `(mode, owner)` of an existing file, if the effective user `euid` owns it.
/// A file owned by someone else (planted in a shared directory) must not
/// decide who can read what is written over it.
pub fn owned_mode(existing: Option<(u32, u32)>, euid: u32) -> Option<u32> {
    existing
        .filter(|&(_, owner)| owner == euid)
        .map(|(mode, _)| mode & 0o777)
}

/// Decides `(creation mode, final mode)` of a written file.
///
/// A move (`moving`) with a known `source` takes the source's permission bits
/// (never setuid, setgid or sticky), whatever it replaces and whatever the
/// umask, as a rename would keep them.
///
/// `existing` is the `(mode, owner)` of the regular file being replaced; its
/// mode is adopted only when `euid` owns it (see [`owned_mode`]). Otherwise a
/// copy takes `source` and anything else `0o666`, both less the umask. The
/// file is created 0600 and gets the final mode once complete. Without a
/// known umask the file is created with the source's permission bits (never
/// setuid, setgid or sticky) and the kernel applies the real umask, so a copy
/// is never more permissive than its source and a private source is staged
/// privately; with no source nothing changes (`None, None`).
///
/// `umask` is asked only when the result depends on it: never for a move with
/// a known source or a file we own. Learning it costs a few syscalls.
pub fn modes(
    existing: Option<(u32, u32)>,
    euid: u32,
    source: Option<u32>,
    moving: bool,
    umask: impl FnOnce() -> Option<u32>,
) -> (Option<u32>, Option<u32>) {
    if moving && let Some(s) = source {
        return (Some(0o600), Some(s & 0o777));
    }
    if let Some(mode) = owned_mode(existing, euid) {
        return (Some(0o600), Some(mode));
    }
    umask().map_or_else(
        || (source.map(|s| s & 0o777), None),
        |m| {
            let base = source.map_or(0o666, |s| s & 0o777);
            (Some(0o600), Some(base & !m & 0o777))
        },
    )
}

#[cfg(test)]
mod tests;
