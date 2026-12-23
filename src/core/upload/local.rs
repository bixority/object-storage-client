//! Writes to `file://` destinations. `object_store`'s local `put` creates its
//! staging file with the umask default mode and so exposes the data, and
//! replaces a private destination with a world-readable file. Here the staging
//! file is private until it is complete.

use super::{Guard, InputStream, Result, UploadOptions};
use crate::error::Error;
use crate::fsmode::{self, RemoveOnDrop};
use bytes::Bytes;
use futures::StreamExt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(any(target_os = "linux", target_os = "android"))]
use {
    crate::error::CancelOnDrop,
    std::sync::atomic::{AtomicBool, Ordering},
};

/// Destinations whose next sync fails, for tests.
#[cfg(test)]
pub static SYNC_FAULTS: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

fn io_err(e: &io::Error, what: &str, path: &Path) -> Error {
    Error::Io(io::Error::new(
        e.kind(),
        format!("Unable to {what} {}: {e}", path.display()),
    ))
}

/// Creates `{dest}#{n}` exclusively (the name `object_store`'s own staging
/// files use, which its listings skip), with the parent directories.
fn create_staging(dest: &Path, create_mode: Option<u32>) -> Result<(std::fs::File, RemoveOnDrop)> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut n = 1_u64;
    loop {
        let mut name = std::ffi::OsString::with_capacity(dest.as_os_str().len() + 4);
        name.push(dest);
        let _ = std::fmt::Write::write_fmt(&mut name, format_args!("#{n}"));
        let path = PathBuf::from(name);
        let mut options = std::fs::OpenOptions::new();
        options
            .write(true)
            .create_new(true)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed());
        if let Some(mode) = create_mode {
            options.mode(mode);
        }
        match options.open(&path) {
            Ok(file) => return Ok((file, RemoveOnDrop::new(path))),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => n += 1,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let parent = dest.parent().ok_or_else(|| io_err(&e, "create", &path))?;
                std::fs::create_dir_all(parent)
                    .map_err(|e| io_err(&e, "create directory", parent))?;
            }
            Err(e) => return Err(io_err(&e, "create", &path)),
        }
    }
}

/// Looks at `dest`, decides the modes and creates the staging file: the
/// blocking first step of [`write()`]. A regular file keeps its mode; a
/// symlink is replaced, never followed, and counts as a new file; nothing
/// else is touched. Returns the file, its staging guard and the mode it gets
/// once complete.
fn open_staging(
    dest: &Path,
    source_mode: Option<u32>,
    source_path: Option<&Path>,
    moving: bool,
) -> Result<(std::fs::File, RemoveOnDrop, Option<u32>)> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let existing = match std::fs::symlink_metadata(dest) {
        Ok(m) if m.is_file() => Some((m.mode(), m.uid())),
        Ok(m) if m.is_symlink() => None,
        Ok(_) => {
            return Err(Error::InvalidInput(format!(
                "{} is not a regular file",
                dest.display()
            )));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(io_err(&e, "stat", dest)),
    };
    let source_mode = source_mode.or_else(|| {
        let meta = std::fs::metadata(source_path?).ok()?;
        Some(meta.permissions().mode() & 0o777)
    });
    let euid = rustix::process::geteuid().as_raw();
    let (create, last) = fsmode::modes(existing, euid, source_mode, moving, || {
        fsmode::umask_near(dest)
    });
    create_staging(dest, create).map(|(f, s)| (f, s, last))
}

/// Writes every chunk of `chunks` to `file` with vectored writes and hands
/// the emptied list back for reuse.
pub(super) fn write_chunks(
    mut file: &std::fs::File,
    mut chunks: Vec<Bytes>,
) -> io::Result<Vec<Bytes>> {
    use std::io::Write as _;
    let mut slices: Vec<_> = chunks.iter().map(|c| io::IoSlice::new(c)).collect();
    let mut left = &mut slices[..];
    // Drops empty leading chunks, so a zero-length write means a full device.
    io::IoSlice::advance_slices(&mut left, 0);
    while !left.is_empty() {
        match file.write_vectored(left) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => io::IoSlice::advance_slices(&mut left, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    drop(slices);
    chunks.clear();
    Ok(chunks)
}

/// Writes `data` into `file` (the staging file at `staged`), not synced.
/// Chunks are gathered up to `FILE_BUF` bytes and written as they are, one
/// blocking-pool hop per batch, while the next batch is read.
pub(super) async fn fill(
    file: std::fs::File,
    data: InputStream<'_>,
    staged: &Path,
) -> Result<std::fs::File> {
    const WHAT: &str = "Local write";
    /// Chunks per batch: the most one `writev` takes.
    const BATCH: usize = 1024;
    let mut data = data.fuse();
    let file = Arc::new(file);
    let mut spare = Vec::new();
    let mut writing: Option<tokio::task::JoinHandle<io::Result<Vec<Bytes>>>> = None;
    loop {
        let mut batch = std::mem::take(&mut spare);
        let mut held = 0;
        while held < crate::backend::FILE_BUF
            && batch.len() < BATCH
            && let Some(chunk) = data.next().await
        {
            let chunk = chunk?;
            held += chunk.len();
            batch.push(chunk);
        }
        if let Some(task) = writing.take() {
            spare = task
                .await
                .map_err(|e| Error::Generic(format!("{WHAT} task failed: {e}")))?
                .map_err(|e| io_err(&e, "write", staged))?;
        }
        if batch.is_empty() {
            break;
        }
        let file = Arc::clone(&file);
        writing = Some(tokio::task::spawn_blocking(move || {
            write_chunks(&file, batch)
        }));
    }
    Arc::into_inner(file).ok_or_else(|| Error::Generic(format!("{WHAT}: the file is still in use")))
}

/// Applies the final mode, syncs and commits a filled staging file.
async fn finish(
    file: std::fs::File,
    last: Option<u32>,
    dest: PathBuf,
    mut staging: RemoveOnDrop,
    guard: Option<&Guard>,
) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let staged = staging.path();
    // Only a successful fsync reports a deferred write error (full disk,
    // quota, I/O error), and `drop` would discard a failing close. A
    // failure leaves the staging guard to remove the file, so the old
    // destination stays.
    #[cfg(test)]
    let fault = SYNC_FAULTS.lock().is_ok_and(|set| set.contains(&dest));
    crate::error::blocking("Local write", move || {
        if let Some(mode) = last {
            file.set_permissions(std::fs::Permissions::from_mode(mode))
                .map_err(|e| (e, "set permissions of"))?;
        }
        #[cfg(test)]
        if fault {
            return Err((io::Error::other("injected"), "sync"));
        }
        file.sync_all().map_err(|e| (e, "sync"))
    })
    .await?
    .map_err(|(e, what)| io_err(&e, what, staged))?;
    if let Some(guard) = guard {
        // On a mismatch the staging guard removes the file.
        guard
            .verify()
            .await
            .map_err(|e| super::changed_or(true, e))?;
    }
    tokio::fs::rename(staged, &dest)
        .await
        .map_err(|e| io_err(&e, "rename onto", &dest))?;
    staging.disarm();
    // Make the rename durable before a move deletes its source.
    fsmode::sync_parent(dest)
        .await
        .map_err(|(e, dir)| io_err(&e, "sync directory", &dir))
}

/// Streams `data` into a private staging file next to `dest`, applies the
/// final mode and renames it over `dest`. On any error, or if the future
/// is dropped, the staging file is removed and `dest` is untouched.
pub(super) async fn write(
    dest: PathBuf,
    data: InputStream<'_>,
    opts: &UploadOptions,
    guard: Option<&Guard>,
) -> Result<()> {
    let (source_mode, source_path, moving) =
        (opts.source_mode, opts.source_path.clone(), opts.move_source);
    // The closure owns the guard, so a dropped future cannot leak the file.
    // It hands `dest` back.
    let (file, staging, last, dest) = crate::error::blocking("Local write", move || {
        open_staging(&dest, source_mode, source_path.as_deref(), moving)
            .map(|(file, staging, last)| (file, staging, last, dest))
    })
    .await??;
    let file = fill(file, data, staging.path()).await?;
    finish(file, last, dest, staging, guard).await
}

#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
pub(super) static COPY_RANGE_FAULTS: std::sync::Mutex<Vec<PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// Copies `len` bytes of `from`, starting at `start`, to the beginning of
/// `to` with `copy_file_range`. Returns `false` with nothing copied when the
/// kernel or filesystem cannot service it, or as soon as `stop` is set.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn copy_range(
    from: &std::fs::File,
    to: &std::fs::File,
    start: u64,
    len: u64,
    stop: &AtomicBool,
) -> io::Result<bool> {
    let (mut input, mut output) = (start, 0_u64);
    while output < len {
        if stop.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let want = usize::try_from((len - output).min(64 << 20)).unwrap_or(usize::MAX);
        match rustix::fs::copy_file_range(from, Some(&mut input), to, Some(&mut output), want) {
            // Some kernels answer 0 for a file they cannot copy
            // (`std::io::copy` works around the same). A source that really
            // is shorter fails in the streaming copy.
            Ok(0) if output == 0 => return Ok(false),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the source was shortened during the copy",
                ));
            }
            Ok(_) | Err(rustix::io::Errno::INTR) => {}
            Err(e) => {
                let e = io::Error::from(e);
                let unsupported = matches!(
                    e.kind(),
                    io::ErrorKind::Unsupported
                        | io::ErrorKind::InvalidInput
                        | io::ErrorKind::CrossesDevices
                        | io::ErrorKind::PermissionDenied
                );
                return if output == 0 && unsupported {
                    Ok(false)
                } else {
                    Err(e)
                };
            }
        }
    }
    Ok(true)
}

/// Copies a file range through the same private staging and durable commit
/// as [`write()`]. Returns `false` before changing the destination when the
/// kernel or filesystem cannot service `copy_file_range`.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub async fn copy_file(
    source: &std::fs::File,
    dest: &Path,
    start: u64,
    len: u64,
    opts: &UploadOptions,
) -> Result<bool> {
    let source = source
        .try_clone()
        .map_err(|e| io_err(&e, "copy to", dest))?;
    let stop = Arc::new(AtomicBool::new(false));
    let _stop_on_drop = CancelOnDrop(Arc::clone(&stop));
    let dest = dest.to_path_buf();
    let (source_mode, source_path, moving) =
        (opts.source_mode, opts.source_path.clone(), opts.move_source);
    let copied = crate::error::blocking("Local kernel copy", move || {
        let (file, staging, last) =
            open_staging(&dest, source_mode, source_path.as_deref(), moving)?;
        #[cfg(test)]
        if COPY_RANGE_FAULTS
            .lock()
            .is_ok_and(|set| set.contains(&dest))
        {
            return Ok(None);
        }
        let copied = copy_range(&source, &file, start, len, &stop)
            .map_err(|e| io_err(&e, "copy to", &dest))?;
        Ok::<_, Error>(copied.then_some((file, staging, last, dest)))
    })
    .await??;
    let Some((file, staging, last, dest)) = copied else {
        return Ok(false);
    };
    finish(file, last, dest, staging, None).await?;
    Ok(true)
}
