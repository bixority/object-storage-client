//! `put`, `get` and `get-stream`: local files to and from the store.

use super::output::{show_path, show_url};
use super::tree::{SourceTree, destination_url};
use super::{CliError, dir_root, to_url};
use crate::client::Error as StorageError;
use crate::codec::{ByteStream, CallerContext};
use crate::fsmode::{RemoveOnDrop, sync_parent};
use crate::upload::UploadOptions;
use crate::{Client, Codec};
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use std::fs;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::sync::Semaphore;
use tokio_util::io::ReaderStream;

// Read and write buffer size for local files: the local store's read chunk,
// and above the upload coalescing threshold, so uploaded chunks go into parts
// without a copy.
use crate::backend::FILE_BUF;

/// Files `put -r` uploads at once.
const FILES_IN_FLIGHT: usize = 8;

/// Size from which a file counts as large for `put -r` (one upload part).
const LARGE_FILE: u64 = 8 * 1024 * 1024;

/// Permits a large file holds, so at most `FILES_IN_FLIGHT / 4` run together.
const LARGE_FILE_WEIGHT: u32 = 4;

/// Permits a file of `size` takes from a budget of `budget` permits: one for a
/// small file, `LARGE_FILE_WEIGHT` (at most the whole budget) for a large one.
pub(super) fn weight(size: u64, budget: usize) -> u32 {
    if size < LARGE_FILE {
        1
    } else {
        LARGE_FILE_WEIGHT.min(u32::try_from(budget).unwrap_or(u32::MAX))
    }
}

/// Runs `job` while holding `weight` permits of `budget`. The callers' local
/// semaphores are never closed, so acquiring cannot fail.
pub(super) async fn run_weighted<T>(
    budget: &Semaphore,
    weight: u32,
    job: impl Future<Output = T>,
) -> T {
    let _permit = budget.acquire_many(weight).await.ok();
    job.await
}

/// Longest file name the common file systems accept, in bytes.
const NAME_MAX: usize = 255;

/// Wraps an I/O failure on the local source `path`.
pub(super) fn read_err(path: &Path) -> impl Fn(std::io::Error) -> CliError {
    |source| CliError::ReadFile {
        path: path.display().to_string(),
        source,
    }
}

pub(super) async fn put<C: Codec>(
    client: &Client<C>,
    src: &Path,
    dst: &str,
    recursive: bool,
) -> Result<(), CliError> {
    let src_metadata = fs::metadata(src).map_err(read_err(src))?;

    if src_metadata.is_dir() {
        if !recursive {
            return Err(CliError::DirectoryRecursiveRequired {
                path: src.display().to_string(),
            });
        }

        let dst_root = dir_root(dst)?;
        refuse_destination_inside(src, &dst_root)?;

        outln!(
            "Recursive upload {} -> {}",
            show_path(src),
            show_url(dst_root.as_str())
        )
        .await?;
        upload_dir_recursive(client, src, &dst_root).await?;
    } else {
        let dst_url = to_url(dst)?;

        let shown = show_path(src);
        outln!("Upload {shown} -> {}", show_url(&dst_url)).await?;
        let file = tokio::fs::File::open(src).await.map_err(read_err(src))?;
        put_file(client, file, &dst_url, shown).await?;
    }

    Ok(())
}

/// The chunks of `file`, read to its end. A regular file that ends short of
/// `expected` bytes and is really shorter now is an error, not a clean end, so
/// a file truncated during the upload commits nothing. A file that grows is
/// read in full, and so is one whose size never matches its content (`/proc`,
/// sysfs).
async fn file_chunks(
    file: tokio::fs::File,
    expected: Option<u64>,
    label: String,
) -> BoxStream<'static, crate::Result<Bytes>> {
    // A second handle to the same file, to see its size at the end.
    let probe = match expected {
        Some(_) => file.try_clone().await.ok(),
        None => None,
    };
    let chunks = ReaderStream::with_capacity(file, FILE_BUF);
    // The stream ends after an error, as it does at the end of the file.
    futures::stream::try_unfold(
        (chunks, 0u64, probe, label),
        move |(mut chunks, count, probe, label)| async move {
            if let Some(chunk) = chunks
                .next()
                .await
                .transpose()
                .map_err(StorageError::from)?
            {
                let count = count + chunk.len() as u64;
                return Ok(Some((chunk, (chunks, count, probe, label))));
            }
            let short = match (expected, &probe) {
                (Some(size), probe) if count < size => match probe {
                    Some(probe) => probe.metadata().await.map_or(true, |m| m.len() < size),
                    None => true,
                },
                _ => false,
            };
            if short {
                let e = std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("{label} shrank during the upload"),
                );
                return Err(StorageError::from(e));
            }
            Ok(None)
        },
    )
    .boxed()
}

/// Canonicalizes `path`; the part that does not exist yet is appended as is.
fn canonicalize_lenient(path: &Path) -> std::io::Result<PathBuf> {
    let mut missing = Vec::new();
    let mut existing = path;
    loop {
        match fs::canonicalize(existing) {
            Ok(mut found) => {
                found.extend(missing.iter().rev());
                return Ok(found);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let (Some(name), Some(parent)) = (existing.file_name(), existing.parent()) else {
                    return Err(e);
                };
                missing.push(name);
                existing = parent;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Refuses a `file://` destination that is the source directory or inside it:
/// the walk would pick up the copies and staging files the upload writes.
/// Another mount of the same directory is not seen.
fn refuse_destination_inside(src: &Path, dst_root: &url::Url) -> Result<(), CliError> {
    let Ok(dst) = dst_root.to_file_path() else {
        return Ok(());
    };
    let src = fs::canonicalize(src).map_err(read_err(src))?;
    let dst = canonicalize_lenient(&dst).map_err(read_err(&dst))?;
    if dst.starts_with(&src) {
        return Err(CliError::UnsafePath {
            path: dst.display().to_string(),
            reason: "destination is inside the source directory",
        });
    }
    Ok(())
}

/// Streams one local file to `dst_url`, so memory use does not grow with the
/// file size. `label` is the path as shown in messages.
async fn put_file<C: Codec>(
    client: &Client<C>,
    file: tokio::fs::File,
    dst_url: &str,
    label: String,
) -> Result<(), CliError> {
    let meta = file.metadata().await.ok();
    // A `file://` destination keeps the source's permission bits, as a copy does.
    #[cfg(unix)]
    let source_mode = {
        use std::os::unix::fs::PermissionsExt;
        meta.as_ref().map(|m| m.permissions().mode() & 0o777)
    };
    #[cfg(not(unix))]
    let source_mode = None;
    let size = meta
        .as_ref()
        .filter(|m| m.is_file())
        .map(std::fs::Metadata::len);
    put_opened(client, file, dst_url, label, size, source_mode).await
}

/// [`put_file`] for a file whose mode and size are known already. `size` is
/// that of a regular file, and `None` for anything else: it is the length the
/// file is expected to have, and the size hint of the upload.
async fn put_opened<C: Codec>(
    client: &Client<C>,
    file: tokio::fs::File,
    dst_url: &str,
    label: String,
    size: Option<u64>,
    source_mode: Option<u32>,
) -> Result<(), CliError> {
    let chunks = file_chunks(file, size, label).await;
    // A new `file://` destination takes the source's permission bits (less the
    // umask), as a copy does, so uploading a private file does not create a
    // world-readable one.
    let opts = UploadOptions {
        source_mode,
        size_hint: size,
        ..UploadOptions::default()
    };
    client
        .put_stream_inner(dst_url, chunks, &CallerContext::new(), &opts)
        .await?;
    Ok(())
}

/// Decides the modes of the download temp file: the mode it is created with
/// and the mode it gets just before it replaces the destination.
///
/// `existing` is the file being replaced. The mode of a file we own is kept
/// for the final file; anything else is a new file: `0o666 & !umask`. The temp
/// file is always created private (0600) when the umask is known, so a
/// partial plaintext is never readable by others ([`crate::fsmode::modes`]).
#[cfg(unix)]
fn staging_modes(existing: Option<&fs::Metadata>, dst: &Path) -> (Option<u32>, Option<u32>) {
    use std::os::unix::fs::MetadataExt;
    crate::fsmode::modes(
        existing.map(|m| (m.mode(), m.uid())),
        rustix::process::geteuid().as_raw(),
        None,
        false,
        || crate::fsmode::umask_near(dst),
    )
}

#[cfg(not(unix))]
const fn staging_modes(_: Option<&fs::Metadata>, _: &Path) -> (Option<u32>, Option<u32>) {
    (None, None)
}

/// Name of the download temp file for `name`: `<name>.osc-tmp-<suffix>`, with
/// the name part cut (on a character boundary) so the whole stays within
/// `NAME_MAX` bytes.
#[must_use]
pub(super) fn temp_file_name(name: &std::ffi::OsStr, suffix: &str) -> std::ffi::OsString {
    let tail = format!(".osc-tmp-{suffix}");
    let mut name = name.to_string_lossy().into_owned();
    let room = NAME_MAX.saturating_sub(tail.len());
    if name.len() > room {
        name.truncate(name.floor_char_boundary(room));
    }
    name.push_str(&tail);
    name.into()
}

/// Creates the download temp file exclusively. With `mode` (Unix only) it is
/// created with at most those bits (`0600`), so a partial download is never
/// readable by others, not even before the data is written. The file and its
/// cleanup guard are made together, so a dropped future cannot leave the file
/// behind (see [`open_target`], which runs this on the blocking pool).
fn create_temp_file(path: &Path, mode: Option<u32>) -> std::io::Result<(fs::File, RemoveOnDrop)> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    if let Some(mode) = mode {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode & 0o777);
    }
    #[cfg(not(unix))]
    let _ = mode;
    let file = opts.open(path)?;
    Ok((file, RemoveOnDrop::new(path.to_path_buf())))
}

/// Where a download is written.
struct Target {
    file: tokio::fs::File,
    /// The final path: the destination, with a symlink followed.
    dst: PathBuf,
    /// The temp file and the mode it gets before it replaces `dst`. `None`
    /// when `dst` is written through.
    staged: Option<(RemoveOnDrop, Option<u32>)>,
}

/// Opens the target of a download to `dst` in one blocking task: it looks at
/// `dst`, decides how to write it and creates the file.
///
/// Only a regular file (or absent path) can be replaced atomically; it gets a
/// temp file next to it. A FIFO, device or `/dev/fd/N` is written through. A
/// symlink is followed, so the temp file and the rename target are the link's
/// target.
async fn open_target(dst: &Path) -> std::io::Result<Target> {
    let dst = dst.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let meta = fs::metadata(&dst).ok();
        let direct = meta.as_ref().is_some_and(|m| !m.is_file());
        let dst = if meta.is_some() {
            fs::canonicalize(&dst)?
        } else {
            dst
        };
        if direct {
            let file = fs::File::create(&dst)?;
            return Ok(Target {
                file: tokio::fs::File::from_std(file),
                dst,
                staged: None,
            });
        }
        let name = dst
            .file_name()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "no file name"))?;
        let mut suffix = [0u8; 8];
        aws_lc_rs::rand::fill(&mut suffix)
            .map_err(|_| std::io::Error::other("random number generator failed"))?;
        let tmp = dst.with_file_name(temp_file_name(name, &crate::hex::encode(&suffix)));

        // The temp file starts private (0600) and gets its final mode just
        // before the rename.
        let (create_mode, final_mode) = staging_modes(meta.as_ref(), &dst);
        let (file, guard) = create_temp_file(&tmp, create_mode)?;
        Ok(Target {
            file: tokio::fs::File::from_std(file),
            dst,
            staged: Some((guard, final_mode)),
        })
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Downloads to a temporary file next to `dst` and renames it into place only
/// after the stream ended cleanly, so a failed or tampered download never
/// leaves a partial `dst`.
pub(super) async fn get<C: Codec>(
    client: &Client<C>,
    src: &str,
    dst: &Path,
) -> Result<(), CliError> {
    let src_url = to_url(src)?;

    outln!("Download {} -> {}", show_url(&src_url), show_path(dst)).await?;

    let mut stream = client.get_stream(&src_url).await?;
    download(&mut stream, dst).await
}

/// Writes `stream` to `dst` as [`get`] describes. Not generic: only the stream
/// depends on the codec.
async fn download(stream: &mut ByteStream, dst: &Path) -> Result<(), CliError> {
    // Names the destination as the user gave it, also when it is a symlink.
    let write_err = |source| CliError::WriteFile {
        path: dst.display().to_string(),
        source,
    };

    let target = open_target(dst).await.map_err(write_err)?;
    let mut out = BufWriter::with_capacity(FILE_BUF, target.file);
    write_stream(stream, &mut out, write_err).await?;
    let Some((mut guard, mode)) = target.staged else {
        return Ok(());
    };
    async {
        // The mode before the sync, so that the sync covers it too.
        #[cfg(unix)]
        if let Some(mode) = mode {
            use std::os::unix::fs::PermissionsExt;
            out.get_ref()
                .set_permissions(fs::Permissions::from_mode(mode))
                .await?;
        }
        #[cfg(not(unix))]
        let _ = mode;
        out.get_ref().sync_all().await?;
        drop(out);
        tokio::fs::rename(guard.path(), &target.dst).await?;
        sync_parent(target.dst).await.map_err(|(e, _)| e)
    }
    .await
    .map_err(write_err)?;
    guard.disarm();
    Ok(())
}

/// Stream an object to standard output, or to FILE exactly like `get`.
pub(super) async fn get_stream<C: Codec>(
    client: &Client<C>,
    src: &str,
    dst: Option<&Path>,
) -> Result<(), CliError> {
    if let Some(dst) = dst {
        return get(client, src, dst).await;
    }
    let src_url = to_url(src)?;

    // Standard output carries the object bytes only.
    errln!("Streaming {}", show_url(&src_url));

    let mut stream = client.get_stream(&src_url).await?;
    let mut out = BufWriter::with_capacity(FILE_BUF, tokio::io::stdout());
    write_stream(&mut stream, &mut out, CliError::Output).await
}

/// Writes every chunk of `stream` to `out` and flushes it; `err` wraps a write
/// failure. A stream error (a failed or tampered read) is returned as is.
async fn write_stream<W: AsyncWrite + Unpin>(
    stream: &mut (impl Stream<Item = crate::Result<Bytes>> + Unpin),
    out: &mut BufWriter<W>,
    err: impl Fn(std::io::Error) -> CliError,
) -> Result<(), CliError> {
    while let Some(chunk) = stream.next().await {
        out.write_all(&chunk?).await.map_err(&err)?;
    }
    out.flush().await.map_err(err)?;
    Ok(())
}

/// Recursively upload the contents of `src_dir` to the destination prefix.
async fn upload_dir_recursive<C: Codec>(
    client: &Client<C>,
    src_dir: &Path,
    dst_root: &url::Url,
) -> Result<(), CliError> {
    let root = src_dir.to_path_buf();
    let tree = tokio::task::spawn_blocking(move || SourceTree::open_root(&root))
        .await
        .map_err(CliError::Task)??;
    let tree = Arc::new(tree);

    // The walk runs ahead of the uploads by at most the channel's capacity, so
    // memory does not grow with the number of files. When this function stops
    // early the receiver is dropped, the next send fails and the walk ends.
    let (tx, mut rx) = tokio::sync::mpsc::channel(2 * FILES_IN_FLIGHT);
    let producer = Arc::clone(&tree);
    drop(tokio::task::spawn_blocking(move || {
        let walked = producer.walk(&mut |_| {}, &mut |file| match tx.blocking_send(Ok(file)) {
            Ok(()) => ControlFlow::Continue(()),
            Err(_) => ControlFlow::Break(()),
        });
        if let Err(e) = walked {
            let _ = tx.blocking_send(Err(e));
        }
    }));
    let files = futures::stream::poll_fn(move |cx| rx.poll_recv(cx));
    let tree = &tree;

    // Files in flight at once, and the budget that large files draw on. A file
    // of at least one part buffers several parts while it uploads, so it takes
    // `LARGE_FILE_WEIGHT` of the `FILES_IN_FLIGHT` permits and only a couple of
    // them run together, which bounds memory to a few part buffers.
    let budget = Semaphore::new(FILES_IN_FLIGHT);

    // `try_collect` stops at the first failure: no further file is started and
    // the uploads still running are dropped, which aborts them. `main` then
    // waits for those aborts to finish.
    files
        .map(|file| {
            let budget = &budget;
            async move {
                let file = file?;
                let dst_url = destination_url(dst_root, &file.rel)?;
                let shown = show_path(&tree.display_path(&file));

                outln!("Upload {shown} -> {}", show_url(&dst_url)).await?;
                // Each open walks the directory chain from the root: on a slow
                // file system that must not stall the uploads in flight.
                let opener = Arc::clone(tree);
                let local = tokio::task::spawn_blocking(move || opener.open(&file))
                    .await
                    .map_err(CliError::Task)??;
                let size = local.size;
                let source = tokio::fs::File::from_std(local.file);
                // A regular file's mode is copied as it is on a `file://` destination.
                let mode = cfg!(unix).then_some(local.mode);
                run_weighted(
                    budget,
                    weight(size, FILES_IN_FLIGHT),
                    put_opened(client, source, &dst_url, shown, Some(size), mode),
                )
                .await
            }
        })
        .buffer_unordered(FILES_IN_FLIGHT)
        .try_collect::<()>()
        .await
}

#[cfg(test)]
mod tests;
