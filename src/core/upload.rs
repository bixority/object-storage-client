//! Streaming uploads: one `put` for small input, bounded multipart otherwise.

use crate::backend::Backend;
use crate::codec::InputStream;
use crate::error::{Error, Result};
use bytes::Bytes;
use futures::{Stream, StreamExt, stream};
use object_store::{
    Attributes, MultipartUpload, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions,
    PutOptions, PutPayload, PutPayloadMut, PutResult, UpdateVersion, UploadPart, WriteMultipart,
    path::Path as ObjectPath,
};
use std::borrow::Cow;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;
use tokio::sync::Notify;

/// Tuning for [`upload_stream`].
#[derive(Clone)]
pub struct UploadOptions {
    /// Bytes buffered before switching to multipart; also the part size.
    pub part_size: usize,
    /// Maximum part uploads in flight; fewer when parts are so large that
    /// more would exceed the memory budget (32 MiB).
    pub max_concurrency: usize,
    /// The permission bits of the local file a copy or move reads from. A new
    /// `file://` destination takes them (less the umask) instead of
    /// `0o666 & !umask`, so a streamed copy keeps a private file private.
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only the Unix file writer reads it")
    )]
    pub source_mode: Option<u32>,
    /// The local file a copy or move reads from, if any. Its permission bits
    /// are used as `source_mode` when that is `None`; they are read on a
    /// blocking thread, and only for a `file://` destination.
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only the Unix file writer reads it")
    )]
    pub source_path: Option<std::path::PathBuf>,
    /// The upload is a move. A `file://` destination then takes the source's
    /// bits even over a file you own, as a rename would keep them.
    pub move_source: bool,
    /// The expected size of the input in bytes, if known. Providers allow at
    /// most 10,000 parts per upload, so a large input gets parts of about
    /// `size / 9000` (never below `part_size`) instead of failing past
    /// 10,000 * `part_size` (78 GiB by default). It is a hint, not a limit:
    /// input that turns out larger still uploads while the part count allows.
    pub size_hint: Option<u64>,
    /// Commit only if the object at the destination still has this version:
    /// the store is asked again immediately before the final write (the single
    /// `put`, the multipart completion or the `file://` rename), and a single
    /// `put` is also made conditional where the store supports it. A changed
    /// or vanished object aborts the upload with [`Error::Changed`].
    pub if_unchanged: Option<UpdateVersion>,
    /// Content attributes (type, encoding, cache control, metadata) stored
    /// with the object. A `file://` destination ignores them. Empty by
    /// default.
    pub attributes: Attributes,
    /// The most a backend without multipart upload may buffer for its single
    /// `put`. Larger input fails with [`Error::InvalidInput`] before any
    /// request. Tests lower it.
    pub max_single_put: usize,
    /// The memory budget for parts in flight; see [`UPLOAD_BUDGET`]. Tests lower it.
    pub byte_budget: usize,
}

/// The default of [`UploadOptions::max_single_put`] (1 GiB). `object_store`'s
/// HTTP store cannot stream a body, so the buffer can only be bounded.
const MAX_SINGLE_PUT: usize = 1 << 30;

/// Part bytes a multipart upload keeps in memory, in flight or filling, apart
/// from the one part being filled. Uploads in 8 MiB parts keep four parts in
/// flight; larger parts (a big `size_hint`) get fewer, down to one.
const UPLOAD_BUDGET: usize = 32 * 1024 * 1024;

/// The largest object the providers store (5 TiB). A larger hint is a
/// claim by the source, not a fact, and must not inflate the part size.
pub const MAX_OBJECT_SIZE: u64 = 5 << 40;

impl Default for UploadOptions {
    fn default() -> Self {
        Self {
            part_size: 8 * 1024 * 1024,
            max_concurrency: 4,
            source_mode: None,
            source_path: None,
            move_source: false,
            size_hint: None,
            if_unchanged: None,
            attributes: Attributes::new(),
            max_single_put: MAX_SINGLE_PUT,
            byte_budget: UPLOAD_BUDGET,
        }
    }
}

impl UploadOptions {
    /// The part size to use: `part_size`, or for a large `size_hint` the
    /// smallest size that keeps the input within 9000 parts, which leaves a
    /// 1% margin for the growth of re-encryption (about 28 bytes per 64 KiB)
    /// and a hint that is slightly off.
    fn effective_part_size(&self) -> usize {
        let Some(size) = self.size_hint else {
            return self.part_size;
        };
        let wanted = (u128::from(size.min(MAX_OBJECT_SIZE)) * 101).div_ceil(100 * 9000);
        usize::try_from(wanted).map_or(usize::MAX, |n| n.max(self.part_size))
    }

    /// The attributes to send to `backend`. `LocalFileSystem` rejects
    /// attributes, so a `file://` destination never sees them, whichever write
    /// path it takes.
    fn attributes_for(&self, backend: &dyn Backend) -> Cow<'_, Attributes> {
        if backend.scheme() == "file" {
            Cow::Owned(Attributes::new())
        } else {
            Cow::Borrowed(&self.attributes)
        }
    }

    /// How many parts of `part_size` bytes may be in flight: `max_concurrency`,
    /// reduced so that they fit the memory budget (at least one).
    fn parallelism(&self, part_size: usize) -> usize {
        (self.byte_budget / part_size.max(1)).clamp(1, self.max_concurrency.max(1))
    }

    /// Options for a copy or move of `size` bytes whose source is `path` on
    /// `backend`.
    pub(crate) fn copying_from(backend: &dyn Backend, path: &ObjectPath, size: u64) -> Self {
        Self {
            source_path: backend.local_path(path).ok().flatten(),
            size_hint: Some(size),
            ..Self::default()
        }
    }
}

/// The check made right before an upload commits; see
/// [`UploadOptions::if_unchanged`].
#[derive(Debug, Clone)]
struct Guard {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    expect: UpdateVersion,
}

impl Guard {
    fn new(backend: &dyn Backend, path: &ObjectPath, opts: &UploadOptions) -> Option<Self> {
        Some(Self {
            store: Arc::clone(backend.store()),
            path: path.clone(),
            expect: opts.if_unchanged.clone()?,
        })
    }

    /// Fails with a `Precondition` error unless the object is still the
    /// expected one. Only the identifiers the store reports are compared.
    async fn verify(&self) -> object_store::Result<()> {
        let changed = || object_store::Error::Precondition {
            path: self.path.to_string(),
            source: "the object changed during the update".into(),
        };
        let meta = match self.store.head(&self.path).await {
            Ok(meta) => meta,
            Err(object_store::Error::NotFound { .. }) => return Err(changed()),
            Err(e) => return Err(e),
        };
        let differs = |want: &Option<String>, got: &Option<String>| want.is_some() && want != got;
        if differs(&self.expect.e_tag, &meta.e_tag) || differs(&self.expect.version, &meta.version)
        {
            return Err(changed());
        }
        Ok(())
    }
}

/// With a guard (`guarded`), a `Precondition` failure is the dedicated
/// [`Error::Changed`].
fn changed_or(guarded: bool, e: object_store::Error) -> Error {
    match e {
        object_store::Error::Precondition { .. } if guarded => Error::Changed,
        e => e.into(),
    }
}

/// Stores `data` at `path`. A `file://` destination goes through the
/// private-staging local writer. Data of at least one part (8 MiB) goes to a
/// backend with multipart support as a multipart upload, like `put_stream`
/// input, so it is neither refused for its size nor bound to one request's
/// timeout; everything else is one `put`.
pub async fn put_bytes(backend: &dyn Backend, path: &ObjectPath, data: Bytes) -> Result<()> {
    if let Some(dest) = backend.local_path(path)? {
        let chunk: Result<Bytes> = Ok(data);
        return local::write(
            dest,
            stream::iter([chunk]).boxed(),
            &UploadOptions::default(),
            None,
        )
        .await;
    }
    let defaults = UploadOptions::default();
    if backend.supports_multipart() && data.len() >= defaults.part_size {
        let opts = UploadOptions {
            size_hint: Some(data.len() as u64),
            ..defaults
        };
        let chunk: Result<Bytes> = Ok(data);
        return upload_stream(backend, path, stream::iter([chunk]).boxed(), &opts).await;
    }
    backend.store().put(path, data.into()).await?;
    Ok(())
}

/// Spawns `abort()` on the wrapped upload if dropped before it completed or
/// was aborted, including mid-`finish`. While armed it holds a
/// [`PendingAbort`], so [`drain_pending_aborts`] also waits for an upload whose
/// cancellation has not been processed yet; the token moves into the abort task.
#[derive(Debug)]
struct AbortOnDrop {
    /// The upload and the token that counts it, until it completed or was
    /// aborted.
    armed: Option<(Box<dyn MultipartUpload>, PendingAbort)>,
    guard: Option<Guard>,
}

impl AbortOnDrop {
    fn new(upload: Box<dyn MultipartUpload>, guard: Option<Guard>) -> Self {
        Self {
            armed: Some((upload, PendingAbort::new())),
            guard,
        }
    }

    fn inner(&mut self) -> object_store::Result<&mut Box<dyn MultipartUpload>> {
        self.armed
            .as_mut()
            .map(|(upload, _)| upload)
            .ok_or_else(|| object_store::Error::Generic {
                store: "upload",
                source: "multipart upload already finished".into(),
            })
    }
}

#[async_trait::async_trait]
impl MultipartUpload for AbortOnDrop {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        match self.inner() {
            Ok(upload) => upload.put_part(data),
            Err(e) => Box::pin(async { Err(e) }),
        }
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if let Some(guard) = &self.guard {
            guard.verify().await?;
        }
        let result = self.inner()?.complete().await?;
        self.armed = None;
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        let result = self.inner()?.abort().await;
        self.armed = None;
        result
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some((mut upload, pending)) = self.armed.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                let _ = upload.abort().await;
                drop(pending);
            });
        }
    }
}

/// How many multipart uploads are armed (will be aborted if dropped) or have an
/// abort task still alive.
static PENDING_ABORTS: AtomicUsize = AtomicUsize::new(0);
/// Notified whenever a [`PendingAbort`] is dropped.
static ABORT_DONE: Notify = Notify::const_new();

/// Counts one upload or abort task in [`PENDING_ABORTS`] for as long as it
/// lives, so a cancelled or panicked task is uncounted too.
#[derive(Debug)]
struct PendingAbort;

impl PendingAbort {
    fn new() -> Self {
        PENDING_ABORTS.fetch_add(1, SeqCst);
        Self
    }
}

impl Drop for PendingAbort {
    fn drop(&mut self) {
        PENDING_ABORTS.fetch_sub(1, SeqCst);
        ABORT_DONE.notify_waiters();
    }
}

/// Waits, for at most `timeout`, for multipart uploads still in flight and for
/// the aborts of uploads that were dropped mid-way (cancelled commands) to
/// finish, so a pending multipart upload or a staging file is not left behind
/// when the process exits right after. An upload that is still running delays
/// the return by up to `timeout`.
#[cfg_attr(not(any(feature = "cli", feature = "python")), allow(dead_code))]
#[doc(hidden)]
pub async fn drain_pending_aborts(timeout: Duration) {
    let drained = async {
        loop {
            let mut done = pin!(ABORT_DONE.notified());
            // Registered before the check, so a drop in between is not missed.
            done.as_mut().enable();
            if PENDING_ABORTS.load(SeqCst) == 0 {
                return;
            }
            done.await;
        }
    };
    let _ = tokio::time::timeout(timeout, drained).await;
}

/// Chunks below this size are copied into the writer's own buffer instead of
/// being queued as separate segments, so many tiny chunks cannot pin memory.
const COALESCE_BELOW: usize = 64 * 1024;

/// Queues `bytes`, waiting for capacity first. Small chunks are coalesced by
/// the writer; larger ones are handed over zero-copy in slices of `part_size`.
async fn write(
    writer: &mut WriteMultipart,
    mut bytes: Bytes,
    part_size: usize,
    parallel: usize,
) -> Result<()> {
    if bytes.len() < COALESCE_BELOW {
        writer.wait_for_capacity(parallel).await?;
        writer.write(&bytes);
        return Ok(());
    }
    while !bytes.is_empty() {
        let n = bytes.len().min(part_size);
        writer.wait_for_capacity(parallel).await?;
        writer.put(bytes.split_to(n));
    }
    Ok(())
}

/// Uploads `data` to `path`, committing only if the input ends cleanly.
///
/// Input shorter than one part is stored with a single `put`. So is any input
/// for a backend without multipart support, which buffers it all and refuses
/// more than [`UploadOptions::max_single_put`].
///
/// # Errors
///
/// [`Error::InvalidInput`] when a backend without multipart support is given
/// more than the cap, before anything is sent.
pub async fn upload_stream(
    backend: &dyn Backend,
    path: &ObjectPath,
    mut data: InputStream<'_>,
    opts: &UploadOptions,
) -> Result<()> {
    if let Some(dest) = backend.local_path(path)? {
        let guard = Guard::new(backend, path, opts);
        return local::write(dest, data, opts, guard.as_ref()).await;
    }
    let store = backend.store();
    let multipart = backend.supports_multipart();
    let part_size = opts.effective_part_size();
    let too_big = || {
        Error::InvalidInput(format!(
            "uploads to {} are buffered in memory and limited to {} bytes",
            backend.scheme(),
            opts.max_single_put
        ))
    };
    // The hint comes from the source, but a source that says it is too big is
    // refused before any of it is read.
    if !multipart
        && opts
            .size_hint
            .is_some_and(|size| size > opts.max_single_put as u64)
    {
        return Err(too_big());
    }
    // Nothing is sized by the hint: memory is allocated as data arrives. Small
    // chunks are copied into blocks of their own, so they cannot pin the
    // chunks they came in; large ones are kept as they are.
    let mut payload = PutPayloadMut::new().with_block_size(COALESCE_BELOW);

    while let Some(chunk) = data.next().await {
        let chunk = chunk?;
        if !multipart && payload.content_length().saturating_add(chunk.len()) > opts.max_single_put
        {
            return Err(too_big());
        }
        if chunk.len() < COALESCE_BELOW {
            payload.extend_from_slice(&chunk);
        } else {
            payload.push(chunk);
        }
        if multipart && payload.content_length() >= part_size {
            let head = stream::iter(payload.freeze())
                .map(Ok::<Bytes, Error>)
                .chain(data);
            return upload_multipart(backend, path, head, opts).await;
        }
    }

    single_put(
        store.as_ref(),
        path,
        payload.freeze(),
        opts.attributes_for(backend),
        Guard::new(backend, path, opts).as_ref(),
    )
    .await
}

/// The single `put` of an upload, with `attributes` cloned only at the put. With a
/// guard it is verified first, then conditional on the version where the store
/// supports that. A store that does not (or reports no e-tag to match) gets an
/// unconditional put, the check before it being all there is.
async fn single_put(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    payload: PutPayload,
    attributes: Cow<'_, Attributes>,
    guard: Option<&Guard>,
) -> Result<()> {
    if let Some(guard) = guard {
        guard.verify().await.map_err(|e| changed_or(true, e))?;
        if guard.expect.e_tag.is_some() {
            let opts = PutOptions {
                mode: PutMode::Update(guard.expect.clone()),
                attributes: attributes.clone().into_owned(),
                ..PutOptions::default()
            };
            match store.put_opts(path, payload.clone(), opts).await {
                Err(object_store::Error::NotImplemented { .. }) => {}
                result => return result.map(drop).map_err(|e| changed_or(true, e)),
            }
        }
    }
    let opts = PutOptions {
        attributes: attributes.into_owned(),
        ..PutOptions::default()
    };
    store.put_opts(path, payload, opts).await?;
    Ok(())
}

/// Continues an upload as a multipart upload with `data`, which starts with
/// what was read so far.
async fn upload_multipart(
    backend: &dyn Backend,
    path: &ObjectPath,
    mut data: impl Stream<Item = Result<Bytes>> + Unpin,
    opts: &UploadOptions,
) -> Result<()> {
    let part_size = opts.effective_part_size();
    let multipart = PutMultipartOptions {
        attributes: opts.attributes_for(backend).into_owned(),
        ..PutMultipartOptions::default()
    };
    let upload = backend.store().put_multipart_opts(path, multipart).await?;
    let guard = Guard::new(backend, path, opts);
    let guarded = guard.is_some();
    let mut writer =
        WriteMultipart::new_with_chunk_size(Box::new(AbortOnDrop::new(upload, guard)), part_size);

    let parallel = opts.parallelism(part_size);
    let fed = async {
        while let Some(chunk) = data.next().await {
            write(&mut writer, chunk?, part_size, parallel).await?;
        }
        // `finish` queues the last, partial part without waiting, so make
        // room for it first: no more than `parallel` parts ever run.
        writer.wait_for_capacity(parallel).await?;
        Ok::<(), Error>(())
    }
    .await;
    if let Err(e) = fed {
        let _ = writer.abort().await;
        return Err(e);
    }
    // `finish` consumes the writer and itself awaits `abort()` on any
    // failure (part or `complete`) before returning the error, so no upload
    // is left to the drop guard.
    writer.finish().await.map_err(|e| changed_or(guarded, e))?;
    Ok(())
}

/// Destinations whose next `file://` sync fails, for tests.
#[cfg(all(test, unix))]
pub static SYNC_FAULTS: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// Writes to `file://` destinations. `object_store`'s local `put` creates its
/// staging file with the umask default mode and so exposes the data, and
/// replaces a private destination with a world-readable file. Here the staging
/// file is private until it is complete.
mod local {
    use super::{Bytes, Guard, InputStream, Result, UploadOptions};
    #[cfg(unix)]
    use crate::error::Error;
    #[cfg(unix)]
    use crate::fsmode::{self, RemoveOnDrop};
    #[cfg(unix)]
    use futures::StreamExt;
    #[cfg(unix)]
    use std::io;
    #[cfg(unix)]
    use std::path::Path;
    use std::path::PathBuf;

    #[cfg(unix)]
    fn io_err(e: &io::Error, what: &str, path: &Path) -> Error {
        Error::Io(io::Error::new(
            e.kind(),
            format!("Unable to {what} {}: {e}", path.display()),
        ))
    }

    /// Creates `{dest}#{n}` exclusively (the name `object_store`'s own staging
    /// files use, which its listings skip), with the parent directories.
    #[cfg(unix)]
    fn create_staging(
        dest: &Path,
        create_mode: Option<u32>,
    ) -> Result<(std::fs::File, RemoveOnDrop)> {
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
    #[cfg(unix)]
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
    #[cfg(unix)]
    fn write_chunks(mut file: &std::fs::File, mut chunks: Vec<Bytes>) -> io::Result<Vec<Bytes>> {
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
    #[cfg(unix)]
    async fn fill(
        file: std::fs::File,
        data: InputStream<'_>,
        staged: &Path,
    ) -> Result<std::fs::File> {
        const WHAT: &str = "Local write";
        /// Chunks per batch: the most one `writev` takes.
        const BATCH: usize = 1024;
        let mut data = data.fuse();
        let file = std::sync::Arc::new(file);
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
            let file = std::sync::Arc::clone(&file);
            writing = Some(tokio::task::spawn_blocking(move || {
                write_chunks(&file, batch)
            }));
        }
        std::sync::Arc::into_inner(file)
            .ok_or_else(|| Error::Generic(format!("{WHAT}: the file is still in use")))
    }

    /// Applies the final mode, syncs and commits a filled staging file.
    #[cfg(unix)]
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
        let fault = super::SYNC_FAULTS
            .lock()
            .is_ok_and(|set| set.contains(&dest));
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
    #[cfg(unix)]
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
    pub(super) static COPY_RANGE_BYTES: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    #[cfg(all(test, any(target_os = "linux", target_os = "android")))]
    pub(super) static COPY_RANGE_FAULTS: std::sync::Mutex<Vec<PathBuf>> =
        std::sync::Mutex::new(Vec::new());

    #[cfg(any(target_os = "linux", target_os = "android"))]
    struct CancelCopy(std::sync::Arc<std::sync::atomic::AtomicBool>);

    #[cfg(any(target_os = "linux", target_os = "android"))]
    impl Drop for CancelCopy {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Copies a file range through the same private staging and durable commit
    /// as `write`. Returns `false` before changing the destination when the
    /// kernel or filesystem cannot service `copy_file_range`.
    #[cfg(unix)]
    #[cfg_attr(
        not(any(target_os = "linux", target_os = "android")),
        expect(clippy::unused_async)
    )]
    pub(super) async fn copy_file(
        source: &std::fs::File,
        dest: &Path,
        start: u64,
        len: u64,
        opts: &UploadOptions,
        guard: Option<&Guard>,
    ) -> Result<bool> {
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        {
            let _ = (source, dest, start, len, opts, guard);
            return Ok(false);
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            use std::sync::Arc;
            use std::sync::atomic::{AtomicBool, Ordering};

            let source = source
                .try_clone()
                .map_err(|e| io_err(&e, "copy to", dest))?;
            let cancel = Arc::new(AtomicBool::new(false));
            let _cancel_guard = CancelCopy(Arc::clone(&cancel));
            let stopped = Arc::clone(&cancel);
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
                let (mut input, mut output, mut left) = (start, 0_u64, len);
                while left > 0 {
                    if stopped.load(Ordering::Relaxed) {
                        return Ok(None);
                    }
                    let want = usize::try_from(left.min(64 << 20)).unwrap_or(usize::MAX);
                    match rustix::fs::copy_file_range(
                        &source,
                        Some(&mut input),
                        &file,
                        Some(&mut output),
                        want,
                    ) {
                        // Some kernels answer 0 for a file they cannot copy (`std::io::copy`
                        // works around the same). A source that really is shorter fails
                        // in the streaming copy.
                        Ok(0) if output == 0 => return Ok(None),
                        Ok(0) => {
                            return Err(io_err(
                                &io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "the source was shortened during the copy",
                                ),
                                "read",
                                &dest,
                            ));
                        }
                        Ok(n) => {
                            left -= n as u64;
                            #[cfg(test)]
                            COPY_RANGE_BYTES.fetch_add(n as u64, Ordering::Relaxed);
                        }
                        Err(rustix::io::Errno::INTR) => {}
                        Err(e) => {
                            let error = io::Error::from(e);
                            if output == 0
                                && matches!(
                                    error.kind(),
                                    io::ErrorKind::Unsupported
                                        | io::ErrorKind::InvalidInput
                                        | io::ErrorKind::CrossesDevices
                                        | io::ErrorKind::PermissionDenied
                                )
                            {
                                return Ok(None);
                            }
                            return Err(io_err(&error, "copy to", &dest));
                        }
                    }
                }
                Ok(Some((file, staging, last, dest)))
            })
            .await??;
            let Some((file, staging, last, dest)) = copied else {
                return Ok(false);
            };
            finish(file, last, dest, staging, guard).await?;
            Ok(true)
        }
    }

    #[cfg(not(unix))]
    #[expect(clippy::unused_async, reason = "same signature as the Unix writer")]
    pub(super) async fn write(
        _dest: PathBuf,
        _data: InputStream<'_>,
        _opts: &UploadOptions,
        _guard: Option<&Guard>,
    ) -> Result<()> {
        unreachable!("only Unix backends have a local path")
    }
}

#[cfg(unix)]
pub async fn copy_local_file(
    source: &std::fs::File,
    dest: &std::path::Path,
    start: u64,
    len: u64,
    opts: &UploadOptions,
) -> Result<bool> {
    local::copy_file(source, dest, start, len, opts, None).await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
