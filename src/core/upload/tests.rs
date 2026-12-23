use super::*;
use crate::backend::TestBackend;
use crate::codec::ByteStream;
use crate::error::Error;
use async_trait::async_trait;
use futures::stream;
use object_store::memory::InMemory;
use object_store::{PutMultipartOptions, PutOptions};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Default)]
struct Counters {
    put: AtomicUsize,
    multipart: AtomicUsize,
    abort: AtomicUsize,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    /// Bytes handed to `put_part` whose upload has not finished.
    bytes_in_flight: AtomicUsize,
    /// Largest value `bytes_in_flight` reached.
    peak_bytes: AtomicUsize,
    parts: AtomicUsize,
    /// Largest number of payload segments seen in a single part.
    max_segments: AtomicUsize,
    /// Zero-based index of a part whose upload fails.
    fail_part: Option<usize>,
    /// Start addresses of every payload segment put, to tell a handed-over
    /// chunk from a copy of it.
    segment_ptrs: Mutex<Vec<usize>>,
    /// Zero-based index from which every part upload fails (a provider's
    /// part limit).
    fail_from_part: Option<usize>,
    /// Extra latency added to every part upload.
    part_delay_ms: u64,
    /// Makes `complete` fail, i.e. the failure happens inside `finish`.
    fail_complete: bool,
}

/// An `InMemory` wrapper that counts calls and tracks part concurrency.
#[derive(Debug)]
struct FaultStore {
    inner: Arc<InMemory>,
    c: Arc<Counters>,
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore")
    }
}

#[derive(Debug)]
struct FaultUpload {
    inner: Box<dyn MultipartUpload>,
    c: Arc<Counters>,
}

#[async_trait]
impl MultipartUpload for FaultUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let idx = self.c.parts.fetch_add(1, SeqCst);
        self.c.max_segments.fetch_max(data.iter().count(), SeqCst);
        self.c
            .segment_ptrs
            .lock()
            .unwrap()
            .extend(data.iter().map(|b| b.as_ptr() as usize));
        let len = data.content_length();
        let held = self.c.bytes_in_flight.fetch_add(len, SeqCst) + len;
        self.c.peak_bytes.fetch_max(held, SeqCst);
        let fut = self.inner.put_part(data);
        let c = Arc::clone(&self.c);
        Box::pin(async move {
            let now = c.in_flight.fetch_add(1, SeqCst) + 1;
            c.peak.fetch_max(now, SeqCst);
            tokio::time::sleep(Duration::from_millis(5 + c.part_delay_ms)).await;
            c.in_flight.fetch_sub(1, SeqCst);
            c.bytes_in_flight.fetch_sub(len, SeqCst);
            if c.fail_part == Some(idx) || c.fail_from_part.is_some_and(|from| idx >= from) {
                return Err(object_store::Error::Generic {
                    store: "fault",
                    source: "part failed".into(),
                });
            }
            fut.await
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.c.fail_complete {
            return Err(object_store::Error::Generic {
                store: "fault",
                source: "complete failed".into(),
            });
        }
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.c.abort.fetch_add(1, SeqCst);
        self.inner.abort().await
    }
}

forward_object_store! {
    impl ObjectStore for FaultStore => inner;
    forward [get_opts, delete_stream, list, list_with_delimiter, copy_opts];
    {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.c.put.fetch_add(1, SeqCst);
            self.c
                .segment_ptrs
                .lock()
                .unwrap()
                .extend(payload.iter().map(|b| b.as_ptr() as usize));
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.c.multipart.fetch_add(1, SeqCst);
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(FaultUpload {
                inner,
                c: Arc::clone(&self.c),
            }))
        }
    }
}

fn fixture(
    multipart: bool,
    fail_part: Option<usize>,
) -> (TestBackend, Arc<FaultStore>, Arc<Counters>) {
    fixture_with(
        multipart,
        Counters {
            fail_part,
            ..Counters::default()
        },
    )
}

fn fixture_with(multipart: bool, c: Counters) -> (TestBackend, Arc<FaultStore>, Arc<Counters>) {
    let c = Arc::new(c);
    let store = Arc::new(FaultStore {
        inner: Arc::new(InMemory::new()),
        c: Arc::clone(&c),
    });
    let backend = TestBackend {
        store: store.clone(),
        multipart,
    };
    (backend, store, c)
}

fn path() -> ObjectPath {
    ObjectPath::from("obj")
}

/// Deterministic pseudo-random bytes split into irregular chunks.
fn chunks(total: usize) -> (Vec<u8>, Vec<Bytes>) {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let data: Vec<u8> = (0..total).map(|_| next().to_le_bytes()[0]).collect();
    let mut out = Vec::new();
    let mut at = 0;
    while at < total {
        let n = (usize::try_from(next() % 3_000_000).unwrap_or(1) + 1).min(total - at);
        out.push(Bytes::copy_from_slice(&data[at..at + n]));
        at += n;
    }
    (data, out)
}

fn input(chunks: Vec<Bytes>) -> ByteStream {
    stream::iter(chunks.into_iter().map(Ok)).boxed()
}

async fn stored(store: &FaultStore) -> Bytes {
    store.get(&path()).await.unwrap().bytes().await.unwrap()
}

#[tokio::test]
async fn small_input_single_put() {
    let (b, store, c) = fixture(true, None);
    let parts = vec![
        Bytes::from(vec![1u8; 400]),
        Bytes::from(vec![2u8; 400]),
        Bytes::from(vec![3u8; 224]),
    ];
    upload_stream(&b, &path(), input(parts), &UploadOptions::default())
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
    assert_eq!(stored(&store).await.len(), 1024);
}

#[tokio::test]
async fn empty_input_creates_empty_object() {
    let (b, store, c) = fixture(true, None);
    upload_stream(&b, &path(), input(vec![]), &UploadOptions::default())
        .await
        .unwrap();
    assert_eq!(c.put.load(SeqCst), 1);
    assert!(stored(&store).await.is_empty());
}

#[tokio::test]
async fn large_input_multipart_roundtrip() {
    let (b, store, c) = fixture(true, None);
    let (data, parts) = chunks(20 * 1024 * 1024);
    upload_stream(&b, &path(), input(parts), &UploadOptions::default())
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (0, 1));
    assert_eq!(c.abort.load(SeqCst), 0);
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
}

#[tokio::test]
async fn input_error_aborts_and_leaves_no_object() {
    let (b, store, c) = fixture(true, None);
    let (_, mut parts) = chunks(10 * 1024 * 1024);
    parts.push(Bytes::from_static(b"x"));
    let failing = stream::iter(parts.into_iter().map(Ok))
        .chain(stream::once(async { Err(Error::Generic("boom".into())) }))
        .boxed();
    let err = upload_stream(&b, &path(), failing, &UploadOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Generic(_)));
    assert_eq!(c.abort.load(SeqCst), 1);
    assert!(matches!(
        store.head(&path()).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn failed_part_aborts_and_leaves_no_object() {
    let (b, store, c) = fixture(true, Some(1));
    let (_, parts) = chunks(20 * 1024 * 1024);
    upload_stream(&b, &path(), input(parts), &UploadOptions::default())
        .await
        .unwrap_err();
    assert!(store.head(&path()).await.is_err());
    assert!(c.abort.load(SeqCst) >= 1);
}

#[tokio::test(start_paused = true)]
async fn dropped_future_aborts() {
    let (b, _store, c) = fixture(true, None);
    let (_, parts) = chunks(10 * 1024 * 1024);
    let hang = stream::iter(parts.into_iter().map(Ok))
        .chain(stream::pending())
        .boxed();
    let timed = tokio::time::timeout(
        Duration::from_millis(100),
        upload_stream(&b, &path(), hang, &UploadOptions::default()),
    )
    .await;
    assert!(timed.is_err());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(c.abort.load(SeqCst), 1);
}

#[tokio::test]
async fn in_flight_parts_bounded() {
    let (b, _store, c) = fixture(true, None);
    // One huge chunk must still be sliced and throttled.
    let big = vec![Bytes::from(vec![9u8; 64 * 1024 * 1024])];
    upload_stream(&b, &path(), input(big), &UploadOptions::default())
        .await
        .unwrap();
    let peak = c.peak.load(SeqCst);
    assert_eq!(peak, 4);
    let opts = UploadOptions::default();
    let held = c.peak_bytes.load(SeqCst);
    assert!(
        held <= opts.max_concurrency * opts.part_size,
        "{held} bytes were in flight"
    );
}

#[tokio::test]
async fn small_chunks_keep_bytes_in_flight_bounded() {
    let (b, store, c) = fixture_with(
        true,
        Counters {
            part_delay_ms: 20,
            ..Counters::default()
        },
    );
    let opts = UploadOptions {
        part_size: 256 * 1024,
        max_concurrency: 4,
        ..UploadOptions::default()
    };
    let data: Vec<u8> = (0..9 * opts.part_size + 100)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let chunks: Vec<Bytes> = data.chunks(4096).map(Bytes::copy_from_slice).collect();
    upload_stream(&b, &path(), input(chunks), &opts)
        .await
        .unwrap();
    assert!(c.parts.load(SeqCst) >= 8, "{} parts", c.parts.load(SeqCst));
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
    let (parts, held) = (c.peak.load(SeqCst), c.peak_bytes.load(SeqCst));
    assert!(parts <= opts.max_concurrency, "{parts} parts in flight");
    assert!(
        held <= opts.max_concurrency * opts.part_size,
        "{held} bytes in flight"
    );
}

#[tokio::test]
async fn tiny_chunks_are_coalesced() {
    let (b, store, c) = fixture(true, None);
    let opts = UploadOptions {
        part_size: 256 * 1024,
        max_concurrency: 4,
        ..UploadOptions::default()
    };
    let data: Vec<u8> = (0..3 * opts.part_size + 100)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let parts: Vec<Bytes> = data.chunks(16).map(Bytes::copy_from_slice).collect();
    upload_stream(&b, &path(), input(parts), &opts)
        .await
        .unwrap();
    assert_eq!(c.multipart.load(SeqCst), 1);
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
    let segments = c.max_segments.load(SeqCst);
    assert!(segments <= 64, "a part had {segments} segments");
}

#[tokio::test]
async fn large_first_chunk_skips_buffer() {
    let (b, store, c) = fixture(true, None);
    let opts = UploadOptions {
        part_size: 256 * 1024,
        max_concurrency: 4,
        ..UploadOptions::default()
    };
    let data = vec![7u8; 2 * opts.part_size + 5];
    let parts = vec![Bytes::from(data.clone()), Bytes::from_static(b"tail")];
    upload_stream(&b, &path(), input(parts), &opts)
        .await
        .unwrap();
    assert_eq!(c.multipart.load(SeqCst), 1);
    let mut want = data;
    want.extend_from_slice(b"tail");
    assert_eq!(stored(&store).await.as_ref(), want.as_slice());
}

#[tokio::test]
async fn large_chunk_after_a_small_one_is_not_copied() {
    let (b, store, c) = fixture(true, None);
    let opts = UploadOptions {
        part_size: 256 * 1024,
        max_concurrency: 4,
        ..UploadOptions::default()
    };
    let head = Bytes::from(vec![1u8; 1000]);
    let big = Bytes::from(
        (0..3 * opts.part_size)
            .map(|i| u8::try_from(i % 253).unwrap())
            .collect::<Vec<_>>(),
    );
    let mut want = head.to_vec();
    want.extend_from_slice(&big);
    let second_part = big.as_ptr() as usize + (opts.part_size - head.len());
    let parts = vec![head, big, Bytes::from_static(b"tail")];
    want.extend_from_slice(b"tail");
    upload_stream(&b, &path(), input(parts), &opts)
        .await
        .unwrap();
    assert_eq!(c.multipart.load(SeqCst), 1);
    assert_eq!(stored(&store).await.as_ref(), want.as_slice());
    assert!(
        c.segment_ptrs.lock().unwrap().contains(&second_part),
        "the large chunk was copied"
    );
}

#[tokio::test]
async fn size_hint_keeps_a_large_upload_within_the_part_limit() {
    let limit = || Counters {
        fail_from_part: Some(10_000),
        ..Counters::default()
    };
    // 12 000 parts at the base size, about 8 600 at the hinted size.
    let data: Vec<u8> = (0..12_000 * 1024)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let opts = |size_hint| UploadOptions {
        part_size: 1024,
        max_concurrency: 256,
        size_hint,
        ..UploadOptions::default()
    };
    let one = || input(vec![Bytes::from(data.clone())]);

    let (b, store, c) = fixture_with(true, limit());
    upload_stream(&b, &path(), one(), &opts(None))
        .await
        .unwrap_err();
    assert!(store.head(&path()).await.is_err());
    assert_eq!(c.abort.load(SeqCst), 1);

    let (b, store, c) = fixture_with(true, limit());
    let hint = Some(data.len() as u64);
    upload_stream(&b, &path(), one(), &opts(hint))
        .await
        .unwrap();
    assert!(c.parts.load(SeqCst) <= 9_000);
    assert_eq!(c.abort.load(SeqCst), 0);
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
}

#[tokio::test]
async fn a_huge_size_hint_does_not_preallocate() {
    // Without multipart the largest hint the cap allows is 1 GiB.
    for (multipart, hint) in [(true, 1_u64 << 60), (false, 1 << 30)] {
        let (b, store, _) = fixture(multipart, None);
        let opts = UploadOptions {
            size_hint: Some(hint),
            ..UploadOptions::default()
        };
        upload_stream(
            &b,
            &path(),
            input(vec![Bytes::from(vec![7_u8; 1024])]),
            &opts,
        )
        .await
        .unwrap();
        assert_eq!(stored(&store).await.as_ref(), vec![7_u8; 1024].as_slice());
    }
    let capped = |hint| {
        UploadOptions {
            size_hint: Some(hint),
            ..UploadOptions::default()
        }
        .effective_part_size()
    };
    assert_eq!(capped(u64::MAX), capped(5 << 40));
    assert!(capped(5 << 40) > 8 * 1024 * 1024);
}

#[test]
fn the_hinted_part_size_never_drops_below_the_base_size() {
    let opts = |size_hint| UploadOptions {
        size_hint,
        ..UploadOptions::default()
    };
    let base = 8 * 1024 * 1024;
    assert_eq!(opts(None).effective_part_size(), base);
    assert_eq!(opts(Some(0)).effective_part_size(), base);
    assert_eq!(opts(Some(1 << 30)).effective_part_size(), base);
    let tib = 1_u64 << 40;
    let part = opts(Some(tib)).effective_part_size();
    assert!(part > base);
    assert!(tib.div_ceil(part as u64) < 9_000);
    assert!(opts(Some(u64::MAX)).effective_part_size() > base);
}

#[tokio::test]
async fn no_multipart_backend_buffers_then_puts() {
    let (b, store, c) = fixture(false, None);
    let (data, parts) = chunks(20 * 1024 * 1024);
    upload_stream(&b, &path(), input(parts), &UploadOptions::default())
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
}

#[tokio::test]
async fn small_input_error_puts_nothing() {
    let (b, store, c) = fixture(true, None);
    let failing = stream::iter([Ok(Bytes::from(vec![1u8; 1024]))])
        .chain(stream::once(async { Err(Error::Generic("boom".into())) }))
        .boxed();
    upload_stream(&b, &path(), failing, &UploadOptions::default())
        .await
        .unwrap_err();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (0, 0));
    assert!(matches!(
        store.head(&path()).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn dropped_during_finish_aborts() {
    let (b, store, c) = fixture_with(
        true,
        Counters {
            part_delay_ms: 300,
            ..Counters::default()
        },
    );
    // Input ends cleanly; parts are still uploading when `finish` runs.
    let (_, parts) = chunks(20 * 1024 * 1024);
    let timed = tokio::time::timeout(
        Duration::from_millis(100),
        upload_stream(&b, &path(), input(parts), &UploadOptions::default()),
    )
    .await;
    assert!(timed.is_err());
    // The whole input was consumed and every part queued (20 MiB in 8 MiB
    // parts), so the drop happened inside `finish`.
    assert_eq!(c.parts.load(SeqCst), 3);
    assert_eq!(c.abort.load(SeqCst), 0, "not aborted before the drop");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(store.head(&path()).await.is_err());
    assert_eq!(
        c.abort.load(SeqCst),
        1,
        "upload leaked after drop in finish"
    );
}

#[tokio::test]
async fn failed_finish_aborts_explicitly() {
    let (b, store, c) = fixture_with(
        true,
        Counters {
            fail_complete: true,
            ..Counters::default()
        },
    );
    let (_, parts) = chunks(20 * 1024 * 1024);
    upload_stream(&b, &path(), input(parts), &UploadOptions::default())
        .await
        .unwrap_err();
    // Checked immediately, with no yield for a spawned drop-guard abort:
    // the abort must already have been awaited by the time we return.
    assert_eq!(c.abort.load(SeqCst), 1);
    assert!(store.head(&path()).await.is_err());
}

#[tokio::test]
async fn a_finished_multipart_upload_refuses_further_use() {
    let store = InMemory::new();
    let path = ObjectPath::from("done");
    let upload = store.put_multipart(&path).await.unwrap();
    let mut guarded = AbortOnDrop::new(upload, None);
    guarded
        .put_part(Bytes::from_static(b"abc").into())
        .await
        .unwrap();
    guarded.complete().await.unwrap();

    assert!(
        guarded
            .put_part(Bytes::from_static(b"x").into())
            .await
            .is_err()
    );
    assert!(guarded.complete().await.is_err());
    assert!(guarded.abort().await.is_err());
    drop(guarded);
    // The committed object is untouched by the refused calls and the drop.
    let got = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(got.as_ref(), b"abc");
}

/// A multipart upload whose `abort` takes a while and records its end.
#[derive(Debug)]
struct SlowAbort(Arc<AtomicUsize>);

#[async_trait]
impl MultipartUpload for SlowAbort {
    fn put_part(&mut self, _data: PutPayload) -> UploadPart {
        Box::pin(async { Ok(()) })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        unreachable!("never completed")
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.0.fetch_add(1, SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn drain_pending_aborts_waits_for_a_dropped_uploads_abort() {
    let done = Arc::new(AtomicUsize::new(0));
    drop(AbortOnDrop::new(
        Box::new(SlowAbort(Arc::clone(&done))),
        None,
    ));
    assert_eq!(done.load(SeqCst), 0, "abort runs in the background");

    drain_pending_aborts(Duration::from_secs(10)).await;
    assert_eq!(done.load(SeqCst), 1, "drain awaited the abort");
}

#[tokio::test(start_paused = true)]
async fn drain_pending_aborts_is_bounded_by_its_timeout() {
    let done = Arc::new(AtomicUsize::new(0));
    drop(AbortOnDrop::new(
        Box::new(SlowAbort(Arc::clone(&done))),
        None,
    ));
    let started = tokio::time::Instant::now();
    drain_pending_aborts(Duration::from_millis(1)).await;
    // Virtual time: the drain gave up at its timeout, before the 100 ms
    // abort could finish.
    assert!(started.elapsed() < Duration::from_millis(100));
    assert_eq!(done.load(SeqCst), 0, "the abort had not completed");
}

#[tokio::test(start_paused = true)]
async fn drain_pending_aborts_waits_for_an_armed_upload() {
    let done = Arc::new(AtomicUsize::new(0));
    let mut armed = AbortOnDrop::new(Box::new(SlowAbort(Arc::clone(&done))), None);
    let started = tokio::time::Instant::now();
    drain_pending_aborts(Duration::from_millis(50)).await;
    // Virtual time: nothing was dropped yet, but the drain still waited
    // for its whole timeout because the upload is armed.
    assert!(started.elapsed() >= Duration::from_millis(50));
    armed.abort().await.unwrap();
    assert_eq!(done.load(SeqCst), 1);
}

/// The version of `path` in `store`, as a reencrypt would have read it.
async fn version_of(store: &dyn ObjectStore, path: &ObjectPath) -> Option<UpdateVersion> {
    let meta = store.head(path).await.ok()?;
    Some(UpdateVersion {
        e_tag: meta.e_tag,
        version: meta.version,
    })
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_sync_leaves_the_destination_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("obj");
    std::fs::write(&file, b"old").unwrap();
    let url = url::Url::from_file_path(&file).unwrap();
    let client = crate::Client::<crate::Plain>::default();
    let (backend, path) = client.get_backend(&url).unwrap();
    let dest = backend.local_path(&path).unwrap().unwrap();

    SYNC_FAULTS.lock().unwrap().push(dest.clone());
    let err = put_bytes(backend.as_ref(), &path, Bytes::from_static(b"new")).await;
    SYNC_FAULTS.lock().unwrap().retain(|p| *p != dest);

    let err = err.unwrap_err();
    assert!(err.to_string().contains("sync"), "{err}");
    assert_eq!(std::fs::read(&file).unwrap(), b"old");
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["obj"]);

    // Without the fault the same write goes through.
    put_bytes(backend.as_ref(), &path, Bytes::from_static(b"new"))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), b"new");
}

/// Writes `chunks` with [`local::fill`] and returns what the file holds.
#[cfg(unix)]
async fn filled(chunks: Vec<Result<Bytes>>) -> Result<Vec<u8>> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("staged");
    let file = std::fs::File::create(&path).unwrap();
    local::fill(file, stream::iter(chunks).boxed(), &path).await?;
    Ok(std::fs::read(&path).unwrap())
}

#[cfg(unix)]
#[tokio::test]
async fn a_local_write_keeps_every_byte_whatever_the_chunks() {
    let (none, half) = (Bytes::new, crate::backend::FILE_BUF / 2);
    let numbered = |n: usize, len: usize| -> Vec<Bytes> {
        (0..n)
            .map(|i| Bytes::from(vec![u8::try_from(i % 251).unwrap(); len]))
            .collect()
    };
    let cases = [
        vec![],
        vec![none(), none()],
        vec![
            none(),
            Bytes::from_static(b"a"),
            none(),
            none(),
            Bytes::from_static(b"b"),
            none(),
        ],
        // More chunks than one `writev` takes, then more bytes than a batch.
        numbered(3000, 1),
        numbered(7, half + 1),
        numbered(1, 5 * half),
        // A whole batch of empty chunks between data.
        [numbered(2, 3), vec![none(); 2000], numbered(2, 5)].concat(),
    ];
    for (i, chunks) in cases.into_iter().enumerate() {
        let want = chunks.concat();
        let got = filled(chunks.into_iter().map(Ok).collect()).await.unwrap();
        assert!(
            got == want,
            "case {i}: {} of {} bytes",
            got.len(),
            want.len()
        );
    }
}

/// One `writev` takes at most 1024 chunks, so this write comes back short.
#[cfg(unix)]
#[test]
fn a_short_write_goes_on_where_it_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("staged");
    let file = std::fs::File::create(&path).unwrap();
    let chunks: Vec<_> = (0..3000_u32)
        .map(|i| Bytes::copy_from_slice(&i.to_be_bytes()))
        .collect();
    let want = chunks.concat();
    let spare = local::write_chunks(&file, chunks).unwrap();
    assert_eq!(spare.len(), 0);
    assert!(std::fs::read(&path).unwrap() == want);
}

#[cfg(unix)]
#[tokio::test]
async fn a_failing_source_fails_the_local_write() {
    let chunk = Bytes::from(vec![1; crate::backend::FILE_BUF]);
    let broken = Err(Error::Generic("source broke".into()));
    let err = filled(vec![Ok(chunk.clone()), Ok(chunk), broken]).await;
    assert!(err.unwrap_err().to_string().contains("source broke"));
}

/// `/dev/full` fails every write with `ENOSPC`.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_full_disk_fails_the_local_write() {
    for batches in [1, 4] {
        let full = std::fs::File::options()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let chunk = Bytes::from(vec![1; crate::backend::FILE_BUF]);
        let data = stream::iter(vec![chunk; batches]).map(Ok).boxed();
        let err = local::fill(full, data, std::path::Path::new("staged")).await;
        let text = err.unwrap_err().to_string();
        assert!(text.contains("Unable to write staged"), "{text}");
    }
}

/// The default creation mode of a new file in `dir`: `0o666` less the
/// umask, learned from a file created here.
#[cfg(unix)]
fn default_mode_in(dir: &std::path::Path) -> u32 {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let path = dir.join("independent-probe");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o666)
        .open(&path)
        .unwrap();
    let mode = file.metadata().unwrap().permissions().mode() & 0o777;
    std::fs::remove_file(path).unwrap();
    mode
}

#[cfg(unix)]
fn mode_of(path: &std::path::Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[cfg(unix)]
#[tokio::test]
async fn new_file_staging_is_private_without_proc() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("obj");
    let url = url::Url::from_file_path(&file).unwrap();
    let client = crate::Client::<crate::Plain>::default();
    let (backend, path) = client.get_backend(&url).unwrap();
    let dest = backend.local_path(&path).unwrap().unwrap();
    let want = default_mode_in(dir.path());

    crate::fsmode::PROBE_ONLY.lock().unwrap().push(dest.clone());
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(1);
    let data = stream::poll_fn(move |cx| rx.poll_recv(cx)).boxed();
    let task = tokio::spawn(async move {
        upload_stream(backend.as_ref(), &path, data, &UploadOptions::default()).await
    });
    tx.send(Ok(Bytes::from_static(b"secret"))).await.unwrap();
    let staging = dir.path().join("obj#1");
    for _ in 0..400 {
        if std::fs::metadata(&staging).is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let private = mode_of(&staging);
    drop(tx);
    let done = task.await.unwrap();
    crate::fsmode::PROBE_ONLY
        .lock()
        .unwrap()
        .retain(|p| *p != dest);

    done.unwrap();
    assert_eq!(private, 0o600, "staging file while the write is running");
    assert_eq!(mode_of(&file), want);
    assert_eq!(std::fs::read(&file).unwrap(), b"secret");
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["obj"], "no staging or probe file is left");
}

#[cfg(unix)]
#[tokio::test]
async fn a_move_takes_the_source_mode_over_a_wider_destination() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let client = crate::Client::<crate::Plain>::default();
    for (moving, want) in [(true, 0o600), (false, 0o644)] {
        let file = dir.path().join(format!("obj{moving}"));
        std::fs::write(&file, b"old").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        let url = url::Url::from_file_path(&file).unwrap();
        let (backend, path) = client.get_backend(&url).unwrap();
        let opts = UploadOptions {
            source_mode: Some(0o600),
            move_source: moving,
            ..UploadOptions::default()
        };
        upload_stream(
            backend.as_ref(),
            &path,
            input(vec![Bytes::from_static(b"x")]),
            &opts,
        )
        .await
        .unwrap();
        assert_eq!(mode_of(&file), want, "moving: {moving}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_private_source_stays_private_when_the_probe_fails() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("obj");
    let url = url::Url::from_file_path(&file).unwrap();
    let client = crate::Client::<crate::Plain>::default();
    let (backend, path) = client.get_backend(&url).unwrap();
    let dest = backend.local_path(&path).unwrap().unwrap();

    crate::fsmode::PROBE_ONLY.lock().unwrap().push(dest.clone());
    crate::fsmode::PROBE_FAULTS
        .lock()
        .unwrap()
        .push(dest.clone());
    let opts = UploadOptions {
        source_mode: Some(0o600),
        ..UploadOptions::default()
    };
    let done = upload_stream(
        backend.as_ref(),
        &path,
        input(vec![Bytes::from_static(b"x")]),
        &opts,
    )
    .await;
    crate::fsmode::PROBE_ONLY
        .lock()
        .unwrap()
        .retain(|p| *p != dest);
    crate::fsmode::PROBE_FAULTS
        .lock()
        .unwrap()
        .retain(|p| *p != dest);

    done.unwrap();
    assert_eq!(mode_of(&file), 0o600);
}

#[tokio::test]
async fn file_destination_is_renamed_only_if_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("obj");
    let url = url::Url::from_file_path(&file).unwrap();
    let client = crate::Client::<crate::Plain>::default();
    let (backend, path) = client.get_backend(&url).unwrap();
    let names = || {
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };

    std::fs::write(&file, b"old").unwrap();
    let version = version_of(backend.store().as_ref(), &path).await.unwrap();
    let opts = UploadOptions {
        if_unchanged: Some(version.clone()),
        ..UploadOptions::default()
    };
    upload_stream(
        backend.as_ref(),
        &path,
        input(vec![Bytes::from_static(b"newer")]),
        &opts,
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), b"newer");

    // The object changed since `version` was taken: nothing is renamed
    // and no staging file stays.
    let err = upload_stream(
        backend.as_ref(),
        &path,
        input(vec![Bytes::from_static(b"newest")]),
        &opts,
    )
    .await;
    assert!(matches!(err, Err(Error::Changed)), "{err:?}");
    assert_eq!(std::fs::read(&file).unwrap(), b"newer");
    assert_eq!(names(), ["obj"]);

    // A vanished object counts as changed too, and is not recreated.
    let opts = UploadOptions {
        if_unchanged: version_of(backend.store().as_ref(), &path).await,
        ..UploadOptions::default()
    };
    std::fs::remove_file(&file).unwrap();
    let err = upload_stream(
        backend.as_ref(),
        &path,
        input(vec![Bytes::from_static(b"x")]),
        &opts,
    )
    .await;
    assert!(matches!(err, Err(Error::Changed)), "{err:?}");
    assert_eq!(names().len(), 0);
}

#[tokio::test]
async fn guarded_single_put_and_multipart_commit_only_if_unchanged() {
    for multipart in [false, true] {
        let (b, store, c) = fixture(multipart, None);
        store
            .put(&path(), Bytes::from_static(b"v1").into())
            .await
            .unwrap();
        let version = version_of(&store, &path()).await;
        let opts = UploadOptions {
            if_unchanged: version,
            ..UploadOptions::default()
        };
        let (data, parts) = chunks(9 * 1024 * 1024);
        // A concurrent writer replaces the object before the commit.
        store
            .put(&path(), Bytes::from_static(b"v2").into())
            .await
            .unwrap();
        let err = upload_stream(&b, &path(), input(parts), &opts).await;
        assert!(matches!(err, Err(Error::Changed)), "{err:?}");
        assert_eq!(stored(&store).await.as_ref(), b"v2");
        assert_eq!(c.abort.load(SeqCst), usize::from(multipart));

        // Still the version it was: committed.
        let opts = UploadOptions {
            if_unchanged: version_of(&store, &path()).await,
            ..UploadOptions::default()
        };
        let (_, parts) = chunks(9 * 1024 * 1024);
        upload_stream(&b, &path(), input(parts), &opts)
            .await
            .unwrap();
        assert_eq!(stored(&store).await.as_ref(), data.as_slice());
    }
}

// ---- the cap on non-multipart uploads (CORE-HTTPCAP) ----

fn capped(multipart: bool) -> (TestBackend, Arc<Counters>, UploadOptions) {
    let (b, _, c) = fixture(multipart, None);
    let opts = UploadOptions {
        max_single_put: 1 << 20,
        ..UploadOptions::default()
    };
    (b, c, opts)
}

#[tokio::test]
async fn a_non_multipart_upload_over_the_cap_fails_before_any_put() {
    let (b, c, opts) = capped(false);
    let chunks = vec![Bytes::from(vec![1_u8; 512 * 1024]); 3];
    let err = upload_stream(&b, &path(), input(chunks), &opts)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
    assert!(err.to_string().contains(&(1 << 20).to_string()), "{err}");
    assert_eq!(c.put.load(SeqCst), 0);
}

#[tokio::test]
async fn a_hinted_oversize_upload_fails_without_reading() {
    let (b, c, mut opts) = capped(false);
    opts.size_hint = Some(2 << 20);
    let polled = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&polled);
    let data = stream::poll_fn(move |_| {
        seen.fetch_add(1, SeqCst);
        std::task::Poll::Ready(None)
    })
    .boxed();
    let err = upload_stream(&b, &path(), data, &opts).await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
    assert_eq!(polled.load(SeqCst), 0, "the input was read");
    assert_eq!(c.put.load(SeqCst), 0);
}

#[tokio::test]
async fn an_upload_at_the_cap_succeeds() {
    let (b, c, opts) = capped(false);
    let chunks = vec![Bytes::from(vec![1_u8; 512 * 1024]); 2];
    upload_stream(&b, &path(), input(chunks), &opts)
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
}

// ---- large put bodies (CORE-BIGPUT) ----

#[tokio::test]
async fn a_large_put_uses_multipart() {
    let (b, store, c) = fixture(true, None);
    let (data, _) = chunks(20 * 1024 * 1024);
    put_bytes(&b, &path(), Bytes::from(data.clone()))
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (0, 1));
    assert_eq!(c.abort.load(SeqCst), 0);
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
}

#[tokio::test]
async fn a_small_put_stays_single() {
    let (b, store, c) = fixture(true, None);
    put_bytes(&b, &path(), Bytes::from(vec![5_u8; 1024]))
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
    assert_eq!(stored(&store).await.len(), 1024);
}

#[tokio::test]
async fn a_large_put_without_multipart_stays_single() {
    let (b, store, c) = fixture(false, None);
    put_bytes(&b, &path(), Bytes::from(vec![5_u8; 20 * 1024 * 1024]))
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
    assert_eq!(stored(&store).await.len(), 20 * 1024 * 1024);
}

// ---- single-put payload (CORE-PUTPAYLOAD) ----

#[tokio::test]
async fn a_large_single_put_chunk_is_not_copied() {
    let (b, store, c) = fixture(true, None);
    let chunk = Bytes::from(vec![3_u8; 1024 * 1024]);
    let ptr = chunk.as_ptr() as usize;
    upload_stream(
        &b,
        &path(),
        input(vec![chunk.clone()]),
        &UploadOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
    assert_eq!(
        *c.segment_ptrs.lock().unwrap(),
        [ptr],
        "the chunk was copied"
    );
    assert_eq!(stored(&store).await, chunk);
}

#[tokio::test]
async fn tiny_chunks_are_coalesced_for_a_single_put() {
    let (b, store, c) = fixture(true, None);
    let data: Vec<u8> = (0..1000 * 16)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let tiny: Vec<Bytes> = data.chunks(16).map(Bytes::copy_from_slice).collect();
    upload_stream(&b, &path(), input(tiny), &UploadOptions::default())
        .await
        .unwrap();
    assert_eq!((c.put.load(SeqCst), c.multipart.load(SeqCst)), (1, 0));
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
    // Blocks of 1, 1, 2, 4 and 8 KiB; a segment per chunk would be 1000.
    let segments = c.segment_ptrs.lock().unwrap().len();
    assert_eq!(segments, 5, "{segments} segments");
}

// ---- the memory budget (CORE-UPLOAD-BUDGET) ----

#[tokio::test]
async fn parts_in_flight_fit_the_byte_budget() {
    let (b, store, c) = fixture_with(
        true,
        Counters {
            part_delay_ms: 20,
            ..Counters::default()
        },
    );
    let mib = 1024 * 1024;
    // The hint makes parts of 1 000 000 bytes; the budget holds two of them.
    let opts = UploadOptions {
        part_size: 64 * 1024,
        max_concurrency: 4,
        size_hint: Some(8_910_891_000),
        byte_budget: 2 * mib,
        ..UploadOptions::default()
    };
    assert_eq!(opts.effective_part_size(), 1_000_000);
    let (data, parts) = chunks(12 * mib);
    upload_stream(&b, &path(), input(parts), &opts)
        .await
        .unwrap();
    assert!(c.parts.load(SeqCst) >= 10, "{} parts", c.parts.load(SeqCst));
    let (in_flight, held) = (c.peak.load(SeqCst), c.peak_bytes.load(SeqCst));
    assert_eq!(in_flight, 2, "parts in flight");
    assert!(held <= 2 * mib, "{held} bytes in flight");
    assert_eq!(c.abort.load(SeqCst), 0);
    assert_eq!(stored(&store).await.as_ref(), data.as_slice());
}

#[test]
fn the_default_budget_keeps_four_parts_up_to_8_mib() {
    let mib = 1024 * 1024;
    let opts = UploadOptions::default();
    assert_eq!(opts.byte_budget, 32 * mib);
    assert_eq!(opts.parallelism(8 * mib), 4);
    assert_eq!(opts.parallelism(5 * mib), 4);
    assert_eq!(opts.parallelism(16 * mib), 2);
    assert_eq!(opts.parallelism(100 * mib), 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_local_copy_uses_copy_file_range_and_keeps_an_independent_file() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let (source_path, dest) = (dir.path().join("source"), dir.path().join("dest"));
    let data = vec![7_u8; 2 * 1024 * 1024 + 123];
    std::fs::write(&source_path, &data).unwrap();
    std::fs::set_permissions(&source_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let source = std::fs::File::open(&source_path).unwrap();
    let opts = UploadOptions {
        source_mode: Some(0o600),
        ..UploadOptions::default()
    };
    assert!(
        local::copy_file(&source, &dest, 0, data.len() as u64, &opts)
            .await
            .unwrap()
    );
    assert_eq!(std::fs::read(&dest).unwrap(), data);
    assert_ne!(
        std::fs::metadata(&source_path).unwrap().ino(),
        std::fs::metadata(&dest).unwrap().ino()
    );
    assert_eq!(std::fs::metadata(&dest).unwrap().mode() & 0o777, 0o600);
    std::fs::write(&source_path, b"changed").unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), data);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_unsupported_range_copy_leaves_the_destination_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let (source_path, dest) = (dir.path().join("source"), dir.path().join("dest"));
    std::fs::write(&source_path, b"source").unwrap();
    std::fs::write(&dest, b"old").unwrap();
    let source = std::fs::File::open(&source_path).unwrap();
    local::COPY_RANGE_FAULTS.lock().unwrap().push(dest.clone());
    let copied = local::copy_file(&source, &dest, 0, 6, &UploadOptions::default()).await;
    local::COPY_RANGE_FAULTS
        .lock()
        .unwrap()
        .retain(|p| p != &dest);
    assert!(!copied.unwrap());
    assert_eq!(std::fs::read(&dest).unwrap(), b"old");
    assert!(!dir.path().join("dest#1").exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_range_copy_that_starts_with_zero_bytes_falls_back_to_streaming() {
    let dir = tempfile::tempdir().unwrap();
    let (source_path, dest) = (dir.path().join("source"), dir.path().join("dest"));
    // At the end of the file the kernel answers 0, as some do for a file they
    // cannot copy.
    std::fs::write(&source_path, b"").unwrap();
    std::fs::write(&dest, b"old").unwrap();
    let source = std::fs::File::open(&source_path).unwrap();
    let copied = local::copy_file(&source, &dest, 0, 6, &UploadOptions::default()).await;
    assert!(!copied.unwrap());
    assert_eq!(std::fs::read(&dest).unwrap(), b"old");
    assert!(!dir.path().join("dest#1").exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_source_shortened_during_a_range_copy_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (source_path, dest) = (dir.path().join("source"), dir.path().join("dest"));
    std::fs::write(&source_path, b"abc").unwrap();
    std::fs::write(&dest, b"old").unwrap();
    let source = std::fs::File::open(&source_path).unwrap();
    let copied = local::copy_file(&source, &dest, 0, 6, &UploadOptions::default()).await;
    assert!(copied.unwrap_err().to_string().contains("shortened"));
    assert_eq!(std::fs::read(&dest).unwrap(), b"old");
    assert!(!dir.path().join("dest#1").exists());
}

/// A `file` backend with no private writer, as on Windows, so uploads
/// reach `LocalFileSystem` itself.
struct BareFileBackend {
    store: Arc<dyn ObjectStore>,
}

#[async_trait]
impl crate::backend::Backend for BareFileBackend {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    fn scheme(&self) -> &'static str {
        "file"
    }

    fn supports_multipart(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_file_destination_never_gets_attributes() {
    use object_store::{Attribute, local::LocalFileSystem};
    let dir = tempfile::tempdir().unwrap();
    let b = BareFileBackend {
        store: Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
    };
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::ContentType, "application/pdf".into());
    attributes.insert(Attribute::CacheControl, "no-cache".into());
    // One body below the part size (single put) and one above it
    // (multipart).
    for len in [1000, 3000] {
        let opts = UploadOptions {
            part_size: 2048,
            attributes: attributes.clone(),
            ..UploadOptions::default()
        };
        let (data, parts) = chunks(len);
        let name = ObjectPath::from(format!("out-{len}"));
        upload_stream(&b, &name, input(parts), &opts).await.unwrap();
        let got = b.store.get(&name).await.unwrap().bytes().await.unwrap();
        assert_eq!(got.as_ref(), data.as_slice());
    }
}
