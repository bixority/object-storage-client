use super::plain_copy::crosses_devices;
use super::*;
use crate::url::{redacted, same_store};
use object_store::{Attribute, ObjectMeta};
use std::sync::Arc;

fn at(url: &str) -> Location {
    let url = Url::parse(url).expect("url");
    let path = ObjectPath::from_url_path(url.path()).expect("path");
    Location { url, path }
}

#[tokio::test]
async fn file_urls_are_the_same_store_whatever_the_host() {
    // `same_object` stats file paths: keep them in a private tempdir.
    let tmp = tempfile::tempdir().expect("tempdir");
    let file = |name: &str| {
        url::Url::from_file_path(tmp.path().join(name))
            .expect("file URL")
            .to_string()
    };
    let (_, backend) = memory_backend();
    let at = |url: &str| resolved(&backend, url);
    let x = file("x");
    let (a, b) = (at(&x), at(&x.replacen("file://", "file://127.0.0.1", 1)));
    assert!(same_object(&a, &b).await);
    assert!(!same_object(&a, &at(&file("y"))).await);
    assert!(!same_object(&at("s3://one/x"), &at("s3://two/x")).await);
    assert!(same_object(&at("s3://one/x"), &at("s3://one/x")).await);
    assert!(!same_store(
        &Url::parse("s3://b/x").expect("url"),
        &Url::parse("gs://b/x").expect("url")
    ));
}

#[tokio::test]
async fn get_bytes_does_not_trust_the_declared_length() {
    let big = 1_u64 << 50;
    let chunks: Vec<object_store::Result<Bytes>> =
        vec![Ok(Bytes::from_static(b"ab")), Ok(Bytes::from_static(b"cd"))];
    let result = GetResult {
        payload: GetResultPayload::Stream(futures::stream::iter(chunks).boxed()),
        meta: ObjectMeta {
            location: ObjectPath::from("a"),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: big,
            e_tag: None,
            version: None,
        },
        range: 0..big,
        attributes: object_store::Attributes::new(),
        extensions: http::Extensions::new(),
    };
    let got = Plain
        .get_bytes(at("test://b/a"), result)
        .await
        .expect("bytes");
    assert_eq!(got.as_ref(), b"abcd");
}

/// A streamed result that declares `declared` bytes and sends `chunks`.
fn declared_result(declared: u64, chunks: Vec<Bytes>) -> GetResult {
    let chunks: Vec<object_store::Result<Bytes>> = chunks.into_iter().map(Ok).collect();
    GetResult {
        payload: GetResultPayload::Stream(futures::stream::iter(chunks).boxed()),
        meta: ObjectMeta {
            location: ObjectPath::from("a"),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: declared,
            e_tag: None,
            version: None,
        },
        range: 0..declared,
        attributes: object_store::Attributes::new(),
        extensions: http::Extensions::new(),
    }
}

#[tokio::test]
async fn get_bytes_of_an_honest_length_holds_no_spare_capacity() {
    let chunk = Bytes::from(vec![7_u8; 64 * 1024]);
    let total = 20 << 20;
    let count = total / chunk.len();
    for declared in [total as u64, total as u64 / 2, 1] {
        let result = declared_result(declared, vec![chunk.clone(); count]);
        let got = Plain
            .get_bytes(at("test://b/a"), result)
            .await
            .expect("bytes");
        assert_eq!(got.len(), total);
        // Only a declared length that was true ends with an exact fit.
        let spare = got.try_into_mut().expect("unique").capacity() - total;
        if declared == total as u64 {
            assert_eq!(spare, 0);
        }
    }
}

#[tokio::test]
async fn equal_urls_on_two_backends_are_not_the_same_object() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let url = url::Url::from_file_path(tmp.path().join("x"))
        .expect("file URL")
        .to_string();
    for url in [url.as_str(), "s3://b/x"] {
        let (one, two) = (memory_backend().1, memory_backend().1);
        let (a, b) = (resolved(&one, url), resolved(&two, url));
        assert!(!same_object(&a, &b).await, "{url}");
        assert!(same_object(&a, &resolved(&one, url)).await, "{url}");
    }
    // Aliases on two registries are two objects too.
    let (one, two) = (memory_backend().1, memory_backend().1);
    let (a, b) = (resolved(&one, "gs://b/x"), resolved(&two, "gcs://b/x"));
    assert!(!same_object(&a, &b).await);
}

#[tokio::test]
async fn aliased_urls_name_the_same_object() {
    let (_, backend) = memory_backend();
    let at = |url: &str| resolved(&backend, url);
    assert!(same_object(&at("gs://b/x"), &at("gcs://b/x")).await);
    assert!(!same_object(&at("gs://b/x"), &at("gcs://b/y")).await);
}

#[cfg(unix)]
#[tokio::test]
async fn file_paths_through_a_symlink_are_the_same_object() {
    let (_, backend) = memory_backend();
    let at = |url: &str| resolved(&backend, url);
    let dir = tempfile::tempdir().expect("tempdir");
    let real = dir.path().join("real");
    std::fs::create_dir(&real).expect("mkdir");
    std::os::unix::fs::symlink(&real, dir.path().join("link")).expect("symlink");
    std::fs::write(real.join("a"), b"x").expect("write");
    let url = |p: &str| format!("file://{}/{p}", dir.path().display());
    assert!(same_object(&at(&url("link/a")), &at(&url("real/a"))).await);
    // The destination must exist to be the same file.
    assert!(!same_object(&at(&url("link/a")), &at(&url("real/b"))).await);
    assert!(!same_object(&at(&url("link/missing")), &at(&url("real/b"))).await);
}

use crate::codec::sealed::CodecImpl as _;
use object_store::memory::InMemory;

/// One backend stands for one registry.
fn resolved(backend: &Arc<dyn Backend>, url: &str) -> Resolved {
    Resolved {
        backend: Arc::clone(backend),
        registry: Arc::as_ptr(backend).cast::<()>() as usize,
        loc: at(url),
    }
}

fn memory_backend() -> (Arc<InMemory>, Arc<dyn Backend>) {
    let store = Arc::new(InMemory::new());
    let backend: Arc<dyn Backend> = Arc::new(crate::backend::TestBackend {
        store: store.clone(),
        multipart: false,
    });
    (store, backend)
}

#[cfg(unix)]
#[tokio::test]
async fn a_move_whose_sync_fails_keeps_its_source() {
    let (store, memory) = memory_backend();
    store
        .put(&ObjectPath::from("a"), "payload".into())
        .await
        .expect("put");
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("out");
    let url = Url::from_file_path(&out).expect("url");
    let client = crate::Client::<Plain>::default();
    let (local, path) = client.get_backend(&url).expect("backend");
    let target = local.local_path(&path).expect("path").expect("local");
    let src = resolved(&memory, "test://b/a");
    let dst = Resolved {
        backend: local,
        registry: 0,
        loc: Location { url, path },
    };

    crate::upload::SYNC_FAULTS
        .lock()
        .expect("lock")
        .push(target.clone());
    let moved = Plain.copy(&src, &dst, Transfer::Move).await;
    crate::upload::SYNC_FAULTS
        .lock()
        .expect("lock")
        .retain(|p| *p != target);

    assert!(moved.is_err());
    assert!(store.head(&ObjectPath::from("a")).await.is_ok());
    assert_eq!(std::fs::read_dir(dir.path()).expect("dir").count(), 0);
}

/// Equal-looking names do not make a server-side copy: only the very same
/// backend does, otherwise the copy would run as the source's bucket or
/// credentials.
#[tokio::test]
async fn server_side_copy_needs_the_same_backend() {
    let (store, one) = memory_backend();
    let (other_store, two) = memory_backend();
    store
        .put(&ObjectPath::from("a"), "x".into())
        .await
        .expect("put");

    let src = resolved(&one, "test://b/a");
    let same = resolved(&one, "test://b/c");
    let elsewhere = resolved(&two, "test://B/c");
    assert!(
        server_side_copy(&src, &same, Transfer::Copy { size: None })
            .await
            .expect("copy")
    );
    assert!(store.head(&ObjectPath::from("c")).await.is_ok());
    assert!(
        !server_side_copy(&src, &elsewhere, Transfer::Copy { size: None })
            .await
            .expect("skip")
    );
    assert!(other_store.head(&ObjectPath::from("c")).await.is_err());
}

/// A same-origin http copy sends `Overwrite: F`, so a server never
/// replaces a destination collection; a 412 means the destination exists
/// and the caller must stream.
#[cfg(feature = "http")]
#[tokio::test]
async fn http_copy_never_overwrites_and_streams_onto_an_existing_destination() {
    use crate::backend::stub::{Reply, serve};
    let stub = serve(vec![Reply::new(201, ""), Reply::new(412, "")]).await;
    let url = Url::parse(&format!("{}/a", stub.base)).expect("url");
    let backend = crate::backend::build(
        &url,
        &crate::backend::Vars::Env,
        None,
        &crate::backend::Shared::default(),
    )
    .expect("backend");
    let (src, dst) = (
        resolved(&backend, &format!("{}/a", stub.base)),
        resolved(&backend, &format!("{}/b", stub.base)),
    );
    assert!(
        server_side_copy(&src, &dst, Transfer::Copy { size: None })
            .await
            .expect("copy")
    );
    assert!(
        !server_side_copy(&src, &dst, Transfer::Copy { size: None })
            .await
            .expect("exists")
    );
    let requests = stub.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert_eq!(request.line, "COPY /a HTTP/1.1");
        let headers = request.headers.to_ascii_lowercase();
        assert!(headers.contains("overwrite: f"), "{headers}");
        assert!(headers.contains("destination: "), "{headers}");
    }
}

#[tokio::test]
async fn plain_copy_between_backends_with_equal_names_streams() {
    let (store, one) = memory_backend();
    let (other_store, two) = memory_backend();
    store
        .put(&ObjectPath::from("a"), "x".into())
        .await
        .expect("put");
    let (src, dst) = (resolved(&one, "s3://Logs/a"), resolved(&two, "s3://logs/b"));

    Plain.copy(&src, &dst, Transfer::Move).await.expect("move");
    assert!(store.head(&ObjectPath::from("a")).await.is_err());
    assert!(store.head(&ObjectPath::from("b")).await.is_err());
    assert!(other_store.head(&ObjectPath::from("b")).await.is_ok());
}

/// What the [`Spy`] store does to the source right after a copy.
#[derive(Debug, Default)]
enum AfterCopy {
    #[default]
    Nothing,
    /// A concurrent writer replaces the source.
    Rewrite,
    /// A concurrent deleter removes the source.
    Delete,
}

/// An `InMemory` store that counts `HEAD` and copy calls and can change the
/// source right after a copy.
#[derive(Debug, Default)]
struct Spy {
    inner: InMemory,
    heads: std::sync::atomic::AtomicUsize,
    copies: std::sync::atomic::AtomicUsize,
    ranges: std::sync::Mutex<Vec<Option<object_store::GetRange>>>,
    after_copy: AfterCopy,
}

impl std::fmt::Display for Spy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Spy")
    }
}

forward_object_store! {
    impl ObjectStore for Spy => inner;
    forward [put_opts, put_multipart_opts, delete_stream, list, list_with_delimiter];
    {
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                self.heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            } else {
                self.ranges
                    .lock()
                    .expect("ranges")
                    .push(options.range.clone());
            }
            self.inner.get_opts(location, options).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.copies
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.copy_opts(from, to, options).await?;
            match self.after_copy {
                AfterCopy::Nothing => {}
                AfterCopy::Rewrite => {
                    self.inner.put(from, "newer bytes".into()).await?;
                }
                AfterCopy::Delete => self.inner.delete(from).await?,
            }
            Ok(())
        }
    }
}

impl Spy {
    fn count(counter: &std::sync::atomic::AtomicUsize) -> usize {
        counter.load(std::sync::atomic::Ordering::SeqCst)
    }
}

async fn spy_backend(after_copy: AfterCopy) -> (Arc<Spy>, Arc<dyn Backend>) {
    let spy = Arc::new(Spy {
        after_copy,
        ..Spy::default()
    });
    spy.inner
        .put(&ObjectPath::from("a"), "old bytes".into())
        .await
        .expect("put");
    let backend: Arc<dyn Backend> = Arc::new(crate::backend::TestBackend {
        store: spy.clone(),
        multipart: false,
    });
    (spy, backend)
}

#[tokio::test]
async fn a_same_store_move_keeps_a_source_rewritten_after_the_copy() {
    let (spy, backend) = spy_backend(AfterCopy::Rewrite).await;
    let (src, dst) = (
        resolved(&backend, "s3://b/a"),
        resolved(&backend, "s3://b/c"),
    );

    let err = Plain
        .copy(&src, &dst, Transfer::Move)
        .await
        .expect_err("changed");
    assert!(matches!(err, Error::SourceChanged { .. }), "{err:?}");
    let source = spy.inner.get(&ObjectPath::from("a")).await.expect("source");
    assert_eq!(
        source.bytes().await.expect("bytes").as_ref(),
        b"newer bytes"
    );
    let copy = spy.inner.get(&ObjectPath::from("c")).await.expect("copy");
    assert_eq!(copy.bytes().await.expect("bytes").as_ref(), b"old bytes");
}

#[tokio::test]
async fn a_same_store_move_deletes_an_unchanged_source() {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    let (src, dst) = (
        resolved(&backend, "s3://b/a"),
        resolved(&backend, "s3://b/c"),
    );

    Plain.copy(&src, &dst, Transfer::Move).await.expect("move");
    assert!(spy.inner.head(&ObjectPath::from("a")).await.is_err());
    assert!(spy.inner.head(&ObjectPath::from("c")).await.is_ok());
}

#[tokio::test]
async fn a_same_store_move_of_a_vanished_source_is_ok() {
    let (spy, backend) = spy_backend(AfterCopy::Delete).await;
    let (src, dst) = (
        resolved(&backend, "s3://b/a"),
        resolved(&backend, "s3://b/c"),
    );

    Plain.copy(&src, &dst, Transfer::Move).await.expect("move");
    assert!(spy.inner.head(&ObjectPath::from("a")).await.is_err());
    assert!(spy.inner.head(&ObjectPath::from("c")).await.is_ok());
}

#[tokio::test]
async fn an_s3_source_over_5_gib_streams_instead() {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    let (src, dst) = (
        resolved(&backend, "s3://b/a"),
        resolved(&backend, "s3://b/c"),
    );

    let done = server_side_copy(
        &src,
        &dst,
        Transfer::Copy {
            size: Some(6 << 30),
        },
    )
    .await
    .expect("decision");
    assert!(!done);
    assert_eq!(Spy::count(&spy.copies), 0);
    assert_eq!(Spy::count(&spy.heads), 0);
}

#[tokio::test]
async fn a_small_s3_source_copies_server_side() {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    let (src, dst) = (
        resolved(&backend, "s3://b/a"),
        resolved(&backend, "s3://b/c"),
    );

    assert!(
        server_side_copy(&src, &dst, Transfer::Copy { size: Some(1) })
            .await
            .expect("copy")
    );
    assert_eq!((Spy::count(&spy.heads), Spy::count(&spy.copies)), (0, 1));

    assert!(
        server_side_copy(&src, &dst, Transfer::Copy { size: None })
            .await
            .expect("copy")
    );
    assert_eq!((Spy::count(&spy.heads), Spy::count(&spy.copies)), (1, 2));
}

#[tokio::test]
async fn other_schemes_ignore_the_s3_limit() {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    let (src, dst) = (
        resolved(&backend, "gs://b/a"),
        resolved(&backend, "gs://b/c"),
    );

    assert!(
        server_side_copy(
            &src,
            &dst,
            Transfer::Copy {
                size: Some(6 << 30)
            }
        )
        .await
        .expect("copy")
    );
    assert_eq!(Spy::count(&spy.copies), 1);
}

#[tokio::test]
async fn a_file_copy_never_runs_server_side() {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    let (src, dst) = (
        resolved(&backend, "file:///a"),
        resolved(&backend, "file:///c"),
    );

    assert!(
        !server_side_copy(&src, &dst, Transfer::Copy { size: None })
            .await
            .expect("copy")
    );
    assert_eq!(Spy::count(&spy.copies), 0);

    // A move on one device stays a rename.
    assert!(
        server_side_copy(&src, &dst, Transfer::Move)
            .await
            .expect("move")
    );
    assert!(spy.inner.head(&ObjectPath::from("a")).await.is_err());
    assert!(spy.inner.head(&ObjectPath::from("c")).await.is_ok());
}

async fn put_with_attributes(store: &InMemory, name: &str, body: Bytes) {
    let mut attributes = object_store::Attributes::new();
    attributes.insert(Attribute::ContentType, "image/png".into());
    attributes.insert(Attribute::CacheControl, "max-age=60".into());
    attributes.insert(Attribute::StorageClass, "COLD".into());
    attributes.insert(Attribute::Metadata("owner".into()), "me".into());
    let opts = object_store::PutOptions {
        attributes,
        ..Default::default()
    };
    store
        .put_opts(&ObjectPath::from(name), body.into(), opts)
        .await
        .expect("put");
}

async fn attributes_of(store: &InMemory, name: &str) -> object_store::Attributes {
    let head = GetOptions {
        head: true,
        ..Default::default()
    };
    store
        .get_opts(&ObjectPath::from(name), head)
        .await
        .expect("head")
        .attributes
}

#[tokio::test]
async fn a_streamed_copy_keeps_the_content_type() {
    for (multipart, len) in [(false, 5), (true, 9 << 20)] {
        let store = Arc::new(InMemory::new());
        let target = Arc::new(InMemory::new());
        let backend = |store: &Arc<InMemory>| -> Arc<dyn Backend> {
            Arc::new(crate::backend::TestBackend {
                store: store.clone(),
                multipart,
            })
        };
        let (one, two) = (backend(&store), backend(&target));
        put_with_attributes(&store, "a", Bytes::from(vec![7_u8; len])).await;

        let (src, dst) = (resolved(&one, "s3://b/a"), resolved(&two, "s3://c/b"));
        Plain
            .copy(&src, &dst, Transfer::Copy { size: None })
            .await
            .expect("copy");

        let kept = attributes_of(&target, "b").await;
        assert_eq!(
            kept.get(&Attribute::ContentType).map(AsRef::as_ref),
            Some("image/png"),
            "multipart={multipart}"
        );
        assert_eq!(
            kept.get(&Attribute::CacheControl).map(AsRef::as_ref),
            Some("max-age=60"),
            "multipart={multipart}"
        );
        assert!(kept.get(&Attribute::StorageClass).is_none());
    }
}

#[tokio::test]
async fn metadata_is_kept_only_within_one_provider() {
    let store = Arc::new(InMemory::new());
    let target = Arc::new(InMemory::new());
    let backend = |store: &Arc<InMemory>| -> Arc<dyn Backend> {
        Arc::new(crate::backend::TestBackend {
            store: store.clone(),
            multipart: false,
        })
    };
    let (one, two) = (backend(&store), backend(&target));
    put_with_attributes(&store, "a", Bytes::from_static(b"x")).await;
    let owner = Attribute::Metadata("owner".into());

    let src = resolved(&one, "s3://b/a");
    Plain
        .copy(
            &src,
            &resolved(&two, "s3://c/same"),
            Transfer::Copy { size: None },
        )
        .await
        .expect("s3 to s3");
    Plain
        .copy(
            &src,
            &resolved(&two, "gs://c/other"),
            Transfer::Copy { size: None },
        )
        .await
        .expect("s3 to gs");

    let same = attributes_of(&target, "same").await;
    assert_eq!(same.get(&owner).map(AsRef::as_ref), Some("me"));
    let other = attributes_of(&target, "other").await;
    assert!(other.get(&owner).is_none());
    assert!(other.get(&Attribute::ContentType).is_some());
}

#[test]
fn copying_from_carries_no_attributes() {
    let (_, backend) = memory_backend();
    let options = UploadOptions::copying_from(backend.as_ref(), &ObjectPath::from("a"), 1);
    assert!(options.attributes.is_empty());
}

async fn source_meta(store: &InMemory, name: &str) -> ObjectMeta {
    store.head(&ObjectPath::from(name)).await.expect("head")
}

#[tokio::test]
async fn a_source_is_deleted_only_if_it_is_what_was_copied() {
    let (store, backend) = memory_backend();
    let path = ObjectPath::from("a");
    let src = resolved(&backend, "test://b/a");

    // Unchanged: deleted.
    store.put(&path, "one".into()).await.expect("put");
    let read = source_meta(&store, "a").await;
    delete_unchanged_source(&src, &read).await.expect("delete");
    assert!(store.head(&path).await.is_err());

    // Gone: nothing to do.
    delete_unchanged_source(&src, &read).await.expect("gone");

    // Overwritten after the read (even with the same size): kept.
    store.put(&path, "one".into()).await.expect("put");
    let read = source_meta(&store, "a").await;
    store.put(&path, "two".into()).await.expect("put");
    let err = delete_unchanged_source(&src, &read)
        .await
        .expect_err("changed");
    assert!(matches!(err, Error::SourceChanged { .. }), "{err:?}");
    assert!(store.head(&path).await.is_ok());
}

#[test]
fn a_cross_device_error_is_found_through_the_source_chain() {
    let wrap = |source: std::io::Error| object_store::Error::Generic {
        store: "LocalFileSystem",
        source: Box::new(source),
    };
    assert!(crosses_devices(&wrap(std::io::Error::from(
        std::io::ErrorKind::CrossesDevices
    ))));
    assert!(!crosses_devices(&wrap(std::io::Error::from_raw_os_error(
        2
    ))));
}

#[test]
fn source_changed_names_the_object_without_credentials() {
    let e = Error::SourceChanged {
        url: redacted(&Url::parse("http://u:pw@h/a?sig=1#f").expect("url")),
    };
    assert_eq!(
        e.to_string(),
        "source changed during move; it was not deleted: http://h/a"
    );
}

/// Puts `bytes` at `a` of a fresh counting store.
async fn spy_with(bytes: Bytes) -> (Arc<Spy>, Arc<dyn Backend>) {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    spy.inner
        .put(&ObjectPath::from("a"), bytes.into())
        .await
        .expect("put");
    (spy, backend)
}

/// A plain copy, then a plain move, of `a` to `c` in one store.
async fn plain_copies(spy: &Spy, backend: &Arc<dyn Backend>) -> Vec<Result<()>> {
    let (src, dst) = (resolved(backend, "s3://b/a"), resolved(backend, "s3://b/c"));
    let mut out = Vec::new();
    for delete in [false, true] {
        let result = Plain
            .copy(
                &src,
                &dst,
                if delete {
                    Transfer::Move
                } else {
                    Transfer::Copy { size: None }
                },
            )
            .await;
        if result.is_ok() && !delete {
            spy.inner.delete(&ObjectPath::from("c")).await.expect("rm");
        }
        out.push(result);
    }
    out
}

#[tokio::test]
async fn a_plain_object_copies_server_side() {
    let (spy, backend) = spy_backend(AfterCopy::Nothing).await;
    for result in plain_copies(&spy, &backend).await {
        result.expect("copied");
    }
    assert_eq!(Spy::count(&spy.copies), 2);
    // A source starting like a message but too short to be one is plain.
    let (spy, backend) = spy_with(Bytes::from_static(&[0x02, 0x04])).await;
    for result in plain_copies(&spy, &backend).await {
        result.expect("copied");
    }
    // The empty object is plain too.
    let (spy, backend) = spy_with(Bytes::new()).await;
    for result in plain_copies(&spy, &backend).await {
        result.expect("copied");
    }
}

#[cfg(feature = "encryption")]
#[tokio::test]
async fn other_message_versions_and_suites_copy_server_side() {
    // ESDK v1 and a signed suite are not ours: they pass as plain.
    for bytes in [
        &[0x01, 0x80, 0, 0, 1, 2, 3][..],
        &[0x02, 0x05, 0x78, 0, 1, 2, 3][..],
    ] {
        let (spy, backend) = spy_with(Bytes::from_static(bytes)).await;
        for result in plain_copies(&spy, &backend).await {
            result.expect("copied");
        }
        assert_eq!(Spy::count(&spy.copies), 2);
    }
}

#[cfg(not(feature = "encryption"))]
#[tokio::test]
async fn without_the_feature_the_prefix_alone_blocks_a_copy_to_another_name() {
    let message = Bytes::from_static(&[0x02, 0x04, 0x78, 0, 0, 0]);
    let (spy, backend) = spy_with(message).await;
    for result in plain_copies(&spy, &backend).await {
        let err = result.expect_err("refused");
        assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
    }
    assert_eq!(Spy::count(&spy.copies), 0);
    assert!(spy.inner.head(&ObjectPath::from("c")).await.is_err());
    assert!(spy.inner.head(&ObjectPath::from("a")).await.is_ok());

    // The same name in another store stays copyable, and so does an object
    // that only starts with two of the three bytes.
    let (other, other_backend) = memory_backend();
    let (src, dst) = (
        resolved(&backend, "s3://one/a"),
        resolved(&other_backend, "s3://two/a"),
    );
    Plain
        .copy(&src, &dst, Transfer::Copy { size: None })
        .await
        .expect("same name");
    assert!(other.head(&ObjectPath::from("a")).await.is_ok());
    let (spy, backend) = spy_with(Bytes::from_static(&[0x02, 0x04, 0x79])).await;
    for result in plain_copies(&spy, &backend).await {
        result.expect("copied");
    }
}

#[cfg(feature = "encryption")]
mod encrypted {
    use super::*;
    use crate::encryption::keys::Keyring;
    use crate::encryption::{EncryptionConfig, Envelope};

    fn envelope(bind: bool) -> Envelope {
        let ring = Keyring::from_material("kek-1", &[("kek-1", &[7; 32])]);
        Envelope::new(EncryptionConfig::new(Arc::new(ring)).bind_object_key(bind))
    }

    async fn message(env: &Envelope, name: &str) -> Bytes {
        env.encode(
            &at(&format!("s3://b/{name}")),
            &CallerContext::new(),
            Bytes::from_static(b"payload"),
        )
        .await
        .expect("encode")
    }

    #[tokio::test]
    async fn a_bound_object_is_not_copied_or_moved_to_another_name() {
        let bytes = message(&envelope(true), "a").await;
        let (spy, backend) = spy_with(bytes.clone()).await;
        for result in plain_copies(&spy, &backend).await {
            let err = result.expect_err("refused");
            assert!(
                matches!(&err, Error::InvalidInput(m) if m.contains("bound")),
                "{err:?}"
            );
        }
        assert_eq!(Spy::count(&spy.copies), 0);
        assert!(spy.inner.head(&ObjectPath::from("c")).await.is_err());
        let kept = spy.inner.get(&ObjectPath::from("a")).await.expect("kept");
        assert_eq!(kept.bytes().await.expect("bytes"), bytes);
    }

    #[tokio::test]
    async fn the_copy_guard_reads_1_kib_and_more_only_for_a_large_header() {
        use object_store::GetRange::Bounded;
        let env = envelope(false);
        let max = crate::encryption::DecodeLimits::default().max_header_len as u64;
        let ctx = CallerContext::from([("big".to_owned(), "x".repeat(6000))]);
        for (ctx, want) in [
            (CallerContext::new(), vec![Some(Bounded(0..1024))]),
            (ctx, vec![Some(Bounded(0..1024)), Some(Bounded(0..max))]),
        ] {
            let bytes = env
                .encode(&at("s3://b/a"), &ctx, Bytes::from_static(b"payload"))
                .await
                .expect("encode");
            let (spy, backend) = spy_with(bytes).await;
            let (s, d) = (
                resolved(&backend, "s3://b/a"),
                resolved(&backend, "s3://b/c"),
            );
            Plain
                .copy(&s, &d, Transfer::Copy { size: None })
                .await
                .expect("copied");
            assert_eq!(*spy.ranges.lock().expect("ranges"), want);
        }
    }

    #[tokio::test]
    async fn a_bound_object_copies_under_its_own_name_to_another_store() {
        let env = envelope(true);
        let bytes = message(&env, "a").await;
        let (spy, backend) = spy_with(bytes).await;
        let (other, other_backend) = memory_backend();
        let (src, dst) = (
            resolved(&backend, "s3://one/a"),
            resolved(&other_backend, "s3://two/a"),
        );
        Plain.copy(&src, &dst, Transfer::Move).await.expect("move");
        assert!(spy.inner.head(&ObjectPath::from("a")).await.is_err());
        let got = other.get(&ObjectPath::from("a")).await.expect("get");
        let plain = env.get_bytes(dst.loc.clone(), got).await.expect("decrypt");
        assert_eq!(plain.as_ref(), b"payload");
    }

    #[tokio::test]
    async fn an_unbound_object_copies_to_another_name() {
        let env = envelope(false);
        let (spy, backend) = spy_with(message(&env, "a").await).await;
        for result in plain_copies(&spy, &backend).await {
            result.expect("copied");
        }
        assert_eq!(Spy::count(&spy.copies), 2);
    }

    #[tokio::test]
    async fn a_header_that_starts_like_ours_but_does_not_parse_is_refused() {
        let good = message(&envelope(true), "a").await;
        let truncated = good.slice(..40);
        let garbage = Bytes::from_static(&[0x02, 0x04, 0x78, 0xff, 0xff, 0xff, 0xff]);
        for damaged in [truncated, garbage] {
            let (spy, backend) = spy_with(damaged).await;
            for result in plain_copies(&spy, &backend).await {
                let err = result.expect_err("refused");
                assert!(
                    matches!(&err, Error::InvalidInput(m) if m.contains("looks encrypted")),
                    "{err:?}"
                );
            }
            assert_eq!(Spy::count(&spy.copies), 0);
            assert!(spy.inner.head(&ObjectPath::from("c")).await.is_err());
        }
    }

    #[tokio::test]
    async fn the_message_prefix_matches_the_format() {
        let bytes = message(&envelope(true), "a").await;
        assert!(bytes.starts_with(&OSC_PREFIX));
    }
}
