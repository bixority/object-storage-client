use super::*;
#[cfg(feature = "gui")]
use crate::codec::Transfer;

fn client() -> ObjectStorageClient {
    ObjectStorageClient::with_vars(std::collections::HashMap::new())
}

#[test]
fn an_empty_profile_name_is_refused() {
    for bad in ["", "  ", "\t"] {
        let err = client().with_s3_profile(bad).err();
        assert!(
            matches!(&err, Some(Error::InvalidInput(m)) if m.contains("profile name is empty")),
            "{bad:?}: {err:?}"
        );
    }
    client().with_s3_profile("dev").expect("a named profile");
}

/// The message of the error `parse_checked` gives for `raw`.
fn refusal(raw: &str, dots: Dots, needs_object: bool) -> String {
    match parse_checked(raw, dots, needs_object) {
        Err(Error::InvalidInput(m)) => m,
        other => panic!("{raw:?}: expected a refusal, got {other:?}"),
    }
}

#[test]
fn parse_checked_returns_the_url_and_its_object_path() {
    let loc = parse_checked("s3://bkt/a%20b/c", Dots::OffFile, true).expect("object");
    assert_eq!(loc.url.as_str(), "s3://bkt/a%20b/c");
    assert_eq!(loc.path.as_ref(), "a b/c");
    // A bucket is fine where no object is needed, and has the root path.
    let loc = parse_checked("s3://bkt", Dots::OffFile, false).expect("bucket");
    assert_eq!(loc.path.as_ref(), "");
    let loc = parse_checked("s3://bkt/dir/", Dots::OffFile, false).expect("prefix");
    assert_eq!(loc.path.as_ref(), "dir");
}

#[test]
fn parse_checked_keeps_the_order_and_text_of_its_refusals() {
    let named = "names a bucket or a prefix, not an object";
    assert!(refusal("s3://bkt", Dots::OffFile, true).ends_with(named));
    assert!(refusal("s3://bkt/dir/", Dots::OffFile, true).ends_with(named));
    // The raw string checks come before the object checks.
    assert!(refusal("s3://bkt/a\tb/", Dots::OffFile, true).contains("tabs, newlines"));
    assert!(refusal("s3://bkt/../x", Dots::OffFile, true).contains("'.' or '..' path segment"));
    assert!(refusal("s3://bkt/x?q=1", Dots::OffFile, true).contains("query or fragment"));
    assert!(refusal("s3://u:p@bkt/x", Dots::OffFile, true).contains("user names"));
    // The trailing '/' is refused before the path is built, so a bad path
    // under it is not reported.
    assert!(refusal("file:///a/%00/", Dots::OffFile, true).ends_with(named));
    assert!(refusal("file:///a/%00", Dots::OffFile, false).contains("Invalid object path"));
    // `file:` allows dots, but not where a rewritten path acts on other objects.
    assert!(parse_checked("file:///a/../b", Dots::OffFile, true).is_ok());
    assert!(refusal("file:///a/../b", Dots::Everywhere, true).contains("'.' or '..' path segment"));
}

#[cfg(feature = "http")]
mod webdav_guard {
    use super::*;
    use crate::backend::stub::{Reply, Stub, serve};

    const COLLECTION: &str = "<D:multistatus xmlns:D=\"DAV:\"><D:response><D:propstat>\
            <D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat>\
            </D:response></D:multistatus>";
    const FILE: &str = "<D:multistatus xmlns:D=\"DAV:\"><D:response><D:propstat>\
            <D:prop><D:resourcetype/></D:prop></D:propstat></D:response></D:multistatus>";

    fn lines(stub: &Stub) -> Vec<String> {
        stub.requests()
            .iter()
            .map(|r| r.line.replace(" HTTP/1.1", ""))
            .collect()
    }

    fn is_collection_error(err: &Error) -> bool {
        matches!(err, Error::InvalidInput(m) if m.contains("is a WebDAV collection"))
    }

    #[tokio::test]
    async fn delete_refuses_a_collection_and_sends_no_delete() {
        let stub = serve(vec![Reply::new(207, COLLECTION)]).await;
        let err = client()
            .delete(&format!("{}/photos", stub.base))
            .await
            .expect_err("collection");
        assert!(is_collection_error(&err), "{err:?}");
        assert!(err.to_string().contains("delete_by_prefix"), "{err}");
        assert_eq!(lines(&stub), ["PROPFIND /photos"]);
    }

    #[cfg(feature = "gui")]
    #[tokio::test]
    async fn a_move_to_another_client_refuses_a_collection() {
        let stub = serve(vec![Reply::new(207, COLLECTION)]).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let to = url::Url::from_file_path(dir.path().join("b"))
            .expect("file URL")
            .to_string();
        let other = ObjectStorageClient::isolated(std::collections::HashMap::new());
        let err = client()
            .transfer(&other, &format!("{}/a", stub.base), &to, Transfer::Move)
            .await
            .expect_err("collection");
        assert!(is_collection_error(&err), "{err:?}");
        assert_eq!(lines(&stub), ["PROPFIND /a"]);
        assert!(!dir.path().join("b").exists());
    }

    #[tokio::test]
    async fn delete_goes_ahead_for_a_file_or_a_server_without_webdav() {
        for probe in [
            Reply::new(207, FILE),
            Reply::new(405, ""),
            Reply::new(404, ""),
        ] {
            let stub = serve(vec![probe, Reply::new(204, "")]).await;
            client()
                .delete(&format!("{}/photos", stub.base))
                .await
                .expect("delete");
            assert_eq!(lines(&stub), ["PROPFIND /photos", "DELETE /photos"]);
        }
    }

    #[tokio::test]
    async fn delete_fails_closed_when_the_probe_fails() {
        let stub = serve(vec![Reply::new(500, "")]).await;
        let err = client()
            .delete(&format!("{}/photos", stub.base))
            .await
            .expect_err("probe failed");
        assert!(err.to_string().contains("500"), "{err}");
        assert_eq!(lines(&stub), ["PROPFIND /photos"]);
    }

    #[tokio::test]
    async fn move_refuses_a_collection_before_any_copy_or_delete() {
        let stub = serve(vec![Reply::new(207, COLLECTION)]).await;
        let err = client()
            .move_object(&format!("{}/a", stub.base), &format!("{}/b", stub.base))
            .await
            .expect_err("collection");
        assert!(is_collection_error(&err), "{err:?}");
        assert_eq!(lines(&stub), ["PROPFIND /a"]);
    }

    #[tokio::test]
    async fn move_fails_closed_when_the_probe_fails() {
        let stub = serve(vec![Reply::new(500, "")]).await;
        client()
            .move_object(&format!("{}/a", stub.base), &format!("{}/b", stub.base))
            .await
            .expect_err("probe failed");
        assert_eq!(lines(&stub), ["PROPFIND /a"]);
    }

    /// A copy onto an existing destination (the server answers 412 to
    /// `Overwrite: F`) is streamed with a PUT instead.
    #[tokio::test]
    async fn copy_onto_an_existing_destination_streams_a_put() {
        let object =
            || Reply::new(200, "hello").header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT");
        let stub = serve(vec![
            // The header probe: a ranged read, then a plain one.
            object(),
            object(),
            Reply::new(412, ""),
            object(),
            Reply::new(201, ""),
        ])
        .await;
        client()
            .copy(&format!("{}/a", stub.base), &format!("{}/b", stub.base))
            .await
            .expect("copy");
        let requests = stub.requests();
        let sent = lines(&stub);
        assert_eq!(sent[2], "COPY /a");
        assert!(requests[2].headers.contains("overwrite: F"));
        assert_eq!(sent[4], "PUT /b");
        assert_eq!(requests[4].body, b"hello");
        assert_eq!(sent.len(), 5, "{sent:?}");
    }

    #[tokio::test]
    async fn move_goes_ahead_for_a_server_without_webdav() {
        let object = |status| {
            Reply::new(status, "hello").header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        };
        let stub = serve(vec![
            Reply::new(405, ""),
            // The header probe (a ranged read, then a plain one), then the
            // move's own HEAD.
            object(200),
            object(200),
            object(200),
            Reply::new(201, ""),
            object(200),
            Reply::new(204, ""),
        ])
        .await;
        client()
            .move_object(&format!("{}/a", stub.base), &format!("{}/b", stub.base))
            .await
            .expect("move");
        let sent = lines(&stub);
        assert_eq!(sent[0], "PROPFIND /a");
        assert!(sent.contains(&"COPY /a".to_owned()), "{sent:?}");
        assert_eq!(sent.last().map(String::as_str), Some("DELETE /a"));
        assert_eq!(sent.len(), 7, "{sent:?}");
    }
}

#[test]
fn delete_prefix_guard_refuses_empty_and_root_inputs() {
    let client = client();
    for bad in ["", "  ", "\t\n", "file:///", "file://localhost/", "/"] {
        let err = client
            .resolve_delete_prefix(bad)
            .and_then(|r| delete_root(&r.loc.path))
            .err();
        assert!(
            matches!(err, Some(Error::InvalidInput(_))),
            "{bad:?}: {err:?}"
        );
    }
}

#[cfg(windows)]
#[test]
fn delete_prefix_guard_refuses_drive_roots() {
    for bad in [r"C:\", "file:///C:/", "file:///x"] {
        let err = client()
            .resolve_delete_prefix(bad)
            .and_then(|r| delete_root(&r.loc.path))
            .err();
        assert!(
            matches!(err, Some(Error::InvalidInput(_))),
            "{bad:?}: {err:?}"
        );
    }
}

#[test]
fn delete_prefix_guard_accepts_a_directory_below_the_root() {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = url::Url::from_file_path(dir.path().join("p")).expect("file URL");
    let r = client()
        .resolve_delete_prefix(url.as_str())
        .expect("accepted");
    assert!(r.loc.path.as_ref().ends_with('p'), "{:?}", r.loc.path);
    let root = delete_root(&r.loc.path).expect("accepted");
    assert!(root.ends_with("p"), "{root:?}");
}

#[test]
fn delete_prefix_guard_accepts_a_bucket_url() {
    let vars = std::collections::HashMap::from([("AWS_REGION".to_owned(), "eu-west-1".to_owned())]);
    let client = ObjectStorageClient::with_vars(vars);
    for url in ["s3://b", "s3://b/"] {
        let r = client.resolve_delete_prefix(url).expect(url);
        assert!(r.loc.path.as_ref().is_empty(), "{url}");
    }
}

/// A listing entry whose size is the length of its key.
fn meta(key: &str) -> object_store::ObjectMeta {
    object_store::ObjectMeta {
        location: ObjectPath::from(key),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: key.len() as u64,
        e_tag: None,
        version: None,
    }
}

/// A store whose listing is fixed and whose deletes are recorded.
#[derive(Debug)]
struct ListingStore {
    keys: Vec<&'static str>,
    missing: Option<&'static str>,
    broken: Vec<&'static str>,
    requested: Arc<std::sync::Mutex<Vec<String>>>,
}

impl ListingStore {
    fn new(missing: Option<&'static str>, broken: Option<&'static str>) -> Self {
        Self {
            keys: vec!["p", "p/a", "p/b", "q/x"],
            missing,
            broken: broken.into_iter().collect(),
            requested: Arc::default(),
        }
    }
}

impl std::fmt::Display for ListingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ListingStore {
    async fn put_opts(
        &self,
        _: &ObjectPath,
        _: object_store::PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        unimplemented!()
    }

    async fn put_multipart_opts(
        &self,
        _: &ObjectPath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unimplemented!()
    }

    async fn get_opts(
        &self,
        _: &ObjectPath,
        _: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        unimplemented!()
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        let (missing, broken) = (self.missing, self.broken.clone());
        let requested = Arc::clone(&self.requested);
        locations
            .map(move |location| {
                let location = location?;
                requested
                    .lock()
                    .expect("lock")
                    .push(location.as_ref().to_owned());
                if Some(location.as_ref()) == missing {
                    return Err(object_store::Error::NotFound {
                        path: location.to_string(),
                        source: "gone".into(),
                    });
                }
                if broken.contains(&location.as_ref()) {
                    return Err(object_store::Error::Generic {
                        store: "fake",
                        source: format!("boom {location}").into(),
                    });
                }
                Ok(location)
            })
            .boxed()
    }

    fn list(
        &self,
        _: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        let metas: Vec<_> = self.keys.iter().map(|k| Ok(meta(k))).collect();
        futures::stream::iter(metas).boxed()
    }

    async fn list_with_delimiter(
        &self,
        _: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        unimplemented!()
    }

    async fn copy_opts(
        &self,
        _: &ObjectPath,
        _: &ObjectPath,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unimplemented!()
    }
}

#[test]
fn relative_names() {
    let table = [
        ("p", "p", None),
        ("p/a", "p", Some("a")),
        ("p/a/b", "p", Some("a/b")),
        ("q/a", "p", None),
        ("pq", "p", None),
        ("a", "", Some("a")),
        ("", "", None),
    ];
    for (location, prefix, want) in table {
        let location_path = ObjectPath::from(location);
        let got = relative_str(&location_path, &ObjectPath::from(prefix));
        assert_eq!(got, want, "{location:?} under {prefix:?}");
    }
}

#[tokio::test]
async fn delete_listed_skips_the_marker_alias_and_tolerates_vanished_keys() {
    let store = ListingStore::new(Some("p/b"), None);
    delete_listed(&store, ObjectPath::from("p"))
        .await
        .expect("ok");
    assert_eq!(*store.requested.lock().expect("lock"), ["p/a", "p/b"]);

    let store = ListingStore::new(None, Some("p/a"));
    let err = delete_listed(&store, ObjectPath::from("p")).await.err();
    assert!(matches!(err, Some(Error::ObjectStore(_))), "{err:?}");
}

/// Runs `delete_batch` for the URLs against `store`; one result per URL.
#[cfg(feature = "gui")]
async fn batch_results(store: &ListingStore, urls: &[&str]) -> Vec<Result<()>> {
    let targets = urls
        .iter()
        .enumerate()
        .map(|(i, u)| (i, object_path(&Url::parse(u).expect("url")).expect("path")))
        .collect();
    let mut results: Vec<Option<Result<()>>> = urls.iter().map(|_| None).collect();
    delete_batch(store, targets, &mut |i, r| {
        assert!(results[i].replace(r).is_none(), "index {i} reported twice");
    })
    .await;
    results.into_iter().map(|r| r.expect("result")).collect()
}

#[cfg(feature = "gui")]
#[tokio::test]
async fn delete_batch_matches_gone_keys_by_their_raw_name() {
    for (url, key) in [
        ("s3://b/photos%20%5B1%5D.jpg", "photos [1].jpg"),
        ("s3://b/50%25.txt", "50%.txt"),
        ("s3://b/a%23b~c.txt", "a#b~c.txt"),
    ] {
        let store = ListingStore::new(Some(key), None);
        let results = batch_results(&store, &[url]).await;
        assert_eq!(*store.requested.lock().expect("lock"), [key]);
        assert!(matches!(results[..], [Ok(())]), "{key}: {results:?}");
    }
}

#[cfg(feature = "gui")]
#[tokio::test]
async fn delete_batch_pairs_a_stray_error_with_the_leftover_key() {
    let mut store = ListingStore::new(None, None);
    store.broken = vec!["a", "c"];
    let urls = ["s3://b/c", "s3://b/x", "s3://b/a", "s3://b/c"];
    let results = batch_results(&store, &urls).await;
    assert!(results[1].is_ok(), "{results:?}");
    let msg = |i: usize| results[i].as_ref().expect_err("failed").to_string();
    // Each leftover key gets its own error, in request order.
    assert!(msg(0).contains("boom c") && !msg(0).contains("delete_stream"));
    assert!(msg(2).contains("boom a") && !msg(2).contains("delete_stream"));
    // The repeated URL of a paired key gets the shared fallback.
    assert!(msg(3).contains("delete_stream"), "{}", msg(3));
}

#[tokio::test]
async fn listed_names_are_relative_and_inside_the_prefix() {
    let store = ListingStore::new(None, None);
    let prefix = ObjectPath::from("p");
    let names: Vec<_> = relative_listing(store.list(Some(&prefix)), prefix)
        .try_collect()
        .await
        .expect("names");
    // The sizes are the listed ones: the length of the whole key.
    assert_eq!(names, [("a".to_owned(), 3), ("b".to_owned(), 3)]);
}

#[tokio::test]
async fn an_empty_prefix_lists_whole_keys() {
    let store = ListingStore::new(None, None);
    let names: Vec<_> = relative_listing(store.list(None), ObjectPath::default())
        .try_collect()
        .await
        .expect("names");
    assert_eq!(names.first(), Some(&("p".to_owned(), 1)));
    assert!(names.contains(&("q/x".to_owned(), 3)), "{names:?}");
}

fn hostile_source() -> String {
    "line\n\x1b[2J\x07\u{202E}".repeat(20_000)
}

#[test]
fn store_errors_are_escaped_and_capped() {
    use object_store::Error as E;
    let path = || "p\n\x1b[2Jq".to_owned();
    let source = || -> Box<dyn std::error::Error + Send + Sync> { hostile_source().into() };
    let cases = [
        E::NotFound {
            path: path(),
            source: source(),
        },
        E::Precondition {
            path: path(),
            source: source(),
        },
        E::AlreadyExists {
            path: path(),
            source: source(),
        },
        E::NotModified {
            path: path(),
            source: source(),
        },
        E::PermissionDenied {
            path: path(),
            source: source(),
        },
        E::Unauthenticated {
            path: path(),
            source: source(),
        },
        E::Generic {
            store: "S3",
            source: source(),
        },
    ];
    for original in cases {
        let name = std::mem::discriminant(&original);
        let denied = matches!(
            original,
            E::PermissionDenied { .. } | E::Unauthenticated { .. }
        );
        let err = Error::from(original);
        match &err {
            Error::Denied(_) => assert!(denied, "{err:?}"),
            Error::ObjectStore(inner) => {
                assert!(!denied, "{err:?}");
                assert_eq!(std::mem::discriminant(inner), name, "{err:?}");
            }
            _ => panic!("not a store error: {err:?}"),
        }
        let (display, debug) = (err.to_string(), format!("{err:?}"));
        assert!(display.len() < 6 * 1024, "{} bytes", display.len());
        assert!(debug.len() < 12 * 1024, "{} bytes", debug.len());
        for text in [&display, &debug] {
            assert!(!text.chars().any(crate::text::is_unsafe_char), "{text}");
        }
    }

    let err = Error::from(E::NotFound {
        path: "k".into(),
        source: "short and clean".into(),
    });
    assert_eq!(
        err.to_string(),
        "Object store error: Object at location k not found: short and clean"
    );
}

#[test]
fn archived_provider_errors_are_typed() {
    use object_store::Error as E;
    let denied = |text: &str| E::PermissionDenied {
        path: "k".into(),
        source: text.into(),
    };
    let s3 = "<Error><Code>InvalidObjectState</Code><Message>x\u{1b}[2J</Message></Error>";
    let err = Error::from(denied(s3));
    assert!(
        matches!(&err, Error::Archived(m) if m.contains("restored")),
        "{err:?}"
    );
    assert!(
        !err.to_string().chars().any(crate::text::is_unsafe_char),
        "{err}"
    );
    let err = Error::from(E::Unauthenticated {
        path: "k".into(),
        source: s3.into(),
    });
    assert!(matches!(err, Error::Archived(_)), "{err:?}");
    let err = Error::from(denied("<Code>AccessDenied</Code>"));
    assert!(matches!(err, Error::Denied(_)), "{err:?}");

    let conflict = |text: &str| E::AlreadyExists {
        path: "k".into(),
        source: text.into(),
    };
    let err = Error::from(conflict("<Code>BlobArchived</Code>"));
    assert!(
        matches!(&err, Error::Archived(m) if m.contains("rehydrated")),
        "{err:?}"
    );
    let err = Error::from(conflict("<Code>BlobAlreadyExists</Code>"));
    assert!(
        matches!(err, Error::ObjectStore(E::AlreadyExists { .. })),
        "{err:?}"
    );
}

#[test]
fn listing_errors_quote_keys_escaped() {
    let source = ObjectPath::parse("a\n\x1b[2Jb").expect_err("invalid key");
    let err = Error::from(object_store::Error::InvalidPath { source });
    let text = err.to_string();
    assert!(text.contains("\\u{a}\\u{1b}[2J"), "{text}");
    assert!(!text.chars().any(crate::text::is_unsafe_char), "{text}");
}

#[cfg(unix)]
mod symlinks {
    use super::*;

    fn dir_url(dir: &std::path::Path) -> String {
        let mut u = url::Url::from_file_path(dir).expect("file URL").to_string();
        if !u.ends_with('/') {
            u.push('/');
        }
        u
    }

    /// `outside/{x,y/z}` beside `top/{real.txt,data -> ../outside,
    /// f -> ../outside/x}`.
    fn linked_tree() -> tempfile::TempDir {
        let t = tempfile::tempdir().expect("tempdir");
        let root = t.path();
        std::fs::create_dir_all(root.join("outside/y")).expect("mkdir");
        std::fs::create_dir_all(root.join("top")).expect("mkdir");
        std::fs::write(root.join("outside/x"), "x").expect("write");
        std::fs::write(root.join("outside/y/z"), "z").expect("write");
        std::fs::write(root.join("top/real.txt"), "r").expect("write");
        std::os::unix::fs::symlink("../outside", root.join("top/data")).expect("link");
        std::os::unix::fs::symlink("../outside/x", root.join("top/f")).expect("link");
        t
    }

    #[tokio::test]
    async fn list_skips_links_to_files_and_directories() {
        let t = linked_tree();
        let url = dir_url(&t.path().join("top"));
        let c = client();
        assert_eq!(c.list(&url).await.expect("list"), ["real.txt"]);
        let streamed: Vec<_> = c
            .list_stream(&url)
            .expect("stream")
            .try_collect()
            .await
            .expect("collect");
        assert_eq!(streamed, ["real.txt"]);
    }

    #[tokio::test]
    async fn list_resolves_a_linked_prefix_as_named() {
        let t = linked_tree();
        let mut names = client()
            .list(&dir_url(&t.path().join("top/data")))
            .await
            .expect("list");
        names.sort();
        assert_eq!(names, ["x", "y/z"]);
    }

    #[tokio::test]
    async fn delete_of_a_link_leaves_its_target() {
        let t = linked_tree();
        let url = url::Url::from_file_path(t.path().join("top/f"))
            .expect("file URL")
            .to_string();
        client().delete(&url).await.expect("delete");
        assert!(t.path().join("top/f").symlink_metadata().is_err());
        assert_eq!(
            std::fs::read(t.path().join("outside/x")).expect("read"),
            b"x"
        );
    }
}

#[cfg(feature = "gui")]
mod transfer {
    use super::*;
    use crate::encryption::keys::Keyring;

    struct Side {
        dir: tempfile::TempDir,
        plain: ObjectStorageClient,
    }

    impl Side {
        fn new() -> Self {
            Self {
                dir: tempfile::tempdir().expect("tempdir"),
                plain: ObjectStorageClient::isolated(std::collections::HashMap::new()),
            }
        }

        fn url(&self, name: &str) -> String {
            url::Url::from_file_path(self.dir.path().join(name))
                .expect("file URL")
                .to_string()
        }

        fn exists(&self, name: &str) -> bool {
            self.dir.path().join(name).exists()
        }
    }

    fn config() -> EncryptionConfig {
        let ring = Keyring::from_material("kek-1", &[("kek-1", &[7; 32])]);
        EncryptionConfig::new(Arc::new(ring))
    }

    #[tokio::test]
    async fn a_failed_move_keeps_the_source() {
        let (a, b) = (Side::new(), Side::new());
        a.plain.put(&a.url("x"), "payload").await.expect("put");
        // The destination directory cannot be created below a file.
        b.plain.put(&b.url("f"), "file").await.expect("put");
        let result = a
            .plain
            .transfer(&b.plain, &a.url("x"), &b.url("f/y"), Transfer::Move)
            .await;
        assert!(result.is_err());
        assert!(a.exists("x"));
    }

    #[tokio::test]
    async fn the_same_url_is_copied_but_a_move_is_refused() {
        let a = Side::new();
        a.plain.put(&a.url("x"), "payload").await.expect("put");
        // Another client over the same URL: the copy is not a no-op.
        let same = ObjectStorageClient::isolated(std::collections::HashMap::new());
        let url = a.url("x");
        a.plain
            .transfer(&same, &url, &url, Transfer::Copy { size: None })
            .await
            .expect("copy");
        let err = a
            .plain
            .transfer(&same, &url, &url, Transfer::Move)
            .await
            .expect_err("refused");
        assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
        assert_eq!(a.plain.get(&url).await.expect("kept"), "payload");
        // Within one client a copy or move onto itself is still a no-op.
        a.plain
            .transfer(&a.plain, &url, &url, Transfer::Move)
            .await
            .expect("no-op");
        assert_eq!(a.plain.get(&url).await.expect("kept"), "payload");
    }

    /// Each client over its own in-memory store for the same URLs.
    fn stored_pair(
        scheme_a: &str,
        scheme_b: &str,
    ) -> (
        (ObjectStorageClient, Arc<object_store::memory::InMemory>),
        (ObjectStorageClient, Arc<object_store::memory::InMemory>),
    ) {
        let iso = || ObjectStorageClient::isolated(std::collections::HashMap::new());
        let (a, b) = (iso(), iso());
        let (sa, sb) = (
            Arc::new(object_store::memory::InMemory::new()),
            Arc::new(object_store::memory::InMemory::new()),
        );
        a.preload_store(scheme_a, sa.clone());
        b.preload_store(scheme_b, sb.clone());
        ((a, sa), (b, sb))
    }

    #[tokio::test]
    async fn a_transfer_reads_through_self_and_writes_through_dst() {
        use object_store::path::Path;
        let ((a, sa), (b, sb)) = stored_pair("s3://b", "s3://b");
        sa.put(&Path::from("x"), "one".into()).await.expect("put");
        a.transfer(&b, "s3://b/x", "s3://b/x", Transfer::Copy { size: None })
            .await
            .expect("copy");
        let got = sb.get(&Path::from("x")).await.expect("copied");
        assert_eq!(got.bytes().await.expect("bytes").as_ref(), b"one");
        a.transfer(&b, "s3://b/x", "s3://b/y", Transfer::Move)
            .await
            .expect("move");
        assert!(sa.head(&Path::from("x")).await.is_err());
        assert!(sb.head(&Path::from("y")).await.is_ok());
        assert!(sa.head(&Path::from("y")).await.is_err());
    }

    #[tokio::test]
    async fn a_transfer_between_clients_needs_object_urls() {
        let (a, b) = (Side::new(), Side::new());
        a.plain.put(&a.url("x"), "payload").await.expect("put");
        let cases = [
            (a.url("x"), format!("{}/", b.url("d"))),
            (a.url("x"), "s3:///".to_owned()),
            ("s3:///".to_owned(), b.url("y")),
        ];
        for (from, to) in cases {
            for delete in [false, true] {
                let err = a
                    .plain
                    .transfer(
                        &b.plain,
                        &from,
                        &to,
                        if delete {
                            Transfer::Move
                        } else {
                            Transfer::Copy { size: None }
                        },
                    )
                    .await
                    .expect_err("refused");
                assert!(
                    matches!(err, Error::InvalidInput(_)),
                    "{from} -> {to}: {err:?}"
                );
            }
        }
        assert!(a.exists("x") && !b.exists("d") && !b.exists("y"));
    }

    #[tokio::test]
    async fn encrypted_clients_decrypt_and_re_encrypt() {
        let (a, b) = (Side::new(), Side::new());
        let cfg = config();
        let (ea, eb) = (
            a.plain.with_encryption(cfg.clone()),
            b.plain.with_encryption(cfg),
        );
        ea.put(&a.url("x"), "secret").await.expect("put");
        ea.transfer(&eb, &a.url("x"), &b.url("y"), Transfer::Copy { size: None })
            .await
            .expect("copy");
        assert_eq!(eb.get(&b.url("y")).await.expect("get"), "secret");
        let stored = b.plain.get(&b.url("y")).await.expect("raw");
        assert_ne!(stored.as_ref(), b"secret");
        ea.transfer(&eb, &a.url("x"), &b.url("z"), Transfer::Move)
            .await
            .expect("move");
        assert_eq!(eb.get(&b.url("z")).await.expect("get"), "secret");
        assert!(!a.exists("x"));
        // Equal URLs: the copy rewrites the object, the move is refused.
        let same = ObjectStorageClient::isolated(std::collections::HashMap::new())
            .with_encryption(config());
        let url = a.url("y");
        ea.put(&url, "again").await.expect("put");
        let before = a.plain.get(&url).await.expect("raw");
        ea.transfer(&same, &url, &url, Transfer::Copy { size: None })
            .await
            .expect("copy");
        assert_ne!(a.plain.get(&url).await.expect("raw"), before);
        let err = ea
            .transfer(&same, &url, &url, Transfer::Move)
            .await
            .expect_err("refused");
        assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
        assert_eq!(ea.get(&url).await.expect("kept"), "again");
    }
}

#[cfg(feature = "gui")]
mod list_dir {
    use super::*;
    use crate::url::child_url;

    fn dir_url(dir: &std::path::Path) -> String {
        let mut u = url::Url::from_file_path(dir).expect("file URL").to_string();
        if !u.ends_with('/') {
            u.push('/');
        }
        u
    }

    fn write(dir: &std::path::Path, rel: &str, bytes: &[u8]) {
        let p = dir.join(rel);
        std::fs::create_dir_all(p.parent().expect("parent")).expect("mkdir");
        std::fs::write(p, bytes).expect("write");
    }

    /// A client over a stub that answers with the buckets `b` and `a`.
    async fn root_client() -> (ObjectStorageClient, crate::backend::stub::Stub) {
        use crate::backend::stub::{Reply, serve};
        let body = "<ListAllMyBucketsResult><Buckets>\
                        <Bucket><Name>b</Name></Bucket><Bucket><Name>a</Name></Bucket>\
                        </Buckets></ListAllMyBucketsResult>";
        let stub = serve(vec![Reply::new(200, body)]).await;
        let vars = std::collections::HashMap::from(
            [
                ("S3_ENDPOINT", stub.base.as_str()),
                ("S3_ALLOW_HTTP", "true"),
                ("S3_REGION", "us-east-1"),
                ("S3_ACCESS_KEY_ID", "k"),
                ("S3_SECRET_ACCESS_KEY", "s"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        );
        (ObjectStorageClient::with_vars(vars), stub)
    }

    #[tokio::test]
    async fn a_profile_client_lists_with_the_profiles_keys_region_and_endpoint() {
        use crate::backend::stub::{Reply, serve};
        let body = "<ListAllMyBucketsResult><Buckets><Bucket><Name>a</Name></Bucket>\
                        </Buckets></ListAllMyBucketsResult>";
        let stub = serve(vec![Reply::new(200, body)]).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let config = dir.path().join("config");
        std::fs::write(
            &config,
            format!(
                "[profile dev]\nregion = eu-west-3\nendpoint_url = {}\n\
                     aws_access_key_id = AKIDDEV\naws_secret_access_key = devsecret\n",
                stub.base
            ),
        )
        .expect("write");
        let vars = std::collections::HashMap::from([
            ("AWS_CONFIG_FILE".to_owned(), config.display().to_string()),
            ("S3_ALLOW_HTTP".to_owned(), "true".to_owned()),
        ]);
        let c = ObjectStorageClient::isolated(vars)
            .with_s3_profile("dev")
            .expect("profile");
        assert_eq!(
            c.list_dir("s3:///", None, 10)
                .await
                .expect("list")
                .folders(),
            ["a"]
        );
        let headers = stub.requests()[0].headers.to_ascii_lowercase();
        assert!(headers.contains("credential=akiddev/"), "{headers}");
        assert!(headers.contains("/eu-west-3/s3/aws4_request"), "{headers}");
    }

    #[tokio::test]
    async fn every_bucket_scheme_root_lists() {
        use crate::backend::stub::{Reply, serve};
        let vars = |p: &[(&str, &str)]| {
            std::collections::HashMap::from_iter(
                p.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
            )
        };
        for root in ["gs:///", "gcs:///"] {
            let stub = serve(vec![Reply::new(200, r#"{"items":[{"name":"g"}]}"#)]).await;
            let c = ObjectStorageClient::with_vars(vars(&[
                ("GCS_BASE_URL", &stub.base),
                ("GOOGLE_BEARER_TOKEN", "tok"),
                ("GOOGLE_CLOUD_PROJECT", "p"),
            ]));
            assert_eq!(
                c.list_dir(root, None, 1).await.expect(root).folders(),
                ["g"]
            );
        }
        let body = "<EnumerationResults><Containers><Container><Name>z</Name></Container>\
                        </Containers><NextMarker /></EnumerationResults>";
        for root in ["az:///", "wasb:///", "wasbs:///", "abfs:///", "abfss:///"] {
            let stub = serve(vec![Reply::new(200, body)]).await;
            let endpoint = format!("{}/acct", stub.base);
            let c = ObjectStorageClient::with_vars(vars(&[
                ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
                ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
                ("AZURE_STORAGE_ENDPOINT", &endpoint),
                ("AZURE_ALLOW_HTTP", "true"),
            ]));
            assert_eq!(
                c.list_dir(root, None, 1).await.expect(root).folders(),
                ["z"]
            );
        }
    }

    #[tokio::test]
    async fn a_provider_root_lists_the_buckets_as_folders() {
        for root in ["s3://", "s3:///"] {
            let (c, stub) = root_client().await;
            let page = c.list_dir(root, None, 1).await.expect("list");
            assert_eq!(page.folders(), ["a", "b"], "{root}");
            assert_eq!(page.entries.len(), 2);
            assert_eq!(page.next, None);
            assert_eq!(stub.requests().len(), 1);
            assert_eq!(c.backend_count(), 0, "nothing is cached");
        }
    }

    #[tokio::test]
    async fn a_provider_root_with_a_token_is_an_empty_page() {
        let (c, stub) = root_client().await;
        let page = c.list_dir("s3:///", Some("t".into()), 10).await;
        assert_eq!(page.expect("ok"), DirPage::default());
        assert!(stub.requests().is_empty());
    }

    #[tokio::test]
    async fn an_s3_listing_carries_the_object_states() {
        use crate::backend::{
            ObjectState,
            stub::{Reply, serve},
        };
        let item = |key: &str, class: &str| {
            format!(
                "<Contents><Key>{key}</Key><LastModified>2024-05-06T07:08:09.000Z</LastModified>\
                     <Size>7</Size><StorageClass>{class}</StorageClass></Contents>"
            )
        };
        let body = format!(
            "<ListBucketResult><Prefix>d/</Prefix>{}{}{}\
                 <CommonPrefixes><Prefix>d/sub/</Prefix></CommonPrefixes>\
                 <IsTruncated>true</IsTruncated><NextContinuationToken>n</NextContinuationToken>\
                 </ListBucketResult>",
            item("d/", "STANDARD"),
            item("d/cold &amp; deep", "DEEP_ARCHIVE"),
            item("d/warm", "STANDARD"),
        );
        let stub = serve(vec![Reply::new(200, body)]).await;
        let c = ObjectStorageClient::with_vars(std::collections::HashMap::from(
            [
                ("S3_ENDPOINT", stub.base.as_str()),
                ("S3_ALLOW_HTTP", "true"),
                ("S3_REGION", "us-east-1"),
                ("S3_ACCESS_KEY_ID", "k"),
                ("S3_SECRET_ACCESS_KEY", "s"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        ));
        let page = c.list_dir("s3://bkt/d/", None, 3).await.expect("list");
        assert_eq!(page.folders(), ["sub"]);
        let seen: Vec<_> = page
            .objects()
            .iter()
            .map(|o| (o.name, o.size, o.state, o.class))
            .collect();
        assert_eq!(
            seen,
            [
                (
                    "cold & deep",
                    7,
                    ObjectState::Archived,
                    Some("DEEP_ARCHIVE")
                ),
                ("warm", 7, ObjectState::Online, Some("STANDARD")),
            ]
        );
        assert_eq!(page.next.as_deref(), Some("n"));
        let line = &stub.requests()[0].line;
        assert!(line.contains("prefix=d%2F&max-keys=3"), "{line}");
    }

    /// A client for bucket `bkt` on a stub answering `replies`, signing
    /// with `us-east-1` to start with.
    async fn region_client(
        replies: Vec<crate::backend::stub::Reply>,
    ) -> (ObjectStorageClient, crate::backend::stub::Stub) {
        let stub = crate::backend::stub::serve(replies).await;
        let c = ObjectStorageClient::with_vars(std::collections::HashMap::from(
            [
                ("S3_ENDPOINT", stub.base.as_str()),
                ("S3_ALLOW_HTTP", "true"),
                ("S3_REGION", "us-east-1"),
                ("S3_ACCESS_KEY_ID", "k"),
                ("S3_SECRET_ACCESS_KEY", "s"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        ));
        (c, stub)
    }

    const REDIRECT: &str = "<Error><Code>PermanentRedirect</Code>\
            <Message>The bucket you are attempting to access must be addressed using the specified endpoint.</Message></Error>";
    const LISTING: &str = "<ListBucketResult><Prefix>d/</Prefix>\
            <Contents><Key>d/o</Key><LastModified>2024-05-06T07:08:09.000Z</LastModified><Size>7</Size></Contents>\
            <IsTruncated>false</IsTruncated></ListBucketResult>";

    #[tokio::test]
    async fn an_s3_listing_follows_the_region_that_s3_names() {
        use crate::backend::stub::Reply;
        let (c, stub) = region_client(vec![
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", "eu-central-1"),
            Reply::new(200, LISTING),
        ])
        .await;
        let page = c.list_dir("s3://bkt/d/", None, 10).await.expect("list");
        assert_eq!(page.objects().len(), 1);
        let requests = stub.requests();
        assert_eq!(requests.len(), 2);
        let auth = |i: usize| {
            requests[i]
                .headers
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                .map(str::to_owned)
                .expect("authorization")
        };
        assert!(
            auth(0).contains("/us-east-1/s3/aws4_request"),
            "{}",
            auth(0)
        );
        assert!(
            auth(1).contains("/eu-central-1/s3/aws4_request"),
            "{}",
            auth(1)
        );
        // Later calls reuse the rebuilt backend and its region.
        let backend = c
            .registry
            .backend(&"s3://bkt/x".parse().expect("url"))
            .expect("r");
        assert_eq!(backend.s3_signing().expect("s3").1, "eu-central-1");
    }

    #[tokio::test]
    async fn an_s3_listing_follows_a_400_that_names_the_region() {
        use crate::backend::stub::Reply;
        let (c, stub) = region_client(vec![
            Reply::new(
                400,
                "<Error><Code>AuthorizationHeaderMalformed</Code></Error>",
            )
            .header("x-amz-bucket-region", "ap-south-1"),
            Reply::new(200, LISTING),
        ])
        .await;
        c.list_dir("s3://bkt/d/", None, 10).await.expect("list");
        assert_eq!(stub.requests().len(), 2);
    }

    #[tokio::test]
    async fn an_s3_redirect_without_a_usable_region_is_not_retried() {
        use crate::backend::stub::Reply;
        let cases = [
            Reply::new(301, REDIRECT),
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", "us-east-1"),
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", "EU-West-1"),
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", "eu/west"),
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", ""),
            Reply::new(301, REDIRECT)
                .header("x-amz-bucket-region", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            Reply::new(403, REDIRECT).header("x-amz-bucket-region", "eu-west-1"),
        ];
        for reply in cases {
            let (c, stub) = region_client(vec![reply]).await;
            let err = c
                .list_dir("s3://bkt/d/", None, 10)
                .await
                .expect_err("fails");
            assert_eq!(stub.requests().len(), 1);
            assert!(!err.to_string().contains("is in region"), "{err}");
        }
    }

    #[tokio::test]
    async fn a_second_wrong_region_answer_is_reported_without_a_third_request() {
        use crate::backend::stub::Reply;
        let (c, stub) = region_client(vec![
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", "eu-central-1"),
            Reply::new(301, REDIRECT).header("x-amz-bucket-region", "ap-south-1"),
        ])
        .await;
        let err = c
            .list_dir("s3://bkt/d/", None, 10)
            .await
            .expect_err("fails");
        assert!(err.to_string().contains("ap-south-1"), "{err}");
        assert_eq!(stub.requests().len(), 2);
    }

    #[tokio::test]
    async fn an_azure_listing_carries_the_object_states() {
        use crate::backend::{
            ObjectState,
            stub::{Reply, serve},
        };
        let blob = |name: &str, props: &str| {
            format!(
                "<Blob><Name>{name}</Name><Properties><Content-Length>7</Content-Length>\
                     <Last-Modified>Mon, 06 May 2024 07:08:09 GMT</Last-Modified>{props}\
                     </Properties></Blob>"
            )
        };
        let body = format!(
            "<EnumerationResults><Blobs>{}{}{}\
                 <BlobPrefix><Name>d/sub/</Name></BlobPrefix></Blobs>\
                 <NextMarker>m</NextMarker></EnumerationResults>",
            blob("d/cold", "<AccessTier>Archive</AccessTier>"),
            blob(
                "d/going",
                "<AccessTier>Archive</AccessTier>\
                     <ArchiveStatus>rehydrate-pending-to-hot</ArchiveStatus>"
            ),
            blob("d/warm", "<AccessTier>Hot</AccessTier>"),
        );
        let stub = serve(vec![Reply::new(200, body)]).await;
        let c = ObjectStorageClient::with_vars(std::collections::HashMap::from(
            [
                ("AZURE_STORAGE_ENDPOINT", stub.base.as_str()),
                ("AZURE_ALLOW_HTTP", "true"),
                ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
                ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        ));
        let page = c.list_dir("az://c/d/", None, 3).await.expect("list");
        assert_eq!(page.folders(), ["sub"]);
        let seen: Vec<_> = page
            .objects()
            .iter()
            .map(|o| (o.name, o.state, o.class))
            .collect();
        assert_eq!(
            seen,
            [
                ("cold", ObjectState::Archived, Some("Archive")),
                ("going", ObjectState::Restoring, Some("Archive")),
                ("warm", ObjectState::Online, Some("Hot")),
            ]
        );
        assert_eq!(page.next.as_deref(), Some("m"));
    }

    #[tokio::test]
    async fn no_other_operation_accepts_a_provider_root() {
        let (c, stub) = root_client().await;
        for root in ["s3://", "s3:///", "gs:///", "az:///"] {
            assert!(c.list(root).await.is_err(), "{root}");
            assert!(c.exists(root).await.is_err(), "{root}");
            assert!(c.get(root).await.is_err(), "{root}");
        }
        assert!(stub.requests().is_empty());
    }

    #[tokio::test]
    async fn list_dir_splits_folders_and_objects() {
        let t = tempfile::tempdir().expect("tempdir");
        write(t.path(), "a/x.txt", b"x");
        write(t.path(), "b/y.txt", b"y");
        write(t.path(), "c.txt", b"abc");
        let page = client()
            .list_dir(&dir_url(t.path()), None, 10)
            .await
            .expect("list");
        let mut folders = page.folders();
        folders.sort_unstable();
        assert_eq!(folders, ["a", "b"]);
        let objects = page.objects();
        assert_eq!(objects.len(), 1, "{page:?}");
        assert_eq!(objects[0].name, "c.txt");
        assert_eq!(objects[0].size, 3);
        assert_eq!(page.next, None);
    }

    #[tokio::test]
    async fn list_dir_names_round_trip() {
        let t = tempfile::tempdir().expect("tempdir");
        let mut names = vec!["a b.txt", "c%d.txt"];
        if cfg!(windows) {
            names.push("é#.txt");
        } else {
            names.push("é#?.txt");
        }
        for n in &names {
            write(t.path(), n, n.as_bytes());
        }
        let dir = dir_url(t.path());
        let c = client();
        let page = c.list_dir(&dir, None, 10).await.expect("list");
        assert_eq!(page.objects().len(), names.len(), "{page:?}");
        for o in page.objects() {
            let got = c.get(&child_url(&dir, [o.name])).await.expect("get");
            assert_eq!(got.as_ref(), o.name.as_bytes());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn list_dir_reports_links_apart() {
        let t = tempfile::tempdir().expect("tempdir");
        write(t.path(), "outside/x", b"x");
        write(t.path(), "top/real.txt", b"r");
        write(t.path(), "top/sub/y", b"y");
        std::os::unix::fs::symlink("../outside", t.path().join("top/data")).expect("link");
        std::os::unix::fs::symlink("../outside/x", t.path().join("top/f")).expect("link");
        let page = client()
            .list_dir(&dir_url(&t.path().join("top")), None, 10)
            .await
            .expect("list");
        assert_eq!(page.folders(), ["sub"]);
        let objects: Vec<_> = page.objects().iter().map(|o| o.name).collect();
        assert_eq!(objects, ["real.txt"]);
        let mut links = page.links();
        links.sort_unstable();
        assert_eq!(links, ["data", "f"]);
    }

    #[tokio::test]
    async fn list_dir_missing_directory_is_empty() {
        let t = tempfile::tempdir().expect("tempdir");
        let url = dir_url(&t.path().join("missing"));
        let page = client().list_dir(&url, None, 10).await;
        assert_eq!(page.expect("ok"), DirPage::default());
    }

    #[tokio::test]
    async fn list_dir_on_a_file_is_empty() {
        let t = tempfile::tempdir().expect("tempdir");
        write(t.path(), "c.txt", b"abc");
        let url = dir_url(t.path()) + "c.txt";
        let page = client().list_dir(&url, None, 10).await.expect("ok");
        assert!(page.entries.is_empty(), "{page:?}");
    }

    #[tokio::test]
    async fn list_dir_token_on_unpaged_store_is_empty() {
        let t = tempfile::tempdir().expect("tempdir");
        write(t.path(), "c.txt", b"abc");
        let page = client()
            .list_dir(&dir_url(t.path()), Some("x".into()), 10)
            .await;
        assert_eq!(page.expect("ok"), DirPage::default());
    }
}

/// The retry window replaces the number of retries.
#[tokio::test]
async fn the_retry_window_bounds_the_retries_of_a_request() {
    use crate::backend::stub::{Reply, serve};

    let replies = [503, 503, 200].map(|status| Reply::new(status, "").header("etag", "\"x\""));
    let stub = serve(replies.into()).await;
    let vars = [
        ("S3_ENDPOINT", stub.base.as_str()),
        ("S3_REGION", "us-east-1"),
        ("S3_ACCESS_KEY_ID", "a"),
        ("S3_SECRET_ACCESS_KEY", "b"),
        ("S3_ALLOW_HTTP", "true"),
    ];
    let vars = vars.map(|(k, v)| (k.to_owned(), v.to_owned()));
    let client = ObjectStorageClient::with_vars(vars.into());

    let once = client.with_retry_window(Duration::ZERO);
    once.put("s3://b/o", "x").await.expect_err("one attempt");
    assert_eq!(stub.requests().len(), 1);
    let patient = client.with_retry_window(Duration::from_secs(60));
    patient.put("s3://b/o", "x").await.expect("retried");
    assert_eq!(stub.requests().len(), 3);
}
