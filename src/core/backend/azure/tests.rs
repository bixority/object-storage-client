use super::*;
use crate::backend::stub::{Reply, closed_port, serve};
use crate::codec::Transfer;
use object_store::ClientConfigKey;

fn backend(pairs: &[(&str, &str)]) -> AzureBackend {
    AzureBackend::new("az", Some("c"), &Vars::from_pairs(pairs)).expect("build")
}

#[test]
fn container_calls_never_use_plain_http_unless_allowed() {
    let base = [
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
    ];
    let with = |extra: &[(&str, &str)]| backend(&[&base[..], extra].concat());

    let default = with(&[]);
    assert_eq!(
        default.endpoint().expect("endpoint").base,
        "https://acct.blob.core.windows.net"
    );

    let https = with(&[("AZURE_STORAGE_ENDPOINT", "https://h:1")]);
    assert!(https.endpoint().is_ok());

    let http = [("AZURE_STORAGE_ENDPOINT", "http://127.0.0.1:10000/acct")];
    assert!(with(&http).endpoint().is_err());
    let off = [&http[..], &[("AZURE_ALLOW_HTTP", "false")][..]].concat();
    assert!(with(&off).endpoint().is_err());
    let on = [&http[..], &[("AZURE_ALLOW_HTTP", "true")][..]].concat();
    assert!(with(&on).endpoint().is_ok());
}

#[test]
fn container_calls_follow_the_stores_endpoint_aliases() {
    let base = [("AZURE_STORAGE_ACCOUNT_NAME", "acct")];
    let with = |extra: &[(&str, &str)]| backend(&[&base[..], extra].concat());

    let alias = with(&[("AZURE_ENDPOINT", "https://h:1")]);
    assert_eq!(alias.endpoint().expect("alias").base, "https://h:1");
    let plain = with(&[
        ("AZURE_ENDPOINT", "http://h:1"),
        ("AZURE_ALLOW_HTTP", "true"),
    ]);
    assert!(plain.endpoint().is_ok());
    let off = with(&[("AZURE_ENDPOINT", "http://h:1")]);
    assert!(off.endpoint().is_err());
}

#[test]
fn container_calls_follow_the_stores_transport_settings() {
    let on = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
        ("AZURE_ALLOW_INVALID_CERTIFICATES", "true"),
        ("AZURE_PROXY_URL", "http://proxy.invalid:3128"),
        ("AZURE_ALLOW_HTTP", "true"),
    ]);
    let transport = on.http.transport();
    assert!(transport.allow_invalid_certificates && transport.allow_http);
    assert_eq!(
        transport.proxy_url.as_deref(),
        Some("http://proxy.invalid:3128")
    );
    let off = backend(&[("AZURE_STORAGE_ACCOUNT_NAME", "acct")]);
    assert!(!off.http.transport().allow_http);
}

#[test]
fn container_calls_refuse_the_emulator_and_fabric_modes_without_an_endpoint() {
    for (var, name) in [
        ("AZURE_STORAGE_USE_EMULATOR", "AZURE_STORAGE_USE_EMULATOR"),
        ("AZURE_USE_FABRIC_ENDPOINT", "AZURE_USE_FABRIC_ENDPOINT"),
    ] {
        let pairs = [("AZURE_STORAGE_ACCOUNT_NAME", "acct"), (var, "true")];
        let err = backend(&pairs).endpoint().expect_err("mode");
        assert!(err.to_string().contains(name), "{err}");
        // An explicit endpoint is used as it is.
        let with_endpoint = [&pairs[..], &[("AZURE_STORAGE_ENDPOINT", "https://h:1")][..]];
        let with = backend(&with_endpoint.concat());
        assert_eq!(with.endpoint().expect("endpoint").base, "https://h:1");
    }
    // The emulator needs no account name; the refusal comes first.
    let err = backend(&[("AZURE_STORAGE_USE_EMULATOR", "true")])
        .endpoint()
        .expect_err("emulator");
    assert!(err.to_string().contains("USE_EMULATOR"), "{err}");
}

#[test]
fn the_endpoint_is_resolved_once_and_blob_urls_extend_it() {
    let base = [
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ENDPOINT", "https://h:1/"),
    ];
    let a = backend(&base);
    let endpoint = a.endpoint().expect("endpoint");
    assert_eq!(endpoint.base, "https://h:1");
    let url = a.blob_url(&ObjectPath::from("d/a b")).expect("url");
    assert_eq!(url.as_str(), "https://h:1/c/d/a%20b");
    // A trailing slash does not make another account.
    let slash = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ENDPOINT", "https://h:1"),
    ]);
    assert_eq!(a.endpoint, slash.endpoint);
}

#[test]
fn an_endpoint_that_is_no_url_is_refused_by_the_container_calls() {
    let err = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_USE_EMULATOR", "true"),
        ("AZURE_STORAGE_ENDPOINT", "not a url"),
    ])
    .endpoint()
    .expect_err("unparsable");
    assert!(err.to_string().contains("Invalid Azure endpoint"), "{err}");
}

/// A backend that runs unsigned against the stub `base`. The managed
/// identity endpoint points at a port nothing listens on.
fn unsigned(base: &str) -> AzureBackend {
    let endpoint = format!("{base}/acct");
    let msi = format!("http://127.0.0.1:{}/msi", closed_port());
    backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
        ("AZURE_SKIP_SIGNATURE", "true"),
        ("AZURE_MSI_ENDPOINT", &msi),
    ])
}

#[tokio::test]
async fn skip_signature_sends_unsigned_container_requests() {
    let stub = serve(vec![Reply::new(200, ""), Reply::new(201, "")]).await;
    let backend = unsigned(&stub.base);
    let calls = async {
        assert!(backend.bucket_exists(&ObjectPath::default()).await?);
        backend.create_bucket(&ObjectPath::default()).await
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), calls)
        .await
        .expect("no credential lookup")
        .expect("calls");
    let requests = stub.requests();
    assert_eq!(requests[0].line, "HEAD /acct/c?restype=container HTTP/1.1");
    assert_eq!(requests[1].line, "PUT /acct/c?restype=container HTTP/1.1");
    for request in requests {
        let headers = request.headers.to_ascii_lowercase();
        assert!(!headers.contains("authorization"), "{headers}");
    }
}

#[tokio::test]
async fn an_anonymous_404_is_not_a_missing_container() {
    let stub = serve(vec![Reply::new(404, "")]).await;
    let err = unsigned(&stub.base)
        .bucket_exists(&ObjectPath::default())
        .await
        .expect_err("unknown");
    assert!(err.to_string().contains("anonymously"), "{err}");
}

#[tokio::test]
async fn azure_forbidden_creation_is_denied() {
    let stub = serve(vec![Reply::new(403, "")]).await;
    let endpoint = format!("{}/acct", stub.base);
    let backend = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
    ]);
    let err = backend
        .create_bucket(&ObjectPath::default())
        .await
        .expect_err("403");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
}

/// Runs `create_bucket` against a stub answering 409 with `code`.
async fn create_conflict(code: &'static str) -> Result<()> {
    let stub = serve(vec![Reply::new(409, "").header("x-ms-error-code", code)]).await;
    let endpoint = format!("{}/acct", stub.base);
    let backend = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
    ]);
    let result = backend.create_bucket(&ObjectPath::default()).await;
    assert_eq!(
        stub.requests()[0].line,
        "PUT /acct/c?restype=container HTTP/1.1"
    );
    result
}

#[tokio::test]
async fn azure_already_exists_succeeds() {
    create_conflict("ContainerAlreadyExists")
        .await
        .expect("owned container");
}

#[tokio::test]
async fn azure_being_deleted_fails() {
    let err = create_conflict("ContainerBeingDeleted")
        .await
        .expect_err("being deleted");
    assert!(err.to_string().contains("ContainerBeingDeleted"), "{err}");
}

#[tokio::test]
async fn a_failed_container_call_does_not_print_the_sas() {
    let port = closed_port();
    let endpoint = format!("http://127.0.0.1:{port}/acct");
    let backend = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_SAS_KEY", "sv=2022-11-02&sig=TOPSECRET"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
    ]);
    let err = backend
        .bucket_exists(&ObjectPath::default())
        .await
        .expect_err("nothing listens");
    let text = format!("{err} {err:?}");
    assert!(!text.contains("TOPSECRET"), "{text}");
    assert!(text.contains("127.0.0.1"), "{text}");
}

const MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";

/// A `HEAD` answer for a blob, with the copy state `copy` if given.
fn blob_head(copy: Option<&'static str>) -> Reply {
    let reply = Reply::new(200, "")
        .header("Last-Modified", MODIFIED)
        .header("ETag", "\"0x1\"");
    match copy {
        Some(c) => reply.header("x-ms-copy-status", c),
        None => reply,
    }
}

/// The answer to the batch request `object_store` deletes with.
fn batch_deleted() -> Reply {
    Reply::new(
        202,
        "--b\r\nContent-Type: application/http\r\nContent-ID: 0\r\n\r\n\
             HTTP/1.1 202 Accepted\r\nx-ms-version: 2018-11-09\r\n\r\n--b--\r\n",
    )
    .header("Content-Type", "multipart/mixed; boundary=b")
}

fn storage(base: &str) -> AzureBackend {
    let endpoint = format!("{base}/acct");
    backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
    ])
}

/// Copies or moves `a b` to `c` inside one container served by `replies`.
async fn copy_in_stub(
    replies: Vec<Reply>,
    delete_source: bool,
) -> (crate::backend::stub::Stub, Result<bool>) {
    use crate::codec::sealed::{Location, Resolved};
    let stub = serve(replies).await;
    let backend: Arc<dyn Backend> = Arc::new(storage(&stub.base));
    let at = |url: &str| {
        let url = Url::parse(url).expect("url");
        let path = ObjectPath::from_url_path(url.path()).expect("path");
        Resolved {
            backend: Arc::clone(&backend),
            registry: 0,
            loc: Location { url, path },
        }
    };
    let done = crate::codec::server_side_copy(
        &at("az://c/a%20b"),
        &at("az://c/d/e"),
        if delete_source {
            Transfer::Move
        } else {
            Transfer::Copy { size: None }
        },
    )
    .await;
    (stub, done)
}

fn lines(stub: &crate::backend::stub::Stub) -> Vec<String> {
    stub.requests()
        .into_iter()
        .map(|r| r.line.split(" HTTP").next().unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn a_pending_copy_is_waited_for() {
    let replies = vec![
        Reply::new(202, ""),
        blob_head(Some("pending")),
        blob_head(Some("pending")),
        blob_head(Some("success")),
    ];
    let (stub, done) = copy_in_stub(replies, false).await;
    assert!(done.expect("copy"));
    assert_eq!(
        lines(&stub),
        [
            "PUT /acct/c/d/e",
            "HEAD /acct/c/d/e",
            "HEAD /acct/c/d/e",
            "HEAD /acct/c/d/e"
        ]
    );
    let head = stub.requests()[1].headers.to_ascii_lowercase();
    assert!(head.contains("authorization: sharedkey"), "{head}");
}

#[tokio::test]
async fn a_move_deletes_the_source_only_after_the_copy_succeeded() {
    let replies = vec![
        blob_head(None),
        Reply::new(202, ""),
        blob_head(Some("pending")),
        blob_head(Some("success")),
        blob_head(None),
        batch_deleted(),
    ];
    let (stub, done) = copy_in_stub(replies, true).await;
    assert!(done.expect("move"));
    assert_eq!(
        lines(&stub),
        [
            "HEAD /acct/c/a%20b",
            "PUT /acct/c/d/e",
            "HEAD /acct/c/d/e",
            "HEAD /acct/c/d/e",
            "HEAD /acct/c/a%20b",
            "DELETE /acct/c/a%20b"
        ]
    );
}

#[tokio::test]
async fn a_failed_copy_keeps_the_source() {
    let replies = vec![
        blob_head(None),
        Reply::new(202, ""),
        blob_head(Some("failed")).header("x-ms-copy-status-description", "bad blob"),
    ];
    let (stub, done) = copy_in_stub(replies, true).await;
    let err = done.expect_err("failed copy").to_string();
    assert!(err.contains("failed") && err.contains("bad"), "{err}");
    assert!(lines(&stub).iter().all(|l| !l.starts_with("POST")));
}

#[tokio::test]
async fn a_copy_pending_past_the_bound_is_an_error_and_keeps_the_source() {
    let mut replies = vec![blob_head(None), Reply::new(202, "")];
    replies.extend((0..60).map(|_| blob_head(Some("pending"))));
    let start = tokio::time::Instant::now();
    let (stub, done) = copy_in_stub(replies, true).await;
    let err = done.expect_err("pending").to_string();
    assert!(err.contains("still pending"), "{err}");
    assert!(err.contains("source was kept"), "{err}");
    let waited = start.elapsed();
    assert!(
        waited >= COPY_WAIT_MAX && waited < COPY_WAIT_MAX * 2,
        "{waited:?}"
    );
    assert!(lines(&stub).iter().all(|l| !l.starts_with("POST")));
}

#[tokio::test]
async fn a_failed_status_check_does_not_print_the_sas() {
    let stub = serve(vec![
        Reply::new(403, "").header("x-ms-error-code", "AuthFailed"),
    ])
    .await;
    let endpoint = format!("{}/acct", stub.base);
    let backend = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_SAS_KEY", "sv=2022-11-02&sig=TOPSECRET"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
    ]);
    let err = backend
        .finish_copy(&ObjectPath::from("x"))
        .await
        .expect_err("403");
    let text = format!("{err} {err:?}");
    assert!(matches!(err, Error::Denied(_)), "{text}");
    assert!(!text.contains("TOPSECRET"), "{text}");
    assert!(stub.requests()[0].line.contains("sig=TOPSECRET"));
}

#[test]
fn timeouts_default_to_a_day_and_five_minutes_and_the_users_win() {
    let key = |k| AzureConfigKey::Client(k);
    let default = configured("c", &Vars::from_pairs(&[]));
    let read = |b: &MicrosoftAzureBuilder, k| b.get_config_value(&key(k));
    assert_eq!(
        read(&default, ClientConfigKey::Timeout).as_deref(),
        Some("86400s")
    );
    assert_eq!(
        read(&default, ClientConfigKey::ReadTimeout).as_deref(),
        Some("300s")
    );
    let set = configured(
        "c",
        &Vars::from_pairs(&[("AZURE_TIMEOUT", "7s"), ("AZURE_READ_TIMEOUT", "9s")]),
    );
    assert_eq!(read(&set, ClientConfigKey::Timeout).as_deref(), Some("7s"));
    assert_eq!(
        read(&set, ClientConfigKey::ReadTimeout).as_deref(),
        Some("9s")
    );
}

#[test]
fn containers_of_one_registry_share_a_credential_provider() {
    let vars = Vars::from_pairs(&[("AZURE_STORAGE_ACCOUNT_NAME", "acct")]);
    let shared = Shared::default();
    let a = AzureBackend::with_shared("az", Some("a"), &vars, &shared).expect("a");
    let b = AzureBackend::with_shared("az", Some("b"), &vars, &shared).expect("b");
    assert!(Arc::ptr_eq(a.inner.credentials(), b.inner.credentials()));
    assert!(Arc::ptr_eq(
        shared.azure.get().expect("stored"),
        a.inner.credentials()
    ));
    let other = AzureBackend::new("az", Some("a"), &vars).expect("other");
    assert!(!Arc::ptr_eq(
        a.inner.credentials(),
        other.inner.credentials()
    ));
}

#[test]
fn a_store_that_skips_signing_takes_no_shared_provider() {
    let shared = Shared::default();
    let skipping = Vars::from_pairs(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_SKIP_SIGNATURE", "true"),
    ]);
    AzureBackend::with_shared("az", Some("a"), &skipping, &shared).expect("a");
    assert!(shared.azure.get().is_none());
    let signed = Vars::from_pairs(&[("AZURE_STORAGE_ACCOUNT_NAME", "acct")]);
    let first = AzureBackend::with_shared("az", Some("b"), &signed, &shared).expect("b");
    let second = AzureBackend::with_shared("az", Some("c"), &skipping, &shared).expect("c");
    assert!(!Arc::ptr_eq(
        first.inner.credentials(),
        second.inner.credentials()
    ));
}

fn copy_vars(base: &str) -> Vec<(&'static str, String)> {
    vec![
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct".to_owned()),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5".to_owned()),
        ("AZURE_STORAGE_ENDPOINT", format!("{base}/acct")),
        ("AZURE_ALLOW_HTTP", "true".to_owned()),
    ]
}

fn container(container: &str, pairs: &[(&str, String)], shared: &Shared) -> AzureBackend {
    let pairs: Vec<(&str, &str)> = pairs.iter().map(|(k, v)| (*k, v.as_str())).collect();
    AzureBackend::with_shared("az", Some(container), &Vars::from_pairs(&pairs), shared)
        .expect("build")
}

/// Backends for containers `dst` and `src` of one registry on the stub.
fn copy_pair(base: &str) -> (AzureBackend, AzureBackend) {
    let (pairs, shared) = (copy_vars(base), Shared::default());
    (
        container("dst", &pairs, &shared),
        container("src", &pairs, &shared),
    )
}

fn known(etag: &str) -> ObjectMeta {
    ObjectMeta {
        location: ObjectPath::from("a b"),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 1,
        e_tag: Some(etag.to_owned()),
        version: None,
    }
}

async fn cross_copy(
    reply: Reply,
    known: Option<&ObjectMeta>,
) -> (Result<bool>, Vec<crate::backend::stub::Request>) {
    let stub = serve(vec![reply]).await;
    let (dst, src) = copy_pair(&stub.base);
    let done = dst
        .copy_from(
            &src,
            &ObjectPath::from("a b"),
            &ObjectPath::from("d/e"),
            known,
        )
        .await;
    (done, stub.requests())
}

#[tokio::test]
async fn a_cross_container_copy_is_a_signed_copy_blob() {
    let meta = known("\"0x1\"");
    let (done, requests) = cross_copy(Reply::new(202, ""), Some(&meta)).await;
    assert!(done.expect("copy"));
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "PUT /acct/dst/d/e HTTP/1.1");
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(
        headers.contains("x-ms-copy-source: http://127.0.0.1:")
            && headers.contains("/acct/src/a%20b"),
        "{headers}"
    );
    assert!(
        headers.contains("x-ms-source-if-match: \"0x1\""),
        "{headers}"
    );
    assert!(headers.contains("authorization: sharedkey"), "{headers}");
    assert_eq!(requests[0].body.len(), 0);

    let (done, requests) = cross_copy(Reply::new(201, ""), None).await;
    assert!(done.expect("copy"));
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(!headers.contains("source-if-match"), "{headers}");
}

#[tokio::test]
async fn a_credential_that_cannot_read_the_source_streams() {
    let reply = Reply::new(403, "").header("x-ms-error-code", "CannotVerifyCopySource");
    let (done, _) = cross_copy(reply, None).await;
    assert!(!done.expect("CannotVerifyCopySource"));

    // A SAS token is for one container: nothing is sent.
    let stub = serve(vec![]).await;
    let mut pairs = copy_vars(&stub.base);
    pairs.retain(|(k, _)| *k != "AZURE_STORAGE_ACCOUNT_KEY");
    pairs.push((
        "AZURE_STORAGE_SAS_KEY",
        "sv=2022-11-02&sig=TOPSECRET".to_owned(),
    ));
    let shared = Shared::default();
    let (dst, src) = (
        container("dst", &pairs, &shared),
        container("src", &pairs, &shared),
    );
    assert!(dst.copies_from(&src));
    let done = dst
        .copy_from(&src, &ObjectPath::from("a"), &ObjectPath::from("b"), None)
        .await;
    assert!(!done.expect("sas"));
    assert!(stub.requests().is_empty());
}

#[tokio::test]
async fn a_changed_source_and_other_failures_are_errors() {
    let (done, _) = cross_copy(
        Reply::new(412, "").header("x-ms-error-code", "SourceConditionNotMet"),
        Some(&known("\"0x1\"")),
    )
    .await;
    assert!(matches!(
        done.expect_err("412"),
        Error::SourceChanged { .. }
    ));
    let (done, _) = cross_copy(
        Reply::new(403, "").header("x-ms-error-code", "AuthFailed"),
        None,
    )
    .await;
    let err = done.expect_err("403");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
    assert!(err.to_string().contains("AuthFailed"), "{err}");
    let (done, _) = cross_copy(Reply::new(409, "boom\x1b"), None).await;
    let text = done.expect_err("409").to_string();
    assert!(text.contains("boom\\u{1b}"), "{text}");
}

#[tokio::test]
async fn copies_stay_in_the_account_and_registry() {
    let stub = serve(vec![]).await;
    let (dst, src) = copy_pair(&stub.base);
    assert!(dst.copies_from(&src));

    let pairs = copy_vars(&stub.base);
    // Another registry holds another credential provider.
    assert!(!dst.copies_from(&container("src", &pairs, &Shared::default())));
    // The same registry, another account or endpoint.
    let shared = Shared::default();
    let first = container("src", &pairs, &shared);
    for (key, value) in [
        ("AZURE_STORAGE_ACCOUNT_NAME", "other"),
        ("AZURE_STORAGE_ENDPOINT", "http://other.invalid:9/acct"),
    ] {
        let mut changed = pairs.clone();
        changed.retain(|(k, _)| *k != key);
        changed.push((key, value.to_owned()));
        let other = container("src", &changed, &shared);
        assert!(
            !first.copies_from(&other) && !other.copies_from(&first),
            "{key}"
        );
    }
    // A store that skips signing, on either side.
    let mut skipping = pairs.clone();
    skipping.push(("AZURE_SKIP_SIGNATURE", "true".to_owned()));
    let skipping = container("src", &skipping, &shared);
    assert!(skipping.skip_signature);
    assert!(!first.copies_from(&skipping) && !skipping.copies_from(&first));
    // Another provider.
    let memory: Arc<dyn Backend> = Arc::new(crate::backend::TestBackend {
        store: Arc::new(object_store::memory::InMemory::new()),
        multipart: false,
    });
    assert!(!dst.copies_from(memory.as_ref()));
    assert!(
        !dst.copy_from(memory.as_ref(), &"a".into(), &"b".into(), None)
            .await
            .expect("refused")
    );
    assert!(stub.requests().is_empty());
}

/// Runs a copy or move of `src/a b` to `dst/d/e` through `server_side_copy`.
async fn copy_through_codec(
    replies: Vec<Reply>,
    delete_source: bool,
) -> (Result<bool>, Vec<String>) {
    use crate::codec::sealed::{Location, Resolved};
    let stub = serve(replies).await;
    let (dst, src) = copy_pair(&stub.base);
    let at = |backend: AzureBackend, url: &str| {
        let url = Url::parse(url).expect("url");
        let path = ObjectPath::from_url_path(url.path()).expect("path");
        Resolved {
            backend: Arc::new(backend),
            registry: 0,
            loc: Location { url, path },
        }
    };
    let done = crate::codec::server_side_copy(
        &at(src, "az://src/a"),
        &at(dst, "az://dst/d/e"),
        if delete_source {
            Transfer::Move
        } else {
            Transfer::Copy { size: None }
        },
    )
    .await;
    (done, lines(&stub))
}

#[tokio::test]
async fn a_cross_container_move_deletes_the_source_only_after_the_copy_finished() {
    let replies = vec![
        blob_head(None),
        Reply::new(202, ""),
        blob_head(Some("pending")),
        blob_head(Some("success")),
        blob_head(None),
        blob_head(None),
        batch_deleted(),
    ];
    let (done, lines) = copy_through_codec(replies, true).await;
    assert!(done.expect("move"));
    assert_eq!(
        lines,
        [
            "HEAD /acct/src/a",
            "PUT /acct/dst/d/e",
            "HEAD /acct/dst/d/e",
            "HEAD /acct/dst/d/e",
            "HEAD /acct/dst/d/e",
            "HEAD /acct/src/a",
            "DELETE /acct/src/a"
        ]
    );
}

#[tokio::test]
async fn a_failed_or_refused_cross_container_copy_keeps_the_source() {
    let failed = vec![
        blob_head(None),
        Reply::new(202, ""),
        blob_head(Some("failed")).header("x-ms-copy-status-description", "bad blob"),
    ];
    let (done, lines) = copy_through_codec(failed, true).await;
    done.expect_err("failed copy");
    assert!(lines.iter().all(|l| !l.starts_with("POST")), "{lines:?}");

    let changed = Reply::new(412, "").header("x-ms-error-code", "SourceConditionNotMet");
    let (done, lines) = copy_through_codec(vec![blob_head(None), changed], true).await;
    let err = done.expect_err("changed");
    assert!(
        matches!(&err, Error::SourceChanged { url } if url == "az://src/a"),
        "{err:?}"
    );
    assert_eq!(lines, ["HEAD /acct/src/a", "PUT /acct/dst/d/e"]);

    let denied = Reply::new(403, "").header("x-ms-error-code", "CannotVerifyCopySource");
    let (done, lines) = copy_through_codec(vec![blob_head(None), denied], true).await;
    assert!(!done.expect("stream"));
    assert_eq!(lines, ["HEAD /acct/src/a", "PUT /acct/dst/d/e"]);
}

#[tokio::test]
async fn only_a_failed_source_condition_is_a_changed_source() {
    let (done, _) = cross_copy(
        Reply::new(412, "").header("x-ms-error-code", "LeaseIdMismatchWithBlobOperation"),
        Some(&known("\"0x1\"")),
    )
    .await;
    let err = done.expect_err("412");
    assert!(matches!(err, Error::Generic(_)), "{err:?}");
}

#[tokio::test]
async fn transient_copy_failures_are_retried_up_to_three_attempts() {
    let busy = || Reply::new(503, "").header("x-ms-error-code", "ServerBusy");
    let stub = serve(vec![busy(), busy(), Reply::new(202, "")]).await;
    let (dst, src) = copy_pair(&stub.base);
    let (a, b) = (ObjectPath::from("a"), ObjectPath::from("b"));
    assert!(dst.copy_from(&src, &a, &b, None).await.expect("third"));
    assert_eq!(stub.requests().len(), 3);
    let stub = serve(vec![busy(), busy(), busy()]).await;
    let (dst, src) = copy_pair(&stub.base);
    assert!(dst.copy_from(&src, &a, &b, None).await.is_err());
    assert_eq!(stub.requests().len(), 3);
}

#[tokio::test]
async fn a_customer_provided_key_makes_the_copy_stream() {
    let stub = serve(vec![]).await;
    let pairs = copy_vars(&stub.base);
    let shared = Shared::default();
    let plain = container("dst", &pairs, &shared);
    let mut keyed = pairs.clone();
    keyed.push((
        "AZURE_STORAGE_ENCRYPTION_KEY",
        "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=".to_owned(),
    ));
    let other = container("src", &keyed, &shared);
    assert!(!plain.copies_from(&other) && !other.copies_from(&plain));
    let done = plain
        .copy_from(&other, &ObjectPath::from("a"), &ObjectPath::from("b"), None)
        .await;
    assert!(!done.expect("refused"));
    assert!(stub.requests().is_empty());
}

#[cfg(feature = "gui")]
mod list_buckets {
    use super::*;
    use crate::backend::stub::Request;

    fn page(names: &[&str], marker: &str) -> Reply {
        let containers = names
            .iter()
            .map(|n| format!("<Container><Name>{n}</Name><Properties /></Container>"))
            .collect::<Vec<_>>()
            .concat();
        let marker = if marker.is_empty() {
            "<NextMarker />".to_owned()
        } else {
            format!("<NextMarker>{marker}</NextMarker>")
        };
        Reply::new(
            200,
            format!(
                "\u{feff}<?xml version=\"1.0\"?><EnumerationResults ServiceEndpoint=\"e\">\
                     <Prefix /><Containers>{containers}</Containers>{marker}</EnumerationResults>"
            ),
        )
    }

    async fn list(replies: Vec<Reply>) -> (Result<Vec<String>>, Vec<Request>) {
        let stub = serve(replies).await;
        let endpoint = format!("{}/acct", stub.base);
        let result = backend(&[
            ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
            ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
            ("AZURE_STORAGE_ENDPOINT", &endpoint),
            ("AZURE_ALLOW_HTTP", "true"),
        ])
        .list_buckets()
        .await;
        (result, stub.requests())
    }

    #[tokio::test]
    async fn pages_are_followed_and_the_names_sorted() {
        let (names, requests) = list(vec![
            page(&["zeta", "alpha"], "1!8!Zm9v/+=="),
            page(&["mid"], ""),
        ])
        .await;
        assert_eq!(names.expect("list"), ["alpha", "mid", "zeta"]);
        assert_eq!(requests[0].line, "GET /acct/?comp=list HTTP/1.1");
        assert_eq!(
            requests[1].line,
            "GET /acct/?comp=list&marker=1%218%21Zm9v%2F%2B%3D%3D HTTP/1.1"
        );
        assert!(
            requests[0]
                .headers
                .to_ascii_lowercase()
                .contains("authorization: sharedkey acct:"),
            "{}",
            requests[0].headers
        );
    }
}

#[tokio::test]
async fn reading_an_archived_blob_is_archived() {
    use object_store::ObjectStoreExt;
    let body = "<Error><Code>BlobArchived</Code><Message>This operation is not permitted on an archived blob.</Message></Error>";
    let stub = serve(vec![Reply::new(409, body)]).await;
    let endpoint = format!("{}/acct", stub.base);
    let err = backend(&[
        ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
        ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
        ("AZURE_STORAGE_ENDPOINT", &endpoint),
        ("AZURE_ALLOW_HTTP", "true"),
    ])
    .store()
    .get(&ObjectPath::from("o"))
    .await
    .expect_err("archived");
    let err = Error::from(err);
    assert!(matches!(err, Error::Archived(_)), "{err:?}");
}

#[cfg(feature = "gui")]
mod list_page {
    use super::*;
    use crate::backend::stub::Request;

    fn blob(name: &str, props: &str) -> String {
        format!(
            "<Blob><Name>{name}</Name><Properties><Content-Length>42</Content-Length>\
                 <Last-Modified>Mon, 06 May 2024 07:08:09 GMT</Last-Modified>{props}\
                 </Properties><Metadata><Name>x</Name></Metadata></Blob>"
        )
    }

    fn page(inner: &str, marker: &str) -> Reply {
        let marker = if marker.is_empty() {
            "<NextMarker />".to_owned()
        } else {
            format!("<NextMarker>{marker}</NextMarker>")
        };
        Reply::new(
            200,
            format!(
                "\u{feff}<?xml version=\"1.0\"?><EnumerationResults ServiceEndpoint=\"e\">\
                     <Prefix>d/</Prefix><Blobs>{inner}</Blobs>{marker}</EnumerationResults>"
            ),
        )
    }

    async fn list(
        replies: Vec<Reply>,
        dir: &str,
        tokens: &[Option<&str>],
    ) -> (Vec<Result<ListPage>>, Vec<Request>) {
        let stub = serve(replies).await;
        let endpoint = format!("{}/acct", stub.base);
        let b = backend(&[
            ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
            ("AZURE_STORAGE_ACCOUNT_KEY", "a2V5"),
            ("AZURE_STORAGE_ENDPOINT", &endpoint),
            ("AZURE_ALLOW_HTTP", "true"),
        ]);
        let mut pages = Vec::new();
        for token in tokens {
            let token = token.map(str::to_owned);
            pages.push(b.list_page(&ObjectPath::from(dir), 7, token).await);
        }
        (pages, stub.requests())
    }

    #[tokio::test]
    async fn tiers_map_to_states() {
        let inner = [
            blob("d/cold", "<AccessTier>Archive</AccessTier>"),
            blob(
                "d/going",
                "<AccessTier>Archive</AccessTier>\
                     <ArchiveStatus>rehydrate-pending-to-cool</ArchiveStatus>",
            ),
            blob("d/hot", "<AccessTier>Hot</AccessTier>"),
            blob("d/cool", "<AccessTier>Cool</AccessTier>"),
            blob("d/none", ""),
            blob(
                "d/a&amp;b &lt;c&gt; \u{e9}",
                "<AccessTier>Archive</AccessTier>",
            ),
            blob("d/dir", "<ResourceType>directory</ResourceType>"),
            blob("d/", ""),
            "<BlobPrefix><Name>d/sub&amp;dir/</Name></BlobPrefix>".to_owned(),
        ]
        .concat();
        let (mut pages, requests) = list(vec![page(&inner, "")], "d", &[None]).await;
        let got = pages.remove(0).expect("list");
        let seen: Vec<_> = got
            .objects
            .iter()
            .map(|o| (o.location.as_ref(), o.state, o.class.as_deref()))
            .collect();
        assert_eq!(
            seen,
            [
                ("d/cold", ObjectState::Archived, Some("Archive")),
                ("d/going", ObjectState::Restoring, Some("Archive")),
                ("d/hot", ObjectState::Online, Some("Hot")),
                ("d/cool", ObjectState::Online, Some("Cool")),
                ("d/none", ObjectState::Online, None),
                ("d/a&b <c> \u{e9}", ObjectState::Archived, Some("Archive")),
            ]
        );
        assert_eq!(got.objects[0].size, 42);
        assert_eq!(
            got.objects[0].modified.to_rfc3339(),
            "2024-05-06T07:08:09+00:00"
        );
        let prefixes: Vec<_> = got.prefixes.iter().map(AsRef::as_ref).collect();
        assert_eq!(prefixes, ["d/sub&dir"]);
        assert_eq!(got.next, None);
        assert_eq!(
            requests[0].line,
            "GET /acct/c?restype=container&comp=list&delimiter=%2F&maxresults=7&prefix=d%2F HTTP/1.1"
        );
        assert!(
            requests[0]
                .headers
                .to_ascii_lowercase()
                .contains("authorization: sharedkey acct:"),
            "{}",
            requests[0].headers
        );
    }

    #[tokio::test]
    async fn a_marker_continues_the_listing() {
        let replies = vec![
            page(&blob("a", ""), "1!8!Zm9v/+=="),
            page(&blob("b", ""), ""),
        ];
        let tokens = [None, Some("1!8!Zm9v/+==")];
        let (mut pages, requests) = list(replies, "", &tokens).await;
        let second = pages.pop().expect("second").expect("list");
        let first = pages.pop().expect("first").expect("list");
        assert_eq!(first.next.as_deref(), Some("1!8!Zm9v/+=="));
        assert_eq!(second.next, None);
        assert_eq!(
            requests[0].line,
            "GET /acct/c?restype=container&comp=list&delimiter=%2F&maxresults=7 HTTP/1.1"
        );
        assert_eq!(
            requests[1].line,
            "GET /acct/c?restype=container&comp=list&delimiter=%2F&maxresults=7&marker=1%218%21Zm9v%2F%2B%3D%3D HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn a_busy_page_is_retried() {
        let busy = Reply::new(503, "<Error><Code>ServerBusy</Code></Error>");
        let (mut pages, requests) = list(vec![busy, page(&blob("a", ""), "")], "", &[None]).await;
        assert_eq!(pages.remove(0).expect("list").objects.len(), 1);
        assert_eq!(requests.len(), 2);
    }

    #[tokio::test]
    async fn a_denied_page_is_denied() {
        let denied = Reply::new(403, "<Error><Code>AuthorizationFailure</Code></Error>");
        let (mut pages, _) = list(vec![denied], "", &[None]).await;
        let err = pages.remove(0).expect_err("denied");
        assert!(matches!(err, Error::Denied(_)), "{err:?}");
    }
}

/// `delete_if_unchanged` of `a b` against a stub answering `replies`.
async fn conditional_delete(
    replies: Vec<Reply>,
    read: &ObjectMeta,
) -> (Result<()>, Vec<crate::backend::stub::Request>) {
    let stub = serve(replies).await;
    let (dst, _) = copy_pair(&stub.base);
    let result = crate::backend::delete_if_unchanged(&dst, &ObjectPath::from("a b"), read).await;
    (result, stub.requests())
}

fn no_match(headers: &str) -> bool {
    !headers.to_ascii_lowercase().contains("if-match")
}

#[tokio::test]
async fn a_conditional_delete_carries_the_etag() {
    let (done, requests) = conditional_delete(vec![Reply::new(202, "")], &known("\"0x1\"")).await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "DELETE /acct/dst/a%20b HTTP/1.1");
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(headers.contains("if-match: \"0x1\""), "{headers}");
    assert!(headers.contains("authorization: sharedkey"), "{headers}");
    assert!(!headers.contains("x-ms-delete-snapshots"), "{headers}");
}

#[tokio::test]
async fn a_conditional_delete_maps_the_answers() {
    let read = known("\"0x1\"");
    let code = |status, code| Reply::new(status, "").header("x-ms-error-code", code);
    let (done, requests) = conditional_delete(vec![code(412, "ConditionNotMet")], &read).await;
    let err = done.expect_err("changed");
    assert!(
        matches!(&err, Error::SourceChanged { url } if url.is_empty()),
        "{err:?}"
    );
    assert_eq!(requests.len(), 1);
    let (done, _) = conditional_delete(vec![code(404, "BlobNotFound")], &read).await;
    done.expect("gone");
    // A lease error and a blob with snapshots are plain errors.
    let (done, _) = conditional_delete(vec![code(412, "LeaseIdMissing")], &read).await;
    assert!(matches!(done.expect_err("lease"), Error::Generic(_)));
    let (done, _) = conditional_delete(vec![code(409, "SnapshotsPresent")], &read).await;
    assert!(matches!(done.expect_err("409"), Error::Generic(_)));
}

#[tokio::test]
async fn a_server_without_conditional_deletes_gets_a_plain_delete() {
    let read = known("\"0x1\"");
    let (done, requests) =
        conditional_delete(vec![Reply::new(501, ""), batch_deleted()], &read).await;
    done.expect("fallback");
    assert_eq!(requests.len(), 2);
    assert!(!no_match(&requests[0].headers));
    assert!(requests[1].line.starts_with("POST "));
    assert!(no_match(&requests[1].headers));
}

#[tokio::test]
async fn a_delete_without_an_etag_is_plain() {
    let mut read = known("x");
    read.e_tag = None;
    let (done, requests) = conditional_delete(vec![batch_deleted()], &read).await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert!(requests[0].line.starts_with("POST "));
    assert!(no_match(&requests[0].headers));
}
