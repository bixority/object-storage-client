use super::*;
use crate::backend::stub::{Reply, Request, serve};
use object_store::ClientConfigKey;

/// Runs `create_bucket` against a stub that answers `replies` in order.
async fn create(replies: Vec<Reply>) -> (Result<()>, Vec<Request>) {
    let stub = serve(replies).await;
    let backend = GcsBackend::new(
        "gs",
        Some("bkt"),
        &Vars::from_pairs(&[
            ("GCS_BASE_URL", &stub.base),
            ("GOOGLE_CLOUD_PROJECT", "proj"),
            ("GOOGLE_BEARER_TOKEN", "tok"),
        ]),
    )
    .expect("build");
    let result = backend.create_bucket(&ObjectPath::default()).await;
    (result, stub.requests())
}

// Emulators end the document with a newline.
const LISTED: &str = "{\"items\":[{\"name\":\"bkt\"}]}\n";

#[tokio::test]
async fn gcs_create_bucket_sends_the_name_as_json() {
    let (result, requests) = create(vec![Reply::new(200, "{}")]).await;
    result.expect("created");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("json");
    assert_eq!(body, serde_json::json!({ "name": "bkt" }));
}

#[tokio::test]
async fn gcs_conflict_on_an_owned_bucket_succeeds() {
    let (result, requests) = create(vec![Reply::new(409, ""), Reply::new(200, LISTED)]).await;
    result.expect("owned bucket");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].line, "POST /storage/v1/b?project=proj HTTP/1.1");
    assert_eq!(
        requests[1].line,
        "GET /storage/v1/b?project=proj&prefix=bkt&maxResults=1&fields=items/name HTTP/1.1"
    );
}

#[tokio::test]
async fn gcs_conflict_on_a_foreign_bucket_fails() {
    let answers = [
        (200, "{}"),
        (200, r#"{"items":[{"name":"bkt-other"}]}"#),
        (200, "not json"),
        (403, ""),
        (404, ""),
    ];
    for (status, body) in answers {
        let (result, _) = create(vec![Reply::new(409, ""), Reply::new(status, body)]).await;
        let err = result.expect_err("foreign bucket");
        let text = err.to_string();
        assert!(text.contains("`bkt`"), "{text}");
        assert!(text.contains("another project"), "{text}");
    }
}

#[tokio::test]
async fn gcs_forbidden_creation_is_denied() {
    for status in [401, 403] {
        let (result, _) = create(vec![Reply::new(status, "")]).await;
        let err = result.expect_err("denied");
        assert!(matches!(err, Error::Denied(_)), "{err:?}");
    }
    let (result, _) = create(vec![Reply::new(500, "")]).await;
    assert!(matches!(result, Err(Error::Generic(_))));
}

/// A backend that runs unsigned, with no token, against `base`.
fn unsigned(base: &str) -> GcsBackend {
    GcsBackend::new(
        "gs",
        Some("bkt"),
        &Vars::from_pairs(&[
            ("GCS_BASE_URL", base),
            ("GOOGLE_CLOUD_PROJECT", "proj"),
            ("GOOGLE_SKIP_SIGNATURE", "true"),
        ]),
    )
    .expect("build")
}

#[tokio::test]
async fn skip_signature_never_reaches_the_credential_provider() {
    let stub = serve(vec![Reply::new(200, "{}"), Reply::new(200, "{}")]).await;
    let backend = unsigned(&stub.base);
    // The credential provider would try the GCE metadata server, which
    // cannot be redirected here, so a short limit separates the two.
    let calls = async {
        assert!(backend.bucket_exists(&ObjectPath::default()).await?);
        backend.create_bucket(&ObjectPath::default()).await
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), calls)
        .await
        .expect("no credential lookup")
        .expect("calls");
    for request in stub.requests() {
        let headers = request.headers.to_ascii_lowercase();
        assert!(!headers.contains("authorization"), "{headers}");
    }
    assert!(backend.signer().is_none());
}

fn paths(n: usize) -> Vec<ObjectPath> {
    (0..n).map(|i| ObjectPath::from(format!("o{i}"))).collect()
}

#[tokio::test]
async fn signing_runs_several_at_a_time_and_keeps_the_order() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (running, peak) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let paths = paths(20);
    let signing = (0..paths.len()).map(|index| {
        let (running, peak) = (&running, &peak);
        async move {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            // Earlier paths finish later, so unordered output would show.
            tokio::time::sleep(Duration::from_millis(40 - 2 * index as u64)).await;
            running.fetch_sub(1, Ordering::SeqCst);
            Ok(Url::parse(&format!("https://h/{index}")).expect("url"))
        }
    });
    let urls = sign_ordered(signing).await.expect("signed");
    let want: Vec<_> = (0..20).map(|i| format!("https://h/{i}")).collect();
    assert_eq!(urls, want);
    assert_eq!(peak.load(Ordering::SeqCst), SIGN_CONCURRENCY);
}

#[tokio::test]
async fn the_first_failed_signature_fails_the_call() {
    let paths = paths(12);
    let signing = paths.iter().map(|path| {
        let name = path.to_string();
        async move {
            if name == "o3" || name == "o9" {
                Err(object_store::Error::Generic {
                    store: "GCS",
                    source: format!("{name} refused").into(),
                })
            } else {
                Ok(Url::parse("https://h/x").expect("url"))
            }
        }
    });
    let result = sign_ordered(signing).await;
    let err = result.expect_err("fails").to_string();
    assert!(err.contains("o3 refused"), "{err}");
}

#[test]
fn bucket_calls_allow_plain_http_for_an_emulator() {
    // `object_store`'s GCS builder allows http by default.
    let backend = unsigned("http://127.0.0.1:4443");
    assert!(backend.http.transport().allow_http);
    let invalid = GcsBackend::new(
        "gs",
        Some("bkt"),
        &Vars::from_pairs(&[("GOOGLE_ALLOW_INVALID_CERTIFICATES", "true")]),
    )
    .expect("build");
    assert!(invalid.http.transport().allow_invalid_certificates);
}

#[test]
fn base_url_falls_back_to_the_stores_google_base_url() {
    let base = |pairs: &[(&str, &str)]| {
        let vars = Vars::from_pairs(pairs);
        base_url(&vars, &configured("b", &vars))
    };
    assert_eq!(
        base(&[("GOOGLE_BASE_URL", "http://127.0.0.1:4443/")]),
        "http://127.0.0.1:4443"
    );
    assert_eq!(
        base(&[
            ("GCS_BASE_URL", "http://127.0.0.1:1"),
            ("GOOGLE_BASE_URL", "http://127.0.0.1:2")
        ]),
        "http://127.0.0.1:1"
    );
}

#[test]
fn base_url_defaults_to_googleapis() {
    let base = |pairs: &[(&str, &str)]| {
        let vars = Vars::from_pairs(pairs);
        base_url(&vars, &configured("b", &vars))
    };
    assert_eq!(base(&[]), "https://storage.googleapis.com");
    assert_eq!(
        base(&[("GCS_BASE_URL", "  ")]),
        "https://storage.googleapis.com"
    );
}

#[test]
fn base_url_override_drops_trailing_slash() {
    let vars = Vars::from_pairs(&[("GCS_BASE_URL", "http://127.0.0.1:4443/")]);
    assert_eq!(
        base_url(&vars, &configured("b", &vars)),
        "http://127.0.0.1:4443"
    );
}

#[test]
fn bearer_is_sent_only_over_https() {
    let client = reqwest::Client::new();
    let header = |base: &str, token: Option<&str>| {
        with_bearer(client.get("http://localhost/x"), base, token)
            .build()
            .expect("request")
            .headers()
            .get(http::header::AUTHORIZATION)
            .cloned()
    };
    assert!(header("https://storage.googleapis.com", Some("tok")).is_some());
    assert!(header("HTTPS://example.com", Some("tok")).is_some());
    assert!(header("http://127.0.0.1:4443", Some("tok")).is_none());
    assert!(header("https://storage.googleapis.com", Some("")).is_none());
    assert!(header("https://storage.googleapis.com", None).is_none());
}

#[test]
fn timeouts_default_to_a_day_and_five_minutes_and_the_users_win() {
    let key = |k| GoogleConfigKey::Client(k);
    let default = configured("b", &Vars::from_pairs(&[]));
    assert_eq!(
        default
            .get_config_value(&key(ClientConfigKey::Timeout))
            .as_deref(),
        Some("86400s")
    );
    assert_eq!(
        default
            .get_config_value(&key(ClientConfigKey::ReadTimeout))
            .as_deref(),
        Some("300s")
    );
    let set = configured(
        "b",
        &Vars::from_pairs(&[("GOOGLE_TIMEOUT", "7s"), ("GOOGLE_READ_TIMEOUT", "9s")]),
    );
    assert_eq!(
        set.get_config_value(&key(ClientConfigKey::Timeout))
            .as_deref(),
        Some("7s")
    );
    assert_eq!(
        set.get_config_value(&key(ClientConfigKey::ReadTimeout))
            .as_deref(),
        Some("9s")
    );
}

const KEY: &str =
    r#"{"private_key": "k", "private_key_id": "i", "client_email": "e", "disable_oauth": true}"#;

#[test]
fn buckets_of_one_registry_share_credential_providers() {
    let vars = Vars::from_pairs(&[("GOOGLE_SERVICE_ACCOUNT_KEY", KEY)]);
    let shared = Shared::default();
    let a = GcsBackend::with_shared("gs", Some("a"), &vars, &shared).expect("a");
    let b = GcsBackend::with_shared("gs", Some("b"), &vars, &shared).expect("b");
    assert!(Arc::ptr_eq(a.inner.credentials(), b.inner.credentials()));
    assert!(Arc::ptr_eq(
        a.inner.signing_credentials(),
        b.inner.signing_credentials()
    ));
    let (held, signing) = shared.gcs.get().expect("stored");
    assert!(Arc::ptr_eq(held, a.inner.credentials()));
    assert!(Arc::ptr_eq(signing, a.inner.signing_credentials()));
    let other = GcsBackend::new("gs", Some("a"), &vars).expect("other");
    assert!(!Arc::ptr_eq(
        a.inner.credentials(),
        other.inner.credentials()
    ));
}

#[test]
fn a_store_that_skips_signing_takes_no_shared_provider() {
    let shared = Shared::default();
    let vars = Vars::from_pairs(&[("GOOGLE_SKIP_SIGNATURE", "true")]);
    GcsBackend::with_shared("gs", Some("a"), &vars, &shared).expect("a");
    assert!(shared.gcs.get().is_none());
    let signed = Vars::from_pairs(&[("GOOGLE_SERVICE_ACCOUNT_KEY", KEY)]);
    let first = GcsBackend::with_shared("gs", Some("b"), &signed, &shared).expect("b");
    let skipping = GcsBackend::with_shared("gs", Some("c"), &vars, &shared).expect("c");
    assert!(!Arc::ptr_eq(
        first.inner.credentials(),
        skipping.inner.credentials()
    ));
}

fn rewrite_vars(base: &str) -> Vec<(&str, &str)> {
    vec![("GCS_BASE_URL", base), ("GOOGLE_BEARER_TOKEN", "tok")]
}

/// Backends for buckets `bkt` (destination) and `src` of one registry,
/// talking to the stub at `base`.
fn rewrite_pair(base: &str) -> (GcsBackend, GcsBackend) {
    let vars = Vars::from_pairs(&rewrite_vars(base));
    let shared = Shared::default();
    let build =
        |bucket| GcsBackend::with_shared("gs", Some(bucket), &vars, &shared).expect("build");
    (build("bkt"), build("src"))
}

fn meta(version: Option<&str>) -> ObjectMeta {
    ObjectMeta {
        location: ObjectPath::from("a"),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 1,
        e_tag: None,
        version: version.map(str::to_owned),
    }
}

fn partial(token: &str) -> Reply {
    Reply::new(
        200,
        format!("{{\"done\":false,\"rewriteToken\":\"{token}\",\"totalBytesRewritten\":\"1\"}}"),
    )
}

fn done() -> Reply {
    Reply::new(200, "{\"done\":true,\"resource\":{\"name\":\"d/e\"}}")
}

/// `copy_from` of `a b/c` to `d/e` against a stub answering `replies`.
async fn rewrite(replies: Vec<Reply>, known: Option<&ObjectMeta>) -> (Result<bool>, Vec<Request>) {
    let stub = serve(replies).await;
    let (dst, src) = rewrite_pair(&stub.base);
    let result = dst
        .copy_from(
            &src,
            &ObjectPath::from("a b/c"),
            &ObjectPath::from("d/e"),
            known,
        )
        .await;
    (result, stub.requests())
}

#[tokio::test]
async fn a_cross_bucket_copy_is_one_rewrite() {
    let known = meta(Some("1234"));
    let (result, requests) = rewrite(vec![done()], Some(&known)).await;
    assert!(result.expect("rewrite"));
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].line,
        "POST /storage/v1/b/src/o/a%20b%2Fc/rewriteTo/b/bkt/o/d%2Fe\
             ?ifSourceGenerationMatch=1234 HTTP/1.1"
    );
    assert_eq!(requests[0].body.len(), 0);
}

#[tokio::test]
async fn a_rewrite_without_a_known_generation_sends_no_condition() {
    let (result, requests) = rewrite(vec![done()], None).await;
    assert!(result.expect("rewrite"));
    assert!(!requests[0].line.contains('?'), "{}", requests[0].line);
}

#[tokio::test]
async fn a_rewrite_continues_with_its_token_until_done() {
    let known = meta(Some("7"));
    let replies = vec![partial("T 1"), partial("T2"), done()];
    let (result, requests) = rewrite(replies, Some(&known)).await;
    assert!(result.expect("rewrite"));
    let queries: Vec<_> = requests
        .iter()
        .map(|r| r.line.split('?').nth(1).unwrap_or_default().to_owned())
        .collect();
    assert_eq!(
        queries,
        [
            "ifSourceGenerationMatch=7 HTTP/1.1",
            "ifSourceGenerationMatch=7&rewriteToken=T%201 HTTP/1.1",
            "ifSourceGenerationMatch=7&rewriteToken=T2 HTTP/1.1",
        ]
    );
}

#[tokio::test]
async fn a_rewrite_token_without_a_generation_starts_the_query() {
    let (result, requests) = rewrite(vec![partial("T 1"), partial("T2"), done()], None).await;
    assert!(result.expect("rewrite"));
    let queries: Vec<_> = requests
        .iter()
        .map(|r| r.line.split('?').nth(1).unwrap_or_default().to_owned())
        .collect();
    assert_eq!(
        queries,
        [
            "",
            "rewriteToken=T%201 HTTP/1.1",
            "rewriteToken=T2 HTTP/1.1"
        ]
    );
}

#[tokio::test]
async fn a_rewrite_that_never_finishes_stops_at_the_bound() {
    let replies = (0..REWRITE_CALLS_MAX).map(|_| partial("T")).collect();
    let (result, requests) = rewrite(replies, None).await;
    let err = result.expect_err("bound");
    assert!(err.to_string().contains("source was kept"), "{err}");
    assert_eq!(requests.len(), REWRITE_CALLS_MAX);
}

#[tokio::test]
async fn an_unfinished_rewrite_without_a_token_is_an_error() {
    let (result, requests) = rewrite(vec![Reply::new(200, "{\"done\":false}")], None).await;
    assert!(result.is_err());
    assert_eq!(requests.len(), 1);
    let (result, _) = rewrite(vec![Reply::new(200, "not json")], None).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn a_failed_rewrite_is_an_error_and_a_changed_source_is_reported() {
    let (result, _) = rewrite(vec![Reply::new(412, "{}")], Some(&meta(Some("1")))).await;
    assert!(matches!(
        result.expect_err("412"),
        Error::SourceChanged { .. }
    ));
    let (result, _) = rewrite(vec![Reply::new(403, "denied\x1b[31m")], None).await;
    let err = result.expect_err("403");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
    assert!(err.to_string().contains("denied\\u{1b}"), "{err}");
    let (result, _) = rewrite(vec![Reply::new(500, "boom")], None).await;
    assert!(matches!(result.expect_err("500"), Error::Generic(_)));
}

#[tokio::test]
async fn rewrites_stay_in_the_provider_origin_and_registry() {
    let stub = serve(vec![]).await;
    let (dst, src) = rewrite_pair(&stub.base);
    assert!(dst.copies_from(&src));

    let build = |pairs: &[(&str, &str)], shared: &Shared| {
        GcsBackend::with_shared("gs", Some("src"), &Vars::from_pairs(pairs), shared).expect("other")
    };
    // Another registry holds other credential providers.
    assert!(!dst.copies_from(&build(&rewrite_vars(&stub.base), &Shared::default())));
    // The same registry, another origin or a store that skips signing.
    let shared = Shared::default();
    let first = build(&rewrite_vars(&stub.base), &shared);
    let moved = build(
        &[
            ("GCS_BASE_URL", "http://other.invalid:9"),
            ("GOOGLE_BEARER_TOKEN", "tok"),
        ],
        &shared,
    );
    assert!(!first.copies_from(&moved) && !moved.copies_from(&first));
    let skipping = build(
        &[
            ("GCS_BASE_URL", &stub.base),
            ("GOOGLE_SKIP_SIGNATURE", "true"),
        ],
        &shared,
    );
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

#[tokio::test]
async fn each_rewrite_call_is_retried_up_to_three_attempts() {
    let busy = || Reply::new(503, "{}");
    let (result, requests) =
        rewrite(vec![busy(), partial("T"), busy(), busy(), done()], None).await;
    assert!(result.expect("rewrite"));
    assert_eq!(requests.len(), 5);
    let (result, requests) = rewrite(vec![busy(), busy(), busy()], None).await;
    assert!(result.is_err());
    assert_eq!(requests.len(), 3);
}

#[cfg(feature = "gui")]
mod list_buckets {
    use super::*;

    fn backend(base: &str, extra: &[(&str, &str)]) -> GcsBackend {
        let mut pairs = vec![("GCS_BASE_URL", base), ("GOOGLE_BEARER_TOKEN", "tok")];
        pairs.extend_from_slice(extra);
        GcsBackend::new("gs", Some("bkt"), &Vars::from_pairs(&pairs)).expect("build")
    }

    async fn list(replies: Vec<Reply>) -> (Result<Vec<String>>, Vec<Request>) {
        let stub = serve(replies).await;
        let result = backend(&stub.base, &[("GOOGLE_CLOUD_PROJECT", "my proj")])
            .list_buckets()
            .await;
        (result, stub.requests())
    }

    #[tokio::test]
    async fn pages_are_followed_and_the_names_sorted() {
        let (names, requests) = list(vec![
            Reply::new(
                200,
                r#"{"items":[{"name":"zeta"},{"name":"al\u0026pha"}],"nextPageToken":"p/1"}"#,
            ),
            Reply::new(200, "{\"items\":[{\"name\":\"mid\"}]}\n"),
        ])
        .await;
        assert_eq!(names.expect("list"), ["al&pha", "mid", "zeta"]);
        let query = "fields=items/name,nextPageToken";
        assert_eq!(
            requests[0].line,
            format!("GET /storage/v1/b?project=my%20proj&{query} HTTP/1.1")
        );
        assert_eq!(
            requests[1].line,
            format!("GET /storage/v1/b?project=my%20proj&{query}&pageToken=p%2F1 HTTP/1.1")
        );
    }

    #[tokio::test]
    async fn no_buckets_is_an_empty_list() {
        for body in ["{}", r#"{"items":[]}"#] {
            let (names, _) = list(vec![Reply::new(200, body)]).await;
            assert!(names.expect("list").is_empty(), "{body}");
        }
    }

    #[tokio::test]
    async fn without_a_project_no_request_is_sent() {
        let stub = serve(vec![]).await;
        let err = backend(&stub.base, &[])
            .list_buckets()
            .await
            .expect_err("no project");
        assert!(err.to_string().contains("GOOGLE_CLOUD_PROJECT"), "{err}");
        assert!(stub.requests().is_empty());
    }
}

/// `delete_if_unchanged` of `a b/c` against a stub answering `replies`.
/// A JSON API batch reply to a one-object delete: `status_line` is the embedded
/// answer for the object. The store matches parts by the index after `+` in
/// `Content-ID`, so the batch id is arbitrary.
fn batch_delete_reply(status_line: &str) -> Reply {
    let body = format!(
        "--batch_reply\r\nContent-Type: application/http\r\n\
         Content-ID: <response-batch+0>\r\n\r\n{status_line}\r\n\r\n\r\n--batch_reply--\r\n"
    );
    Reply::new(200, body).header("Content-Type", "multipart/mixed; boundary=batch_reply")
}

async fn conditional_delete(replies: Vec<Reply>, read: &ObjectMeta) -> (Result<()>, Vec<Request>) {
    let stub = serve(replies).await;
    // The store, which a plain delete goes through, talks to the stub too.
    let mut pairs = rewrite_vars(&stub.base);
    pairs.push(("GOOGLE_BASE_URL", &stub.base));
    let dst = GcsBackend::with_shared(
        "gs",
        Some("bkt"),
        &Vars::from_pairs(&pairs),
        &Shared::default(),
    )
    .expect("build");
    let result = crate::backend::delete_if_unchanged(&dst, &ObjectPath::from("a b/c"), read).await;
    (result, stub.requests())
}

#[tokio::test]
async fn a_conditional_delete_carries_the_generation() {
    let (done, requests) = conditional_delete(vec![Reply::new(204, "")], &meta(Some("1234"))).await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].line,
        "DELETE /storage/v1/b/bkt/o/a%20b%2Fc?ifGenerationMatch=1234 HTTP/1.1"
    );
}

#[tokio::test]
async fn a_conditional_delete_maps_the_answers() {
    let read = meta(Some("7"));
    let (done, requests) = conditional_delete(vec![Reply::new(412, "{}")], &read).await;
    let err = done.expect_err("changed");
    assert!(
        matches!(&err, Error::SourceChanged { url } if url.is_empty()),
        "{err:?}"
    );
    assert_eq!(requests.len(), 1);
    let (done, _) = conditional_delete(vec![Reply::new(404, "{}")], &read).await;
    done.expect("gone");
    let (done, _) = conditional_delete(vec![Reply::new(409, "{}")], &read).await;
    assert!(matches!(done.expect_err("409"), Error::Generic(_)));
}

#[tokio::test]
async fn a_server_without_conditional_deletes_gets_a_plain_delete() {
    let replies = vec![
        Reply::new(501, ""),
        batch_delete_reply("HTTP/1.1 204 No Content"),
    ];
    let (done, requests) = conditional_delete(replies, &meta(Some("7"))).await;
    done.expect("fallback");
    assert_eq!(requests.len(), 2);
    assert!(requests[0].line.contains("ifGenerationMatch=7"));
    // The plain delete is one JSON API batch request for the one object.
    assert!(
        requests[1].line.starts_with("POST /batch/storage/v1 "),
        "{}",
        requests[1].line
    );
}

#[tokio::test]
async fn a_delete_without_a_usable_generation_is_plain() {
    for version in [None, Some("0"), Some("abc")] {
        let reply = batch_delete_reply("HTTP/1.1 204 No Content");
        let (done, requests) = conditional_delete(vec![reply], &meta(version)).await;
        done.expect("delete");
        assert_eq!(requests.len(), 1, "{version:?}");
        assert!(
            requests[0].line.starts_with("POST /batch/storage/v1 "),
            "{version:?}"
        );
        assert!(
            !requests[0].line.contains("ifGenerationMatch"),
            "{version:?}"
        );
    }
}
