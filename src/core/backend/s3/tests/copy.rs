use super::*;

const COPY_RESULT: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <CopyObjectResult><ETag>\"e\"</ETag></CopyObjectResult>";

/// `copy_from` of `a b/c` to `d/e` against a stub answering `reply`.
async fn cross_copy(reply: Reply, known: Option<&ObjectMeta>) -> (Result<bool>, Vec<Request>) {
    let stub = serve(vec![reply]).await;
    let (dst, src) = copy_pair(&stub.base);
    let done = dst
        .copy_from(
            &src,
            &ObjectPath::from("a b/c"),
            &ObjectPath::from("d/e"),
            known,
        )
        .await;
    (done, stub.requests())
}

#[tokio::test]
async fn a_cross_bucket_copy_is_a_signed_copy_object() {
    let known = meta(Some("\"abc\""));
    let (done, requests) = cross_copy(Reply::new(200, COPY_RESULT), Some(&known)).await;
    assert!(done.expect("copy"));
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "PUT /bkt/d/e HTTP/1.1");
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(
        headers.contains("x-amz-copy-source: /src/a%20b/c\r\n")
            || headers.contains("x-amz-copy-source: /src/a%20b/c"),
        "{headers}"
    );
    assert!(
        headers.contains("x-amz-copy-source-if-match: \"abc\""),
        "{headers}"
    );
    assert!(
        headers.contains("authorization: aws4-hmac-sha256"),
        "{headers}"
    );
    let signed = headers
        .split("signedheaders=")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .expect("signed headers");
    assert!(signed.contains("x-amz-copy-source;"), "{signed}");
    assert!(signed.contains("x-amz-copy-source-if-match"), "{signed}");
    assert_eq!(requests[0].body.len(), 0);
}

#[tokio::test]
async fn a_copy_without_a_known_e_tag_sends_no_condition() {
    let (done, requests) = cross_copy(Reply::new(200, COPY_RESULT), None).await;
    assert!(done.expect("copy"));
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(!headers.contains("if-match"), "{headers}");
}

#[tokio::test]
async fn an_error_document_in_a_200_is_a_failure() {
    let doc = error_document("InternalError", "We encountered an internal error");
    let (done, _) = cross_copy(Reply::new(200, doc), None).await;
    let err = done.expect_err("error in 200");
    assert!(matches!(err, Error::Generic(_)), "{err:?}");
    assert!(err.to_string().contains("InternalError"), "{err}");
}

#[tokio::test]
async fn a_server_without_copy_object_streams() {
    let (done, _) = cross_copy(Reply::new(501, ""), None).await;
    assert!(!done.expect("501"));
    let doc = error_document("NotImplemented", "not here");
    let (done, _) = cross_copy(Reply::new(200, doc), None).await;
    assert!(!done.expect("NotImplemented in 200"));
}

#[tokio::test]
async fn a_changed_source_and_a_denial_are_errors() {
    let (done, _) = cross_copy(
        Reply::new(412, error_document("PreconditionFailed", "no")),
        Some(&meta(Some("\"abc\""))),
    )
    .await;
    assert!(matches!(
        done.expect_err("412"),
        Error::SourceChanged { .. }
    ));
    let (done, _) = cross_copy(Reply::new(403, error_document("AccessDenied", "no")), None).await;
    let err = done.expect_err("403");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
    assert!(err.to_string().contains("AccessDenied"), "{err}");
}

#[tokio::test]
async fn reading_or_copying_an_archived_object_is_archived() {
    let body = error_document("InvalidObjectState", "The operation is not valid");
    let stub = serve(vec![Reply::new(403, body.clone())]).await;
    let err = stubbed(&stub.base)
        .store()
        .get(&ObjectPath::from("o"))
        .await
        .expect_err("archived");
    let err = Error::from(err);
    assert!(matches!(err, Error::Archived(_)), "{err:?}");
    assert!(err.to_string().contains("InvalidObjectState"), "{err}");

    let (done, _) = cross_copy(Reply::new(403, body), None).await;
    assert!(matches!(done, Err(Error::Archived(_))), "{done:?}");
}

#[tokio::test]
async fn copies_stay_in_the_provider_account_and_endpoint() {
    let stub = serve(vec![]).await;
    let (dst, src) = copy_pair(&stub.base);
    assert!(dst.copies_from(&src));

    let refuse = |pairs: &[(&str, &str)], shared: &Shared| {
        let vars = Vars::from_pairs(pairs);
        S3Backend::with_shared(Some("src"), &vars, None, shared).expect("other")
    };
    let base = copy_vars(&stub.base);
    let with = |extra: &[(&'static str, &'static str)]| {
        let mut pairs = base.clone();
        pairs.retain(|(k, _)| !extra.iter().any(|(e, _)| e == k));
        pairs.extend_from_slice(extra);
        pairs
    };
    // Another registry holds another credential provider.
    assert!(!dst.copies_from(&refuse(&base, &Shared::default())));
    // The same registry, another endpoint, region or addressing style.
    let shared = Shared::default();
    let first = refuse(&base, &shared);
    for extra in [
        [("S3_ENDPOINT", "http://other.invalid:9")],
        [("S3_REGION", "eu-west-1")],
        [("S3_ADDRESSING_STYLE", "virtual")],
        [("AWS_REQUEST_PAYER", "true")],
    ] {
        let other = refuse(&with(&extra), &shared);
        assert!(first.copies_from(&first), "same bucket reads itself");
        assert!(!first.copies_from(&other), "{extra:?}");
        assert!(!other.copies_from(&first), "{extra:?}");
    }
    // A store that skips signing, on either side.
    let skipping = refuse(&with(&[("AWS_SKIP_SIGNATURE", "true")]), &shared);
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
async fn virtual_hosting_on_a_custom_endpoint_streams() {
    let stub = serve(vec![]).await;
    let mut pairs = copy_vars(&stub.base);
    pairs.push(("S3_ADDRESSING_STYLE", "virtual"));
    let vars = Vars::from_pairs(&pairs);
    let shared = Shared::default();
    let a = S3Backend::with_shared(Some("a"), &vars, None, &shared).expect("a");
    let b = S3Backend::with_shared(Some("b"), &vars, None, &shared).expect("b");
    assert!(!a.copies_from(&b));
}

#[test]
fn object_uris_follow_the_addressing_style() {
    let path = ObjectPath::from("d e/f");
    let path_style = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[("S3_ENDPOINT", "http://h:9/"), ("S3_REGION", "r")]),
        None,
    )
    .expect("build");
    assert_eq!(path_style.object_uri(&path), "http://h:9/bkt/d%20e/f");
    let aws = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[
            ("S3_REGION", "eu-west-1"),
            ("S3_ADDRESSING_STYLE", "virtual"),
        ]),
        None,
    )
    .expect("build");
    assert_eq!(
        aws.object_uri(&path),
        "https://bkt.s3.eu-west-1.amazonaws.com/d%20e/f"
    );
}

/// Runs a copy or move of `src bkt/a` to `bkt/b` through `server_side_copy`
/// against a stub answering `replies`.
async fn copy_through_codec(
    replies: Vec<Reply>,
    delete_source: bool,
) -> (Result<bool>, Vec<String>) {
    copy_on(serve(replies).await, delete_source).await
}

async fn copy_on(
    stub: crate::backend::stub::Stub,
    delete_source: bool,
) -> (Result<bool>, Vec<String>) {
    use crate::codec::sealed::{Location, Resolved};
    let (dst, src) = copy_pair(&stub.base);
    let at = |backend: S3Backend, url: &str| {
        let url = Url::parse(url).expect("url");
        let path = ObjectPath::from_url_path(url.path()).expect("path");
        Resolved {
            backend: Arc::new(backend),
            registry: 0,
            loc: Location { url, path },
        }
    };
    let done = crate::codec::server_side_copy(
        &at(src, "s3://src/a"),
        &at(dst, "s3://bkt/b"),
        if delete_source {
            Transfer::Move
        } else {
            Transfer::Copy { size: None }
        },
    )
    .await;
    let lines = stub
        .requests()
        .into_iter()
        .map(|r| r.line.split(" HTTP").next().unwrap_or_default().to_owned())
        .collect();
    (done, lines)
}

fn head_reply() -> Reply {
    Reply::new(200, "")
        .header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        .header("ETag", "\"0x1\"")
}

#[tokio::test]
async fn a_cross_bucket_move_deletes_the_source_only_after_the_copy() {
    let replies = vec![
        head_reply(),
        Reply::new(200, COPY_RESULT),
        head_reply(),
        head_reply(),
        Reply::new(204, ""),
    ];
    let (done, lines) = copy_through_codec(replies, true).await;
    assert!(done.expect("move"));
    assert_eq!(
        lines,
        [
            "HEAD /src/a",
            "PUT /bkt/b",
            "HEAD /bkt/b",
            "HEAD /src/a",
            "DELETE /src/a"
        ]
    );
}

#[tokio::test]
async fn a_failed_cross_bucket_copy_keeps_the_source() {
    let doc = error_document("InternalError", "oops");
    for reply in [Reply::new(200, doc.clone()), Reply::new(500, doc)] {
        let (done, lines) = copy_through_codec(vec![head_reply(), reply], true).await;
        done.expect_err("failed copy");
        assert_eq!(lines, ["HEAD /src/a", "PUT /bkt/b"]);
    }
    let changed = Reply::new(412, error_document("PreconditionFailed", "no"));
    let (done, lines) = copy_through_codec(vec![head_reply(), changed], true).await;
    let err = done.expect_err("changed");
    assert!(
        matches!(&err, Error::SourceChanged { url } if url == "s3://src/a"),
        "{err:?}"
    );
    assert_eq!(lines, ["HEAD /src/a", "PUT /bkt/b"]);
}

#[tokio::test]
async fn a_move_streams_when_the_server_cannot_copy() {
    let (done, lines) = copy_through_codec(vec![head_reply(), Reply::new(501, "")], true).await;
    assert!(!done.expect("501"));
    assert_eq!(lines, ["HEAD /src/a", "PUT /bkt/b"]);
}

#[tokio::test]
async fn a_copy_over_five_gib_streams_without_a_copy_request() {
    use crate::codec::sealed::{Location, Resolved};
    let stub = serve(vec![]).await;
    let (dst, src) = copy_pair(&stub.base);
    let at = |backend: S3Backend, url: &str| {
        let url = Url::parse(url).expect("url");
        let path = ObjectPath::from_url_path(url.path()).expect("path");
        Resolved {
            backend: Arc::new(backend),
            registry: 0,
            loc: Location { url, path },
        }
    };
    let done = crate::codec::server_side_copy(
        &at(src, "s3://src/a"),
        &at(dst, "s3://bkt/b"),
        Transfer::Copy {
            size: Some(6 << 30),
        },
    )
    .await;
    assert!(!done.expect("too large"));
    assert!(stub.requests().is_empty());
}

/// A move whose copy answer is not a `CopyObjectResult` keeps its source:
/// no request after the `PUT` deletes anything.
#[tokio::test]
async fn a_move_without_a_copy_result_keeps_the_source() {
    let keep_alive = " ".repeat(10_000);
    let trailing_error = format!("{COPY_RESULT}<Error><Code>InternalError</Code></Error>");
    let nested_error = COPY_RESULT.replace(
        "</CopyObjectResult>",
        "<Error><Code>InternalError</Code></Error></CopyObjectResult>",
    );
    let over_limit = format!("{}{COPY_RESULT}", " ".repeat(64 * 1024));
    for body in [
        "",
        "   \n  ",
        "<html>hi</html>",
        "<CopyObjectResult>",
        "<CopyObjectResult></CopyObjectResult><CopyObjectResult/>",
        &nested_error,
        &trailing_error,
        &over_limit,
        &format!("{keep_alive}<CopyObjectRes"),
    ] {
        let replies = vec![
            head_reply(),
            Reply::new(200, body),
            head_reply(),
            head_reply(),
            Reply::new(204, ""),
        ];
        let (done, lines) = copy_through_codec(replies, true).await;
        done.expect_err(body);
        assert_eq!(lines, ["HEAD /src/a", "PUT /bkt/b"], "{body:?}");
    }
    // White space, then the connection is cut.
    let (done, lines) = copy_on(serve_cut(" ".repeat(10_000)).await, true).await;
    done.expect_err("cut");
    assert!(lines.iter().all(|l| !l.starts_with("POST")), "{lines:?}");
}

#[tokio::test]
async fn keep_alive_white_space_before_the_result_is_a_success() {
    let body = format!("{}{COPY_RESULT}", " ".repeat(10_000));
    let (done, requests) = cross_copy(Reply::new(200, body), None).await;
    assert!(done.expect("copy"));
    assert_eq!(requests.len(), 1);
    // And an error document after it is a failure.
    let doc = format!(
        "{}{}",
        " ".repeat(10_000),
        error_document("InternalError", "late")
    );
    let (done, _) = cross_copy(Reply::new(200, doc), None).await;
    assert!(
        done.expect_err("late error")
            .to_string()
            .contains("InternalError")
    );
}

#[tokio::test]
async fn a_move_keeps_the_source_when_the_destination_is_smaller() {
    let short = Reply::new(200, "hello")
        .header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        .header("ETag", "\"0x1\"");
    let replies = vec![head_reply(), Reply::new(200, COPY_RESULT), short];
    let (done, lines) = copy_through_codec(replies, true).await;
    assert!(
        done.expect_err("size")
            .to_string()
            .contains("source was kept")
    );
    assert_eq!(lines, ["HEAD /src/a", "PUT /bkt/b", "HEAD /bkt/b"]);
}

#[tokio::test]
async fn transient_copy_failures_are_retried_up_to_three_attempts() {
    let busy = || Reply::new(503, error_document("SlowDown", "later"));
    let (done, requests) = cross_copy_all(vec![
        busy(),
        Reply::new(500, ""),
        Reply::new(200, COPY_RESULT),
    ])
    .await;
    assert!(done.expect("third attempt"));
    assert_eq!(requests.len(), 3);
    let (done, requests) = cross_copy_all(vec![busy(), busy(), busy()]).await;
    assert!(done.is_err());
    assert_eq!(requests.len(), 3);
    // Other answers are final, and so is a 2xx.
    let (done, requests) =
        cross_copy_all(vec![Reply::new(403, error_document("AccessDenied", "no"))]).await;
    assert!(done.is_err());
    assert_eq!(requests.len(), 1);
    let (done, requests) = cross_copy_all(vec![Reply::new(200, "")]).await;
    assert!(done.is_err());
    assert_eq!(requests.len(), 1);
}

async fn cross_copy_all(replies: Vec<Reply>) -> (Result<bool>, Vec<Request>) {
    let stub = serve(replies).await;
    let (dst, src) = copy_pair(&stub.base);
    let done = dst
        .copy_from(&src, &ObjectPath::from("a"), &ObjectPath::from("b"), None)
        .await;
    (done, stub.requests())
}

#[tokio::test]
async fn provider_side_encryption_and_express_make_the_copy_stream() {
    let stub = serve(vec![]).await;
    let base = copy_vars(&stub.base);
    let build = |extra: &[(&'static str, &'static str)], shared: &Shared| {
        let mut pairs = base.clone();
        pairs.extend_from_slice(extra);
        let vars = Vars::from_pairs(&pairs);
        // An Express bucket name carries the zone.
        let bucket = if extra.contains(&("AWS_S3_EXPRESS", "true")) {
            "src--use1-az4--x-s3"
        } else {
            "src"
        };
        S3Backend::with_shared(Some(bucket), &vars, None, shared).expect("build")
    };
    let key = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
    let shared = Shared::default();
    let plain = build(&[], &shared);
    let express_off = build(&[("AWS_S3_EXPRESS", "false")], &shared);
    assert!(plain.copies_from(&express_off));
    for extra in [
        &[("AWS_SERVER_SIDE_ENCRYPTION", "AES256")][..],
        &[
            ("AWS_SERVER_SIDE_ENCRYPTION", "aws:kms"),
            ("AWS_SSE_KMS_KEY_ID", "k"),
        ][..],
        &[
            ("AWS_SERVER_SIDE_ENCRYPTION", "aws:kms"),
            ("AWS_SSE_BUCKET_KEY_ENABLED", "true"),
        ][..],
        &[
            ("AWS_SERVER_SIDE_ENCRYPTION", "sse-c"),
            ("AWS_SSE_CUSTOMER_KEY_BASE64", key),
        ][..],
        &[("AWS_S3_EXPRESS", "true")][..],
    ] {
        let other = build(extra, &shared);
        assert!(!plain.copies_from(&other), "{extra:?}");
        assert!(!other.copies_from(&plain), "{extra:?}");
        let done = plain
            .copy_from(&other, &ObjectPath::from("a"), &ObjectPath::from("b"), None)
            .await;
        assert!(!done.expect("refused"), "{extra:?}");
    }
    assert!(stub.requests().is_empty());
}

/// Bucket and object calls name the host the store signs for.
#[tokio::test]
async fn raw_calls_use_the_dual_stack_host_of_the_store() {
    use object_store::signer::Signer as _;
    let path = ObjectPath::from("k");
    for style in ["path", "virtual"] {
        for dualstack in ["true", "false"] {
            let store = S3Backend::new(
                Some("bkt"),
                &Vars::from_pairs(&[
                    ("S3_REGION", "eu-west-1"),
                    ("S3_ADDRESSING_STYLE", style),
                    ("S3_ACCESS_KEY_ID", "a"),
                    ("S3_SECRET_ACCESS_KEY", "s"),
                    ("AWS_USE_DUALSTACK_ENDPOINT", dualstack),
                ]),
                None,
            )
            .expect("build");
            let signed = store
                .inner
                .signed_url(Method::GET, &path, std::time::Duration::from_secs(60))
                .await
                .expect("sign");
            let raw = Url::parse(&store.object_uri(&path)).expect("url");
            assert_eq!(signed.host_str(), raw.host_str(), "{style} {dualstack}");
            assert_eq!(signed.path(), raw.path(), "{style} {dualstack}");
            assert_eq!(raw.as_str().contains("dualstack"), dualstack == "true");
        }
    }
}
