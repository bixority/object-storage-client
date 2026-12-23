use super::*;

/// The answer to the multi-object delete a plain delete of the store sends.
fn delete_result() -> Reply {
    Reply::new(
        200,
        "<DeleteResult><Deleted><Key>a</Key></Deleted></DeleteResult>",
    )
}

/// `delete_if_unchanged` of `a b/c` against a stub answering `replies`.
async fn conditional_delete(replies: Vec<Reply>, read: &ObjectMeta) -> (Result<()>, Vec<Request>) {
    let stub = serve(replies).await;
    let (dst, _) = copy_pair(&stub.base);
    let result = crate::backend::delete_if_unchanged(&dst, &ObjectPath::from("a b/c"), read).await;
    (result, stub.requests())
}

#[tokio::test]
async fn a_conditional_delete_signs_the_if_match_header() {
    let (done, requests) =
        conditional_delete(vec![Reply::new(204, "")], &meta(Some("\"abc\""))).await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "DELETE /bkt/a%20b/c HTTP/1.1");
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(headers.contains("if-match: \"abc\""), "{headers}");
    let auth = headers
        .lines()
        .find(|l| l.starts_with("authorization:"))
        .expect("authorization");
    let signed = auth.split("signedheaders=").nth(1).expect("signed headers");
    assert!(
        signed
            .split(',')
            .next()
            .unwrap_or_default()
            .contains("if-match"),
        "{auth}"
    );
}

/// `delete_if_unchanged` on `bucket` against a stub, through a backend that
/// `extra` configures.
async fn conditional_delete_with(
    bucket: &str,
    extra: &[(&str, &str)],
    replies: Vec<Reply>,
) -> (Result<()>, Vec<Request>) {
    let stub = serve(replies).await;
    let mut all = vec![
        ("S3_ENDPOINT", stub.base.as_str()),
        ("S3_ALLOW_HTTP", "true"),
        ("S3_REGION", "us-east-1"),
        ("S3_ACCESS_KEY_ID", "k"),
        ("S3_SECRET_ACCESS_KEY", "s"),
    ];
    all.extend_from_slice(extra);
    let backend = S3Backend::new(Some(bucket), &Vars::from_pairs(&all), None).expect("build");
    let (path, read) = (ObjectPath::from("a b/c"), meta(Some("\"abc\"")));
    let result = crate::backend::delete_if_unchanged(&backend, &path, &read).await;
    (result, stub.requests())
}

#[tokio::test]
async fn a_virtual_hosted_conditional_delete_uses_the_custom_endpoint() {
    let (done, requests) = conditional_delete_with(
        "bkt",
        &[("S3_ADDRESSING_STYLE", "virtual")],
        vec![Reply::new(204, "")],
    )
    .await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "DELETE /a%20b/c HTTP/1.1");
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(headers.contains("if-match: \"abc\""), "{headers}");
}

#[tokio::test]
async fn a_requester_pays_conditional_delete_carries_the_payer_header() {
    let (done, requests) = conditional_delete_with(
        "bkt",
        &[("AWS_REQUEST_PAYER", "true")],
        vec![Reply::new(204, "")],
    )
    .await;
    done.expect("delete");
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(
        headers.contains("x-amz-request-payer: requester"),
        "{headers}"
    );
    assert!(headers.contains("if-match: \"abc\""), "{headers}");
}

/// An Express bucket deletes through the store, whose session auth the
/// hand-built request lacks. With signing skipped the store needs no
/// session, so the stub sees the store's own bulk delete, not the raw
/// conditional `DELETE`.
#[tokio::test]
async fn an_express_conditional_delete_falls_back_to_the_plain_delete() {
    let (done, requests) = conditional_delete_with(
        "bkt--use1-az4--x-s3",
        &[("AWS_S3_EXPRESS", "true"), ("AWS_SKIP_SIGNATURE", "true")],
        vec![delete_result()],
    )
    .await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0]
            .line
            .starts_with("POST /bkt--use1-az4--x-s3?delete"),
        "{}",
        requests[0].line
    );
    let headers = requests[0].headers.to_ascii_lowercase();
    assert!(!headers.contains("if-match"), "{headers}");
}

#[tokio::test]
async fn a_conditional_delete_maps_the_answers() {
    let read = meta(Some("\"abc\""));
    let failed = error_document("PreconditionFailed", "no");
    for status in [412, 409] {
        let (done, requests) =
            conditional_delete(vec![Reply::new(status, failed.clone())], &read).await;
        let err = done.expect_err("changed");
        assert!(
            matches!(&err, Error::SourceChanged { url } if url.is_empty()),
            "{err:?}"
        );
        assert_eq!(requests.len(), 1);
    }
    let (done, _) = conditional_delete(
        vec![Reply::new(404, error_document("NoSuchKey", "x"))],
        &read,
    )
    .await;
    done.expect("gone");
    let denied = error_document("AccessDenied", "no");
    let (done, _) = conditional_delete(vec![Reply::new(403, denied)], &read).await;
    assert!(matches!(done.expect_err("403"), Error::Denied(_)));
}

#[tokio::test]
async fn a_server_without_conditional_deletes_gets_a_plain_delete() {
    let read = meta(Some("\"abc\""));
    let replies = vec![Reply::new(501, ""), delete_result()];
    let (done, requests) = conditional_delete(replies, &read).await;
    done.expect("fallback");
    assert_eq!(requests.len(), 2);
    assert!(
        requests[0]
            .headers
            .to_ascii_lowercase()
            .contains("if-match")
    );
    assert!(requests[1].line.starts_with("POST /bkt?delete"));
    assert!(
        !requests[1]
            .headers
            .to_ascii_lowercase()
            .contains("if-match")
    );

    let not_implemented = error_document("NotImplemented", "no");
    let replies = vec![Reply::new(400, not_implemented), delete_result()];
    let (done, requests) = conditional_delete(replies, &read).await;
    done.expect("fallback");
    assert_eq!(requests.len(), 2);
}

#[tokio::test]
async fn a_delete_without_an_etag_is_plain() {
    let (done, requests) = conditional_delete(vec![delete_result()], &meta(None)).await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert!(
        !requests[0]
            .headers
            .to_ascii_lowercase()
            .contains("if-match")
    );
    let (done, requests) =
        conditional_delete(vec![delete_result()], &meta(Some("bad\nvalue"))).await;
    done.expect("delete");
    assert_eq!(requests.len(), 1);
    assert!(
        !requests[0]
            .headers
            .to_ascii_lowercase()
            .contains("if-match")
    );
}

/// A failed credential lookup is not a request without an answer: the helper
/// runs once, and the call fails without the retry pauses.
#[cfg(all(unix, feature = "aws-profile"))]
#[tokio::test]
async fn a_failing_credential_helper_is_asked_once() {
    let log = tempfile::NamedTempFile::new().expect("log");
    let config = format!(
        "[profile p]\nregion = us-east-1\ncredential_process = echo x >> {}; exit 1\n",
        log.path().display()
    );
    let (_dir, vars) = profiled(&config, None, &[]);
    let profile = AwsProfile::new("p".into(), &vars);
    let backend = S3Backend::new(Some("bkt"), &vars, Some(&profile)).expect("build");
    let result = backend
        .try_delete_if_unchanged(&ObjectPath::from("a"), &meta(Some("\"e\"")))
        .await;
    assert!(result.is_err());
    let runs = std::fs::read_to_string(log.path())
        .expect("log")
        .lines()
        .count();
    assert_eq!(runs, 1);
}
