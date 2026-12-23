use super::super::stub;
use super::*;
use object_store::aws::AmazonS3Builder;
use std::collections::HashMap;

#[tokio::test]
async fn transport_errors_never_carry_the_query() {
    let port = stub::closed_port();
    let client = stub::client();
    let e = client
        .get(format!(
            "http://127.0.0.1:{port}/c?restype=container&sig=TOPSECRET"
        ))
        .send()
        .await
        .expect_err("nothing listens");
    let err = request_failed("Signed request", e);
    let text = format!("{err} {err:?}");
    assert!(!text.contains("TOPSECRET"), "{text}");
    assert!(!text.contains("restype"), "{text}");
    assert!(text.contains("127.0.0.1"), "{text}");
}

async fn error_body_of(body: Vec<u8>) -> String {
    let body = String::from_utf8(body).expect("utf-8 body");
    let stub = stub::serve(vec![stub::Reply::new(500, body)]).await;
    let client = stub::client();
    let response = client
        .get(format!("{}/", stub.base))
        .send()
        .await
        .expect("get");
    error_body(response).await
}

/// `bucket_exists_from_response` on a HEAD answered with `reply`.
async fn probe(reply: stub::Reply) -> Result<bool> {
    let stub = stub::serve(vec![reply]).await;
    let client = stub::client();
    let response = client.head(&stub.base).send().await.expect("head");
    bucket_exists_from_response(response, "Azure").await
}

#[tokio::test]
async fn denied_probes_are_errors() {
    let err = probe(stub::Reply::new(401, "")).await.expect_err("401");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
    assert!(err.to_string().contains("401"), "{err}");
    let err = probe(stub::Reply::new(403, "")).await.expect_err("403");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
    let err = probe(stub::Reply::new(500, "")).await.expect_err("500");
    assert!(matches!(err, Error::Generic(_)), "{err:?}");

    let err = probe(stub::Reply::new(403, "").header("x-ms-error-code", "AuthenticationFailed"))
        .await
        .expect_err("403 with a code");
    let text = err.to_string();
    assert!(
        text.contains("403") && text.contains("AuthenticationFailed"),
        "{text}"
    );

    let err = probe(stub::Reply::new(403, "")).await.expect_err("403");
    let text = err.to_string();
    assert!(text.contains("403") && text.contains("denied"), "{text}");
}

#[tokio::test]
async fn found_and_missing_buckets() {
    assert!(probe(stub::Reply::new(200, "")).await.expect("200"));
    assert!(!probe(stub::Reply::new(404, "")).await.expect("404"));
}

#[tokio::test]
async fn error_bodies_are_capped_and_stripped_of_control_characters() {
    let mut body = b"\x1b[31mred\x07 text\n".to_vec();
    body.extend(std::iter::repeat_n(b'a', 100_000));
    let text = error_body_of(body).await;
    assert!(
        text.starts_with("\\u{1b}[31mred\\u{7} text\\u{a}a"),
        "{text}"
    );
    assert!(text.contains("...[+"), "{text}");
    assert!(text.len() < 4096 + 32, "{} bytes", text.len());
    assert!(!text.chars().any(crate::text::is_unsafe_char));

    let text = error_body_of("a\u{202E}b\u{2066}".as_bytes().to_vec()).await;
    assert_eq!(text, "a\\u{202e}b\\u{2066}");

    assert_eq!(error_body_of(b"short".to_vec()).await, "short");
}

#[test]
fn an_oversized_single_chunk_is_capped_before_it_is_appended() {
    let chunk = vec![b'x'; DOCUMENT_LIMIT * 2];
    let mut body = Vec::with_capacity(DOCUMENT_LIMIT);
    append_capped(&mut body, &chunk, DOCUMENT_LIMIT);
    assert_eq!(body, chunk[..DOCUMENT_LIMIT]);
    assert_eq!(body.capacity(), DOCUMENT_LIMIT);

    let mut body = Vec::with_capacity(16);
    body.extend_from_slice(b"prefix");
    append_capped(&mut body, &chunk, 8);
    assert_eq!(body, b"prefixxx");
    assert_eq!(body.capacity(), 16);
}

#[tokio::test(start_paused = true)]
async fn a_request_that_never_gets_an_answer_is_sent_three_times() {
    let port = stub::closed_port();
    let client = stub::client();
    let request = client
        .put(format!("http://127.0.0.1:{port}/"))
        .build()
        .expect("request");
    let start = tokio::time::Instant::now();
    let result = send_with_retry(&client, request, "Copy").await;
    assert!(result.is_err());
    // Two pauses, so three attempts.
    assert_eq!(start.elapsed(), Duration::from_millis(600));
}

const SENTINEL: &str = "SENTINEL-TOKEN-0123";

fn hex(text: &str) -> String {
    crate::hex::encode(text.as_bytes())
}

fn s3_signature_error() -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>\
             <Code>SignatureDoesNotMatch</Code>\
             <Message>The request signature we calculated does not match</Message>\
             <AWSAccessKeyId>AKIDEXAMPLE</AWSAccessKeyId>\
             <StringToSign>AWS4-HMAC-SHA256 {SENTINEL}</StringToSign>\
             <SignatureProvided>abc</SignatureProvided>\
             <CanonicalRequest>GET\n/k\nx-amz-security-token:{SENTINEL}\n</CanonicalRequest>\
             <CanonicalRequestBytes>{}</CanonicalRequestBytes>\
             <Token-0>{SENTINEL}</Token-0>\
             <RequestId>R1</RequestId><HostId>H1</HostId></Error>",
        hex(SENTINEL)
    )
}

#[test]
fn signature_mismatch_bodies_lose_the_canonical_request() {
    let body = s3_signature_error();
    let text = redact_error_body(&body);
    assert!(!text.contains(SENTINEL), "{text}");
    assert!(!text.contains(&hex(SENTINEL)), "{text}");
    assert!(
        text.contains("<Code>SignatureDoesNotMatch</Code>"),
        "{text}"
    );
    assert!(text.contains("does not match</Message>"), "{text}");
    assert!(text.contains("<RequestId>R1</RequestId>"), "{text}");
}

#[test]
fn azure_authentication_detail_is_dropped() {
    let body = format!(
        "<?xml version=\"1.0\"?><Error><Code>AuthenticationFailed</Code>\
             <Message>Server failed to authenticate the request.</Message>\
             <AuthenticationErrorDetail>The MAC signature found in the HTTP request is not \
             the same. String-to-Sign: x-ms-encryption-key:{SENTINEL}</AuthenticationErrorDetail>\
             </Error>"
    );
    let text = redact_error_body(&body);
    assert!(!text.contains(SENTINEL), "{text}");
    assert!(text.contains("<Code>AuthenticationFailed</Code>"), "{text}");
}

fn azure_authentication_error() -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n<Error><Code>AuthenticationFailed</Code>\
             <Message>Server failed to authenticate the request.</Message>\
             <AuthenticationErrorDetail>String-to-Sign: x-ms-encryption-key:{SENTINEL}\
             </AuthenticationErrorDetail></Error>"
    )
}

#[test]
fn a_leading_byte_order_mark_does_not_bypass_redaction() {
    let body = azure_authentication_error();
    for text in [
        format!("\u{feff}{body}"),
        format!("\u{feff} \n\u{feff}{body}"),
        body.replace("?>\r\n", "?>\u{feff}\r\n"),
        body.replace("<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n", "\u{feff}"),
    ] {
        let text = redact_error_body(&text);
        assert!(!text.contains(SENTINEL), "{text}");
        assert_eq!(
            text,
            "<Error><Code>AuthenticationFailed</Code>\
                 <Message>Server failed to authenticate the request.</Message></Error>"
        );
    }
}

#[test]
fn a_root_with_attributes_is_redacted() {
    let body = azure_authentication_error()
        .replace("<Error>", "<Error xmlns=\"urn:x\"\n note=\"a&gt;b\">");
    let text = redact_error_body(&body);
    assert!(!text.contains(SENTINEL), "{text}");
    assert!(
        text.starts_with("<Error><Code>AuthenticationFailed</Code>"),
        "{text}"
    );
    // A different root, or a longer name, is not an `Error` document.
    for other in [
        "<Errors><Code>x</Code></Errors>",
        "<html><body>502</body></html>",
    ] {
        assert_eq!(redact_error_body(other), other);
    }
}

#[tokio::test]
async fn a_byte_order_mark_does_not_bypass_error_body_redaction() {
    let mut body = b"\xEF\xBB\xBF".to_vec();
    body.extend_from_slice(azure_authentication_error().as_bytes());
    let text = error_body_of(body).await;
    assert!(!text.contains(SENTINEL), "{text}");
    assert!(text.contains("<Code>AuthenticationFailed</Code>"), "{text}");
}

#[test]
fn a_body_cut_mid_element_stays_clean() {
    let body = s3_signature_error();
    let cut = body.find(SENTINEL).expect("sentinel") + 4;
    // Cut inside StringToSign, then inside CanonicalRequest.
    for end in [cut, body.rfind("CanonicalRequest>").expect("tag") - 10] {
        let text = redact_error_body(&body[..end]);
        assert!(!text.contains("SENTINEL"), "{text}");
        assert!(text.contains("SignatureDoesNotMatch"), "{text}");
    }
}

#[test]
fn non_xml_bodies_pass_through() {
    let json = r#"{"error":{"code":403,"message":"Access denied: <b>x</b>"}}"#;
    assert_eq!(redact_error_body(json), json);
    assert_eq!(redact_error_body("plain <text>"), "plain <text>");
    assert_eq!(redact_error_body(""), "");
}

#[test]
fn a_failed_creation_is_denied_only_for_401_and_403() {
    let status = |c| reqwest::StatusCode::from_u16(c).expect("status");
    for code in [401, 403] {
        let err = create_failed("S3 CreateBucket", status(code), "AccessDenied");
        assert!(matches!(err, Error::Denied(_)), "{err:?}");
        assert!(err.to_string().contains("AccessDenied"), "{err}");
    }
    let err = create_failed("S3 CreateBucket", status(500), "boom");
    assert!(matches!(err, Error::Generic(_)), "{err:?}");
    assert!(err.to_string().contains("HTTP 500"), "{err}");
}

#[test]
fn an_archived_object_is_told_from_a_denied_or_conflicting_call() {
    let status = |c| reqwest::StatusCode::from_u16(c).expect("status");
    let err = create_failed(
        "S3 CopyObject",
        status(403),
        "<Code>InvalidObjectState</Code>",
    );
    assert!(matches!(err, Error::Archived(_)), "{err:?}");
    assert!(err.to_string().contains("restored"), "{err}");
    let err = create_failed("Azure Copy Blob", status(409), "BlobArchived <Error/>");
    assert!(matches!(err, Error::Archived(_)), "{err:?}");
    assert!(err.to_string().contains("rehydrated"), "{err}");
    // The code alone does not count under another status.
    let err = create_failed("S3 CopyObject", status(403), "<Code>AccessDenied</Code>");
    assert!(matches!(err, Error::Denied(_)), "{err:?}");
    let err = create_failed("Azure Copy Blob", status(409), "BlobAlreadyExists");
    assert!(matches!(err, Error::Generic(_)), "{err:?}");
    let err = create_failed("Azure Copy Blob", status(500), "BlobArchived");
    assert!(matches!(err, Error::Generic(_)), "{err:?}");
}

fn plain() -> Transport {
    Transport {
        allow_http: true,
        no_system_proxy: true,
        ..Transport::default()
    }
}

#[test]
fn the_transport_is_read_from_the_stores_client_keys() {
    use object_store::aws::AmazonS3ConfigKey;
    let vars = Vars::from_pairs(&[
        ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ("AWS_PROXY_URL", "http://proxy.invalid:3128"),
        ("AWS_PROXY_EXCLUDES", "localhost"),
        ("AWS_USER_AGENT", "agent/1"),
        ("AWS_HTTP2_ONLY", "true"),
        ("AWS_DISABLE_SYSTEM_CERTIFICATES", "true"),
    ]);
    let builder = vars
        .entries("AWS_", AmazonS3ConfigKey::Client)
        .fold(AmazonS3Builder::new(), |b, (k, v)| b.with_config(k, v));
    let got = Transport::read(
        |k| builder.get_config_value(&AmazonS3ConfigKey::Client(k)),
        &vars,
    );
    assert_eq!(
        got,
        Transport {
            allow_http: false,
            allow_invalid_certificates: true,
            no_system_certificates: true,
            // `object_store`'s own default.
            http1_only: true,
            http2_only: true,
            proxy_url: Some("http://proxy.invalid:3128".into()),
            proxy_ca_certificate: None,
            proxy_excludes: Some("localhost".into()),
            user_agent: Some("agent/1".into()),
            no_system_proxy: true,
        }
    );
    assert!(!Transport::read(|_| None, &Vars::Env).no_system_proxy);
}

#[test]
fn an_isolated_map_honours_the_system_proxy() {
    let vars = Vars::Map {
        vars: Arc::default(),
        system_proxy: true,
    };
    assert!(!Transport::read(|_| None, &vars).no_system_proxy);
    assert!(Transport::read(|_| None, &Vars::map(HashMap::new())).no_system_proxy);
}

#[tokio::test]
async fn the_proxy_setting_reaches_the_bucket_client() {
    use crate::backend::stub::{Reply, serve};
    let proxy = serve(vec![Reply::new(200, "")]).await;
    let transport = Transport {
        proxy_url: Some(proxy.base.clone()),
        user_agent: Some("agent/1".into()),
        ..plain()
    };
    let client = BucketClient::new(transport, &Arc::default());
    let response = client
        .get()
        .expect("client")
        .get("http://bucket.invalid:9/x")
        .send()
        .await
        .expect("through the proxy");
    assert_eq!(response.status(), 200);
    let seen = proxy.requests();
    assert_eq!(seen[0].line, "GET http://bucket.invalid:9/x HTTP/1.1");
    assert!(
        seen[0]
            .headers
            .to_ascii_lowercase()
            .contains("user-agent: agent/1"),
        "{}",
        seen[0].headers
    );
}

#[test]
fn a_bad_proxy_is_an_error_when_the_client_is_first_needed() {
    let client = BucketClient::new(
        Transport {
            proxy_url: Some("not a url".into()),
            ..plain()
        },
        &Arc::default(),
    );
    let err = client.get().expect_err("bad proxy");
    assert!(err.to_string().contains("HTTP client"), "{err}");
}

#[tokio::test]
async fn plain_http_needs_allow_http() {
    let client = BucketClient::new(
        Transport {
            no_system_proxy: true,
            ..Transport::default()
        },
        &Arc::default(),
    );
    let err = client
        .get()
        .expect("client")
        .get("http://127.0.0.1:9/")
        .send()
        .await
        .expect_err("https only");
    assert!(err.is_builder(), "{err}");
}

#[tokio::test]
async fn the_bucket_client_does_not_follow_redirects() {
    use crate::backend::stub::{Reply, serve};
    let target = serve(vec![Reply::new(200, "")]).await;
    let location: &'static str = Box::leak(format!("{}/x", target.base).into_boxed_str());
    let first = serve(vec![Reply::new(302, "").header("Location", location)]).await;
    let client = BucketClient::new(plain(), &Arc::default());
    let response = client
        .get()
        .expect("client")
        .get(format!("{}/x", first.base))
        .send()
        .await
        .expect("answer");
    assert_eq!(response.status(), 302);
    assert!(target.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_silent_server_cannot_hang_a_bucket_request() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    // Accepts and then says nothing.
    let silent = tokio::spawn(async move {
        let (conn, _) = listener.accept().await.expect("accept");
        std::future::pending::<()>().await;
        drop(conn);
    });
    let client = BucketClient::new(plain(), &Arc::default());
    let err = client
        .get()
        .expect("client")
        .get(format!("http://{addr}/"))
        .send()
        .await
        .expect_err("timed out");
    assert!(err.is_timeout(), "{err}");
    silent.abort();
}

/// A signed-looking request to `base`.
fn copy_request(base: &str) -> HttpRequest {
    http::Request::put(format!("{base}/k"))
        .body(object_store::client::HttpRequestBody::empty())
        .expect("request")
}

#[tokio::test]
async fn a_copy_may_take_longer_than_a_bucket_call() {
    let base = stub::serve_slow(1, 1, Duration::from_millis(300)).await;
    let client = BucketClient::new(plain(), &Arc::default());
    let limit = Duration::from_secs(20);
    let answer = client.send_copy(copy_request(&base), limit).await;
    let body = read_whole(answer.expect("answer"), 4096)
        .await
        .expect("body");
    assert_eq!(body.len(), stub::CHUNK);
}

/// The limit covers the attempts together: a silent server does not get it
/// three times.
#[tokio::test]
async fn the_attempts_of_a_copy_share_one_limit() {
    // Connections wait in the backlog: nobody ever answers.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("addr"));
    let client = BucketClient::new(plain(), &Arc::default());
    let start = Instant::now();
    let limit = Duration::from_secs(1);
    let result = client.send_copy(copy_request(&base), limit).await;
    drop(listener);
    assert!(result.is_err());
    let took = start.elapsed();
    // One limit and the two pauses of 0.6 s, not three limits.
    assert!(took >= limit && took < 2 * limit + limit / 2, "{took:?}");
}
