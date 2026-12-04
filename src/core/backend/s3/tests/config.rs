use super::*;

async fn create(status: u16, body: String) -> (Result<()>, Vec<Request>) {
    let stub = serve(vec![Reply::new(status, body)]).await;
    let result = stubbed(&stub.base)
        .create_bucket(&ObjectPath::default())
        .await;
    (result, stub.requests())
}

#[tokio::test]
async fn create_bucket_accepts_a_bucket_we_own() {
    let doc = error_document("BucketAlreadyOwnedByYou", "Your previous request");
    assert!(create(409, doc).await.0.is_ok());
}

#[tokio::test]
async fn create_bucket_rejects_a_name_owned_by_someone_else() {
    let doc = error_document(
        "BucketAlreadyExists",
        "The requested bucket name is not available",
    );
    let err = create(409, doc).await.0.expect_err("foreign bucket");
    assert!(err.to_string().contains("BucketAlreadyExists"), "{err}");
}

#[tokio::test]
async fn create_bucket_ignores_the_name_outside_a_code_element() {
    let doc = error_document("InternalError", "BucketAlreadyOwnedByYou");
    assert!(create(500, doc).await.0.is_err());
}

#[test]
fn the_error_code_is_the_first_code_element() {
    let doc = error_document("SlowDown", "Other");
    assert_eq!(s3_error_code(&doc), Some("SlowDown"));
    assert_eq!(s3_error_code("<Code>NoEnd"), None);
    assert_eq!(s3_error_code("BucketAlreadyExists"), None);
    assert_eq!(s3_error_code(""), None);
}

#[tokio::test]
async fn bucket_calls_follow_the_stores_transport_settings() {
    let proxy = serve(vec![Reply::new(200, "")]).await;
    let backend = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[
            ("S3_ENDPOINT", "http://bucket.invalid:9"),
            ("S3_REGION", "us-east-1"),
            ("S3_ACCESS_KEY_ID", "k"),
            ("S3_SECRET_ACCESS_KEY", "s"),
            ("AWS_PROXY_URL", &proxy.base),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ]),
        None,
    )
    .expect("build");
    let transport = backend.http.transport();
    assert!(transport.allow_invalid_certificates);
    assert!(transport.allow_http, "an http endpoint allows http");
    assert!(
        backend
            .bucket_exists(&ObjectPath::default())
            .await
            .expect("exists")
    );
    assert_eq!(
        proxy.requests()[0].line,
        "HEAD http://bucket.invalid:9/bkt HTTP/1.1"
    );
}

#[test]
fn buckets_with_the_same_transport_share_a_bucket_client() {
    let shared = Shared::default();
    let build = |bucket: &str, agent: &str| {
        let vars = Vars::from_pairs(&[
            ("S3_ENDPOINT", "http://bucket.invalid:9"),
            ("S3_REGION", "us-east-1"),
            ("S3_ACCESS_KEY_ID", "k"),
            ("S3_SECRET_ACCESS_KEY", "s"),
            ("AWS_USER_AGENT", agent),
        ]);
        S3Backend::with_shared(Some(bucket), &vars, None, &shared).expect("build")
    };
    let (a, b, c) = (build("a", "x/1"), build("b", "x/1"), build("c", "x/2"));
    a.http.get().expect("a");
    assert_eq!(shared.clients.bucket_clients(), 1);
    b.http.get().expect("b");
    assert_eq!(shared.clients.bucket_clients(), 1, "same transport");
    c.http.get().expect("c");
    assert_eq!(shared.clients.bucket_clients(), 2, "other transport");
}

#[tokio::test]
async fn create_bucket_reports_401_and_403_as_denied() {
    for status in [401, 403] {
        let doc = error_document("AccessDenied", "Access Denied");
        let err = create(status, doc).await.0.expect_err("denied");
        assert!(matches!(err, Error::Denied(_)), "{err:?}");
        assert!(err.to_string().contains("AccessDenied"), "{err}");
    }
}

#[tokio::test]
async fn create_bucket_accepts_200() {
    let (result, requests) = create(200, String::new()).await;
    assert!(result.is_ok());
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "PUT /bkt HTTP/1.1");
    assert_eq!(requests[0].body.len(), 0);
    assert!(
        requests[0]
            .headers
            .to_ascii_lowercase()
            .contains("authorization: aws4-hmac-sha256"),
        "{}",
        requests[0].headers
    );
}

#[test]
fn test_endpoint_and_region_scheme_logic() {
    // The AWS default endpoint is https even when plain HTTP is allowed,
    // so bucket calls never send credentials in the clear to AWS.
    let http = S3Backend::new(
        Some("b"),
        &Vars::from_pairs(&[("S3_ALLOW_HTTP", "true")]),
        None,
    )
    .expect("build");
    assert_eq!(
        http.endpoint(),
        format!("https://s3.{}.amazonaws.com", http.region)
    );

    // A custom endpoint is used as configured.
    let custom = S3Backend::new(
        Some("b"),
        &Vars::from_pairs(&[
            ("S3_ALLOW_HTTP", "true"),
            ("S3_ENDPOINT", "http://127.0.0.1:9000"),
        ]),
        None,
    )
    .expect("build");
    assert_eq!(custom.endpoint(), "http://127.0.0.1:9000");

    let https = S3Backend::new(
        Some("b"),
        &Vars::from_pairs(&[("S3_ALLOW_HTTP", "false")]),
        None,
    )
    .expect("build");
    let endpoint_https = https.endpoint();
    assert!(
        endpoint_https.starts_with("https://"),
        "Should be https when allow_http is false, got {endpoint_https}"
    );
}

#[tokio::test]
async fn map_vars_configure_endpoint_and_region_without_env() {
    let backend = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[
            ("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:3900"),
            ("AWS_REGION", "eu-north-1"),
            ("AWS_ACCESS_KEY_ID", "k"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
        ]),
        None,
    )
    .expect("build");
    assert_eq!(backend.endpoint(), "http://127.0.0.1:3900");
    assert_eq!(backend.region, "eu-north-1");
    assert!(!backend.skip_signature);
    // The built store itself must carry the Map-provided config.
    let url = backend
        .inner
        .signed_url(Method::GET, &ObjectPath::from("o"), Duration::from_secs(60))
        .await
        .expect("sign");
    let url = url.as_str();
    assert!(url.starts_with("http://127.0.0.1:3900/"), "{url}");
    assert!(url.contains("eu-north-1"), "{url}");
    assert!(url.contains("k%2F"), "{url}");
}

#[test]
fn map_vars_without_credentials_skip_signature_for_custom_endpoint() {
    let backend = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[("S3_ENDPOINT", "http://127.0.0.1:3900")]),
        None,
    )
    .expect("build");
    assert!(backend.skip_signature);
}

#[tokio::test]
async fn an_unsigned_store_builds_bucket_requests_without_a_credential_lookup() {
    let backend = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[("S3_ENDPOINT", "http://127.0.0.1:3900/")]),
        None,
    )
    .expect("build");
    // A credential lookup would go to IMDS and hang.
    let request = backend
        .bucket_request(Method::HEAD, Bytes::new())
        .await
        .expect("request");
    assert_eq!(request.uri(), "http://127.0.0.1:3900/bkt");
    assert!(request.headers().get(http::header::AUTHORIZATION).is_none());
}

#[tokio::test]
async fn an_http_endpoint_enables_plain_http_even_when_allow_http_is_false() {
    let stub = serve(vec![Reply::new(200, "").header("ETag", "\"abc\"")]).await;
    let backend = S3Backend::new(
        Some("api-proxy"),
        &Vars::from_pairs(&[
            ("S3_ENDPOINT", stub.base.as_str()),
            ("S3_ALLOW_HTTP", "false"),
            ("S3_ACCESS_KEY_ID", "minioadmin"),
            ("S3_SECRET_ACCESS_KEY", "minioadmin"),
            ("S3_REGION", "us-east-1"),
        ]),
        None,
    )
    .expect("build");
    let path = ObjectPath::from("audit/test.txt");
    backend
        .store()
        .put(&path, Bytes::from("data").into())
        .await
        .expect("plain HTTP put");

    let requests = stub.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].line, "PUT /api-proxy/audit/test.txt HTTP/1.1");
    assert!(
        requests[0]
            .headers
            .to_ascii_lowercase()
            .contains("credential=minioadmin/"),
        "{}",
        requests[0].headers
    );
    assert_eq!(requests[0].body, b"data");
}

#[tokio::test]
async fn an_injected_map_reads_only_the_files_it_names() {
    let (_dir, vars) = profiled(
        "[profile dev]\nregion = eu-west-3\naws_access_key_id = AKIDFILE\n\
             aws_secret_access_key = s\n",
        None,
        &[("S3_ENDPOINT", "http://127.0.0.1:1")],
    );
    let backend = with_aws_profile(&vars, "dev").expect("build");
    assert_eq!(backend.region, "eu-west-3");
    let credential = backend.credential().await.expect("credential");
    assert_eq!(credential.expect("signed").key_id, "AKIDFILE");
}

#[tokio::test]
async fn an_injected_map_without_profile_files_reads_none() {
    let backend = with_aws_profile(
        &Vars::from_pairs(&[("S3_ENDPOINT", "http://127.0.0.1:1")]),
        "dev",
    )
    .expect("build");
    // Signing asks the profile, which no injected file defines.
    assert!(!backend.skip_signature);
    let err = backend.credential().await.expect_err("no files");
    let text = err.to_string();
    assert!(
        text.contains("AWS profile `dev` credentials unavailable"),
        "{text}"
    );
}

#[tokio::test]
async fn a_profile_that_the_files_do_not_define_is_named_in_the_error() {
    let (_dir, vars) = profiled(
        "[profile other]\nregion = eu-west-3\n",
        None,
        &[("S3_ENDPOINT", "http://127.0.0.1:1")],
    );
    let backend = with_aws_profile(&vars, "missing").expect("build");
    let err = backend.credential().await.expect_err("missing profile");
    assert!(
        err.to_string()
            .contains("profile `missing` was not defined"),
        "{err}"
    );
}

#[tokio::test]
async fn an_explicit_profile_beats_static_keys() {
    for key in ["S3_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"] {
        let (_dir, backend) = dev_backend(
            "dev",
            &[
                (key, "AKIDSTATIC"),
                ("S3_SECRET_ACCESS_KEY", "x"),
                ("AWS_SECRET_ACCESS_KEY", "x"),
            ],
        );
        let credential = backend.credential().await.expect("credential");
        assert_eq!(credential.expect("signed").key_id, "AKIDDEV", "{key}");
        let url = signed(&backend).await;
        assert!(url.as_str().contains("AKIDDEV"), "{key}: {url}");
    }
}

fn with_profile(pairs: &[(&str, &str)]) -> Result<S3Backend> {
    with_aws_profile(&Vars::from_pairs(pairs), "p")
}

#[test]
fn a_profile_refuses_the_global_endpoint_variable() {
    for endpoint in ["http://127.0.0.1:3900", "https://127.0.0.1:3900"] {
        let Err(Error::InvalidInput(message)) = with_profile(&[("AWS_ENDPOINT_URL", endpoint)])
        else {
            panic!("expected InvalidInput for {endpoint}");
        };
        assert!(message.contains("AWS_ENDPOINT_URL_S3"), "{message}");
        assert!(message.contains("S3_ENDPOINT"), "{message}");
        assert!(!message.contains("127.0.0.1"), "{message}");
    }
}

#[test]
fn a_profile_with_static_keys_still_refuses_the_global_endpoint() {
    let result = with_profile(&[
        ("AWS_ENDPOINT_URL", "http://127.0.0.1:3900"),
        ("AWS_ACCESS_KEY_ID", "AKIDSTATIC"),
        ("AWS_SECRET_ACCESS_KEY", "x"),
    ]);
    assert!(matches!(result, Err(Error::InvalidInput(_))));
}

#[test]
fn a_profile_accepts_the_s3_specific_endpoints() {
    // AWS_REGION keeps the profile files unread.
    for key in ["AWS_ENDPOINT_URL_S3", "S3_ENDPOINT"] {
        with_profile(&[(key, "http://127.0.0.1:3900"), ("AWS_REGION", "eu-north-1")])
            .unwrap_or_else(|e| panic!("{key}: {e}"));
    }
}

#[test]
fn an_empty_global_endpoint_counts_as_unset() {
    with_profile(&[("AWS_ENDPOINT_URL", ""), ("AWS_REGION", "eu-north-1")]).expect("build");
}

#[test]
fn without_a_profile_the_global_endpoint_still_works() {
    let backend = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[
            ("AWS_ENDPOINT_URL", "http://127.0.0.1:3900"),
            ("AWS_ACCESS_KEY_ID", "AKID"),
            ("AWS_SECRET_ACCESS_KEY", "x"),
        ]),
        None,
    )
    .expect("build");
    assert_eq!(backend.endpoint(), "http://127.0.0.1:3900");
}

#[tokio::test]
async fn region_order_and_empty_values() {
    let rows: [(&[(&str, &str)], &str); 5] = [
        (&[("S3_REGION", "s-1"), ("AWS_REGION", "a-1")], "s-1"),
        (
            &[("AWS_REGION", "a-1"), ("AWS_DEFAULT_REGION", "d-1")],
            "a-1",
        ),
        (&[("AWS_DEFAULT_REGION", "d-1")], "d-1"),
        (
            &[
                ("S3_REGION", ""),
                ("AWS_REGION", ""),
                ("AWS_DEFAULT_REGION", "d-1"),
            ],
            "d-1",
        ),
        (&[], "us-east-1"),
    ];
    for (pairs, want) in rows {
        let backend = keyed(pairs);
        assert_eq!(backend.region, want, "{pairs:?}");
        let url = signed(&backend).await;
        assert!(
            url.as_str().contains(&format!("%2F{want}%2Fs3%2F")),
            "{pairs:?}: {url}"
        );
    }
}

#[tokio::test]
async fn the_store_and_bucket_requests_use_one_endpoint() {
    let rows = [
        (
            [
                ("S3_ENDPOINT", "http://127.0.0.1:1"),
                ("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:2"),
            ],
            "127.0.0.1:1",
        ),
        (
            [
                ("AWS_ENDPOINT", "http://127.0.0.1:3"),
                ("AWS_ENDPOINT_URL", "http://127.0.0.1:4"),
            ],
            "127.0.0.1:3",
        ),
    ];
    for (pairs, host) in rows {
        let backend = keyed(&pairs);
        let url = signed(&backend).await;
        assert_eq!(url.authority(), host, "{pairs:?}");
        let request = backend
            .bucket_request(Method::HEAD, Bytes::new())
            .await
            .expect("request");
        assert_eq!(
            request.uri().authority().map(http::uri::Authority::as_str),
            Some(host)
        );
    }
}

#[tokio::test]
async fn virtual_hosted_bucket_requests_use_the_endpoint_as_is() {
    let backend = keyed(&[
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ("S3_ENDPOINT", "http://127.0.0.1:1"),
    ]);
    let request = backend
        .bucket_request(Method::PUT, Bytes::new())
        .await
        .expect("request");
    assert_eq!(request.uri(), "http://127.0.0.1:1/");

    let backend = keyed(&[
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ("AWS_REGION", "eu-west-1"),
    ]);
    let request = backend
        .bucket_request(Method::PUT, Bytes::new())
        .await
        .expect("request");
    assert_eq!(request.uri(), "https://bkt.s3.eu-west-1.amazonaws.com/");
}

/// The bucket-level URI a store with `pairs` sends to, against a custom
/// endpoint.
async fn bucket_uri(pairs: &[(&str, &str)]) -> String {
    let mut all = vec![("S3_ENDPOINT", "http://127.0.0.1:1")];
    all.extend_from_slice(pairs);
    let request = keyed(&all)
        .bucket_request(Method::PUT, Bytes::new())
        .await
        .expect("request");
    request.uri().to_string()
}

#[tokio::test]
async fn addressing_style_defaults_to_path() {
    assert_eq!(bucket_uri(&[]).await, "http://127.0.0.1:1/bkt");
}

#[tokio::test]
async fn s3_addressing_style_selects_the_style_case_insensitively() {
    assert_eq!(
        bucket_uri(&[("S3_ADDRESSING_STYLE", "virtual")]).await,
        "http://127.0.0.1:1/"
    );
    assert_eq!(
        bucket_uri(&[("S3_ADDRESSING_STYLE", "PATH")]).await,
        "http://127.0.0.1:1/bkt"
    );
}

#[tokio::test]
async fn s3_addressing_style_overrides_virtual_hosted_style_request() {
    assert_eq!(
        bucket_uri(&[
            ("S3_ADDRESSING_STYLE", "path"),
            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ])
        .await,
        "http://127.0.0.1:1/bkt"
    );
    assert_eq!(
        bucket_uri(&[
            ("S3_ADDRESSING_STYLE", "virtual"),
            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false"),
        ])
        .await,
        "http://127.0.0.1:1/"
    );
}

#[tokio::test]
async fn empty_s3_addressing_style_is_unset() {
    assert_eq!(
        bucket_uri(&[
            ("S3_ADDRESSING_STYLE", ""),
            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true")
        ])
        .await,
        "http://127.0.0.1:1/"
    );
}

#[tokio::test]
async fn object_requests_follow_s3_addressing_style() {
    let path = signed(&keyed(&[("S3_ENDPOINT", "http://127.0.0.1:1")])).await;
    assert_eq!(path.path(), "/bkt/o");

    let virtual_hosted = signed(&keyed(&[
        ("S3_ENDPOINT", "http://127.0.0.1:1"),
        ("S3_ADDRESSING_STYLE", "virtual"),
    ]))
    .await;
    // A custom endpoint is used as is in this mode: the bucket is not in the
    // path, and the endpoint is expected to be scoped to it.
    assert_eq!(virtual_hosted.host_str(), Some("127.0.0.1"));
    assert_eq!(virtual_hosted.path(), "/o");
}

#[test]
fn unknown_s3_addressing_style_is_rejected() {
    let all = [
        ("S3_ACCESS_KEY_ID", "k"),
        ("S3_SECRET_ACCESS_KEY", "s"),
        ("S3_ADDRESSING_STYLE", "hostname"),
    ];
    let err = S3Backend::new(Some("bkt"), &Vars::from_pairs(&all), None)
        .err()
        .expect("rejected");
    assert!(
        matches!(&err, Error::InvalidInput(msg) if msg.contains("S3_ADDRESSING_STYLE")),
        "{err:?}"
    );
}

/// Whether a store with `pairs` and a custom endpoint runs unsigned.
fn unsigned(pairs: &[(&str, &str)]) -> bool {
    let mut all = vec![("S3_ENDPOINT", "http://127.0.0.1:1")];
    all.extend_from_slice(pairs);
    S3Backend::new(Some("bkt"), &Vars::from_pairs(&all), None)
        .expect("build")
        .skip_signature
}

#[test]
fn half_a_web_identity_pair_is_not_a_credential_source() {
    let token = ("AWS_WEB_IDENTITY_TOKEN_FILE", "/nonexistent");
    assert!(unsigned(&[token]));
    assert!(!unsigned(&[
        token,
        ("AWS_ROLE_ARN", "arn:aws:iam::1:role/r")
    ]));
}

#[test]
fn half_a_pod_identity_pair_is_not_a_credential_source() {
    let uri = ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:2/c");
    assert!(unsigned(&[uri]));
    assert!(!unsigned(&[
        uri,
        ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/nonexistent")
    ]));
}

#[test]
fn the_relative_container_uri_alone_is_a_credential_source() {
    assert!(!unsigned(&[(
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "/c"
    )]));
}

/// A profile, the variables, and the region that must result.
type Row<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a str);

#[tokio::test]
async fn region_order_with_a_profile_region() {
    let config = format!(
        "{DEV}[profile chained]\nsource_profile = dev\naws_access_key_id = AKIDCH\n\
             aws_secret_access_key = s\n"
    );
    let rows: [Row<'_>; 6] = [
        ("dev", &[], "eu-west-3"),
        ("dev", &[("AWS_DEFAULT_REGION", "d-1")], "d-1"),
        (
            "dev",
            &[("AWS_REGION", "a-1"), ("AWS_DEFAULT_REGION", "d-1")],
            "a-1",
        ),
        ("dev", &[("S3_REGION", "s-1"), ("AWS_REGION", "a-1")], "s-1"),
        ("dev", &[("AWS_REGION", "")], "eu-west-3"),
        ("chained", &[], "eu-west-3"),
    ];
    for (profile, pairs, want) in rows {
        let (_dir, vars) = profiled(&config, None, pairs);
        let backend = with_aws_profile(&vars, profile).expect("build");
        assert_eq!(backend.region, want, "{profile} {pairs:?}");
        let url = signed(&backend).await;
        assert!(
            url.as_str().contains(&format!("%2F{want}%2Fs3%2F")),
            "{profile} {pairs:?}: {url}"
        );
    }
}

#[tokio::test]
async fn profile_keys_come_from_either_file() {
    let in_credentials = "[dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = s\n";
    let in_config = "[profile dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = s\n";
    for (config, credentials) in [
        ("[profile other]\n", Some(in_credentials)),
        (in_config, None),
    ] {
        let (_dir, vars) = profiled(config, credentials, &[]);
        let backend = with_aws_profile(&vars, "dev").expect("build");
        let credential = backend.credential().await.expect("credential");
        assert_eq!(credential.expect("signed").key_id, "AKIDDEV", "{config}");
    }
}

#[tokio::test]
async fn bucket_requests_are_signed_with_the_profile() {
    let (_dir, backend) = dev_backend("dev", &[("S3_ENDPOINT", "http://127.0.0.1:1")]);
    let request = backend
        .bucket_request(Method::HEAD, Bytes::new())
        .await
        .expect("request");
    let header = |name: &str| {
        request
            .headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    };
    let authorization = header("authorization");
    assert!(
        authorization.contains("Credential=AKIDDEV/"),
        "{authorization}"
    );
    assert!(
        authorization.contains("/eu-west-3/s3/aws4_request"),
        "{authorization}"
    );
    assert_eq!(header("x-amz-security-token"), "tok");
}

#[tokio::test]
async fn create_bucket_uses_the_profile_region() {
    let stub = serve(vec![Reply::new(200, "")]).await;
    let (_dir, backend) = dev_backend("dev", &[("S3_ENDPOINT", stub.base.as_str())]);
    backend
        .create_bucket(&ObjectPath::default())
        .await
        .expect("create");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1);
    let body = String::from_utf8_lossy(&requests[0].body);
    assert!(
        body.contains("<LocationConstraint>eu-west-3</LocationConstraint>"),
        "{body}"
    );
}

const ENDPOINT_PROFILE: &str = "[profile p]\nendpoint_url = http://127.0.0.1:9\n\
                                    region = eu-west-3\naws_access_key_id = AKIDP\n\
                                    aws_secret_access_key = s\n";

fn endpoint_backend(extra: &[(&str, &str)]) -> (tempfile::TempDir, S3Backend) {
    let (dir, vars) = profiled(ENDPOINT_PROFILE, None, extra);
    let backend = with_aws_profile(&vars, "p").expect("build");
    (dir, backend)
}

#[tokio::test]
async fn a_profile_endpoint_is_used_for_s3() {
    let (_dir, backend) = endpoint_backend(&[]);
    assert_eq!(backend.endpoint(), "http://127.0.0.1:9");
    // The http:// endpoint enables plain HTTP in the store, which signs for it.
    let url = signed(&backend).await;
    assert!(url.as_str().starts_with("http://127.0.0.1:9/"), "{url}");
}

#[tokio::test]
async fn s3_endpoint_beats_the_profile_endpoint() {
    let (_dir, backend) = endpoint_backend(&[("S3_ENDPOINT", "http://127.0.0.1:8")]);
    assert_eq!(backend.endpoint(), "http://127.0.0.1:8");
    let url = signed(&backend).await;
    assert!(url.as_str().starts_with("http://127.0.0.1:8/"), "{url}");
}

#[tokio::test]
async fn ignore_configured_endpoint_urls_drops_the_profile_endpoint() {
    let (_dir, backend) = endpoint_backend(&[("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true")]);
    assert_eq!(backend.endpoint(), "https://s3.eu-west-3.amazonaws.com");
}

/// A store for bucket `bkt` on a stub at `base`, unsigned, plus `extra`.
fn stub_store(base: &str, extra: &[(&str, &str)]) -> Arc<dyn ObjectStore> {
    let pairs = [("S3_ENDPOINT", base), ("AWS_SKIP_SIGNATURE", "true")];
    let vars = Vars::from_pairs(&[&pairs[..], extra].concat());
    Arc::clone(
        S3Backend::new(Some("bkt"), &vars, None)
            .expect("build")
            .store(),
    )
}

/// Real time, not a paused clock: the stub is a socket, and a paused clock
/// fires timers while the bytes are still in flight.
#[tokio::test]
async fn a_slow_body_is_not_cut_off() {
    // Each gap (300 ms) is shorter than the read timeout (1 s), and the
    // whole body takes longer than the timeout: only the gap counts.
    let base = crate::backend::stub::serve_slow(6, 6, Duration::from_millis(300)).await;
    let store = stub_store(&base, &[("AWS_READ_TIMEOUT", "1s")]);
    let got = store.get(&"o".into()).await.expect("get").bytes().await;
    assert_eq!(got.expect("body").len(), 6 * crate::backend::stub::CHUNK);
}

#[tokio::test]
async fn a_stalled_body_fails_after_the_read_timeout() {
    // No body bytes, then silence: the read timeout (1 s) must end the read.
    let base = crate::backend::stub::serve_slow(1, 0, Duration::ZERO).await;
    let store = stub_store(&base, &[("AWS_READ_TIMEOUT", "1s")]);
    let start = std::time::Instant::now();
    let outcome = store.get(&"o".into()).await.expect("headers").bytes().await;
    outcome.expect_err("stalled");
    assert!(
        start.elapsed() >= Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn a_read_timeout_set_by_the_user_wins() {
    let base = crate::backend::stub::serve_slow(1, 0, Duration::ZERO).await;
    let store = stub_store(&base, &[("AWS_READ_TIMEOUT", "2s")]);
    let start = std::time::Instant::now();
    let outcome = store.get(&"o".into()).await.expect("headers").bytes().await;
    outcome.expect_err("stalled");
    // The default is five minutes: failing within seconds means the user's value won.
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "{:?}",
        start.elapsed()
    );
}

fn shared_pointer(backend: &S3Backend) -> *const () {
    Arc::as_ptr(backend.inner.credentials()).cast()
}

#[test]
fn buckets_of_one_registry_share_a_credential_provider() {
    // IMDS (no keys, no endpoint) and static keys.
    for pairs in [
        &[("AWS_REGION", "eu-west-1")][..],
        &[
            ("AWS_REGION", "eu-west-1"),
            ("AWS_ACCESS_KEY_ID", "k"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
        ][..],
    ] {
        let vars = Vars::from_pairs(pairs);
        let shared = Shared::default();
        let first = S3Backend::with_shared(Some("a"), &vars, None, &shared).expect("a");
        let second = S3Backend::with_shared(Some("b"), &vars, None, &shared).expect("b");
        assert_eq!(shared_pointer(&first), shared_pointer(&second));
        let held = shared.aws.get().expect("stored");
        assert_eq!(Arc::as_ptr(held).cast::<()>(), shared_pointer(&first));
        // Another registry has its own.
        let other = S3Backend::new(Some("a"), &vars, None).expect("other");
        assert_ne!(shared_pointer(&first), shared_pointer(&other));
    }
}

#[test]
fn a_store_that_skips_signing_takes_no_shared_provider() {
    let shared = Shared::default();
    let signed = Vars::from_pairs(&[("AWS_REGION", "eu-west-1")]);
    let first = S3Backend::with_shared(Some("a"), &signed, None, &shared).expect("a");
    // A custom endpoint without credentials skips signing.
    let anonymous = Vars::from_pairs(&[("S3_ENDPOINT", "http://h"), ("S3_REGION", "r")]);
    let skipping = S3Backend::with_shared(Some("b"), &anonymous, None, &shared).expect("b");
    assert!(skipping.skip_signature);
    assert_ne!(shared_pointer(&first), shared_pointer(&skipping));
    assert_eq!(
        Arc::as_ptr(shared.aws.get().expect("stored")).cast::<()>(),
        shared_pointer(&first)
    );
    // It does not fill an empty one either.
    let empty = Shared::default();
    S3Backend::with_shared(Some("b"), &anonymous, None, &empty).expect("b");
    assert!(empty.aws.get().is_none());
}
