use super::*;

#[tokio::test]
async fn an_unsigned_store_refuses_to_pre_sign_without_a_credential_lookup() {
    let backend = S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[("S3_ENDPOINT", "http://127.0.0.1:3900")]),
        None,
    )
    .expect("build");
    assert!(backend.skip_signature);
    // A credential lookup would go to IMDS and hang; this fails at once.
    let err = backend
        .pre_signed_urls(
            &[ObjectPath::from("o")],
            SignMethod::Get,
            Duration::from_mins(1),
            &SignOptions::default(),
        )
        .await
        .expect_err("unsigned");
    assert!(matches!(err, Error::Generic(m) if m.contains("without credentials")));
}

#[tokio::test]
async fn pre_signed_urls_carry_the_profile_session_token() {
    let (_dir, backend) = dev_backend("dev", &[]);
    let bound = SignOptions {
        content_length: Some(5),
        content_type: Some("text/plain".into()),
    };
    for options in [SignOptions::default(), bound] {
        let urls = backend
            .pre_signed_urls(
                &[ObjectPath::from("o")],
                SignMethod::Get,
                Duration::from_mins(1),
                &options,
            )
            .await
            .expect("sign");
        let url = &urls[0];
        assert!(url.contains("X-Amz-Credential=AKIDDEV%2F"), "{url}");
        assert!(url.contains("%2Feu-west-3%2Fs3%2Faws4_request"), "{url}");
        assert!(url.contains("X-Amz-Security-Token=tok"), "{url}");
    }
}

/// Headers of a bucket request, and the pre-signed URLs, of a store built
/// from `pairs` (static keys on the AWS endpoint, so nothing is sent).
async fn token_traces(pairs: &[(&str, &str)]) -> (Option<String>, Vec<String>) {
    let backend = S3Backend::new(Some("bkt"), &Vars::from_pairs(pairs), None).expect("build");
    let request = backend
        .bucket_request(Method::HEAD, Bytes::new())
        .await
        .expect("request");
    let header = request
        .headers()
        .get("x-amz-security-token")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bound = SignOptions {
        content_length: Some(5),
        content_type: Some("text/plain".into()),
    };
    let mut urls = Vec::new();
    for options in [SignOptions::default(), bound] {
        urls.extend(
            backend
                .pre_signed_urls(
                    &[ObjectPath::from("o")],
                    SignMethod::Get,
                    Duration::from_mins(1),
                    &options,
                )
                .await
                .expect("sign"),
        );
    }
    (header, urls)
}

#[tokio::test]
async fn s3_keys_ignore_the_ambient_session_token() {
    let (header, urls) = token_traces(&[
        ("S3_ACCESS_KEY_ID", "k"),
        ("S3_SECRET_ACCESS_KEY", "s"),
        ("AWS_SESSION_TOKEN", "ambient"),
    ])
    .await;
    assert_eq!(header, None);
    assert_eq!(urls.len(), 2);
    for url in urls {
        assert!(
            !url.to_ascii_lowercase().contains("security-token"),
            "{url}"
        );
        assert!(url.contains("X-Amz-Credential=k%2F"), "{url}");
    }
}

#[tokio::test]
async fn s3_keys_take_the_secret_from_the_aws_variable_when_s3_has_none() {
    let (header, urls) = token_traces(&[
        ("S3_ACCESS_KEY_ID", "k"),
        ("AWS_SECRET_ACCESS_KEY", "s"),
        ("AWS_SESSION_TOKEN", "ambient"),
    ])
    .await;
    assert_eq!(header, None);
    assert!(urls.iter().all(|u| u.contains("X-Amz-Credential=k%2F")));
}

#[test]
fn s3_keys_without_any_secret_fail_to_build() {
    let vars = Vars::from_pairs(&[("S3_ACCESS_KEY_ID", "k")]);
    assert!(S3Backend::new(Some("bkt"), &vars, None).is_err());
}

#[tokio::test]
async fn aws_keys_still_carry_the_session_token() {
    let (header, urls) = token_traces(&[
        ("AWS_ACCESS_KEY_ID", "k"),
        ("AWS_SECRET_ACCESS_KEY", "s"),
        ("AWS_SESSION_TOKEN", "tok"),
    ])
    .await;
    assert_eq!(header.as_deref(), Some("tok"));
    assert_eq!(urls.len(), 2);
    for url in urls {
        assert!(url.contains("X-Amz-Security-Token=tok"), "{url}");
    }
}

#[tokio::test]
async fn a_header_bound_url_keeps_the_request_payer() {
    let sign = |payer: &'static str| async move {
        let backend = keyed(&[("AWS_REQUEST_PAYER", payer)]);
        let mut urls = backend
            .pre_signed_urls(
                &[ObjectPath::from("o")],
                SignMethod::Put,
                Duration::from_mins(1),
                &SignOptions {
                    content_length: Some(5),
                    content_type: None,
                },
            )
            .await
            .expect("sign");
        urls.remove(0)
    };
    let url = sign("true").await;
    assert!(url.contains("x-amz-request-payer=requester"), "{url}");
    let url = sign("false").await;
    assert!(!url.contains("x-amz-request-payer"), "{url}");
}

#[tokio::test]
async fn a_bucket_name_that_is_not_a_uri_host_is_an_error_not_a_panic() {
    let backend = S3Backend::new(
        Some("a{b"),
        &Vars::from_pairs(&[
            ("S3_ACCESS_KEY_ID", "k"),
            ("S3_SECRET_ACCESS_KEY", "s"),
            ("S3_ADDRESSING_STYLE", "virtual"),
        ]),
        None,
    )
    .expect("build");
    let options = SignOptions {
        content_length: None,
        content_type: Some("text/plain".into()),
    };
    let err = backend
        .pre_signed_urls(
            &[ObjectPath::from("o")],
            SignMethod::Put,
            Duration::from_mins(1),
            &options,
        )
        .await
        .expect_err("invalid host");
    assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
}

#[tokio::test]
async fn a_content_type_that_is_not_a_header_value_is_invalid_input() {
    let (_dir, backend) = dev_backend("dev", &[]);
    let options = SignOptions {
        content_length: None,
        content_type: Some("text/plain\r\nx-evil: 1".into()),
    };
    let err = backend
        .pre_signed_urls(
            &[ObjectPath::from("o")],
            SignMethod::Put,
            Duration::from_mins(1),
            &options,
        )
        .await
        .expect_err("invalid header value");
    assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
}
