use super::*;

mod list_buckets {
    use super::*;

    fn page(names: &[&str], token: Option<&str>) -> Reply {
        let buckets = names
            .iter()
            .map(|n| format!("<Bucket><Name>{n}</Name><CreationDate>d</CreationDate></Bucket>"))
            .collect::<Vec<_>>()
            .concat();
        let token = token.map_or_else(String::new, |t| {
            format!("<ContinuationToken>{t}</ContinuationToken>")
        });
        Reply::new(
            200,
            format!(
                "<?xml version=\"1.0\"?><ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <Owner><ID>i</ID><DisplayName>me</DisplayName></Owner>\
                     <Buckets>{buckets}</Buckets>{token}</ListAllMyBucketsResult>"
            ),
        )
    }

    async fn list(replies: Vec<Reply>) -> (Result<Vec<String>>, Vec<Request>) {
        let stub = serve(replies).await;
        let result = stubbed(&stub.base).list_buckets().await;
        (result, stub.requests())
    }

    #[tokio::test]
    async fn pages_are_followed_and_the_names_sorted() {
        let (names, requests) = list(vec![
            page(&["zeta", "alpha"], Some("t/+=")),
            page(&["mid"], None),
        ])
        .await;
        assert_eq!(names.expect("list"), ["alpha", "mid", "zeta"]);
        assert_eq!(requests[0].line, "GET / HTTP/1.1");
        assert_eq!(
            requests[1].line,
            "GET /?continuation-token=t%2F%2B%3D HTTP/1.1"
        );
        assert!(
            requests[0]
                .headers
                .to_ascii_lowercase()
                .contains("authorization: aws4-hmac-sha256"),
            "{}",
            requests[0].headers
        );
    }

    #[tokio::test]
    async fn no_buckets_is_an_empty_list() {
        let (names, requests) = list(vec![page(&[], None)]).await;
        assert_eq!(names.expect("list"), Vec::<String>::new());
        assert_eq!(requests.len(), 1);
    }

    #[tokio::test]
    async fn a_denied_listing_is_denied() {
        for status in [401, 403] {
            let doc = error_document("AccessDenied", "Access Denied");
            let (result, _) = list(vec![Reply::new(status, doc)]).await;
            let err = result.expect_err("denied");
            assert!(matches!(err, Error::Denied(_)), "{err:?}");
            assert!(err.to_string().contains("AccessDenied"), "{err}");
        }
        let (result, _) = list(vec![Reply::new(500, "")]).await;
        assert!(matches!(result, Err(Error::Generic(_))));
    }

    #[tokio::test]
    async fn a_token_that_does_not_advance_is_an_error() {
        let (result, _) = list(vec![page(&["a"], Some("t")), page(&["b"], Some("t"))]).await;
        assert!(result.is_err());
    }
}

mod list_page {
    use super::*;

    fn contents(key: &str, class: Option<&str>, restore: Option<&str>) -> String {
        let class = class.map_or_else(String::new, |c| format!("<StorageClass>{c}</StorageClass>"));
        let restore = restore.map_or_else(String::new, |r| {
            format!("<RestoreStatus>{r}</RestoreStatus>")
        });
        format!(
            "<Contents><Key>{key}</Key><LastModified>2024-05-06T07:08:09.000Z</LastModified>\
                 <ETag>&quot;e&quot;</ETag><Size>42</Size>{class}{restore}</Contents>"
        )
    }

    fn page(inner: &str, next: Option<&str>) -> Reply {
        let tail = next.map_or_else(
                || "<IsTruncated>false</IsTruncated>".to_owned(),
                |t| {
                    format!(
                        "<IsTruncated>true</IsTruncated><NextContinuationToken>{t}</NextContinuationToken>"
                    )
                },
            );
        Reply::new(
            200,
            format!(
                "<?xml version=\"1.0\"?><ListBucketResult><Name>bkt</Name><Prefix>d/</Prefix>\
                     {inner}{tail}</ListBucketResult>"
            ),
        )
    }

    fn dir(path: &str) -> ObjectPath {
        ObjectPath::from(path)
    }

    const RUNNING: &str = "<IsRestoreInProgress>true</IsRestoreInProgress>";
    const RESTORED: &str = "<IsRestoreInProgress>false</IsRestoreInProgress>\
             <RestoreExpiryDate>2030-01-01T00:00:00.000Z</RestoreExpiryDate>";

    #[tokio::test]
    async fn states_and_classes_pair_with_their_own_keys() {
        let inner = [
            contents("d/std", Some("STANDARD"), None),
            contents("d/cold", Some("GLACIER"), None),
            contents("d/back", Some("GLACIER"), Some(RESTORED)),
            contents("d/going", Some("GLACIER"), Some(RUNNING)),
            contents("d/deep", Some("DEEP_ARCHIVE"), None),
            contents("d/ir", Some("GLACIER_IR"), None),
            contents("d/tier", Some("INTELLIGENT_TIERING"), None),
            contents("d/none", None, None),
            contents("d/a&amp;b &lt;c&gt; \u{e9}\u{4e2d}", Some("GLACIER"), None),
            "<CommonPrefixes><Prefix>d/sub&amp;dir/</Prefix></CommonPrefixes>".to_owned(),
            "<CommonPrefixes><Prefix>d/\u{e9}/</Prefix></CommonPrefixes>".to_owned(),
        ]
        .concat();
        let stub = serve(vec![page(&inner, None)]).await;
        let got = stubbed(&stub.base)
            .list_page(&dir("d"), 100, None)
            .await
            .expect("list");
        let seen: Vec<_> = got
            .objects
            .iter()
            .map(|o| (o.location.as_ref(), o.state, o.class.as_deref()))
            .collect();
        assert_eq!(
            seen,
            [
                ("d/std", ObjectState::Online, Some("STANDARD")),
                ("d/cold", ObjectState::Archived, Some("GLACIER")),
                ("d/back", ObjectState::Online, Some("GLACIER")),
                ("d/going", ObjectState::Restoring, Some("GLACIER")),
                ("d/deep", ObjectState::Archived, Some("DEEP_ARCHIVE")),
                ("d/ir", ObjectState::Online, Some("GLACIER_IR")),
                ("d/tier", ObjectState::Online, Some("INTELLIGENT_TIERING")),
                ("d/none", ObjectState::Online, None),
                (
                    "d/a&b <c> \u{e9}\u{4e2d}",
                    ObjectState::Archived,
                    Some("GLACIER")
                ),
            ]
        );
        assert_eq!(got.objects[0].size, 42);
        assert_eq!(
            got.objects[0].modified.to_rfc3339(),
            "2024-05-06T07:08:09+00:00"
        );
        let prefixes: Vec<_> = got.prefixes.iter().map(AsRef::as_ref).collect();
        assert_eq!(prefixes, ["d/sub&dir", "d/\u{e9}"]);
        assert_eq!(got.next, None);
        let request = &stub.requests()[0];
        assert_eq!(
            request.line,
            "GET /bkt?list-type=2&delimiter=%2F&prefix=d%2F&max-keys=100 HTTP/1.1"
        );
        let headers = request.headers.to_ascii_lowercase();
        assert!(
            headers.contains("authorization: aws4-hmac-sha256"),
            "{headers}"
        );
        assert!(
            headers.contains("x-amz-optional-object-attributes: restorestatus"),
            "{headers}"
        );
        assert!(!headers.contains("x-amz-request-payer"), "{headers}");
        // Both extra headers are part of the signature.
        let signed = headers.split("signedheaders=").nth(1).unwrap_or_default();
        assert!(
            signed.starts_with(
                "host;x-amz-content-sha256;x-amz-date;x-amz-optional-object-attributes"
            ),
            "{headers}"
        );
    }

    #[tokio::test]
    async fn a_requester_pays_bucket_is_listed_with_the_payer_header() {
        let stub = serve(vec![page("", None)]).await;
        keyed_stub(&stub.base, &[("AWS_REQUEST_PAYER", "true")])
            .list_page(&dir(""), 10, None)
            .await
            .expect("list");
        let headers = stub.requests()[0].headers.to_ascii_lowercase();
        assert!(
            headers.contains("x-amz-request-payer: requester"),
            "{headers}"
        );
        let signed = headers.split("signedheaders=").nth(1).unwrap_or_default();
        assert!(
            signed
                .split(',')
                .next()
                .unwrap_or_default()
                .contains("x-amz-request-payer"),
            "{headers}"
        );
    }

    fn keyed_stub(base: &str, extra: &[(&str, &str)]) -> S3Backend {
        let mut all = vec![
            ("S3_ENDPOINT", base),
            ("S3_ALLOW_HTTP", "true"),
            ("S3_REGION", "us-east-1"),
            ("S3_ACCESS_KEY_ID", "k"),
            ("S3_SECRET_ACCESS_KEY", "s"),
        ];
        all.extend_from_slice(extra);
        let bucket = if extra.contains(&("AWS_S3_EXPRESS", "true")) {
            "bkt--use1-az4--x-s3"
        } else {
            "bkt"
        };
        S3Backend::new(Some(bucket), &Vars::from_pairs(&all), None).expect("build")
    }

    /// An Express bucket lists through the store, whose session auth the
    /// hand-built request lacks; the store reaches AWS, not a stub, so only
    /// the choice is tested.
    #[test]
    fn only_an_express_bucket_lists_through_the_store() {
        let policy = |extra: &[(&str, &str)]| keyed_stub("http://h", extra).provider_policy;
        assert_eq!(policy(&[("AWS_S3_EXPRESS", "true")]), Policy::Express);
        assert_eq!(policy(&[("AWS_S3_EXPRESS", "false")]), Policy::None);
        assert_eq!(policy(&[]), Policy::None);
    }

    #[tokio::test]
    async fn a_busy_page_is_retried() {
        let busy = Reply::new(503, error_document("SlowDown", "later"));
        let stub = serve(vec![busy, page(&contents("a", None, None), None)]).await;
        let got = stubbed(&stub.base)
            .list_page(&dir(""), 5, None)
            .await
            .expect("list");
        assert_eq!(got.objects.len(), 1);
        assert_eq!(stub.requests().len(), 2);
    }

    #[tokio::test]
    async fn a_token_continues_the_listing() {
        let stub = serve(vec![
            page(&contents("a", None, None), Some("t/+=")),
            page(&contents("b", None, None), None),
        ])
        .await;
        let backend = stubbed(&stub.base);
        let first = backend.list_page(&dir(""), 1, None).await.expect("first");
        assert_eq!(first.next.as_deref(), Some("t/+="));
        let second = backend
            .list_page(&dir(""), 1, first.next)
            .await
            .expect("second");
        assert_eq!(second.next, None);
        let lines: Vec<_> = stub.requests().into_iter().map(|r| r.line).collect();
        assert_eq!(
            lines,
            [
                "GET /bkt?list-type=2&delimiter=%2F&max-keys=1 HTTP/1.1",
                "GET /bkt?list-type=2&delimiter=%2F&max-keys=1&continuation-token=t%2F%2B%3D HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn a_denied_page_is_denied() {
        for status in [401, 403] {
            let stub = serve(vec![Reply::new(
                status,
                error_document("AccessDenied", "Access Denied"),
            )])
            .await;
            let err = stubbed(&stub.base)
                .list_page(&dir(""), 10, None)
                .await
                .expect_err("denied");
            assert!(matches!(err, Error::Denied(_)), "{err:?}");
        }
        let stub = serve(vec![Reply::new(400, "")]).await;
        let err = stubbed(&stub.base).list_page(&dir(""), 10, None).await;
        assert!(matches!(err, Err(Error::Generic(_))));
    }
}
