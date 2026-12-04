use super::*;
use object_store::aws::AmazonS3Builder;
#[cfg(feature = "http")]
use object_store::http::HttpBuilder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, RetryConfig};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A body that carries `frames` but declares an exact size of 2^50.
struct Liar(VecDeque<Bytes>);

impl Body for Liar {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        Poll::Ready(self.0.pop_front().map(|b| Ok(Frame::data(b))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(1 << 50)
    }
}

/// Answers every request with `status` and two 3000-byte frames under a
/// body that claims to be 2^50 bytes long.
#[derive(Debug, Clone)]
struct Hostile {
    status: u16,
}

#[async_trait]
impl HttpService for Hostile {
    async fn call(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let frames = VecDeque::from([Bytes::from(vec![b'x'; 3000]), Bytes::from(vec![b'y'; 3000])]);
        let mut response = HttpResponse::new(HttpResponseBody::new(Liar(frames)));
        *response.status_mut() = http::StatusCode::from_u16(self.status).expect("status");
        Ok(response)
    }
}

impl HttpConnector for Hostile {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

fn bounded(status: u16) -> BoundedConnector<Hostile> {
    BoundedConnector(Hostile { status })
}

/// Counts the clients its inner connector is asked to build.
#[derive(Debug)]
struct Counting(Arc<AtomicUsize>);

impl HttpConnector for Counting {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Hostile { status: 200 }.connect(options)
    }
}

/// A store for `bucket` whose clients come from `cache`.
fn s3_over(cache: &Arc<ClientCache>, built: &Arc<AtomicUsize>, bucket: &str, allow_http: bool) {
    let connector = BoundedConnector(SharedConnector {
        inner: Counting(Arc::clone(built)),
        cache: Arc::clone(cache),
    });
    AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region("us-east-1")
        .with_access_key_id("k")
        .with_secret_access_key("s")
        .with_endpoint("http://example.invalid")
        .with_allow_http(allow_http)
        .with_http_connector(connector)
        .build()
        .expect("s3");
}

#[test]
fn stores_with_the_same_options_share_a_client() {
    let cache = Arc::<ClientCache>::default();
    let built = Arc::<AtomicUsize>::default();
    let count = || built.load(Ordering::SeqCst);
    s3_over(&cache, &built, "a", true);
    assert_eq!(count(), 1);
    // Another bucket, the same options.
    s3_over(&cache, &built, "b", true);
    assert_eq!(count(), 1);
    // Other options need their own client.
    s3_over(&cache, &built, "a", false);
    assert_eq!(count(), 2);
    s3_over(&cache, &built, "c", false);
    assert_eq!(count(), 2);
}

#[test]
fn a_full_client_cache_starts_over() {
    let cache = Arc::<ClientCache>::default();
    let built = Arc::<AtomicUsize>::default();
    let count = || built.load(Ordering::SeqCst);
    let connector = SharedConnector {
        inner: Counting(Arc::clone(&built)),
        cache: Arc::clone(&cache),
    };
    for n in 0..MAX_SHARED_CLIENTS {
        let options =
            ClientOptions::new().with_user_agent(format!("agent-{n}").try_into().expect("agent"));
        connector.connect(&options).expect("connect");
    }
    assert_eq!(count(), MAX_SHARED_CLIENTS);
    connector.connect(&ClientOptions::new()).expect("connect");
    assert_eq!(cache.clients.lock().expect("lock").len(), 1);
    assert!(!format!("{cache:?}").contains("agent"));
}

fn request() -> HttpRequest {
    http::Request::new(object_store::client::HttpRequestBody::empty())
}

#[tokio::test]
async fn oversized_error_bodies_are_capped() {
    let client = bounded(403)
        .connect(&ClientOptions::new())
        .expect("connect");
    let response = client.execute(request()).await.expect("response");
    assert_eq!(response.status(), 403);
    let body = response.into_body().bytes().await.expect("body");
    assert_eq!(body.len(), ERROR_BODY_LIMIT);

    let client = bounded(200)
        .connect(&ClientOptions::new())
        .expect("connect");
    let response = client.execute(request()).await.expect("response");
    let hint = response.body().size_hint();
    assert!(hint.lower() <= MAX_PREALLOC as u64, "{hint:?}");
    assert_eq!(hint.upper(), Some(1 << 50));
}

#[tokio::test]
async fn stores_survive_a_hostile_content_length() {
    let retry = RetryConfig {
        max_retries: 0,
        ..RetryConfig::default()
    };
    let s3 = AmazonS3Builder::new()
        .with_bucket_name("b")
        .with_endpoint("http://example.invalid")
        .with_allow_http(true)
        .with_skip_signature(true)
        .with_region("us-east-1")
        .with_retry(retry.clone())
        .with_http_connector(bounded(403))
        .build()
        .expect("s3");
    #[cfg(feature = "http")]
    let http = HttpBuilder::new()
        .with_url("http://example.invalid")
        .with_client_options(ClientOptions::new().with_allow_http(true))
        .with_retry(retry)
        .with_http_connector(bounded(403))
        .build()
        .expect("http");
    #[cfg_attr(not(feature = "http"), allow(unused_mut))]
    let mut stores: Vec<&dyn ObjectStore> = vec![&s3];
    #[cfg(feature = "http")]
    stores.push(&http);
    for store in stores {
        let path = Path::from("k");
        let errors = [
            store.get(&path).await.map(drop).expect_err("get"),
            store
                .put(&path, "x".into())
                .await
                .map(drop)
                .expect_err("put"),
            store
                .list_with_delimiter(None)
                .await
                .map(drop)
                .expect_err("list"),
        ];
        for e in errors {
            let text = e.to_string();
            assert!(text.len() < 8192, "{} bytes", text.len());
        }
    }
}

/// Answers 403 `SignatureDoesNotMatch` with a body that echoes the
/// request's `x-amz-security-token` header, as S3 does in its canonical
/// request.
#[derive(Debug, Clone)]
struct Echo;

#[async_trait]
impl HttpService for Echo {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let token = req
            .headers()
            .get("x-amz-security-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let body = format!(
            "<Error><Code>SignatureDoesNotMatch</Code><Message>mismatch</Message>\
                 <CanonicalRequest>GET\n/k\nx-amz-security-token:{token}\n</CanonicalRequest>\
                 </Error>"
        );
        let mut response = HttpResponse::new(HttpResponseBody::from(Bytes::from(body)));
        *response.status_mut() = http::StatusCode::FORBIDDEN;
        Ok(response)
    }
}

impl HttpConnector for Echo {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[tokio::test]
async fn an_s3_signature_error_does_not_leak_the_session_token() {
    const SENTINEL: &str = "SENTINEL-SESSION-TOKEN";
    let s3 = AmazonS3Builder::new()
        .with_bucket_name("b")
        .with_endpoint("http://example.invalid")
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id("AKIDEXAMPLE")
        .with_secret_access_key("secret")
        .with_token(SENTINEL)
        .with_retry(RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        })
        .with_http_connector(BoundedConnector(Echo))
        .build()
        .expect("s3");
    let err = s3.get(&Path::from("k")).await.map(drop).expect_err("403");
    let (display, debug) = (err.to_string(), format!("{err:?}"));
    assert!(!display.contains(SENTINEL), "{display}");
    assert!(!debug.contains(SENTINEL), "{debug}");
    assert!(display.contains("SignatureDoesNotMatch"), "{display}");
}

/// Answers 403 with a body that starts with the UTF-8 byte order mark, as
/// Azure does, and holds a signing detail.
#[derive(Debug, Clone)]
struct Bom;

#[async_trait]
impl HttpService for Bom {
    async fn call(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let mut body = b"\xEF\xBB\xBF".to_vec();
        body.extend_from_slice(
            b"<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>AuthenticationFailed</Code>\
                  <AuthenticationErrorDetail>x-ms-encryption-key:SENTINEL-CPK\
                  </AuthenticationErrorDetail></Error>",
        );
        let mut response = HttpResponse::new(HttpResponseBody::from(Bytes::from(body)));
        *response.status_mut() = http::StatusCode::FORBIDDEN;
        Ok(response)
    }
}

impl HttpConnector for Bom {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[tokio::test]
async fn a_byte_order_mark_does_not_bypass_the_redaction() {
    let s3 = AmazonS3Builder::new()
        .with_bucket_name("b")
        .with_endpoint("http://example.invalid")
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id("AKIDEXAMPLE")
        .with_secret_access_key("secret")
        .with_retry(RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        })
        .with_http_connector(BoundedConnector(Bom))
        .build()
        .expect("s3");
    let err = s3.get(&Path::from("k")).await.map(drop).expect_err("403");
    let (display, debug) = (err.to_string(), format!("{err:?}"));
    assert!(!display.contains("SENTINEL-CPK"), "{display}");
    assert!(!debug.contains("SENTINEL-CPK"), "{debug}");
    assert!(display.contains("AuthenticationFailed"), "{display}");
}
