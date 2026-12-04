//! An HTTP connector that never lets a provider size an allocation.
//!
//! `object_store` reads error bodies whole, and preallocates a buffer from
//! the response's declared length. A storage endpoint (or any URL the service
//! is asked to read) that declares an absurd `Content-Length` would abort the
//! process on the allocation. [`BoundedConnector`] wraps another connector so
//! that every response is safe to collect: successful bodies report a
//! size hint that is capped, and error bodies are cut to a few KiB.

use super::Transport;
use crate::codec::MAX_PREALLOC;
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use http_body::{Body, Frame, SizeHint};
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpResponseBody, HttpService,
    ReqwestConnector,
};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

/// The most of an error response body that is kept.
const ERROR_BODY_LIMIT: usize = super::ERROR_TEXT_LIMIT;
/// How long reading an error body may take.
const ERROR_BODY_DEADLINE: Duration = Duration::from_secs(5);

/// How many clients a [`ClientCache`] keeps. A registry needs a handful (the
/// data, STS and metadata clients of each provider); at the cap the cache is
/// emptied, and later stores build theirs again.
pub(super) const MAX_SHARED_CLIENTS: usize = 32;

/// Wraps `C` so that its responses are bounded; see the module documentation.
#[derive(Debug)]
pub struct BoundedConnector<C = ReqwestConnector>(C);

impl BoundedConnector<SharedConnector> {
    /// A connector whose clients come from `cache`.
    pub fn shared(cache: &Arc<ClientCache>) -> Self {
        Self(SharedConnector {
            inner: ReqwestConnector::default(),
            cache: Arc::clone(cache),
        })
    }
}

impl<C: HttpConnector> HttpConnector for BoundedConnector<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let inner = self.0.connect(options)?;
        Ok(HttpClient::new(Bounded { inner }))
    }
}

/// The `HttpClient`s of a registry, keyed on the options they were built with.
///
/// Building a client loads the system CA store and starts a connection pool,
/// so stores with the same options share one. The options are the key because
/// `object_store` asks for different clients (data, STS, instance metadata)
/// with different options, and `ClientOptions` has no `Hash`: the key is its
/// `Debug` text. The key can hold a proxy URL with credentials, so it is never
/// logged or printed.
#[derive(Default)]
pub struct ClientCache {
    clients: Mutex<HashMap<String, HttpClient>>,
    /// The bucket-call clients, see [`BucketClient`](super::BucketClient). The key is the whole
    /// [`Transport`], so the same cap policy applies.
    pub(super) bucket: Mutex<HashMap<Transport, reqwest::Client>>,
}

impl std::fmt::Debug for ClientCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the keys.
        f.debug_struct("ClientCache").finish_non_exhaustive()
    }
}

impl ClientCache {
    /// How many bucket-call clients are cached.
    #[cfg(test)]
    pub fn bucket_clients(&self) -> usize {
        self.bucket
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// Builds clients with `C`, once per distinct set of options in its cache.
#[derive(Debug)]
pub struct SharedConnector<C = ReqwestConnector> {
    inner: C,
    cache: Arc<ClientCache>,
}

impl<C: HttpConnector> HttpConnector for SharedConnector<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let key = format!("{options:?}");
        let lock = || {
            self.cache
                .clients
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        if let Some(client) = lock().get(&key) {
            return Ok(client.clone());
        }
        // Built outside the lock: it reads the CA store. A racing build is
        // dropped and both callers get the first one stored.
        let client = self.inner.connect(options)?;
        let mut clients = lock();
        if clients.len() >= MAX_SHARED_CLIENTS && !clients.contains_key(&key) {
            clients.clear();
        }
        Ok(clients.entry(key).or_insert(client).clone())
    }
}

#[derive(Debug)]
struct Bounded {
    inner: HttpClient,
}

#[async_trait]
impl HttpService for Bounded {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let response = self.inner.execute(req).await?;
        let status = response.status();
        let (parts, body) = response.into_parts();
        let body = if !(status.is_success() || status.is_redirection()) {
            HttpResponseBody::from(error_text(body).await)
        } else if body.size_hint().lower() <= prealloc_cap() {
            // `Clamped` would report this very hint: skip its box and its
            // extra call per frame. A hint's lower bound only shrinks.
            body
        } else {
            HttpResponseBody::new(Clamped(body))
        };
        Ok(HttpResponse::from_parts(parts, body))
    }
}

/// At most [`ERROR_BODY_LIMIT`] bytes of `body`, as valid UTF-8 (the callers
/// decode it as text). Reading stops at the end, at the first error and after
/// [`ERROR_BODY_DEADLINE`]; what was read by then is kept.
async fn error_text(body: HttpResponseBody) -> Bytes {
    let mut kept = Vec::new();
    let mut chunks = body.bytes_stream();
    let read = async {
        while kept.len() < ERROR_BODY_LIMIT
            && let Some(Ok(chunk)) = chunks.next().await
        {
            let room = ERROR_BODY_LIMIT - kept.len();
            kept.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
    };
    let _ = tokio::time::timeout(ERROR_BODY_DEADLINE, read).await;
    let kept = String::from_utf8_lossy(&kept);
    let text = super::redact_error_body(&kept);
    let end = text.floor_char_boundary(ERROR_BODY_LIMIT);
    Bytes::copy_from_slice(&text.as_bytes()[..end])
}

/// [`MAX_PREALLOC`] as a size hint.
fn prealloc_cap() -> u64 {
    u64::try_from(MAX_PREALLOC).unwrap_or(u64::MAX)
}

/// A body whose size hint cannot ask for more than [`MAX_PREALLOC`] bytes up
/// front: `collect_bytes` reserves the hint's lower bound.
#[derive(Debug)]
struct Clamped(HttpResponseBody);

impl Body for Clamped {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        Pin::new(&mut self.0).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let inner = self.0.size_hint();
        let mut hint = SizeHint::new();
        if let Some(upper) = inner.upper() {
            hint.set_upper(upper);
        }
        let cap = prealloc_cap();
        hint.set_lower(inner.lower().min(cap).min(hint.upper().unwrap_or(u64::MAX)));
        hint
    }
}

#[cfg(test)]
mod tests {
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
            let frames =
                VecDeque::from([Bytes::from(vec![b'x'; 3000]), Bytes::from(vec![b'y'; 3000])]);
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
            let options = ClientOptions::new()
                .with_user_agent(format!("agent-{n}").try_into().expect("agent"));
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
}
