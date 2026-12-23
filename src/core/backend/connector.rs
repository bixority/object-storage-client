//! An HTTP connector that never lets a provider size an allocation.
//!
//! `object_store` reads error bodies whole, and preallocates a buffer from
//! the response's declared length. A storage endpoint (or any URL the service
//! is asked to read) that declares an absurd `Content-Length` would abort the
//! process on the allocation. [`BoundedConnector`] wraps another connector so
//! that every response is safe to collect: successful bodies report a
//! size hint that is capped, and error bodies are cut to a few KiB.

use super::MAX_PREALLOC;
use super::Transport;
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
use std::hash::Hash;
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
const MAX_SHARED_CLIENTS: usize = 32;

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
        cached(&self.cache.clients, &format!("{options:?}"), || {
            self.inner.connect(options)
        })
    }
}

/// The client under `key` in `cache`, built with `build` when there is none.
/// It is built outside the lock, because that reads the CA store: a racing
/// build is dropped and both callers get the first one stored.
pub(super) fn cached<K: Eq + Hash + Clone, V: Clone, E>(
    cache: &Mutex<HashMap<K, V>>,
    key: &K,
    build: impl FnOnce() -> Result<V, E>,
) -> Result<V, E> {
    let lock = || cache.lock().unwrap_or_else(PoisonError::into_inner);
    let found = lock().get(key).cloned();
    if let Some(client) = found {
        return Ok(client);
    }
    let client = build()?;
    let mut clients = lock();
    if clients.len() >= MAX_SHARED_CLIENTS && !clients.contains_key(key) {
        clients.clear();
    }
    Ok(clients.entry(key.clone()).or_insert(client).clone())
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
mod tests;
