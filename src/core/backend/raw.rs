//! Raw calls: the bucket-call client of a store and the helpers of the signed
//! requests sent through it (retries, error bodies, response documents).

use super::Vars;
use super::connector::{ClientCache, cached};
use crate::error::{Error, Result};
use object_store::ClientConfigKey;
use object_store::client::HttpRequest;
use std::fmt::Write as _;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// Interpret the HTTP response of a direct bucket / container existence probe,
/// shared by the cloud backends.
///
/// These probes hit each provider's dedicated metadata endpoint — S3
/// `HeadBucket`, Azure `Get Container Properties`, GCS `buckets.get` — rather
/// than listing the bucket's contents, so they avoid the `list` payload and the
/// `s3:ListBucket`-style permission a listing requires.
///
/// A `2xx` means the bucket exists. `404` means it does not. `401` / `403` mean
/// the request was denied: the provider answers a wrong key or signature the
/// same way, so existence is unknown and the call fails. Any other status is
/// an error too.
pub async fn bucket_exists_from_response(
    response: reqwest::Response,
    scheme: &str,
) -> Result<bool> {
    let status = response.status();
    if status.is_success() {
        return Ok(true);
    }
    match status.as_u16() {
        404 => Ok(false),
        401 | 403 => {
            // HEAD responses carry no body; Azure names the reason in a header.
            let code = ms_error_code(response.headers())
                .map_or_else(String::new, |c| format!(", {}", crate::text::escape(c, 64)));
            Err(Error::Denied(format!(
                "{scheme} bucket existence check was denied (HTTP {status}{code}); \
                 existence is unknown, check the credentials and permissions"
            )))
        }
        _ => {
            let text = error_body(response).await;
            Err(Error::Generic(format!(
                "{scheme} bucket existence check failed (HTTP {status}): {text}"
            )))
        }
    }
}

/// The error for a bucket call `what` (creation, listing) that the provider
/// answered with `status` and the error text `text`. An archived object is
/// [`Error::Archived`], HTTP 401 and 403 are [`Error::Denied`], every other status [`Error::Generic`].
pub fn create_failed(what: &str, status: reqwest::StatusCode, text: &str) -> Error {
    crate::error::archived(status.as_u16(), text, text).unwrap_or_else(|| {
        if matches!(status.as_u16(), 401 | 403) {
            Error::Denied(format!("{what} was denied (HTTP {status}): {text}"))
        } else {
            Error::Generic(format!("{what} failed (HTTP {status}): {text}"))
        }
    })
}

/// The start of an error response's body, for messages: at most 4 KiB read,
/// with control and bidi characters escaped (`crate::text::escape`). A server
/// that answers with a huge or hostile body costs neither memory nor a
/// corrupted terminal.
pub async fn error_body(response: reqwest::Response) -> String {
    let body = read_capped(response, ERROR_TEXT_LIMIT).await;
    crate::text::escape(
        &redact_error_body(&String::from_utf8_lossy(&body)),
        ERROR_TEXT_LIMIT,
    )
    .into_owned()
}

/// The first `limit` bytes of `response`'s body. A body that fails midway ends
/// the read without an error, so the caller gets what arrived.
pub async fn read_capped(mut response: reqwest::Response, limit: usize) -> Vec<u8> {
    let mut body = Vec::new();
    while body.len() < limit
        && let Ok(Some(chunk)) = response.chunk().await
    {
        append_capped(&mut body, &chunk, limit);
    }
    body
}

fn append_capped(body: &mut Vec<u8>, chunk: &[u8], limit: usize) {
    let take = chunk.len().min(limit - body.len());
    body.extend_from_slice(&chunk[..take]);
}

/// The largest complete answer document that [`read_document`] accepts.
const DOCUMENT_LIMIT: usize = 64 * 1024;

/// The complete body of a successful `response` as UTF-8 text, at most 64 KiB.
/// A body that fails midway (a reset, a read timeout), exceeds the limit, or is
/// not UTF-8 is an error, so a cut-off answer is never taken for a complete one.
///
/// # Errors
///
/// Returns an error if reading the body fails or the body is not a bounded UTF-8 document.
pub async fn read_document(response: reqwest::Response) -> Result<String> {
    String::from_utf8(read_whole(response, DOCUMENT_LIMIT).await?)
        .map_err(|_| Error::Generic("The answer document is not valid UTF-8".into()))
}

/// The complete body of `response`, at most `limit` bytes.
///
/// # Errors
///
/// Returns an error if reading fails midway or the body is longer than `limit`.
pub async fn read_whole(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| request_failed("Reading the answer", e))?
    {
        if chunk.len() > limit - body.len() {
            return Err(Error::Generic(format!(
                "The answer document exceeds its {limit} byte limit"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// What a conditional `DELETE` (see [`delete_if_unchanged`](super::delete_if_unchanged)) was
/// answered with: `true` when the object is deleted or already gone (`2xx`,
/// `404`), `false` when the server does not support the condition (`501`, or
/// `unsupported`, an error code saying so) and the caller falls back to a plain
/// delete. A failed condition (`changed`, which the provider's answer decides)
/// is [`Error::SourceChanged`] with an empty URL. `text` is the escaped error
/// body, for the other errors of `what`.
pub(super) fn conditional_delete_outcome(
    what: &str,
    status: reqwest::StatusCode,
    changed: bool,
    unsupported: bool,
    text: &str,
) -> Result<bool> {
    if status.is_success() || status.as_u16() == 404 {
        return Ok(true);
    }
    if status.as_u16() == 501 || unsupported {
        return Ok(false);
    }
    if changed {
        return Err(Error::SourceChanged { url: String::new() });
    }
    Err(create_failed(what, status, text))
}

/// The most of an error body that messages keep, in bytes.
pub const ERROR_TEXT_LIMIT: usize = 4096;

/// How many times a copy request is sent at most.
const COPY_ATTEMPTS: u32 = 3;
/// The pause before the second attempt; it doubles after each.
const COPY_RETRY_PAUSE: Duration = Duration::from_millis(200);

/// Sends `request`, again after a pause when it fails before any answer (a
/// connection error) or is answered `429`, `500`, `502`, `503` or `504`, up to
/// three attempts in all. Any other answer, and the last one, is returned. A
/// request that was answered `2xx` is never sent again. `what` names the call
/// in the error.
///
/// # Errors
///
/// Returns the error of the last attempt if none was answered.
pub async fn send_with_retry(
    client: &reqwest::Client,
    mut request: reqwest::Request,
    what: &str,
) -> Result<reqwest::Response> {
    // A request with its own limit shares it between the attempts.
    let deadline = request.timeout().map(|limit| Instant::now() + *limit);
    let mut pause = COPY_RETRY_PAUSE;
    // Every attempt but the last may be retried; the last one is returned as is.
    for _ in 1..COPY_ATTEMPTS {
        // Only a streaming body cannot be cloned, and no caller has one.
        let Some(attempt) = request.try_clone() else {
            break;
        };
        match client.execute(attempt).await {
            Ok(response) if !matches!(response.status().as_u16(), 429 | 500 | 502 | 503 | 504) => {
                return Ok(response);
            }
            _ => {}
        }
        tokio::time::sleep(pause).await;
        pause *= 2;
        if let Some(deadline) = deadline {
            *request.timeout_mut() = Some(deadline.saturating_duration_since(Instant::now()));
        }
    }
    client
        .execute(request)
        .await
        .map_err(|e| request_failed(what, e))
}

/// The elements of an XML error document that are kept.
const KEPT_ELEMENTS: [&str; 7] = [
    "Code",
    "Message",
    "RequestId",
    "HostId",
    "Resource",
    "Key",
    "BucketName",
];

/// Withholds signing details from a provider's XML error document.
///
/// On `SignatureDoesNotMatch` S3 echoes the canonical request, which holds the
/// signed `x-amz-security-token`, and Azure's `AuthenticationErrorDetail`
/// carries the string to sign. A document whose root is `Error` is rebuilt
/// from the [`KEPT_ELEMENTS`] only, so `CanonicalRequest`, `StringToSign`,
/// `Token-N` and every other element are dropped, and so is an element whose
/// closing tag was cut off. `Code` stays, which the bucket-creation checks
/// need. A leading byte order mark and attributes on the root are accepted. Any
/// other text (a JSON error, an HTML page, plain text) is returned unchanged.
pub fn redact_error_body(text: &str) -> std::borrow::Cow<'_, str> {
    // Azure starts its documents with a byte order mark, which is not white space.
    fn skip(s: &str) -> &str {
        s.trim_start_matches(|c: char| c == '\u{feff}' || c.is_whitespace())
    }
    let mut rest = skip(text);
    if rest.starts_with("<?xml")
        && let Some(end) = rest.find("?>")
    {
        rest = skip(&rest[end + 2..]);
    }
    // The root is `<Error>`, or `<Error` followed by white space and attributes.
    let root = rest
        .strip_prefix("<Error")
        .and_then(|after| match after.chars().next() {
            Some('>') => Some(&after[1..]),
            Some(c) if c.is_whitespace() => after.find('>').map(|end| &after[end + 1..]),
            _ => None,
        });
    let Some(mut rest) = root else {
        return std::borrow::Cow::Borrowed(text);
    };
    let mut out = String::from("<Error>");
    // `rest` is positioned between the children of the root.
    while let Some(open) = rest.find('<') {
        rest = &rest[open + 1..];
        let Some(tag_end) = rest.find('>') else { break };
        let tag = &rest[..tag_end];
        rest = &rest[tag_end + 1..];
        if tag.starts_with(['/', '?', '!']) || tag.ends_with('/') {
            continue;
        }
        let name = tag.split_whitespace().next().unwrap_or_default();
        let closing = format!("</{name}>");
        let Some(close) = rest.find(&closing) else {
            break;
        };
        let content = &rest[..close];
        if KEPT_ELEMENTS.contains(&name) && !content.contains('<') {
            let _ = write!(out, "<{name}>{content}{closing}");
        }
        rest = &rest[close + closing.len()..];
    }
    out.push_str("</Error>");
    std::borrow::Cow::Owned(out)
}

/// The `x-ms-error-code` header of an Azure response, raw. Escape it before
/// it goes into a message.
pub fn ms_error_code(headers: &reqwest::header::HeaderMap) -> Option<&str> {
    headers.get("x-ms-error-code")?.to_str().ok()
}

/// Sends a request already signed by an `object_store` authorizer.
///
/// The authorizer mutates an [`HttpRequest`] (method, URI and the signed
/// headers); this transfers those onto the backend's bucket-call `reqwest`
/// client and dispatches them with the body the signature was computed over.
pub async fn send_signed(
    client: &reqwest::Client,
    request: HttpRequest,
) -> Result<reqwest::Response> {
    client
        .execute(signed(client, request)?)
        .await
        .map_err(|e| request_failed("Signed request", e))
}

/// `request`, already signed, as a request of `client`.
fn signed(client: &reqwest::Client, request: HttpRequest) -> Result<reqwest::Request> {
    let (parts, body) = request.into_parts();
    let body = body
        .as_bytes()
        .cloned()
        .ok_or_else(|| Error::Generic("signed request has a streaming body".into()))?;
    client
        .request(parts.method, parts.uri.to_string())
        .headers(parts.headers)
        .body(body)
        .build()
        .map_err(|e| request_failed("Signed request", e))
}

/// Formats a transport failure of a direct request.
///
/// `reqwest` appends the full request URL to its error text, and authorizers
/// may carry a credential in the query string (an Azure SAS `sig=`). The URL
/// is therefore replaced by its redacted form: scheme, host, port and path.
pub fn request_failed(what: &str, e: reqwest::Error) -> Error {
    let location = e
        .url()
        .map_or_else(|| "the endpoint".to_owned(), crate::url::redacted);
    let e = e.without_url();
    Error::Generic(format!("{what} to {location} failed: {e}"))
}

/// The transport settings of a store that its bucket calls follow: the
/// `ClientConfigKey`s of the store's builder that `reqwest` supports. They are
/// read before the store is built, because a built store does not expose them.
#[derive(Debug, Default, Clone, PartialEq, Eq, Hash)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "a mirror of independent on/off client settings"
)]
pub struct Transport {
    pub allow_http: bool,
    pub allow_invalid_certificates: bool,
    pub no_system_certificates: bool,
    pub http1_only: bool,
    pub http2_only: bool,
    pub proxy_url: Option<String>,
    pub proxy_ca_certificate: Option<String>,
    pub proxy_excludes: Option<String>,
    pub user_agent: Option<String>,
    /// Ignore the proxy variables of the process. Injected variables never
    /// read the process environment, and neither do their proxy settings.
    pub no_system_proxy: bool,
}

impl Transport {
    /// The settings `get` returns for the builder's client keys.
    pub fn read(get: impl Fn(ClientConfigKey) -> Option<String>, vars: &Vars) -> Self {
        let flag = |key| super::flag(get(key));
        Self {
            allow_http: flag(ClientConfigKey::AllowHttp),
            allow_invalid_certificates: flag(ClientConfigKey::AllowInvalidCertificates),
            no_system_certificates: flag(ClientConfigKey::NoSystemCertificates),
            http1_only: flag(ClientConfigKey::Http1Only),
            http2_only: flag(ClientConfigKey::Http2Only),
            proxy_url: get(ClientConfigKey::ProxyUrl),
            proxy_ca_certificate: get(ClientConfigKey::ProxyCaCertificate),
            proxy_excludes: get(ClientConfigKey::ProxyExcludes),
            user_agent: get(ClientConfigKey::UserAgent),
            no_system_proxy: matches!(
                vars,
                Vars::Map {
                    system_proxy: false,
                    ..
                }
            ),
        }
    }

    /// The bucket-call client for these settings. A server that does not
    /// answer cannot hang a call: connecting is given 5 seconds and a whole
    /// request 30, whatever timeouts the store has. It does not follow
    /// redirects: a signed request is never re-sent elsewhere, so a 3xx is an
    /// error.
    pub(super) fn client(&self) -> crate::error::Result<reqwest::Client> {
        let failed =
            |e: reqwest::Error| Error::Generic(format!("HTTP client: {}", e.without_url()));
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .https_only(!self.allow_http);
        if let Some(agent) = &self.user_agent {
            builder = builder.user_agent(agent);
        }
        if self.no_system_proxy {
            builder = builder.no_proxy();
        }
        let mut certificates = Vec::new();
        if let Some(url) = &self.proxy_url {
            let mut proxy = reqwest::Proxy::all(url).map_err(failed)?;
            if let Some(excludes) = &self.proxy_excludes {
                proxy = proxy.no_proxy(reqwest::NoProxy::from_string(excludes));
            }
            if let Some(pem) = &self.proxy_ca_certificate {
                certificates
                    .push(reqwest::tls::Certificate::from_pem(pem.as_bytes()).map_err(failed)?);
            }
            builder = builder.proxy(proxy);
        }
        builder = if self.no_system_certificates {
            builder.tls_certs_only(certificates)
        } else {
            builder.tls_certs_merge(certificates)
        };
        if self.http1_only {
            builder = builder.http1_only();
        }
        if self.http2_only {
            builder = builder.http2_prior_knowledge();
        }
        if self.allow_invalid_certificates {
            builder = builder.danger_accept_invalid_certs(true);
        }
        builder.build().map_err(failed)
    }
}

/// A store's own client for its bucket calls (`create_bucket`,
/// `bucket_exists`), built from the store's [`Transport`] on first use. Stores
/// of one registry with the same transport share one client: building it loads
/// the system CA store, and it owns a connection pool.
pub struct BucketClient {
    transport: Transport,
    cache: Arc<ClientCache>,
    client: OnceLock<reqwest::Client>,
}

impl BucketClient {
    pub fn new(transport: Transport, cache: &Arc<ClientCache>) -> Self {
        Self {
            transport,
            cache: Arc::clone(cache),
            client: OnceLock::new(),
        }
    }

    /// The settings the client is built from.
    #[cfg(test)]
    pub const fn transport(&self) -> &Transport {
        &self.transport
    }

    /// Sends the signed `request` with [`send_with_retry`].
    ///
    /// # Errors
    ///
    /// Returns the error of the client or of the last attempt.
    pub async fn send_retrying(&self, request: HttpRequest) -> Result<reqwest::Response> {
        let client = self.get()?;
        send_with_retry(client, signed(client, request)?, "Signed request").await
    }

    /// [`Self::send_retrying`] for a copy the server makes while the request
    /// waits: all attempts together, the answer included, get `limit`.
    ///
    /// # Errors
    ///
    /// Returns the error of the client or of the last attempt.
    pub async fn send_copy(
        &self,
        request: HttpRequest,
        limit: Duration,
    ) -> Result<reqwest::Response> {
        let client = self.get()?;
        let mut request = signed(client, request)?;
        *request.timeout_mut() = Some(limit);
        send_with_retry(client, request, "Signed request").await
    }

    /// The client, built on first use.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Generic`] if the client cannot be built: an invalid
    /// proxy URL or certificate, or TLS or resolver initialisation fails.
    pub fn get(&self) -> crate::error::Result<&reqwest::Client> {
        if let Some(client) = self.client.get() {
            return Ok(client);
        }
        let client = cached(&self.cache.bucket, &self.transport, || {
            self.transport.client()
        })?;
        // A racing builder simply loses; `OnceLock::get_or_try_init` is unstable.
        Ok(self.client.get_or_init(|| client))
    }
}

#[cfg(test)]
mod tests;
