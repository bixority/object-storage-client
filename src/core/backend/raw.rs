//! Raw calls: the bucket-call client of a store and the helpers of the signed
//! requests sent through it (retries, error bodies, response documents).

use super::Vars;
use super::connector::{ClientCache, MAX_SHARED_CLIENTS};
use crate::error::{Error, Result};
use object_store::ClientConfigKey;
use object_store::client::HttpRequest;
use std::fmt::Write as _;
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Duration;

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
        body.extend_from_slice(&chunk);
    }
    body.truncate(limit);
    body
}

/// The most of an answer's document that [`read_document`] keeps.
const DOCUMENT_LIMIT: usize = 64 * 1024;

/// The body of a successful `response` as text: the start of its document,
/// after any leading white space, at most 64 KiB. A body that fails midway
/// (a reset, a read timeout) is an error, so a cut-off answer is never taken
/// for an empty one. The white space some servers send to keep a long request
/// alive is not counted, and is not kept.
///
/// # Errors
///
/// Returns an error if reading the body fails.
pub async fn read_document(mut response: reqwest::Response) -> Result<String> {
    let mut body = Vec::new();
    while body.len() < DOCUMENT_LIMIT {
        let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| request_failed("Reading the answer", e))?
        else {
            break;
        };
        let chunk = if body.is_empty() {
            chunk.trim_ascii_start()
        } else {
            &chunk[..]
        };
        body.extend_from_slice(chunk);
    }
    body.truncate(DOCUMENT_LIMIT);
    // A body that is valid UTF-8 (nearly always) is taken over without a copy.
    Ok(String::from_utf8(body)
        .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()))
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

/// Sends the copy request `send` builds, again after a pause when it fails
/// before any answer (a connection error) or is answered `429`, `500`, `502`,
/// `503` or `504`, up to three attempts in all. Any other answer, and the last
/// one, is returned. A request that was answered `2xx` is never sent again.
///
/// # Errors
///
/// Returns the error of the last attempt if none was answered.
pub async fn send_with_retry<F, Fut>(mut send: F) -> Result<reqwest::Response>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<reqwest::Response>>,
{
    let mut pause = COPY_RETRY_PAUSE;
    // Every attempt but the last may be retried; the last one is returned as is.
    for _ in 1..COPY_ATTEMPTS {
        match send().await {
            Ok(response) if !matches!(response.status().as_u16(), 429 | 500 | 502 | 503 | 504) => {
                return Ok(response);
            }
            _ => {}
        }
        tokio::time::sleep(pause).await;
        pause *= 2;
    }
    send().await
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
    let (parts, body) = request.into_parts();
    let body = body
        .as_bytes()
        .cloned()
        .ok_or_else(|| Error::Generic("signed request has a streaming body".into()))?;
    client
        .request(parts.method, parts.uri.to_string())
        .headers(parts.headers)
        .body(body)
        .send()
        .await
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
        .map_or_else(|| "the endpoint".to_owned(), crate::codec::redacted);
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

    /// Sends the request `build` makes, built again for every attempt, with
    /// [`send_with_retry`](super::send_with_retry) and
    /// [`send_signed`](super::send_signed).
    ///
    /// # Errors
    ///
    /// Returns the error of the client, of `build` or of the last attempt.
    pub async fn send_retrying<F, Fut>(
        &self,
        mut build: F,
    ) -> crate::error::Result<reqwest::Response>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = crate::error::Result<HttpRequest>>,
    {
        let client = self.get()?;
        super::send_with_retry(|| {
            let request = build();
            async move { super::send_signed(client, request.await?).await }
        })
        .await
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
        let lock = || {
            self.cache
                .bucket
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        let cached = lock().get(&self.transport).cloned();
        let client = if let Some(client) = cached {
            client
        } else {
            // Built outside the lock: it reads the CA store. A racing build is
            // dropped and both callers get the first one stored.
            let client = self.transport.client()?;
            let mut clients = lock();
            if clients.len() >= MAX_SHARED_CLIENTS && !clients.contains_key(&self.transport) {
                clients.clear();
            }
            clients
                .entry(self.transport.clone())
                .or_insert(client)
                .clone()
        };
        // A racing builder simply loses; `OnceLock::get_or_try_init` is unstable.
        Ok(self.client.get_or_init(|| client))
    }
}

#[cfg(test)]
mod tests {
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

        let err =
            probe(stub::Reply::new(403, "").header("x-ms-error-code", "AuthenticationFailed"))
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

    #[tokio::test(start_paused = true)]
    async fn a_request_that_never_gets_an_answer_is_sent_three_times() {
        let port = stub::closed_port();
        let client = stub::client();
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let result = send_with_retry(|| async {
            attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            client
                .put(format!("http://127.0.0.1:{port}/"))
                .send()
                .await
                .map_err(|e| request_failed("Copy", e))
        })
        .await;
        assert!(result.is_err());
        assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 3);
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
}
