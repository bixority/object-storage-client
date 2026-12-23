//! Plain HTTP / `WebDAV` backend.
//!
//! Supports only generic object operations; bucket management and pre-signing
//! fall back to the [`Backend`] trait's "unsupported" defaults.

use super::raw::{read_whole, request_failed};
use super::vars::READ_TIMEOUT;
use super::{Backend, BucketClient, Shared, Transport};
use crate::error::{Error, Result};
use object_store::http::HttpBuilder;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStore};
use std::sync::Arc;
use url::Url;

pub struct HttpBackend {
    store: Arc<dyn ObjectStore>,
    /// The origin the store is rooted at.
    base: Url,
    /// For the `PROPFIND` of [`Backend::is_collection`]; the store's own
    /// client is not reachable.
    http: BucketClient,
}

/// The longest `PROPFIND` reply that is read; a longer one is an error.
const PROPFIND_LIMIT: usize = 256 * 1024;

/// A `Depth: 0` request for the resource type, nothing else.
const PROPFIND_BODY: &str =
    r#"<?xml version="1.0"?><propfind xmlns="DAV:"><prop><resourcetype/></prop></propfind>"#;

impl HttpBackend {
    /// As [`Self::with_shared`], with clients of its own.
    #[cfg(test)]
    pub fn new(url: &Url) -> Result<Self> {
        Self::with_shared(url, &Shared::default())
    }

    /// Build an HTTP store rooted at the origin of `url`, with the HTTP clients
    /// of `shared`. Plain-text HTTP is allowed only for an `http://` URL, so an
    /// `https://` store never talks to a non-TLS endpoint.
    ///
    /// # Errors
    ///
    /// Returns an error if the store fails to build.
    pub fn with_shared(url: &Url, shared: &Shared) -> Result<Self> {
        let base = base_url(url);
        let allow_http = url.scheme() == "http";
        // No total deadline: a download may take as long as it takes. A stalled
        // request is caught by the read timeout instead.
        let options = ClientOptions::new()
            .with_allow_http(allow_http)
            .with_timeout_disabled()
            .with_read_timeout(READ_TIMEOUT);
        let store = HttpBuilder::new()
            .with_url(base.as_str())
            .with_client_options(options)
            .with_retry(shared.retry.clone())
            .with_http_connector(shared.connector())
            .build()?;
        Ok(Self {
            store: Arc::new(store),
            base,
            http: BucketClient::new(
                Transport {
                    allow_http,
                    ..Transport::default()
                },
                &shared.clients,
            ),
        })
    }
}

/// The origin of `url` (`scheme://host[:port]/`): no path, query or
/// fragment. The store is shared by every URL on that origin, so it must not
/// carry the first URL's path or query string; object paths are resolved
/// against this root.
fn base_url(url: &Url) -> Url {
    let mut base = url.clone();
    base.set_path("/");
    base.set_query(None);
    base.set_fragment(None);
    base
}

/// Whether a `PROPFIND` reply says the resource is a collection: a
/// `collection` element, with any or no namespace prefix, inside
/// `resourcetype`.
///
/// # Errors
///
/// A reply that is not well formed and names no collection before the defect:
/// it does not say that the resource is none.
fn names_collection(xml: &str) -> Result<bool> {
    use quick_xml::events::Event;

    let malformed = || Error::Generic("the PROPFIND reply is not well-formed XML".into());
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut depth = 0_usize;
    let mut in_type = false;
    loop {
        match reader.read_event().map_err(|_| malformed())? {
            Event::Start(tag) | Event::Empty(tag)
                if in_type && tag.local_name().as_ref() == "collection" =>
            {
                return Ok(true);
            }
            Event::Start(tag) => {
                depth += 1;
                in_type |= tag.local_name().as_ref() == "resourcetype";
            }
            Event::End(tag) => {
                depth -= 1;
                in_type &= tag.local_name().as_ref() != "resourcetype";
            }
            Event::Eof if depth == 0 => return Ok(false),
            Event::Eof => return Err(malformed()),
            _ => {}
        }
    }
}

#[async_trait::async_trait]
impl Backend for HttpBackend {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    fn scheme(&self) -> &str {
        self.base.scheme()
    }

    fn supports_multipart(&self) -> bool {
        false
    }

    /// Asks the server with `PROPFIND`, `Depth: 0`, anonymously like the
    /// store's own requests. `207` answers by the resource type; `404`, `405`
    /// and `501` (no such resource, or no `WebDAV`) mean it is not one. Any
    /// other answer is an error: a delete must not go ahead on a guess.
    async fn is_collection(&self, path: &ObjectPath) -> Result<bool> {
        // The URL the store addresses the object with.
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| Error::Generic("the HTTP URL cannot hold a path".into()))?
            .extend(path.parts());
        let method = reqwest::Method::from_bytes(b"PROPFIND")
            .map_err(|e| Error::Generic(format!("PROPFIND method: {e}")))?;
        let response = self
            .http
            .get()?
            .request(method, url)
            .header("Depth", "0")
            .header("Content-Type", "application/xml")
            .body(PROPFIND_BODY)
            .send()
            .await
            .map_err(|e| request_failed("PROPFIND", e))?;
        match response.status().as_u16() {
            207 => {}
            404 | 405 | 501 => return Ok(false),
            status => {
                return Err(Error::Generic(format!(
                    "PROPFIND on {} answered HTTP {status}; cannot tell whether it is a collection",
                    crate::url::redacted(response.url())
                )));
            }
        }
        let body = read_whole(response, PROPFIND_LIMIT).await?;
        names_collection(&String::from_utf8_lossy(&body))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
