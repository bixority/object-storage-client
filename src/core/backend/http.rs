//! Plain HTTP / `WebDAV` backend.
//!
//! Supports only generic object operations; bucket management and pre-signing
//! fall back to the [`Backend`] trait's "unsupported" defaults.

use super::raw::request_failed;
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

/// The most of a `PROPFIND` reply that is read.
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
/// `resourcetype`. A plain text scan; the reply is a few hundred bytes.
fn names_collection(xml: &str) -> bool {
    let mut in_type = false;
    let mut rest = xml;
    while let Some(start) = rest.find('<') {
        rest = &rest[start + 1..];
        // Comments, CDATA sections and processing instructions hold no tags.
        let skipped = [("!--", "-->"), ("![CDATA[", "]]>"), ("?", "?>")]
            .into_iter()
            .find_map(|(open, close)| rest.strip_prefix(open).map(|tail| (tail, close)));
        if let Some((tail, close)) = skipped {
            rest = tail
                .find(close)
                .map_or("", |end| &tail[end + close.len()..]);
            continue;
        }
        let Some(end) = rest.find('>') else {
            break;
        };
        let tag = &rest[..end];
        rest = &rest[end..];
        let (closing, tag) = tag.strip_prefix('/').map_or((false, tag), |t| (true, t));
        let self_closing = tag.ends_with('/');
        let name = tag
            .split(|c: char| c.is_whitespace() || c == '/')
            .next()
            .unwrap_or_default();
        let local = name.rsplit(':').next().unwrap_or_default();
        match local {
            "resourcetype" => in_type = !closing && !self_closing,
            "collection" if in_type && !closing => return true,
            _ => {}
        }
    }
    false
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
        let mut response = self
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
        let mut body = Vec::new();
        while body.len() < PROPFIND_LIMIT
            && let Some(chunk) = response
                .chunk()
                .await
                .map_err(|e| request_failed("PROPFIND", e))?
        {
            body.extend_from_slice(&chunk);
        }
        Ok(names_collection(&String::from_utf8_lossy(&body)))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
