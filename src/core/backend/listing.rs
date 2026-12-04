//! Browsing: listing the buckets of an account and the objects of a directory
//! page by page. Declared once under the `gui` feature, which is the only
//! user of this capability.

#[cfg(feature = "azure")]
use super::azure;
#[cfg(feature = "gcs")]
use super::gcs;
use super::{
    AwsProfile, Backend, Family, Shared, Transport, Vars, create_failed, error_body, has_scheme,
    s3, send_signed, unsupported_scheme,
};
// The GUI's Azure account lookup reports its transport errors the same way.
pub use super::raw::request_failed;
use crate::error::{Error, Result};
use object_store::ObjectMeta;
use object_store::client::HttpRequest;
use object_store::path::Path as ObjectPath;
use std::borrow::Cow;

/// What a provider's settings say about TLS, read without building a store or
/// contacting a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tls {
    /// The endpoint is `https` (the default of every provider), not plain `http`.
    pub https: bool,
    /// Certificate verification is switched off (`*_ALLOW_INVALID_CERTIFICATES`).
    pub allow_invalid_certificates: bool,
}

/// The TLS settings of the store `vars` configure for `scheme` (`s3`, `gs` or
/// `az`), resolved as [`build`](super::build) resolves them. `None` for another scheme.
pub fn tls(scheme: &str, vars: &Vars) -> Option<Tls> {
    match Family::of(scheme) {
        Some(Family::S3) => Some(s3::tls(vars)),
        #[cfg(feature = "gcs")]
        Some(Family::Gcs) => Some(gcs::tls(vars)),
        #[cfg(feature = "azure")]
        Some(Family::Azure) => Some(azure::tls(vars)),
        _ => None,
    }
}

/// Whether `endpoint` is a plain `http://` URL, as every backend decides it.
pub(super) fn is_plain(endpoint: &str) -> bool {
    has_scheme(endpoint, "http")
}

/// The name a backend gets when it is built only to list buckets. No request
/// names it, and the backend is never cached or used for objects.
const LISTING_ONLY: &str = "listing-only";

/// The names of all buckets (S3, GCS) or containers (Azure) that the
/// credentials for `scheme` can list, sorted. Reads configuration like
/// [`build`](super::build).
///
/// # Errors
///
/// Returns an error if the scheme has no buckets, the backend cannot be built,
/// or the provider refuses or fails the listing (a refusal is
/// [`Error::Denied`]).
pub async fn list_buckets(
    scheme: &str,
    vars: &Vars,
    profile: Option<&AwsProfile>,
    shared: &Shared,
) -> Result<Vec<String>> {
    let host = Some(LISTING_ONLY);
    match Family::of(scheme) {
        Some(Family::S3) => {
            s3::S3Backend::with_shared(host, vars, profile, shared)?
                .list_buckets()
                .await
        }
        #[cfg(feature = "gcs")]
        Some(Family::Gcs) => {
            gcs::GcsBackend::with_shared(scheme, host, vars, shared)?
                .list_buckets()
                .await
        }
        #[cfg(feature = "azure")]
        Some(Family::Azure) => {
            azure::AzureBackend::with_shared(scheme, host, vars, shared)?
                .list_buckets()
                .await
        }
        _ => Err(unsupported_scheme(scheme)),
    }
}

/// The most of a listing answer that [`read_listing`] keeps.
const LISTING_LIMIT: usize = 16 * 1024 * 1024;

/// The listing of [`Backend::list_page`] through the store, for the default
/// and for the stores whose own listing cannot be used.
pub async fn list_through_store<B: Backend + ?Sized>(
    backend: &B,
    dir: &ObjectPath,
    max: usize,
    token: Option<String>,
) -> Result<ListPage> {
    use object_store::list::PaginatedListOptions;
    let (listed, next) = if let Some(store) = backend.paginated() {
        let prefix = (!dir.as_ref().is_empty()).then(|| format!("{dir}/"));
        let opts = PaginatedListOptions {
            delimiter: Some("/".into()),
            max_keys: Some(max),
            page_token: token,
            ..Default::default()
        };
        let page = store.list_paginated(prefix.as_deref(), opts).await?;
        (page.result, page.page_token)
    } else if token.is_some() {
        return Ok(ListPage::default());
    } else {
        match backend.store().list_with_delimiter(Some(dir)).await {
            Ok(listed) => (listed, None),
            Err(object_store::Error::NotFound { .. }) => return Ok(ListPage::default()),
            Err(e) => return Err(e.into()),
        }
    };
    Ok(ListPage {
        prefixes: listed.common_prefixes,
        objects: listed
            .objects
            .into_iter()
            .map(ListedObject::online)
            .collect(),
        next,
        ..ListPage::default()
    })
}

/// Whether an object can be read now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectState {
    /// Readable.
    Online,
    /// Offline until restored (S3) or rehydrated (Azure).
    Archived,
    /// A restore or rehydration is running.
    Restoring,
}

/// An object of a [`ListPage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub location: ObjectPath,
    pub size: u64,
    pub modified: chrono::DateTime<chrono::Utc>,
    pub state: ObjectState,
    /// The provider's storage class or access tier, when it reports one.
    pub class: Option<String>,
}

impl ListedObject {
    /// An object of a store that reports no state: always readable.
    #[must_use]
    pub fn online(meta: ObjectMeta) -> Self {
        Self {
            location: meta.location,
            size: meta.size,
            modified: meta.last_modified,
            state: ObjectState::Online,
            class: None,
        }
    }
}

/// One row of a directory listing, as [`Client::list_dir`](crate::Client) and
/// the GUI show it. Names are raw: views format them with `display::text`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DirEntry {
    Folder {
        name: String,
    },
    Object {
        name: String,
        size: u64,
        modified: chrono::DateTime<chrono::Utc>,
        /// Whether it can be read now; stores that do not report it say
        /// `Online`.
        state: ObjectState,
        /// The S3 storage class or Azure access tier, when listed.
        class: Option<String>,
    },
    /// A symlink of a `file://` folder, acted on as the link itself.
    Link {
        name: String,
    },
}

/// One page of [`Backend::list_page`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListPage {
    pub prefixes: Vec<ObjectPath>,
    pub objects: Vec<ListedObject>,
    /// The names of the symlinks of a `file://` directory; empty for other
    /// stores.
    pub links: Vec<String>,
    pub next: Option<String>,
}

/// The body of a successful listing `response` (else an error naming `what`),
/// at most 16 MiB.
///
/// # Errors
///
/// Returns an error if reading the body fails or it is longer than the limit.
pub async fn read_listing(mut response: reqwest::Response, what: &str) -> Result<Vec<u8>> {
    let status = response.status();
    if !status.is_success() {
        let text = error_body(response).await;
        return Err(create_failed(what, status, &text));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| request_failed("Reading the answer", e))?
    {
        if body.len() + chunk.len() > LISTING_LIMIT {
            return Err(Error::Generic("the bucket listing is too large".into()));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// One page of an XML bucket listing: the `Name` texts and the text of
/// `next_tag` (`None` when empty or absent).
///
/// # Errors
///
/// As [`read_listing`], or if sending the request fails.
pub(super) async fn xml_listing_page(
    http: &reqwest::Client,
    request: HttpRequest,
    what: &str,
    next_tag: &str,
) -> Result<(Vec<String>, Option<String>)> {
    let body = read_listing(send_signed(http, request).await?, what).await?;
    let xml = String::from_utf8_lossy(&body);
    let next = xml_last_text(&xml, next_tag)
        .filter(|t| !t.is_empty())
        .map(Cow::into_owned);
    Ok((xml_texts(&xml, "Name"), next))
}

/// Collects the names of all pages, sorted. `fetch` gets the token of the page
/// to read (`None` for the first) and returns its names and the next token.
///
/// # Errors
///
/// Returns the error of `fetch`, or one if a page repeats its own token.
pub(super) async fn collect_pages<F, Fut>(mut fetch: F) -> Result<Vec<String>>
where
    F: FnMut(Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<(Vec<String>, Option<String>)>>,
{
    let mut names = Vec::new();
    let mut token = None;
    loop {
        let (page, next) = fetch(token.clone()).await?;
        names.extend(page);
        match next {
            None => break,
            Some(next) if token.as_ref() == Some(&next) => {
                return Err(Error::Generic("the bucket listing does not advance".into()));
            }
            Some(next) => token = Some(next),
        }
    }
    names.sort();
    Ok(names)
}

/// The byte range of the first `<tag>` (or `</tag>` when `closing`) in `xml`.
/// Searches for the tag name, then checks the bytes around it, so it skips
/// ahead without building the pattern.
pub(super) fn find_tag(xml: &str, tag: &str, closing: bool) -> Option<(usize, usize)> {
    let lead = if closing { "</" } else { "<" };
    let bytes = xml.as_bytes();
    xml.match_indices(tag).find_map(|(at, _)| {
        let start = at.checked_sub(lead.len())?;
        let end = at + tag.len();
        (bytes.get(start..at) == Some(lead.as_bytes()) && bytes.get(end) == Some(&b'>'))
            .then_some((start, end + 1))
    })
}

/// The inner text of every `<tag>` element of `xml` (one without attributes),
/// in document order, entities not resolved. An element that is not closed
/// ends the scan. Nothing is copied.
pub(super) fn xml_elements<'a>(xml: &'a str, tag: &'a str) -> impl Iterator<Item = &'a str> + 'a {
    let mut rest = xml;
    std::iter::from_fn(move || {
        let (_, open_end) = find_tag(rest, tag, false)?;
        let after = &rest[open_end..];
        let (close_at, close_end) = find_tag(after, tag, true)?;
        rest = &after[close_end..];
        Some(&after[..close_at])
    })
}

/// The text of the first `<tag>` element of `xml`, with entities resolved.
/// Borrowed unless the text holds an `&`.
pub(super) fn xml_text<'a>(xml: &'a str, tag: &'a str) -> Option<Cow<'a, str>> {
    xml_elements(xml, tag).next().map(xml_unescape)
}

/// The text of the last `<tag>` element of `xml`, with entities resolved.
pub(super) fn xml_last_text<'a>(xml: &'a str, tag: &'a str) -> Option<Cow<'a, str>> {
    xml_elements(xml, tag).last().map(xml_unescape)
}

/// The text of every `<tag>` element of `xml` (one without attributes), in
/// document order, with the predefined and numeric entities resolved. An empty
/// element (`<tag />`) has no text and is skipped.
pub(super) fn xml_texts(xml: &str, tag: &str) -> Vec<String> {
    xml_elements(xml, tag)
        .map(|t| xml_unescape(t).into_owned())
        .collect()
}

/// `text` with `&lt;`, `&gt;`, `&amp;`, `&quot;`, `&apos;` and numeric
/// character references resolved; any other `&` is kept. Borrowed when `text`
/// has no `&`.
pub(super) fn xml_unescape(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains('&') {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some((before, after)) = rest.split_once('&') {
        out.push_str(before);
        let entity = after.split_once(';').and_then(|(name, tail)| {
            let c = match name {
                "lt" => '<',
                "gt" => '>',
                "amp" => '&',
                "quot" => '"',
                "apos" => '\'',
                _ => {
                    let digits = name.strip_prefix('#')?;
                    let code = digits
                        .strip_prefix(['x', 'X'])
                        .map_or_else(|| digits.parse(), |hex| u32::from_str_radix(hex, 16));
                    char::from_u32(code.ok()?)?
                }
            };
            Some((c, tail))
        });
        if let Some((c, tail)) = entity {
            out.push(c);
            rest = tail;
        } else {
            out.push('&');
            rest = after;
        }
    }
    out.push_str(rest);
    std::borrow::Cow::Owned(out)
}

/// A client for the crate's own HTTP calls outside a store (the GUI's Azure
/// account lookup), with the bucket-call settings: the system proxy and
/// certificates apply, timeouts are bounded and redirects are not followed.
/// Plain `http` is refused unless `allow_http` (a test seam).
///
/// # Errors
///
/// Returns [`Error::Generic`] if the client cannot be built.
pub fn http_client(allow_http: bool) -> crate::error::Result<reqwest::Client> {
    Transport {
        allow_http,
        ..Transport::default()
    }
    .client()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_uppercase_http_endpoint_is_plain() {
        assert!(super::is_plain("HTTP://h"));
        assert!(super::is_plain("http://h"));
        assert!(!super::is_plain("HTTPS://h"));
    }

    #[test]
    fn xml_text_is_found_and_unescaped() {
        let xml = "<a><Name>x&amp;y</Name><Name/><Name>&#x1F600;&#65;&bogus;&amp</Name><Name>cut";
        assert_eq!(xml_texts(xml, "Name"), ["x&y", "\u{1F600}A&bogus;&amp"]);
        assert_eq!(
            xml_texts("<NextMarker />", "NextMarker"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn xml_lookups_borrow_unless_an_entity_is_resolved() {
        let xml = "<a><Key>plain</Key><Key>x&amp;y</Key><Keyed>no</Keyed></a>";
        assert!(matches!(xml_text(xml, "Key"), Some(Cow::Borrowed("plain"))));
        assert_eq!(xml_last_text(xml, "Key").as_deref(), Some("x&y"));
        assert_eq!(xml_text(xml, "Keyed").as_deref(), Some("no"));
        assert_eq!(
            xml_elements(xml, "Key").collect::<Vec<_>>(),
            ["plain", "x&amp;y"]
        );
        assert_eq!(
            xml_text("<Key>éSize</Key><Size>1</Size>", "Size").as_deref(),
            Some("1")
        );
        assert_eq!(
            xml_text("<Name>日本Name</Name>", "Name").as_deref(),
            Some("日本Name")
        );
        assert_eq!(
            xml_text("<Name>😀Name</Name>", "Name").as_deref(),
            Some("😀Name")
        );
        assert!(xml_text(xml, "Missing").is_none());
        assert!(xml_text("<Key>cut", "Key").is_none());
        assert_eq!(
            xml_text("<Keyed>no</Keyed><Key>yes</Key>", "Key").as_deref(),
            Some("yes")
        );
        assert_eq!(
            xml_elements("<Key>a</Keyed></Key>", "Key").collect::<Vec<_>>(),
            ["a</Keyed>"]
        );
    }

    #[tokio::test]
    async fn the_http_client_refuses_plain_http_unless_allowed() {
        let err = http_client(false)
            .expect("client")
            .get("http://127.0.0.1:9/")
            .send()
            .await
            .expect_err("https only");
        assert!(err.is_builder(), "{err}");
    }
}
