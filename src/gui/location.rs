//! The GUI's address model: always a folder URL.

use super::connection::Provider;
use super::display;
use crate::url::{
    child_url, child_url_reserving, is_bucket_scheme, origin, parse_url, provider_root,
};
use percent_encoding::percent_decode_str;
use std::borrow::Cow;
use url::Url;

/// Whether `segment` names an entry of its own: not empty, `.` or `..`.
fn plain_segment(segment: &str) -> bool {
    !matches!(segment, "" | "." | "..")
}

/// A folder in some store. The URL path always ends in `/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Location {
    url: Url,
}

impl Location {
    /// Parses user text into a folder location, adding a trailing `/`.
    ///
    /// # Errors
    /// Returns display-safe text when the URL or path does not parse.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut url = parse_url(text.trim()).map_err(|err| display::error(&err))?;
        if Provider::of_scheme(url.scheme()).is_none() {
            return Err(display::text(&format!(
                "unsupported URL scheme `{}`",
                url.scheme()
            )));
        }
        // The client refuses them too, but only once a job runs.
        if url.query().is_some() || url.fragment().is_some() {
            return Err("a folder address has no query or fragment".to_owned());
        }
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(Self { url })
    }

    /// The URL scheme, lowercase.
    pub(crate) fn scheme(&self) -> &str {
        self.url.scheme()
    }

    /// Whether this is a provider root (`s3:///`), which lists the buckets or
    /// containers of a connection.
    pub(crate) fn is_provider_root(&self) -> bool {
        provider_root(&self.url).is_some()
    }

    /// The URL, for client calls.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.url.as_str()
    }

    /// The URL for display, with credentials redacted.
    pub(crate) fn display(&self) -> String {
        display::url(self.as_str())
    }

    /// Whether this is the top of its store.
    pub(crate) fn is_root(&self) -> bool {
        let path = self.url.path();
        if path == "/" {
            return true;
        }
        if self.url.scheme() != "file" || !cfg!(windows) {
            return false;
        }
        let bytes = path.as_bytes();
        bytes.len() == 4
            && bytes[0] == b'/'
            && bytes[1].is_ascii_alphabetic()
            && &bytes[2..] == b":/"
    }

    /// The enclosing folder, or `None` at the root. A bucket root's parent is
    /// its provider root.
    pub(crate) fn parent(&self) -> Option<Self> {
        if self.is_provider_root() {
            return None;
        }
        if self.is_root() {
            return is_bucket_scheme(self.url.scheme())
                .then(|| Url::parse(&format!("{}:///", self.url.scheme())).ok())
                .flatten()
                .map(|url| Self { url });
        }
        let path = self.url.path().trim_end_matches('/');
        let cut = path.rfind('/').map_or(0, |i| i + 1);
        let mut url = self.url.clone();
        // An empty path would drop the trailing slash and the root check.
        url.set_path(if cut == 0 { "/" } else { &path[..cut] });
        Some(Self { url })
    }

    /// Whether [`Self::parent`] is `Some`, without building it.
    pub(crate) fn has_parent(&self) -> bool {
        !self.is_provider_root() && (!self.is_root() || is_bucket_scheme(self.url.scheme()))
    }

    /// The subfolder `name`, or `None` when `name` is empty, `.` or `..`:
    /// such a name would resolve to this folder or its parent.
    #[must_use]
    pub fn child_dir(&self, name: &str) -> Option<Self> {
        if !plain_segment(name) {
            return None;
        }
        if self.is_provider_root() {
            // A bucket name is raw, as the listing gives it.
            let url = Url::parse(&format!("{}://{name}/", self.url.scheme())).ok()?;
            return (url.host_str() == Some(name)).then_some(Self { url });
        }
        // Built on the path, so it cannot fail: the segment is percent-encoded.
        let mut url = self.url.clone();
        let mut path = child_url_reserving(self.url.path(), [name], 1);
        path.push('/');
        url.set_path(&path);
        Some(Self { url })
    }

    /// The URL of the object `name` (which may contain `/`) in this folder, or
    /// `None` when any `/`-separated segment is empty, `.` or `..`.
    #[must_use]
    pub fn child_object(&self, name: &str) -> Option<String> {
        Self::valid_rel(name).then(|| child_url(self.as_str(), name.split('/')))
    }

    /// Whether every `/`-separated segment of `rel` is plain, that is, whether
    /// [`Self::child_object`] accepts it.
    pub(crate) fn valid_rel(rel: &str) -> bool {
        rel.split('/').all(plain_segment)
    }

    /// [`Self::child_object`] for a `rel` that [`Self::valid_rel`] accepted.
    pub(crate) fn child_object_unchecked(&self, rel: &str) -> String {
        debug_assert!(Self::valid_rel(rel));
        child_url(self.as_str(), rel.split('/'))
    }

    /// The origin and percent-decoded path, so `(` and `%28` compare equal.
    fn key(&self) -> (&str, Cow<'_, [u8]>) {
        (
            origin(&self.url),
            percent_decode_str(self.url.path()).into(),
        )
    }

    /// Whether `other` is this folder or lies below it.
    pub(crate) fn contains(&self, other: &Self) -> bool {
        let (origin, path) = self.key();
        let (other_origin, other_path) = other.key();
        // Both paths end in `/`, so the prefix stays on segment boundaries.
        origin == other_origin && other_path.starts_with(&path)
    }

    /// Whether `other` is the same folder, however its path is encoded.
    pub(crate) fn same_folder(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

#[cfg(test)]
mod tests;
