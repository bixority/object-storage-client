//! The rules for URLs and local paths: parsing, the checks on raw input,
//! child URLs, the pieces of a URL (origin, object path, provider root),
//! redaction for messages and store identity.

use crate::backend::Family;
use crate::error::{ERROR_SOURCE_CAP, Error, Result};
use object_store::path::Path as ObjectPath;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use std::path::PathBuf;
use url::{Position, Url};

/// Everything that changes the store built for a URL: scheme, credentials
/// (user name and password), host and port. Path, query and fragment do not.
pub fn origin(url: &Url) -> &str {
    &url[..Position::AfterPort]
}

/// Whether `scheme` names a bucket or container store.
#[cfg(feature = "gui")]
pub fn is_bucket_scheme(scheme: &str) -> bool {
    Family::of(scheme).is_some_and(Family::has_buckets)
}

/// The scheme of `url` if it is a provider root: a bucket scheme with no
/// bucket and no path (`s3://`, `s3:///`). Only a bucket listing accepts it.
#[cfg(feature = "gui")]
pub fn provider_root(url: &Url) -> Option<&str> {
    (is_bucket_scheme(url.scheme())
        && url.host_str().is_none_or(str::is_empty)
        && matches!(url.path(), "" | "/"))
    .then(|| url.scheme())
}

/// The object a URL names: its percent-decoded path. A bucket-only URL (e.g.
/// `s3://bucket`) has an empty path, which yields the root path.
pub fn object_path(url: &Url) -> Result<ObjectPath> {
    ObjectPath::from_url_path(url.path()).map_err(|e| {
        // The decoded path may hold control characters.
        let e = crate::text::escape_display(&e, ERROR_SOURCE_CAP);
        Error::InvalidInput(format!("Invalid object path in URL: {e}"))
    })
}

/// What stays unescaped when a relative file path is appended to a URL.
///
/// Applied to one path component at a time, so `/`, `\` and `%` are always
/// escaped.
pub const URL_PATH_SEGMENTS: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.');

/// `dir` (ending in `/`) followed by each segment percent-encoded with
/// [`URL_PATH_SEGMENTS`] and joined by `/`.
#[cfg_attr(not(feature = "cli"), allow(dead_code))]
pub fn child_url<'a, I>(dir: &str, segments: I) -> String
where
    I: IntoIterator<Item = &'a str>,
    I::IntoIter: Clone,
{
    child_url_reserving(dir, segments, 0)
}

/// [`child_url`] in a `String` with room for `extra` more bytes. The capacity
/// is exact, so a URL that is kept (as in a plan of many items) holds no slack.
pub fn child_url_reserving<'a, I>(dir: &str, segments: I, extra: usize) -> String
where
    I: IntoIterator<Item = &'a str>,
    I::IntoIter: Clone,
{
    debug_assert!(dir.ends_with('/'), "directory URL must end in `/`: {dir}");
    let segments = segments.into_iter();
    // One pass to size the string, so the build is a single allocation.
    let mut size = dir.len() + extra;
    for (i, segment) in segments.clone().enumerate() {
        size += usize::from(i > 0)
            + utf8_percent_encode(segment, URL_PATH_SEGMENTS)
                .map(str::len)
                .sum::<usize>();
    }
    let mut url = String::with_capacity(size);
    url.push_str(dir);
    for (i, segment) in segments.enumerate() {
        if i > 0 {
            url.push('/');
        }
        url.extend(utf8_percent_encode(segment, URL_PATH_SEGMENTS));
    }
    url
}

/// Parses a URL string into a [`Url`], treating absolute or relative paths
/// without a scheme as `file://` URLs. A local path is treated exactly like
/// the `file://` URL of its absolute path, so `..` is resolved lexically.
pub fn parse_url(url: &str) -> Result<Url> {
    parse_url_form(url).map(|(url, _)| url)
}

/// [`parse_url`], and whether the input was taken as a URL: it parses and its
/// scheme has more than one character (`C:\x` is a Windows path). Anything
/// else is a local path.
pub fn parse_url_form(url: &str) -> Result<(Url, bool)> {
    parse_url_with(url, std::env::home_dir, std::env::current_dir)
}

/// [`parse_url_form`] with the home and working directories supplied by the
/// caller; each is asked for only when a local path needs it.
fn parse_url_with(
    url: &str,
    home: impl FnOnce() -> Option<PathBuf>,
    cwd: impl FnOnce() -> std::io::Result<PathBuf>,
) -> Result<(Url, bool)> {
    match Url::parse(url) {
        Ok(parsed) => {
            // On Windows, an absolute path like `C:\path` might be parsed
            // as having scheme `c`. If the scheme is a single character,
            // we treat it as a local filesystem path instead.
            if parsed.scheme().len() == 1 {
                path_to_file_url(url, home, cwd).map(|u| (u, false))
            } else {
                Ok((parsed, true))
            }
        }
        Err(url::ParseError::RelativeUrlWithoutBase) => {
            path_to_file_url(url, home, cwd).map(|u| (u, false))
        }
        Err(e) => Err(e.into()),
    }
}

/// `~` or `~/rest` under `home`; `None` for any other path.
fn expand_tilde(path: &str, home: impl FnOnce() -> Option<PathBuf>) -> Result<Option<PathBuf>> {
    let Some(rest) = (if path == "~" {
        Some("")
    } else {
        path.strip_prefix("~/")
    }) else {
        return Ok(None);
    };
    let home = home().ok_or_else(|| Error::Generic("Failed to determine home directory".into()))?;
    Ok(Some(if rest.is_empty() {
        home
    } else {
        home.join(rest)
    }))
}

/// Converts a local filesystem path (absolute or relative) into a `file://`
/// [`Url`].
fn path_to_file_url(
    path_str: &str,
    home: impl FnOnce() -> Option<PathBuf>,
    cwd: impl FnOnce() -> std::io::Result<PathBuf>,
) -> Result<Url> {
    let abs_path = if let Some(path) = expand_tilde(path_str, home)? {
        path
    } else {
        let path = std::path::Path::new(path_str);
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            cwd()?.join(path)
        }
    };
    // A trailing separator names a directory and must survive, or `./out/`
    // would address a file called `out`.
    let converted = if path_str.ends_with(std::path::is_separator) {
        Url::from_directory_path(&abs_path)
    } else {
        Url::from_file_path(&abs_path)
    };
    let url = converted.map_err(|()| {
        Error::Generic(format!(
            "Failed to convert path to URL: {}",
            abs_path.display()
        ))
    })?;
    // `from_file_path` keeps `..` as a literal segment, which `object_path`
    // would reject. Re-parsing resolves it lexically (symlinks are not
    // followed), exactly as for a `file://` URL typed by the user.
    Ok(Url::parse(url.as_str())?)
}

/// Where `.` and `..` path segments are refused.
#[derive(Clone, Copy)]
pub enum Dots {
    /// Everywhere but `file://` URLs and local paths, which resolve them
    /// lexically (the CLI builds `file:///cwd/../x`).
    OffFile,
    /// For every scheme, local paths included: for operations where a
    /// rewritten path would act on the wrong objects.
    Everywhere,
}

/// Rejects input the `url` crate would silently rewrite, before any backend is
/// built or request sent: tabs, newlines and surrounding whitespace, a query or
/// fragment (they would be cut off the key), user names and passwords, and a
/// `.` or `..` segment in any spelling (`%2e%2E`) where `dots` says so. The
/// checks run on the raw string; the messages never quote it, as it may carry
/// tokens. `is_url` tells whether `raw` was taken as a URL, not a local path.
pub fn check_input(raw: &str, url: &Url, is_url: bool, dots: Dots) -> Result<()> {
    check_raw(raw, url, is_url)?;
    // Local paths never have either: `Url::from_file_path` escapes `?` and `#`.
    if url.query().is_some() || url.fragment().is_some() {
        return Err(Error::InvalidInput(
            "URLs must not contain a query or fragment".into(),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(Error::InvalidInput(
            "user names and passwords in URLs are not supported; configure credentials \
             through the provider's environment variables"
                .into(),
        ));
    }
    // `check_raw` has refused dots in every URL but `file:`.
    if matches!(dots, Dots::Everywhere) && url.scheme() == "file" {
        check_dot_segments(raw, is_url)?;
    }
    Ok(())
}

/// Parses a URL or local path operand and runs the checks of [`check_raw`], as
/// the CLI needs before it hands the operand to the library.
#[cfg(feature = "cli")]
pub fn parse_operand(raw: &str) -> Result<Url> {
    let (url, is_url) = parse_url_form(raw)?;
    check_raw(raw, &url, is_url)?;
    Ok(url)
}

/// The checks of [`check_input`] that need only the raw string, which the URL
/// parser would rewrite: tabs, newlines and surrounding whitespace, and a `.`
/// or `..` segment in a URL that is not `file:`. A local path passes. `url` is
/// `raw` parsed, and `is_url` whether it was taken as a URL.
fn check_raw(raw: &str, url: &Url, is_url: bool) -> Result<()> {
    if !is_url {
        return Ok(());
    }
    // The URL parser drops tabs and newlines anywhere, and the C0 controls
    // and spaces around the input.
    if raw.contains(['\t', '\n', '\r'])
        || raw.starts_with(|c: char| c <= ' ')
        || raw.ends_with(|c: char| c <= ' ')
    {
        return Err(Error::InvalidInput(
            "URLs must not contain tabs, newlines or surrounding whitespace".into(),
        ));
    }
    if url.scheme() != "file" {
        check_dot_segments(raw, true)?;
    }
    Ok(())
}

/// Refuses a `.` or `..` path segment in `raw`, also percent-encoded, and a
/// `.` or `..` bucket or host. `is_url` tells a URL (see
/// [`parse_url_form`]) from a local path.
fn check_dot_segments(raw: &str, is_url: bool) -> Result<()> {
    // Borrows unless `s` has a percent escape or invalid UTF-8, so the common
    // case allocates nothing. A closure could not return a borrow of `s`.
    fn decode(s: &str) -> std::borrow::Cow<'_, str> {
        percent_encoding::percent_decode_str(s).decode_utf8_lossy()
    }
    let is_dot = |segment: &str| matches!(&*decode(segment), "." | "..");
    let path = if is_url {
        // The scheme ends at the first `:`. The URL parser skips any run of
        // `/` and `\` after it (`file:/a`, `http:\\h/a`, `s3:///b`).
        let rest = raw.split_once(':').map_or(raw, |(_, rest)| rest);
        let rest = rest.trim_start_matches(['/', '\\']);
        // The authority ends at the first `/`. It is the bucket or container
        // for s3/gs/az, and the signed URL is re-parsed with `{bucket}/{key}`,
        // so a `.`/`..` bucket would move the request to another bucket.
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let host = decode(authority);
        if matches!(&*host, "." | "..") || host.contains('\\') {
            return Err(Error::InvalidInput(
                "URLs must not have a '.' or '..' bucket or host".into(),
            ));
        }
        path
    } else {
        raw
    };
    // A backslash separates segments for the special schemes (http, https).
    if path.split(['/', '\\']).any(is_dot) {
        return Err(Error::InvalidInput(
            "URLs must not contain a '.' or '..' path segment".into(),
        ));
    }
    Ok(())
}

/// A URL for messages: no userinfo, query or fragment.
pub fn redacted(url: &Url) -> String {
    let mut url = url.clone();
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

/// Removes what a URL carries beyond its location: the user name and
/// password, the query and the fragment, which may hold tokens (the library's
/// [`redacted`] policy). A dropped query or fragment leaves `?…`
/// behind. Text that does not parse as a URL is cut at the first `?` or `#`
/// and loses any `user:password@` in its authority.
#[must_use]
#[cfg_attr(not(feature = "cli"), allow(dead_code))]
pub fn redact_url(text: &str) -> String {
    if let Ok(url) = url::Url::parse(text) {
        let mut out = redacted(&url);
        if url.query().is_some() || url.fragment().is_some() {
            out.push_str("?…");
        }
        return out;
    }
    let cut = text.find(['?', '#']);
    let head = cut.map_or(text, |i| &text[..i]);
    let head = match head.split_once("://") {
        Some((scheme, rest)) => {
            let (auth, path) = rest
                .split_once('/')
                .map_or((rest, None), |(a, p)| (a, Some(p)));
            let auth = auth.rsplit_once('@').map_or(auth, |(_, host)| host);
            path.map_or_else(
                || format!("{scheme}://{auth}"),
                |p| format!("{scheme}://{auth}/{p}"),
            )
        }
        None => head.to_string(),
    };
    if cut.is_some() {
        format!("{head}?…")
    } else {
        head
    }
}

/// The kind of store a URL addresses, so aliases compare equal: `gs` and
/// `gcs`; the Azure schemes (`az`, `wasb`, `wasbs`, `abfs`, `abfss`); and `http`
/// with `https`. Another scheme is its own kind. Borrowed from the URL or
/// static.
pub fn store_kind(url: &Url) -> &str {
    let scheme = url.scheme();
    Family::of(scheme).map_or(scheme, |family| family.name())
}

/// Whether two hosts are the same name without regard to case, both being absent
/// counting as the same.
const fn same_host(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
        (None, None) => true,
        _ => false,
    }
}

/// Whether two URLs are served by the same store: the same kind (see
/// [`store_kind`]) and, for kinds with a host, the same host. The Azure
/// schemes all take the URL host as the container of the one configured
/// account. `http` also compares the explicit port (scheme default ports being
/// ignored). GCS, Azure and HTTP hosts compare case-insensitively, HTTP hosts
/// without one trailing dot; S3 bucket names and the hosts of other schemes
/// compare exactly, because legacy and S3-compatible buckets are case-sensitive
/// (GCS and Azure names are lowercase anyway). `file` ignores the host, as the
/// local backend does (`file://127.0.0.1/D/x` aliases `file:///D/x`).
///
/// This is only an identity for deciding that two URLs name the same object;
/// it cannot see that two host names reach one origin. It says nothing about
/// which backend serves a URL: the registry keys backends on the full scheme,
/// userinfo, host and port, and a server-side copy needs the same backend
/// (see [`server_side_copy`](crate::codec)).
pub fn same_store(a: &Url, b: &Url) -> bool {
    if store_kind(a) != store_kind(b) {
        return false;
    }
    match Family::of(a.scheme()) {
        Some(Family::File) => true,
        Some(Family::Gcs | Family::Azure) => same_host(a.host_str(), b.host_str()),
        Some(Family::Http) => {
            fn bare(url: &Url) -> Option<&str> {
                url.host_str().map(|h| h.strip_suffix('.').unwrap_or(h))
            }
            a.port() == b.port() && same_host(bare(a), bare(b))
        }
        _ => a.host_str() == b.host_str(),
    }
}

#[cfg(test)]
mod tests;
