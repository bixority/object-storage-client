use super::{Client, Error, Result, parse_checked};
use crate::codec::{Plain, Resolved};
use crate::sign::{MAX_PRESIGN_EXPIRY, SignMethod, SignOptions};
use crate::url::{Dots, origin};
use std::time::Duration;

impl Client<Plain> {
    /// Generates a pre-signed URL granting time-limited access to the object at
    /// `url` for the given HTTP `method`, valid for `expires_in`.
    ///
    /// The returned URL embeds the credentials needed for the request, so it can
    /// be handed to a client that has no access to the storage credentials
    /// (e.g. a browser performing a direct upload or download).
    ///
    /// `options` may bind a required `Content-Length` and/or `Content-Type`
    /// into the signature (S3 only); the client must then send exactly those
    /// header values. Pass [`SignOptions::default`] for plain signing.
    ///
    /// Supported for S3 (`s3://`), Google Cloud Storage (`gs://`/`gcs://`) and
    /// Azure Blob Storage (`az://`, `wasb(s)://`, `abfs(s)://`). Local and
    /// plain HTTP backends do not support signing.
    ///
    /// An `s3://` URL signed with temporary credentials stops working when that
    /// session ends, whatever `expires_in` says.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `expires_in` is under 1 second or over 7 days (604800 s):
    ///   [`Error::InvalidInput`]. Temporary credentials may cap the real
    ///   lifetime of a URL further.
    /// - The URL is invalid.
    /// - The URL has a `.`/`..` path segment (also percent-encoded), a query or
    ///   a fragment, or names no object (a bucket only): [`Error::InvalidInput`].
    /// - The scheme is unsupported, or does not support pre-signed URLs.
    /// - `options` binds extra headers on a non-S3 backend.
    /// - The backend fails to sign the request.
    pub async fn get_pre_signed_url(
        &self,
        url: &str,
        method: SignMethod,
        expires_in: Duration,
        options: &SignOptions,
    ) -> Result<String> {
        check_presign_expiry(expires_in)?;
        let r = self.resolve_checked(url, Dots::Everywhere, true)?;
        r.backend
            .pre_signed_urls(
                std::slice::from_ref(&r.loc.path),
                method,
                expires_in,
                options,
            )
            .await?
            .pop()
            .ok_or_else(|| Error::Generic("Backend returned no pre-signed URL".into()))
    }

    /// Generates pre-signed URLs for multiple objects sharing the same backend
    /// (scheme, userinfo, host and port), using a single signer.
    ///
    /// All `urls` must resolve to the same backend; otherwise an error is
    /// returned. This is more efficient than calling [`Self::get_pre_signed_url`]
    /// in a loop when signing many objects in the same bucket/container.
    ///
    /// `options` applies the same `Content-Length` / `Content-Type` binding to
    /// every URL (S3 only); see [`Self::get_pre_signed_url`]. An `s3://` URL
    /// signed with temporary credentials stops working when that session ends,
    /// whatever `expires_in` says.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `expires_in` is under 1 second or over 7 days (604800 s):
    ///   [`Error::InvalidInput`].
    /// - `urls` is empty, or any URL is invalid.
    /// - Any URL has a `.`/`..` path segment (also percent-encoded), a query or
    ///   a fragment, or names no object (a bucket only): [`Error::InvalidInput`].
    /// - The URLs resolve to different backends.
    /// - The scheme is unsupported, or does not support pre-signed URLs.
    /// - `options` binds extra headers on a non-S3 backend.
    /// - The backend fails to sign the requests.
    pub async fn get_pre_signed_urls<S: AsRef<str> + Sync>(
        &self,
        urls: &[S],
        method: SignMethod,
        expires_in: Duration,
        options: &SignOptions,
    ) -> Result<Vec<String>> {
        check_presign_expiry(expires_in)?;
        let Some((first, rest)) = urls.split_first() else {
            return Err(Error::InvalidInput("No URLs provided for signing".into()));
        };

        let first = self.resolve_checked(first.as_ref(), Dots::Everywhere, true)?;

        let mut paths = Vec::with_capacity(urls.len());
        let Resolved { backend, loc, .. } = first;
        paths.push(loc.path);

        for url in rest {
            let parsed = parse_checked(url.as_ref(), Dots::Everywhere, true)?;
            if origin(&parsed.url) != origin(&loc.url) {
                return Err(Error::InvalidInput(
                    "All URLs must belong to the same backend (scheme, userinfo, host and port)"
                        .into(),
                ));
            }
            paths.push(parsed.path);
        }

        backend
            .pre_signed_urls(&paths, method, expires_in, options)
            .await
    }
}

/// Refuses a pre-signed URL lifetime outside 1 second to 7 days, for every
/// scheme. It runs before any URL is parsed or backend built, so it needs no
/// configuration, and no caller value reaches Azure's overflowing `chrono` add.
fn check_presign_expiry(expires_in: Duration) -> Result<()> {
    if (Duration::from_secs(1)..=MAX_PRESIGN_EXPIRY).contains(&expires_in) {
        return Ok(());
    }
    Err(Error::InvalidInput(
        "pre-signed URL expiry must be between 1 second and 7 days (604800 s)".into(),
    ))
}
