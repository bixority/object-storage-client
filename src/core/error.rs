//! The crate's error type, the conversion of store errors into it, and the
//! helper that runs blocking work and reports a failed task as an error.

use crate::text;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;

#[derive(Error, Debug)]
#[non_exhaustive]
pub enum Error {
    /// A storage error. Its message may include the request URL, so do not
    /// put secrets in object URLs (queries and user names are refused).
    ///
    /// Provider text in it is escaped and capped when the error is converted
    /// (see the `From<object_store::Error>` impl), so it is safe to log.
    #[error("Object store error: {0}")]
    ObjectStore(#[source] object_store::Error),

    /// The store refused the request as unauthenticated or forbidden (HTTP
    /// 401 or 403), from any call: object calls, `create_bucket` and
    /// `bucket_exists`. Python raises `PermissionError`.
    ///
    /// The text is escaped and capped like the other provider text.
    #[error("Access denied: {0}")]
    Denied(String),

    /// The object is archived and cannot be read until it is restored (S3
    /// `GLACIER`, `DEEP_ARCHIVE`) or rehydrated (Azure `Archive` tier). Python
    /// raises `PermissionError`.
    ///
    /// The text is escaped and capped like the other provider text.
    #[error("Archived: {0}")]
    Archived(String),

    #[error("Invalid URL: {0}")]
    InvalidUrl(#[from] url::ParseError),

    /// A local file operation of this crate failed (the `file://` store, the
    /// staging of writes and downloads, the local delete walk). Operations that
    /// go through `object_store` report [`Error::ObjectStore`] instead.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Unsupported scheme: {0}")]
    UnsupportedScheme(String),

    #[error("Pre-signed URLs are not supported for scheme: {0}")]
    SigningUnsupported(String),

    #[error("Bucket creation is not supported for scheme: {0}")]
    BucketCreationUnsupported(String),

    #[error("Bucket existence checks are not supported for scheme: {0}")]
    BucketExistenceUnsupported(String),

    /// An exception raised by Python code, passed through unchanged.
    #[cfg(feature = "python")]
    #[error("{0}")]
    Python(pyo3::PyErr),

    /// The object is not an encrypted object; read it with the plain client.
    #[cfg(feature = "encryption")]
    #[error("Not an encrypted object: {url}")]
    NotEncrypted { url: String },

    /// The stored bytes are malformed or failed authentication: tampering,
    /// truncation, a wrong binding or a data key that does not unwrap. A data
    /// key that fails to unwrap counts as tampering because the keyring's
    /// check value rules out a genuine key mismatch.
    ///
    /// Deliberately without `#[from]`, so a `?` cannot turn a "not encrypted"
    /// result into this variant.
    #[cfg(feature = "encryption")]
    #[error("Decryption error: {0}")]
    Decryption(crate::encryption::DecryptError),

    /// A key problem other than a failed unwrap: no key for the object is
    /// available ([`KeyError::UnknownKey`](crate::encryption::keys::KeyError)),
    /// or the key provider failed. A failed unwrap on read is reported as
    /// [`Error::Decryption`].
    ///
    /// `UnknownKey` is derived from unauthenticated header data, so besides a
    /// missing key it may also indicate tampering.
    #[cfg(feature = "encryption")]
    #[error("Key error: {0}")]
    Key(#[from] crate::encryption::keys::KeyError),

    /// A caller-supplied value was rejected before any I/O: for example a
    /// reserved or oversized encryption context.
    #[error("Invalid input: {0}")]
    InvalidInput(String),

    /// A move copied the source but the source no longer matches what was
    /// copied (overwritten by a concurrent writer, or by the move's own write
    /// through another name for the same object), so it was not deleted. The
    /// destination stays written.
    #[error("source changed during move; it was not deleted: {url}")]
    SourceChanged { url: String },

    /// An update, copy or move was abandoned because the object changed (or
    /// vanished) after it was read. Nothing was written and a move kept its
    /// source.
    #[error("the object changed during the update; nothing was written")]
    Changed,

    #[error("Generic error: {0}")]
    Generic(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// The most of an object path a converted store error keeps.
pub const ERROR_PATH_CAP: usize = 1024;
/// The most of a provider message a converted store error keeps.
pub const ERROR_SOURCE_CAP: usize = 4096;

/// Escaped provider text standing in for a store error's source.
#[derive(Debug)]
struct EscapedText(String);

impl std::fmt::Display for EscapedText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EscapedText {}

type BoxedSource = Box<dyn std::error::Error + Send + Sync + 'static>;

/// [`Error::Archived`] when a provider answer names an archived object: HTTP
/// 401 or 403 with `InvalidObjectState` (S3), or 409 with `BlobArchived`
/// (Azure). `raw` is the provider text to look in, `shown` its escaped form.
pub fn archived(status: u16, raw: &str, shown: &str) -> Option<Error> {
    let fix = match status {
        401 | 403 if raw.contains("InvalidObjectState") => "restored",
        409 if raw.contains("BlobArchived") => "rehydrated",
        _ => return None,
    };
    Some(Error::Archived(format!(
        "the object cannot be read until it is {fix}: {shown}"
    )))
}

/// Rebuilds a store error with control and bidi characters escaped and its
/// text capped. `object_store` copies provider text (error bodies, listed
/// keys, hrefs) into its messages verbatim; anyone able to write a key could
/// otherwise forge log lines or drive the terminal of whoever reads them.
impl From<object_store::Error> for Error {
    fn from(e: object_store::Error) -> Self {
        use object_store::Error as E;
        let source = |s: BoxedSource| -> BoxedSource {
            Box::new(EscapedText(text::escape_display(&s, ERROR_SOURCE_CAP)))
        };
        let path = |p: String| text::escape(&p, ERROR_PATH_CAP).into_owned();
        Self::ObjectStore(match e {
            e @ (E::PermissionDenied { .. } | E::Unauthenticated { .. }) => {
                let shown = text::escape_display(&e, ERROR_SOURCE_CAP);
                return archived(403, &e.to_string(), &shown).unwrap_or(Self::Denied(shown));
            }
            E::NotFound { path: p, source: s } => E::NotFound {
                path: path(p),
                source: source(s),
            },
            E::Precondition { path: p, source: s } => E::Precondition {
                path: path(p),
                source: source(s),
            },
            E::AlreadyExists { path: p, source: s } => {
                if let Some(e) = archived(
                    409,
                    &s.to_string(),
                    &text::escape_display(&s, ERROR_SOURCE_CAP),
                ) {
                    return e;
                }
                E::AlreadyExists {
                    path: path(p),
                    source: source(s),
                }
            }
            E::NotModified { path: p, source: s } => E::NotModified {
                path: path(p),
                source: source(s),
            },
            E::Generic { store, source: s } => E::Generic {
                store,
                source: source(s),
            },
            e @ (E::NotImplemented { .. } | E::JoinError { .. }) => e,
            other => {
                let store = match &other {
                    E::UnknownConfigurationKey { store, .. } => store,
                    _ => "object_store",
                };
                E::Generic {
                    store,
                    source: Box::new(EscapedText(text::escape_display(&other, ERROR_SOURCE_CAP))),
                }
            }
        })
    }
}

/// Runs `f` on the blocking pool. A task that panicked or was cancelled is an
/// [`Error::Generic`] saying that the `what` task failed.
pub async fn blocking<T: Send + 'static>(
    what: &'static str,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Generic(format!("{what} task failed: {e}")))
}

/// Sets the flag when dropped, so a cancelled future stops the [`blocking`]
/// work that polls it.
pub struct CancelOnDrop(pub Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod blocking_tests {
    use super::*;

    #[tokio::test]
    async fn blocking_reports_a_panicked_task_by_name() {
        assert_eq!(blocking("thing", || 7).await.expect("ran"), 7);
        let err = blocking("thing", || -> u8 { panic!("boom") })
            .await
            .expect_err("panicked");
        assert!(
            matches!(&err, Error::Generic(m) if m.starts_with("thing task failed: ")),
            "{err:?}"
        );
    }
}
