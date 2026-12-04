//! Value types the client returns and takes: object metadata, encryption
//! details and the re-encryption settings and outcomes. They live below
//! [`client`](crate::client) so that the codec, upload and encryption code
//! can use them without importing from the client.

use std::collections::BTreeMap;

/// Metadata for an object in storage.
///
/// Returned by
/// [`Client::get_object_metadata`](crate::Client::get_object_metadata). For
/// encrypted objects, `size_bytes` and `encryption` are derived from the
/// unauthenticated stored header and length: anyone able to modify the stored
/// object can change them.
/// Alongside the
/// fields carried by `object_store`'s `ObjectMeta` (location, last modified
/// time, size, e-tag and version) this also exposes the stored `Content-Type`,
/// read from the object's attributes — useful for verifying that a completed
/// upload wrote the bytes and content type a presigned URL was issued for.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectMetadata {
    /// The object's path within the store.
    pub location: String,
    /// The last modification time reported by the store.
    pub last_modified: chrono::DateTime<chrono::Utc>,
    /// The object size in bytes.
    pub size_bytes: u64,
    /// The size as stored; equal to `size_bytes` for plain objects.
    pub stored_size_bytes: u64,
    /// The stored `Content-Type`, or `None` if the backend reported none.
    pub content_type: Option<String>,
    /// The object's e-tag, if the backend reports one.
    pub e_tag: Option<String>,
    /// The object's version, if the backend reports one.
    pub version: Option<String>,
    /// Encryption details, or `None` for plain objects.
    pub encryption: Option<EncryptionInfo>,
}

impl ObjectMetadata {
    /// The metadata of a HEAD answer (or of the encrypted codec's header
    /// read): `meta` and the `Content-Type` of
    /// `attributes`. `size_bytes` and `encryption` are the codec's, since
    /// they differ for an encrypted object; `stored_size_bytes` is
    /// `meta.size`.
    pub(crate) fn from_head(
        meta: object_store::ObjectMeta,
        attributes: &object_store::Attributes,
        size_bytes: u64,
        encryption: Option<EncryptionInfo>,
    ) -> Self {
        Self {
            location: meta.location.into(),
            last_modified: meta.last_modified,
            size_bytes,
            stored_size_bytes: meta.size,
            content_type: attributes
                .get(&object_store::Attribute::ContentType)
                .map(|v| v.as_ref().to_owned()),
            e_tag: meta.e_tag,
            version: meta.version,
            encryption,
        }
    }
}

/// Envelope details of an encrypted object.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EncryptionInfo {
    pub format: String,
    /// Message ID, hex-encoded.
    pub message_id: String,
    pub key_names: Vec<String>,
    pub frame_length: u32,
    pub context: BTreeMap<String, String>,
}

/// Settings of
/// [`Client::reencrypt`](crate::Client::<crate::encryption::Envelope>::reencrypt).
#[cfg(feature = "encryption")]
#[derive(Debug, Clone)]
pub struct ReencryptOptions {
    /// The key ID whose objects are rewritten under the active key.
    pub from: String,
    /// Only objects last modified before this time are rewritten.
    ///
    /// The cutoff compares the modification time the store reports, which is
    /// not authenticated. It only screens out forgeries by holders of leaked
    /// storage credentials on stores that set the time themselves at commit.
    /// The provider, anyone who can set file times on `file://` or NFS, and
    /// S3 multipart uploads started before the cutoff are exceptions. An
    /// object for which the store reports no time counts as after the cutoff.
    /// If a party that may hold the leaked key can also influence
    /// modification times, treat every object under that key as suspect and
    /// check candidates against an independent record (application records,
    /// provider audit logs or inventory) before re-encrypting.
    pub before: Option<chrono::DateTime<chrono::Utc>>,
    /// Decide only; never write.
    pub dry_run: bool,
}

/// What
/// [`Client::reencrypt`](crate::Client::<crate::encryption::Envelope>::reencrypt)
/// did to an object.
#[cfg(feature = "encryption")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reencrypted {
    /// The object was rewritten under the active key.
    Rewritten,
    /// Dry run: the object would have been rewritten.
    WouldRewrite,
    /// No key of the object is the `from` key (this includes objects already
    /// under the active key).
    Skipped,
    /// The object is not an encrypted object.
    NotEncrypted,
    /// The object was last modified at or after `before`, or the store
    /// reports no modification time; left alone. The time is not
    /// authenticated: see [`ReencryptOptions::before`].
    AfterCutoff,
    /// The object changed or vanished while it was being rewritten; the newer
    /// content is untouched.
    Changed,
}

#[cfg(feature = "encryption")]
impl Reencrypted {
    /// The outcome as a stable lowercase name, e.g. `would-rewrite`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rewritten => "rewritten",
            Self::WouldRewrite => "would-rewrite",
            Self::Skipped => "skipped",
            Self::NotEncrypted => "not-encrypted",
            Self::AfterCutoff => "after-cutoff",
            Self::Changed => "changed",
        }
    }
}
