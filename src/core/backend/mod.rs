//! Provider-specific storage backends.
//!
//! Each supported URL scheme resolves to a [`Backend`] implementation living in
//! its own module: [`s3`], [`gcs`], [`azure`], [`http`] and [`local`]. Generic
//! object operations (get / put / list / ...) all go through [`Backend::store`];
//! the bucket-management and pre-signing operations that `object_store` does not
//! abstract are implemented per provider by the trait methods below.
//!
//! Backends are built lazily by [`build`] and cached by the
//! [`ObjectStorageClient`](crate::ObjectStorageClient) keyed on (scheme, userinfo, host, port),
//! so each provider's `object_store` — and the credential / HTTP machinery it
//! carries — is constructed once and reused across calls rather than rebuilt on
//! every request.

#[cfg(any(feature = "aws-profile", test))]
mod aws_profile;
#[cfg(not(any(feature = "aws-profile", test)))]
#[path = "no_aws_profile.rs"]
mod aws_profile;
#[cfg(feature = "azure")]
mod azure;
mod body;
mod connector;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(feature = "http")]
mod http;
#[cfg(feature = "gui")]
mod listing;
mod local;
#[cfg(all(test, feature = "cli"))]
pub mod marker;
mod raw;
mod s3;
#[cfg(test)]
pub mod stub;
mod vars;

use crate::error::{Error, Result};
use crate::registry::LruCache;
use crate::sign::{SignMethod, SignOptions};
pub use aws_profile::AwsProfile;
#[cfg(feature = "gui")]
pub use aws_profile::{
    files_at as profile_files_at, profile_chain, settings_of as profile_settings_of,
};
#[cfg(any(unix, feature = "cli"))]
pub use body::FILE_BUF;
pub use body::MAX_PREALLOC;
pub use body::{body_stream, into_parts, read_prefix};
use connector::{BoundedConnector, ClientCache, SharedConnector};
#[cfg(feature = "gui")]
pub use listing::{
    DirEntry, ListPage, ListedObject, ObjectState, Tls, http_client, list_buckets,
    list_through_store, read_listing, request_failed, tls,
};
pub use local::delete::delete_by_prefix as delete_local_prefix;
pub use local::fs_path;
use object_store::aws::AwsCredentialProvider;
#[cfg(feature = "azure")]
use object_store::azure::AzureCredentialProvider;
#[cfg(feature = "gcs")]
use object_store::gcp::{GcpCredentialProvider, GcpSigningCredentialProvider};
use object_store::path::Path as ObjectPath;
use object_store::signer::Signer;
use object_store::{BackoffConfig, ObjectMeta, ObjectStore, ObjectStoreExt, RetryConfig};
use raw::conditional_delete_outcome;
#[cfg(feature = "gcs")]
pub use raw::send_with_retry;
pub use raw::{
    BucketClient, ERROR_TEXT_LIMIT, Transport, bucket_exists_from_response, create_failed,
    error_body, read_document, redact_error_body, send_signed,
};
#[cfg(feature = "gui")]
pub use s3::{PROFILE_ENDPOINT_REFUSED, S3Backend};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use url::Url;
pub use vars::Vars;
use vars::{flag, parse_bool};

/// What the backends of one registry share: HTTP clients and credential
/// providers. A registry owns one, so its stores share connections and
/// tokens, and registries stay apart.
///
/// Sharing a credential provider is safe because the variables are fixed for
/// the registry's life: every store of a family would build the same provider,
/// whatever its bucket. A store that skips signing never takes part, because
/// its builder holds a provider that must not be called. The AWS profile
/// provider has its own sharing, see [`AwsProfile`].
///
/// The first store built stores its providers (`object_store` does not let the
/// crate build them), and later stores are given them. They are kept for the
/// registry's life, so evicting a store does not drop a warm token.
#[derive(Default)]
pub struct Shared {
    clients: Arc<ClientCache>,
    aws: OnceLock<AwsCredentialProvider>,
    #[cfg(feature = "gcs")]
    gcs: OnceLock<(GcpCredentialProvider, GcpSigningCredentialProvider)>,
    #[cfg(feature = "azure")]
    azure: OnceLock<AzureCredentialProvider>,
    /// The regions that S3 reported for buckets, see [`BucketRegions`].
    regions: Arc<BucketRegions>,
    /// How the stores retry a request that failed.
    retry: RetryConfig,
}

#[cfg(feature = "gui")]
const MAX_LEARNED_REGIONS: usize = 256;

/// The most recently used regions learned from S3's `x-amz-bucket-region`
/// answers, by bucket name. Poison-tolerant and bounded like the store cache.
#[derive(Default)]
pub struct BucketRegions(Mutex<LruCache<String>>);

impl BucketRegions {
    /// The region learned for `bucket`, if any.
    pub fn get(&self, bucket: &str) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(bucket)
            .cloned()
    }

    /// Records `region` as the region of `bucket`.
    #[cfg(feature = "gui")]
    pub fn learn(&self, bucket: &str, region: &str) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(bucket.to_owned(), region.to_owned(), MAX_LEARNED_REGIONS);
    }
}

impl Shared {
    /// The state of a registry whose stores retry a request for `window`.
    pub fn with_retry_window(window: Duration) -> Self {
        Self {
            retry: RetryConfig {
                backoff: BackoffConfig {
                    // So a store that is back is noticed soon.
                    max_backoff: Duration::from_secs(5),
                    ..BackoffConfig::default()
                },
                max_retries: usize::MAX,
                retry_timeout: window,
            },
            ..Self::default()
        }
    }

    /// The same settings with nothing cached.
    #[cfg(any(feature = "aws-profile", test))]
    pub fn renewed(&self) -> Self {
        Self {
            retry: self.retry.clone(),
            ..Self::default()
        }
    }

    /// Records `region` as the region of the S3 bucket `bucket`.
    #[cfg(all(test, feature = "gui"))]
    pub fn learn_region(&self, bucket: &str, region: &str) {
        self.regions.learn(bucket, region);
    }

    /// The region learned for the S3 bucket `bucket`, if any.
    #[cfg(feature = "gui")]
    pub fn learned_region(&self, bucket: &str) -> Option<String> {
        self.regions.get(bucket)
    }

    /// A connector for a store's HTTP clients, drawn from the shared cache.
    fn connector(&self) -> BoundedConnector<SharedConnector> {
        BoundedConnector::shared(&self.clients)
    }
}

/// The kind of store a URL scheme names. The one place that knows which
/// scheme aliases belong together: everything that groups schemes (building a
/// backend, the missing-feature error, the bucket schemes, the store identity
/// of a copy) goes through [`Family::of`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    /// `s3`.
    S3,
    /// `gs` and `gcs`.
    Gcs,
    /// `az`, `wasb`, `wasbs`, `abfs` and `abfss`.
    Azure,
    /// `http` and `https`.
    Http,
    /// `file`.
    File,
}

impl Family {
    /// The family of `scheme`, or `None` for a scheme no backend serves.
    pub const fn of(scheme: &str) -> Option<Self> {
        match scheme.as_bytes() {
            b"s3" => Some(Self::S3),
            b"gs" | b"gcs" => Some(Self::Gcs),
            b"az" | b"wasb" | b"wasbs" | b"abfs" | b"abfss" => Some(Self::Azure),
            b"http" | b"https" => Some(Self::Http),
            b"file" => Some(Self::File),
            _ => None,
        }
    }

    /// The Cargo feature that serves this family, if it has one: the local
    /// file system is always built in.
    pub const fn feature(self) -> Option<&'static str> {
        match self {
            Self::S3 => Some("s3"),
            Self::Gcs => Some("gcs"),
            Self::Azure => Some("azure"),
            Self::Http => Some("http"),
            Self::File => None,
        }
    }

    /// Whether the family's stores hold buckets or containers.
    #[cfg(feature = "gui")]
    pub const fn has_buckets(self) -> bool {
        matches!(self, Self::S3 | Self::Gcs | Self::Azure)
    }

    /// The name that every alias of the family shares.
    pub const fn name(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gcs",
            Self::Azure => "azure",
            Self::Http => "http",
            Self::File => "file",
        }
    }
}

/// Whether `url` has the given scheme, compared without regard to case as a
/// URL parser does: `HTTP://h` is the same origin as `http://h`.
fn has_scheme(url: &str, scheme: &str) -> bool {
    url.split_once("://")
        .is_some_and(|(s, _)| s.eq_ignore_ascii_case(scheme))
}

/// A resolved, provider-specific storage backend.
///
/// Implementations are small wrappers over an `object_store` plus whatever extra
/// provider state (concrete store, credentials) is needed for the operations
/// `object_store` does not expose. They are constructed once per (scheme, userinfo, host, port)
/// and shared behind an `Arc`.
#[async_trait::async_trait]
pub trait Backend: std::any::Any + Send + Sync {
    /// The underlying object store used for generic read / write / list
    /// operations.
    fn store(&self) -> &Arc<dyn ObjectStore>;

    /// The URL scheme this backend was built for, used in error messages.
    fn scheme(&self) -> &str;

    /// For S3 backends, the identity of the credential provider requests are
    /// signed with and the signing region; tests compare them across backends.
    #[cfg(test)]
    fn s3_signing(&self) -> Option<(*const (), String)> {
        None
    }

    /// Whether the store supports multipart uploads. `false` makes
    /// [`upload_stream`](crate::upload::upload_stream) buffer and issue one `put`.
    fn supports_multipart(&self) -> bool {
        true
    }

    /// The store's paged, delimiter-aware listing for [`list_through_store`]
    /// (S3 Express and GCS). `None` for a store that only offers
    /// `list_with_delimiter`, and for Azure, whose [`Backend::list_page`] is its own.
    #[cfg(feature = "gui")]
    fn paginated(&self) -> Option<&dyn object_store::list::PaginatedListStore> {
        None
    }

    /// One page of the immediate children of the directory `dir` (the root
    /// when empty), at most `max` entries, continuing from the `next` of an
    /// earlier page. Stores without paged listing return one complete page,
    /// and an empty one for a token; a missing directory is an empty page.
    ///
    /// The default lists through the store and reports every object
    /// [`ObjectState::Online`]; S3 and Azure override it to report archives, and
    /// `file://` overrides it to name its symlinks in `links` from the same walk.
    ///
    /// # Errors
    ///
    /// Returns an error if the store refuses or fails the listing.
    #[cfg(feature = "gui")]
    async fn list_page(
        &self,
        dir: &ObjectPath,
        max: usize,
        token: Option<String>,
    ) -> Result<ListPage> {
        list_through_store(self, dir, max, token).await
    }

    /// The file system path `path` maps to, for the local backend on Unix;
    /// `None` for every other backend. Writes to such a path go through the
    /// crate's own private-staging writer instead of the store's `put`.
    fn local_path(&self, _path: &ObjectPath) -> Result<Option<std::path::PathBuf>> {
        Ok(None)
    }

    /// Whether `path` names a collection (a directory) whose deletion would
    /// remove everything in it. Only the http(s) backend can say so; the
    /// default is `false`.
    ///
    /// # Errors
    ///
    /// Returns an error if the backend cannot tell.
    async fn is_collection(&self, _path: &ObjectPath) -> Result<bool> {
        Ok(false)
    }

    /// Create the bucket / container this backend serves. `path` is the
    /// resolved path of the bucket URL; only `file://` reads it, as the
    /// directory to create.
    ///
    /// Defaults to [`Error::BucketCreationUnsupported`]; providers that support
    /// it override this.
    async fn create_bucket(&self, _path: &ObjectPath) -> Result<()> {
        Err(Error::BucketCreationUnsupported(self.scheme().to_string()))
    }

    /// Whether the bucket / container this backend serves exists. `path` is
    /// the resolved path of the bucket URL; only `file://` reads it.
    ///
    /// Defaults to [`Error::BucketExistenceUnsupported`]; providers that support
    /// it override this.
    async fn bucket_exists(&self, _path: &ObjectPath) -> Result<bool> {
        Err(Error::BucketExistenceUnsupported(self.scheme().to_string()))
    }

    /// Waits until the server-side copy that wrote `path` is complete.
    /// `server_side_copy` calls it after every copy and before a move deletes
    /// its source. Defaults to doing nothing: most stores copy atomically.
    ///
    /// # Errors
    ///
    /// Returns an error if the copy failed or did not finish in time.
    async fn finish_copy(&self, _path: &ObjectPath) -> Result<()> {
        Ok(())
    }

    /// Whether [`Backend::copy_from`] may copy from `src` server-side: the same
    /// provider type, reached through the same endpoint and region, with the
    /// very same credential provider, and neither side skipping signatures.
    /// Defaults to `false`.
    fn copies_from(&self, _src: &dyn Backend) -> bool {
        false
    }

    /// Copies `src_path` of `src` to `dst_path` of this backend inside the
    /// provider, for a source in another bucket or container. `known` is the
    /// source's metadata when the caller has it: its e-tag (S3, Azure) or
    /// generation (GCS) makes the copy fail if the source has changed.
    ///
    /// Returns `false` when nothing was copied and the caller must stream:
    /// [`Backend::copies_from`] refuses `src`, or the server cannot do it.
    /// `server_side_copy` calls [`Backend::finish_copy`] afterwards, and a move
    /// deletes its source only after that. Defaults to `false`.
    ///
    /// # Errors
    ///
    /// Returns an error if the provider refused or failed the copy, and
    /// [`Error::SourceChanged`] (with an empty URL, which the caller fills in)
    /// if the source no longer matches `known`.
    async fn copy_from(
        &self,
        _src: &dyn Backend,
        _src_path: &ObjectPath,
        _dst_path: &ObjectPath,
        _known: Option<&ObjectMeta>,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Deletes `path` with a condition, if the provider has one: the provider
    /// rejects the `DELETE` when the e-tag (S3, Azure) or the generation (GCS)
    /// differs, which closes the gap between the caller's `HEAD` and this call.
    /// An object that is gone is not an error. Callers use [`delete_if_unchanged`],
    /// which adds the plain delete.
    ///
    /// Returns `false`, with nothing deleted, when no conditional delete was
    /// possible: `read` has no e-tag or generation, or the server does not
    /// support the condition. The default is `false`.
    ///
    /// # Errors
    ///
    /// Returns an error if the provider refused or failed the delete, and
    /// [`Error::SourceChanged`] (with an empty URL, which the caller fills in)
    /// if the object no longer matches `read`.
    async fn try_delete_if_unchanged(
        &self,
        _path: &ObjectPath,
        _read: &ObjectMeta,
    ) -> Result<bool> {
        Ok(false)
    }

    /// The `object_store` signer for host-only pre-signing, if the store has one.
    fn signer(&self) -> Option<&dyn Signer> {
        None
    }

    /// Generate pre-signed URLs for several objects sharing this backend.
    ///
    /// Signs host-only through [`Backend::signer`]; backends that bind headers
    /// (S3) override this.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SigningUnsupported`] without a signer, an error if
    /// `options` requests header binding (unsupported off S3), or the signer's
    /// error.
    async fn pre_signed_urls(
        &self,
        paths: &[ObjectPath],
        method: SignMethod,
        expires_in: Duration,
        options: &SignOptions,
    ) -> Result<Vec<String>> {
        let signer = self
            .signer()
            .ok_or_else(|| Error::SigningUnsupported(self.scheme().to_string()))?;
        if !options.is_empty() {
            return Err(crate::sign::content_binding_unsupported());
        }
        let urls = signer
            .signed_urls(method.into_http(), paths, expires_in)
            .await?;
        Ok(urls.into_iter().map(Into::into).collect())
    }
}

/// Build the backend for `url`'s scheme, reading provider configuration from
/// `vars` (the environment unless injected). `profile` is the registry's AWS
/// profile for S3 credentials; other schemes ignore it.
///
/// Called once per registry key; the [`ObjectStorageClient`](crate::ObjectStorageClient)
/// caches the result.
///
/// # Errors
///
/// Returns an error if the scheme is unsupported, required URL components are
/// missing, or the underlying `object_store` fails to build.
pub fn build(
    url: &Url,
    vars: &Vars,
    profile: Option<&AwsProfile>,
    shared: &Shared,
) -> Result<Arc<dyn Backend>> {
    let scheme = url.scheme();
    let host = url.host_str();

    let backend: Arc<dyn Backend> = match Family::of(scheme) {
        Some(Family::S3) => Arc::new(s3::S3Backend::with_shared(host, vars, profile, shared)?),
        #[cfg(feature = "gcs")]
        Some(Family::Gcs) => Arc::new(gcs::GcsBackend::with_shared(scheme, host, vars, shared)?),
        #[cfg(feature = "azure")]
        Some(Family::Azure) => Arc::new(azure::AzureBackend::with_shared(
            scheme, host, vars, shared,
        )?),
        #[cfg(feature = "http")]
        Some(Family::Http) => Arc::new(http::HttpBackend::with_shared(url, shared)?),
        Some(Family::File) => Arc::new(local::LocalBackend::new()),
        _ => return Err(unsupported_scheme(scheme)),
    };

    Ok(backend)
}

/// The error for `scheme` when no backend is built for it: an unknown scheme,
/// or one whose Cargo feature this build leaves out (the error names it).
fn unsupported_scheme(scheme: &str) -> Error {
    Family::of(scheme).and_then(Family::feature).map_or_else(
        || Error::UnsupportedScheme(scheme.to_string()),
        |feature| {
            Error::UnsupportedScheme(format!(
                "{scheme} (this build lacks the `{feature}` feature of object-storage-client)"
            ))
        },
    )
}

/// `text` as one path segment or query value: everything but unreserved
/// characters is percent-encoded. The result only formats; it holds no copy.
#[cfg(feature = "gcs")]
pub fn encode(text: &str) -> percent_encoding::PercentEncode<'_> {
    percent_encoding::utf8_percent_encode(text, percent_encoding::NON_ALPHANUMERIC)
}

/// Deletes `path`, but only if it is still the object that `read` describes,
/// see [`Backend::try_delete_if_unchanged`]. An object that is gone is not an
/// error. When no conditional delete is possible (no e-tag or generation in
/// `read`, or a server that does not support the condition) the delete is the
/// plain one of the store.
///
/// # Errors
///
/// Returns an error if the provider refused or failed the delete, and
/// [`Error::SourceChanged`] (with an empty URL, which the caller fills in) if
/// the object no longer matches `read`.
pub async fn delete_if_unchanged(
    backend: &(impl Backend + ?Sized),
    path: &ObjectPath,
    read: &ObjectMeta,
) -> Result<()> {
    if backend.try_delete_if_unchanged(path, read).await? {
        Ok(())
    } else {
        delete_plain(backend.store().as_ref(), path).await
    }
}

/// The plain, unconditional delete of `path`; an object that is gone is fine.
async fn delete_plain(store: &dyn ObjectStore, path: &ObjectPath) -> Result<()> {
    match store.delete(path).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Wraps an arbitrary store as a [`Backend`] for unit tests.
#[cfg(test)]
pub struct TestBackend {
    pub store: Arc<dyn ObjectStore>,
    pub multipart: bool,
}

#[cfg(test)]
#[async_trait::async_trait]
impl Backend for TestBackend {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    fn scheme(&self) -> &'static str {
        "test"
    }

    fn supports_multipart(&self) -> bool {
        self.multipart
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "gui")]
    #[test]
    fn learned_regions_are_a_bounded_lru() {
        let regions = BucketRegions::default();
        for bucket in 0..256 {
            regions.learn(&bucket.to_string(), "one");
        }
        assert_eq!(regions.get("0").as_deref(), Some("one"));
        regions.learn("256", "two");
        assert_eq!(regions.get("0").as_deref(), Some("one"));
        assert_eq!(regions.get("1"), None);
        assert_eq!(regions.get("256").as_deref(), Some("two"));
    }

    #[test]
    fn a_scheme_matches_without_regard_to_case() {
        assert!(super::has_scheme("HTTP://h", "http"));
        assert!(super::has_scheme("Https://h", "https"));
        assert!(!super::has_scheme("https://h", "http"));
        assert!(!super::has_scheme("h:80", "http"));
        assert!(!super::has_scheme("", "http"));
    }

    #[test]
    fn a_scheme_of_a_missing_backend_names_the_feature() {
        for (scheme, feature) in [("gs", "gcs"), ("abfss", "azure"), ("https", "http")] {
            let text = unsupported_scheme(scheme).to_string();
            assert!(text.contains(&format!("`{feature}` feature")), "{text}");
        }
        assert_eq!(
            unsupported_scheme("ftp").to_string(),
            "Unsupported scheme: ftp"
        );
    }

    #[test]
    fn every_scheme_alias_has_one_family() {
        let table = [
            (Family::S3, &["s3"][..]),
            (Family::Gcs, &["gs", "gcs"]),
            (Family::Azure, &["az", "wasb", "wasbs", "abfs", "abfss"]),
            (Family::Http, &["http", "https"]),
            (Family::File, &["file"]),
        ];
        for (family, schemes) in table {
            for scheme in schemes {
                assert_eq!(Family::of(scheme), Some(family), "{scheme}");
            }
            #[cfg(feature = "gui")]
            assert_eq!(
                family.has_buckets(),
                !matches!(family, Family::Http | Family::File)
            );
        }
        assert_eq!(Family::of("ftp"), None);
        assert_eq!(Family::of("S3"), None);
    }
}
