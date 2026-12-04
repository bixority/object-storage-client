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

mod aws_profile;
#[cfg(feature = "azure")]
mod azure;
mod body;
mod connector;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(feature = "http")]
mod http;
mod local;
mod s3;
#[cfg(test)]
pub mod stub;

use crate::error::{Error, Result};
use crate::sign::{SignMethod, SignOptions};
pub use aws_profile::AwsProfile;
#[cfg(feature = "gui")]
pub use aws_profile::{
    files_at as profile_files_at, profile_chain, settings_of as profile_settings_of,
};
pub use body::FILE_BUF;
pub use body::{body_stream, into_parts, read_prefix};
#[cfg(feature = "gui")]
pub use connector::http_client;
use connector::{BoundedConnector, BucketClient, ClientCache, SharedConnector, Transport};
pub use local::delete::delete_by_prefix as delete_local_prefix;
pub use local::fs_path;
use object_store::aws::AwsCredentialProvider;
#[cfg(feature = "azure")]
use object_store::azure::AzureCredentialProvider;
use object_store::client::HttpRequest;
#[cfg(feature = "gcs")]
use object_store::gcp::{GcpCredentialProvider, GcpSigningCredentialProvider};
use object_store::path::Path as ObjectPath;
use object_store::signer::Signer;
use object_store::{ClientConfigKey, ObjectMeta, ObjectStore, ObjectStoreExt};
#[cfg(feature = "gui")]
pub use s3::{PROFILE_ENDPOINT_REFUSED, S3Backend};
#[cfg(feature = "gui")]
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::str::FromStr;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use url::Url;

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
}

/// The region of each S3 bucket, as learned from S3's own answers (the
/// `x-amz-bucket-region` header of a redirect), by bucket name. Poison-tolerant.
#[derive(Default)]
pub struct BucketRegions(Mutex<HashMap<String, String>>);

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
            .insert(bucket.to_owned(), region.to_owned());
    }
}

impl Shared {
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

/// Where backend configuration is read from.
///
/// Production clients use [`Vars::Env`], the process environment. [`Vars::Map`]
/// is an injected, fixed set of variables, so clients never share (or mutate)
/// global environment state. Such a client ignores the system proxy setting
/// unless `system_proxy` is set.
#[derive(Clone, Default)]
pub enum Vars {
    #[default]
    Env,
    Map {
        vars: Arc<HashMap<String, String>>,
        system_proxy: bool,
    },
}

impl Vars {
    /// An injected variable set, for tests.
    #[cfg(test)]
    pub fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        Self::map(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        )
    }

    /// An injected variable set that ignores the system proxy setting.
    pub fn map(vars: HashMap<String, String>) -> Self {
        Self::Map {
            vars: Arc::new(vars),
            system_proxy: false,
        }
    }

    /// The value of `key`, if set.
    pub fn get(&self, key: &str) -> Option<String> {
        match self {
            Self::Env => std::env::var(key).ok(),
            Self::Map { vars, .. } => vars.get(key).cloned(),
        }
    }

    /// Whether `key` is set to a value the builders read (Unicode, for the environment).
    fn contains(&self, key: &str) -> bool {
        match self {
            Self::Env => std::env::var(key).is_ok(),
            Self::Map { vars, .. } => vars.contains_key(key),
        }
    }

    /// The settings a builder of config keys `K` is given on top of its start
    /// state (`from_env` for [`Vars::Env`], `new` for [`Vars::Map`]), in order.
    ///
    /// For [`Vars::Map`], first the entries whose name starts with `prefix` and
    /// whose lower-cased name parses as a key `K`, mirroring what the
    /// `object_store` builders' `from_env` does with the process environment.
    /// None for [`Vars::Env`], where `from_env` does the reading itself.
    ///
    /// Then the client timeouts every object-store builder gets on top of its
    /// own defaults: a 24 h total deadline instead of 30 s, and a 5 minute read
    /// timeout. A value the user set (`<prefix>TIMEOUT`, `<prefix>READ_TIMEOUT`)
    /// is left alone. The connect timeout keeps `object_store`'s 5 s. `client`
    /// is the key's variant that wraps a [`ClientConfigKey`].
    fn entries<K: FromStr>(
        &self,
        prefix: &'static str,
        client: fn(ClientConfigKey) -> K,
    ) -> impl Iterator<Item = (K, String)> {
        let mapped = match self {
            Self::Env => None,
            Self::Map { vars, .. } => Some(vars),
        }
        .into_iter()
        .flat_map(move |vars| {
            vars.iter()
                .filter(move |(k, _)| k.starts_with(prefix))
                .filter_map(|(k, v)| Some((k.to_ascii_lowercase().parse().ok()?, v.clone())))
        });
        let timeouts = [
            ("TIMEOUT", ClientConfigKey::Timeout, TOTAL_TIMEOUT),
            ("READ_TIMEOUT", ClientConfigKey::ReadTimeout, READ_TIMEOUT),
        ]
        .into_iter()
        .filter(move |(name, ..)| !self.contains(&format!("{prefix}{name}")))
        .map(move |(_, key, value)| (client(key), format!("{}s", value.as_secs())));
        mapped.chain(timeouts)
    }

    /// Whether this is [`Vars::Env`], whose builders start from `from_env`.
    const fn is_env(&self) -> bool {
        matches!(self, Self::Env)
    }
}

/// What a provider's settings say about TLS, read without building a store or
/// contacting a server.
#[cfg(feature = "gui")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tls {
    /// The endpoint is `https` (the default of every provider), not plain `http`.
    pub https: bool,
    /// Certificate verification is switched off (`*_ALLOW_INVALID_CERTIFICATES`).
    pub allow_invalid_certificates: bool,
}

/// The TLS settings of the store `vars` configure for `scheme` (`s3`, `gs` or
/// `az`), resolved as [`build`] resolves them. `None` for another scheme.
#[cfg(feature = "gui")]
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

/// Whether `endpoint` is a plain `http://` URL, as every backend decides it.
#[cfg(feature = "gui")]
fn is_plain(endpoint: &str) -> bool {
    has_scheme(endpoint, "http")
}

/// How long an object request may stay silent: the time to the response
/// headers and every gap between body reads. The first covers sending the
/// request body, so each upload request (one put or one part) must be sent and
/// answered within this time, even while bytes flow steadily.
pub const READ_TIMEOUT: Duration = Duration::from_mins(5);

/// The longest an object request may take in total (an effectively unlimited
/// stand-in for `object_store`'s 30 s deadline, which also covers the body).
const TOTAL_TIMEOUT: Duration = Duration::from_hours(24);

/// A boolean setting in `object_store`'s grammar; `None` for anything else.
fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "y" => Some(true),
        "0" | "false" | "off" | "no" | "n" => Some(false),
        _ => None,
    }
}

/// Whether an optional setting is on: set, and a true value of [`parse_bool`].
fn flag(value: Option<String>) -> bool {
    value.is_some_and(|v| parse_bool(&v) == Some(true))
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

    /// The store's paged, delimiter-aware listing, if it has one (S3, GCS and
    /// Azure); `None` for stores that only offer `list_with_delimiter`.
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

/// The name a backend gets when it is built only to list buckets. No request
/// names it, and the backend is never cached or used for objects.
#[cfg(feature = "gui")]
const LISTING_ONLY: &str = "listing-only";

/// The names of all buckets (S3, GCS) or containers (Azure) that the
/// credentials for `scheme` can list, sorted. Reads configuration like
/// [`build`].
///
/// # Errors
///
/// Returns an error if the scheme has no buckets, the backend cannot be built,
/// or the provider refuses or fails the listing (a refusal is
/// [`Error::Denied`]).
#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
const LISTING_LIMIT: usize = 16 * 1024 * 1024;

/// The listing of [`Backend::list_page`] through the store, for the default
/// and for the stores whose own listing cannot be used.
#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub location: ObjectPath,
    pub size: u64,
    pub modified: chrono::DateTime<chrono::Utc>,
    pub state: ObjectState,
    /// The provider's storage class or access tier, when it reports one.
    pub class: Option<String>,
}

#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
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
#[cfg(feature = "gui")]
async fn xml_listing_page(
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
#[cfg(feature = "gui")]
async fn collect_pages<F, Fut>(mut fetch: F) -> Result<Vec<String>>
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

/// `text` as one path segment or query value: everything but unreserved
/// characters is percent-encoded. The result only formats; it holds no copy.
#[cfg(any(feature = "gcs", all(feature = "azure", feature = "gui")))]
pub fn encode(text: &str) -> percent_encoding::PercentEncode<'_> {
    percent_encoding::utf8_percent_encode(text, percent_encoding::NON_ALPHANUMERIC)
}

/// The byte range of the first `<tag>` (or `</tag>` when `closing`) in `xml`.
/// Searches for the tag name, then checks the bytes around it, so it skips
/// ahead without building the pattern.
#[cfg(feature = "gui")]
fn find_tag(xml: &str, tag: &str, closing: bool) -> Option<(usize, usize)> {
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
#[cfg(feature = "gui")]
fn xml_elements<'a>(xml: &'a str, tag: &'a str) -> impl Iterator<Item = &'a str> + 'a {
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
#[cfg(feature = "gui")]
fn xml_text<'a>(xml: &'a str, tag: &'a str) -> Option<Cow<'a, str>> {
    xml_elements(xml, tag).next().map(xml_unescape)
}

/// The text of the last `<tag>` element of `xml`, with entities resolved.
#[cfg(feature = "gui")]
fn xml_last_text<'a>(xml: &'a str, tag: &'a str) -> Option<Cow<'a, str>> {
    xml_elements(xml, tag).last().map(xml_unescape)
}

/// The text of every `<tag>` element of `xml` (one without attributes), in
/// document order, with the predefined and numeric entities resolved. An empty
/// element (`<tag />`) has no text and is skipped.
#[cfg(feature = "gui")]
fn xml_texts(xml: &str, tag: &str) -> Vec<String> {
    xml_elements(xml, tag)
        .map(|t| xml_unescape(t).into_owned())
        .collect()
}

/// `text` with `&lt;`, `&gt;`, `&amp;`, `&quot;`, `&apos;` and numeric
/// character references resolved; any other `&` is kept. Borrowed when `text`
/// has no `&`.
#[cfg(feature = "gui")]
fn xml_unescape(text: &str) -> std::borrow::Cow<'_, str> {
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

/// What a conditional `DELETE` (see [`delete_if_unchanged`]) was
/// answered with: `true` when the object is deleted or already gone (`2xx`,
/// `404`), `false` when the server does not support the condition (`501`, or
/// `unsupported`, an error code saying so) and the caller falls back to a plain
/// delete. A failed condition (`changed`, which the provider's answer decides)
/// is [`Error::SourceChanged`] with an empty URL. `text` is the escaped error
/// body, for the other errors of `what`.
fn conditional_delete_outcome(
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
    #[test]
    fn a_scheme_matches_without_regard_to_case() {
        assert!(super::has_scheme("HTTP://h", "http"));
        assert!(super::has_scheme("Https://h", "https"));
        assert!(!super::has_scheme("https://h", "http"));
        assert!(!super::has_scheme("h:80", "http"));
        assert!(!super::has_scheme("", "http"));
    }

    #[cfg(feature = "gui")]
    #[test]
    fn an_uppercase_http_endpoint_is_plain() {
        assert!(super::is_plain("HTTP://h"));
        assert!(super::is_plain("http://h"));
        assert!(!super::is_plain("HTTPS://h"));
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
    use super::*;

    #[test]
    fn entries_give_the_map_then_the_unset_timeouts() {
        use object_store::aws::AmazonS3ConfigKey::{Client, Region};
        let vars = Vars::from_pairs(&[
            ("AWS_TIMEOUT", "9s"),
            ("AWS_REGION", "eu"),
            ("AWS_NOT_A_KEY", "x"),
            ("OTHER_REGION", "y"),
        ]);
        let got: Vec<_> = vars.entries("AWS_", Client).collect();
        // The set TIMEOUT is not defaulted; the unset READ_TIMEOUT is, last.
        assert_eq!(
            got.last(),
            Some(&(Client(ClientConfigKey::ReadTimeout), "300s".to_string()))
        );
        assert!(got.contains(&(Region, "eu".to_string())));
        assert!(got.contains(&(Client(ClientConfigKey::Timeout), "9s".to_string())));
        assert!(
            !got.iter()
                .any(|(_, v)| v == "x" || v == "y" || v == "86400s")
        );
    }

    #[test]
    fn flag_is_on_only_for_a_true_value() {
        assert!(flag(Some("Yes".into())));
        assert!(!flag(Some("off".into())));
        assert!(!flag(Some("maybe".into())));
        assert!(!flag(None));
    }

    #[cfg(feature = "gui")]
    #[test]
    fn xml_text_is_found_and_unescaped() {
        let xml = "<a><Name>x&amp;y</Name><Name/><Name>&#x1F600;&#65;&bogus;&amp</Name><Name>cut";
        assert_eq!(xml_texts(xml, "Name"), ["x&y", "\u{1F600}A&bogus;&amp"]);
        assert_eq!(
            xml_texts("<NextMarker />", "NextMarker"),
            Vec::<String>::new()
        );
    }

    #[cfg(feature = "gui")]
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
}
