use crate::backend::{Backend, body_stream};
use crate::codec::{
    ByteStream, CallerContext, Codec, Listing, Location, Plain, Resolved, Transfer, same_name,
};
#[cfg(feature = "encryption")]
use crate::encryption::{EncryptionConfig, Envelope};
use crate::registry::StoreRegistry;
use crate::sign::{MAX_PRESIGN_EXPIRY, SignMethod, SignOptions};
use crate::upload::{UploadOptions, put_bytes, upload_stream};
use crate::url::{Dots, check_input, object_path, origin, parse_url, parse_url_form};
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjectPath};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

#[cfg(feature = "gui")]
mod browse;
mod delete;
#[cfg(all(test, feature = "gui"))]
use browse::{DirPage, delete_batch};
use delete::{delete_listed, refuse_collection};

pub use crate::error::{Error, Result};

/// Metadata for an object in storage.
///
/// Returned by [`Client::get_object_metadata`]. For encrypted objects,
/// `size_bytes` and `encryption` are derived from the unauthenticated stored
/// header and length: anyone able to modify the stored object can change them.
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

/// A unified object storage client that handles multiple backends based on URL
/// schemes, storing objects through the codec `C`.
#[derive(Clone)]
pub struct Client<C: Codec = Plain> {
    registry: Arc<StoreRegistry>,
    codec: C,
}

/// The plain (unencrypted) client.
pub type ObjectStorageClient = Client<Plain>;

/// Settings of [`Client::reencrypt`](Client::<Envelope>::reencrypt).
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

/// What [`Client::reencrypt`](Client::<Envelope>::reencrypt) did to an object.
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

/// The client that encrypts every object it writes and decrypts every object
/// it reads.
#[cfg(feature = "encryption")]
pub type EncryptedObjectStorageClient = Client<crate::encryption::Envelope>;

impl<C: Codec> Client<C> {
    /// Parses a URL string into a [`Url`], treating absolute or relative paths
    /// without a scheme as `file://` URLs. A local path is treated exactly like
    /// the `file://` URL of its absolute path, so `..` is resolved lexically.
    #[doc(hidden)]
    pub fn parse_url(url: &str) -> Result<Url> {
        parse_url(url)
    }

    /// Resolves the provider-specific [`Backend`] for a given URL, building it
    /// on first use and caching it by (scheme, userinfo, host, port).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL scheme is unsupported.
    /// - The URL is missing required components (e.g., bucket name for S3/GCS).
    /// - There is an error building the underlying `ObjectStore`.
    #[cfg(test)]
    pub(crate) fn get_backend(&self, url: &Url) -> Result<(Arc<dyn Backend>, ObjectPath)> {
        let path = object_path(url)?;
        Ok((self.registry.backend(url)?, path))
    }

    /// Serves the origin of `url` from `store`, for unit tests.
    #[cfg(all(test, any(feature = "cli", feature = "encryption", feature = "gui")))]
    pub(crate) fn preload_store(&self, url: &str, store: Arc<dyn ObjectStore>) {
        let backend = crate::backend::TestBackend {
            store,
            multipart: true,
        };
        self.registry
            .preload(&parse_url(url).expect("url"), Arc::new(backend));
    }

    /// Number of distinct backends this client's registry has built.
    #[doc(hidden)]
    pub fn backend_count(&self) -> usize {
        self.registry.len()
    }

    /// Resolves the correct `ObjectStore` for a given URL.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL scheme is unsupported.
    /// - The URL is missing required components (e.g., bucket name for S3/GCS).
    /// - There is an error building the underlying `ObjectStore`.
    #[doc(hidden)]
    pub fn get_store(&self, url: &Url) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
        let path = object_path(url)?;
        let backend = self.registry.backend(url)?;
        Ok((Arc::clone(backend.store()), path))
    }

    /// Resolves an object URL: as [`Self::resolve_prefix`], and the URL must
    /// name an object, not just a bucket.
    pub(crate) fn resolve(&self, url: &str) -> Result<Resolved> {
        self.resolve_checked(url, Dots::OffFile, true)
    }

    /// Resolves a URL that may be a bucket or a prefix (list, bucket calls).
    fn resolve_prefix(&self, url: &str) -> Result<Resolved> {
        self.resolve_checked(url, Dots::OffFile, false)
    }

    /// Parses and checks `raw` before any backend is built, then resolves it.
    fn resolve_checked(&self, raw: &str, dots: Dots, needs_object: bool) -> Result<Resolved> {
        self.resolve_url(parse_checked(raw, dots, needs_object)?)
    }

    /// Identity of this client's registry, told apart from other clients'.
    fn registry_id(&self) -> usize {
        Arc::as_ptr(&self.registry) as usize
    }

    /// Resolves the checked `loc`.
    fn resolve_url(&self, loc: Location) -> Result<Resolved> {
        let backend = self.registry.backend(&loc.url)?;
        Ok(self.resolved(backend, loc))
    }

    /// `loc` served by `backend` of this client's registry.
    fn resolved(&self, backend: Arc<dyn Backend>, loc: Location) -> Resolved {
        Resolved {
            backend,
            registry: self.registry_id(),
            loc,
        }
    }

    /// Resolves the prefix of a recursive delete, refusing an empty URL, which
    /// would delete everything the process may delete ([`delete_root`] refuses
    /// the file system root). It never deletes.
    fn resolve_delete_prefix(&self, url: &str) -> Result<Resolved> {
        if url.trim().is_empty() {
            return Err(Error::InvalidInput(
                "delete_by_prefix needs a non-empty URL".into(),
            ));
        }
        self.resolve_checked(url, Dots::Everywhere, false)
    }

    /// Resolves both ends of a copy or move, sharing one backend between URLs
    /// of one origin so that a server-side copy stays possible.
    fn resolve_pair(&self, from: &str, to: &str) -> Result<(Resolved, Resolved)> {
        let from = parse_checked(from, Dots::OffFile, true)?;
        let to = parse_checked(to, Dots::OffFile, true)?;
        let (src, dst) = self.registry.backends(&from.url, &to.url)?;
        Ok((self.resolved(src, from), self.resolved(dst, to)))
    }

    /// Stream object's data from the given URL.
    ///
    /// With an encrypting codec each chunk is authenticated before it is
    /// yielded, but the data is provisional until the stream ends cleanly:
    /// truncation or tampering surfaces as an `Err` at the point it is
    /// detected. After an `Err` item the stream ends; the object is unverified
    /// and must not be treated as complete.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - There is an error fetching the object from the store.
    pub async fn get_stream(&self, url: &str) -> Result<ByteStream> {
        let r = self.resolve(url)?;
        let result = r.backend.store().get(&r.loc.path).await?;
        Ok(self.codec.decode(r.loc, body_stream(result)))
    }

    /// Downloads an object's data from the given URL.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - There is an error fetching the object from the store.
    pub async fn get(&self, url: &str) -> Result<Bytes> {
        let r = self.resolve(url)?;
        let result = r.backend.store().get(&r.loc.path).await?;
        self.codec.get_bytes(&r.loc, result).await
    }

    /// Uploads an object's data to the given URL.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - There is an error putting the object to the store.
    pub async fn put<D>(&self, url: &str, data: D) -> Result<()>
    where
        D: Into<Bytes>,
    {
        self.put_inner(url, data.into(), &CallerContext::new())
            .await
    }

    async fn put_inner(&self, url: &str, data: Bytes, ctx: &CallerContext) -> Result<()> {
        let r = self.resolve(url)?;
        let defaults = UploadOptions::default();
        // A large body takes the streaming path, so an encrypting codec seals
        // it in slices beside the upload and never holds the whole ciphertext.
        // `http(s)` buffers everything anyway, so it keeps the one-shot path.
        if data.len() >= defaults.part_size && r.backend.supports_multipart() {
            let opts = UploadOptions {
                size_hint: Some(data.len() as u64),
                ..defaults
            };
            let chunk: Result<Bytes> = Ok(data);
            return self
                .put_resolved(&r, futures::stream::iter([chunk]).boxed(), ctx, &opts)
                .await;
        }
        let stored = self.codec.encode(&r.loc, ctx, data).await?;
        put_bytes(r.backend.as_ref(), &r.loc.path, stored).await
    }

    /// Uploads a stream of chunks to the given URL.
    ///
    /// Input shorter than one part (8 MiB) is stored with a single `put`;
    /// longer input uses a multipart upload with bounded in-flight parts. As
    /// the size is unknown, parts are 8 MiB and providers allow 10,000 parts,
    /// so input beyond about 78 GiB fails the upload. The
    /// object is committed only when the input ends cleanly; on an input error,
    /// or if the returned future is dropped, the upload is aborted. The `http(s)`
    /// scheme has no multipart upload, so its input is buffered in memory.
    ///
    /// # Errors
    ///
    /// Returns an error if the URL is invalid, the input yields an error, or the
    /// store rejects the upload.
    pub async fn put_stream<S>(&self, url: &str, data: S) -> Result<()>
    where
        S: Stream<Item = Result<Bytes>> + Send + 'static,
    {
        self.put_stream_inner(
            url,
            data.boxed(),
            &CallerContext::new(),
            &UploadOptions::default(),
        )
        .await
    }

    pub(crate) async fn put_stream_inner(
        &self,
        url: &str,
        data: ByteStream,
        ctx: &CallerContext,
        opts: &UploadOptions,
    ) -> Result<()> {
        let r = self.resolve(url)?;
        self.put_resolved(&r, data, ctx, opts).await
    }

    /// Uploads a stream to an already resolved location.
    async fn put_resolved(
        &self,
        r: &Resolved,
        data: ByteStream,
        ctx: &CallerContext,
        opts: &UploadOptions,
    ) -> Result<()> {
        // A refused context fails here, before the upload creates directories
        // or staging files.
        let stored = self.codec.encode_stream(&r.loc, ctx, data)?;
        upload_stream(r.backend.as_ref(), &r.loc.path, stored, opts).await
    }

    /// Deletes an object at the given URL.
    ///
    /// On `http(s)://` a `PROPFIND` first checks what the URL names: a
    /// `WebDAV` collection is refused, because deleting it would remove
    /// everything in it; see [`delete_by_prefix`](Self::delete_by_prefix).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - The URL names a `WebDAV` collection ([`Error::InvalidInput`]), or the
    ///   server cannot say what it names.
    /// - There is an error deleting the object from the store.
    pub async fn delete(&self, url: &str) -> Result<()> {
        let r = self.resolve(url)?;
        refuse_collection(
            &r,
            "deleting it would remove everything in it; use delete_by_prefix",
        )
        .await?;
        r.backend.store().delete(&r.loc.path).await?;
        Ok(())
    }

    /// Deletes all objects under the given URL prefix.
    ///
    /// Cloud stores list the keys strictly below the prefix and delete them
    /// through the store's `delete_stream` (batched where the backend
    /// supports it). The prefix's own folder marker (a key ending in `/`) is
    /// not below it and stays, as does every other key ending in `/`: such
    /// keys cannot be addressed through `object_store`. A key that vanishes
    /// during the run counts as deleted. A `file://` prefix is walked without
    /// following symlinks (links are deleted as links), directories are kept,
    /// `name#<digits>` staging files are skipped and trees deeper than 128
    /// levels stop the walk with [`Error::InvalidInput`]; files deleted before that
    /// point stay deleted.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - There is an error listing or deleting objects from the store.
    ///
    /// An empty or whitespace-only URL, and a `file://` prefix that resolves to
    /// the file system root, are rejected with [`Error::InvalidInput`]: they
    /// would delete everything the process may delete. A cloud URL naming only
    /// a bucket (an empty object prefix) deletes every object in the bucket.
    pub async fn delete_by_prefix(&self, url: &str) -> Result<()> {
        let r = self.resolve_delete_prefix(url)?;
        if r.loc.url.scheme() == "file" {
            // object_store's local listing follows symlinked directories, so a
            // link below the prefix would redirect the deletes outside it.
            return crate::backend::delete_local_prefix(delete_root(&r.loc.path)?).await;
        }
        delete_listed(r.backend.store(), r.loc.path).await
    }

    /// Lists objects under the given URL prefix. On `file://`, symlinks below
    /// the prefix are not listed or entered; the prefix itself is resolved as
    /// named.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - There is an error listing objects from the store.
    pub async fn list(&self, url: &str) -> Result<Vec<String>> {
        self.listing(url)?
            .map_ok(|(name, _)| name)
            .try_collect()
            .await
    }

    /// Streams the names of the objects under the given URL prefix, relative
    /// to it, in the order the store lists them, so a huge listing need not be
    /// held in memory. After an `Err` item the listing is incomplete.
    ///
    /// # Errors
    ///
    /// Returns an error if the URL is invalid or the scheme is unsupported;
    /// listing errors come as stream items.
    pub fn list_stream(&self, url: &str) -> Result<Listing<String>> {
        Ok(self.listing(url)?.map_ok(|(name, _)| name).boxed())
    }

    /// [`Self::list_stream`] with each object's listed size in bytes (for an
    /// encrypted object the stored size, which is not authenticated).
    #[cfg(feature = "cli")]
    pub(crate) fn list_meta_stream(&self, url: &str) -> Result<Listing<(String, u64)>> {
        Ok(self.listing(url)?.boxed())
    }

    /// The names and sizes under `url`, unboxed; the callers box it once or
    /// collect it as it is.
    fn listing(
        &self,
        url: &str,
    ) -> Result<impl Stream<Item = Result<(String, u64)>> + Send + use<C>> {
        let r = self.resolve_prefix(url)?;
        let (store, path) = (r.backend.store(), r.loc.path);
        Ok(relative_listing(store.list(Some(&path)), path))
    }

    /// Retrieves metadata for the object at the given URL.
    ///
    /// The plain client issues a single HEAD request via
    /// [`GetOptions::head`](object_store::GetOptions::head); the encrypted
    /// client issues one ranged GET of 1 KiB for the header instead (a second of at most
    /// `DecodeLimits::max_header_len` bytes, 16 KiB by default, when the header is larger), followed by a HEAD
    /// only when that GET fails with an error other than not-found. Either
    /// way it returns the location, last modified time, size, e-tag and version from the object
    /// metadata together with the `Content-Type` read from the object
    /// attributes. A missing object is reported as an error
    /// ([`object_store::Error::NotFound`], surfaced as `FileNotFoundError` from
    /// the Python bindings); use [`Self::exists`] for a non-erroring presence
    /// check. For encrypted objects `size_bytes` and `encryption` are
    /// unauthenticated (see [`ObjectMetadata`]).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - The object does not exist.
    /// - There is an error retrieving metadata from the store.
    pub async fn get_object_metadata(&self, url: &str) -> Result<ObjectMetadata> {
        let r = self.resolve(url)?;
        self.codec.describe(r.backend.as_ref(), &r.loc).await
    }

    /// Returns whether an object exists at the given URL.
    ///
    /// Issues a single HEAD request through the backend. A missing object
    /// yields `Ok(false)` rather than an error; any other failure (invalid
    /// URL, unsupported scheme, network/permission error) is propagated.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - The store fails for a reason other than the object not existing.
    pub async fn exists(&self, url: &str) -> Result<bool> {
        let r = self.resolve(url)?;
        let (store, path) = (r.backend.store(), r.loc.path);

        match store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Creates the bucket / container identified by `url`.
    ///
    /// The bucket is identified by the URL's scheme and host; any path
    /// component is ignored, except for `file://` URLs where the path is the
    /// directory to create. `object_store` exposes no bucket-management API
    /// (and bundles no provider SDK), so this is implemented per backend by
    /// issuing each provider's native bucket-creation request, **signed with
    /// `object_store`'s own public authorizers** so no signing logic is
    /// reimplemented and no new dependency is introduced. The per-provider
    /// implementations live in the `crate::backend` modules:
    ///
    /// - `file://` — creates the directory (and any missing parents).
    /// - `s3://` — S3 `CreateBucket` (`PUT /<bucket>`), signed with
    ///   `AwsAuthorizer`. Idempotent against `BucketAlreadyOwnedByYou`; an
    ///   error for `BucketAlreadyExists` (another account owns the name) and
    ///   for every other failure.
    /// - `gs://`, `gcs://` — GCS JSON API `buckets.insert`, authenticated with
    ///   the backend's `OAuth2` bearer credential. On HTTP 409 the project's
    ///   bucket list is read: the call succeeds only if `GOOGLE_CLOUD_PROJECT`
    ///   lists the bucket (it needs `storage.buckets.list`), and fails if
    ///   another project owns the name.
    /// - `az://`, `wasb(s)://`, `abfs(s)://` — Azure `Create Container`
    ///   (`PUT /<container>?restype=container`), signed with `AzureAuthorizer`.
    ///   Idempotent against `ContainerAlreadyExists` / HTTP 409.
    ///
    /// Because `object_store` does not expose a built store's resolved
    /// endpoint, region, account or project, those are read from configuration
    /// (the same environment the backend was built from):
    /// `S3_REGION` / `AWS_ENDPOINT`(`S3_ENDPOINT`) / `S3_ALLOW_HTTP` for S3,
    /// `GOOGLE_CLOUD_PROJECT` (`GCS_PROJECT_ID`) and `GCS_BASE_URL` (else
    /// `GOOGLE_BASE_URL`) for GCS, and the account name and endpoint of the
    /// Azure store (`AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ENDPOINT` or
    /// `AZURE_ENDPOINT`) for Azure. The Azure emulator and Fabric modes are
    /// refused unless an endpoint is set. A store that runs unsigned
    /// (`*_SKIP_SIGNATURE`) sends these requests unsigned too.
    ///
    /// An HTTP 401 or 403 answer is [`Error::Denied`].
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme does not support bucket creation.
    /// - Required configuration (GCS project, Azure account) is missing.
    /// - The backend rejects the request for a reason other than the bucket
    ///   already existing.
    pub async fn create_bucket(&self, url: &str) -> Result<()> {
        let r = self.resolve_prefix(url)?;
        r.backend.create_bucket(&r.loc.path).await
    }

    /// Returns whether the bucket / container identified by `url` exists.
    ///
    /// As with [`Self::create_bucket`], the bucket is identified by the URL's
    /// scheme and host; any path component is ignored, except for `file://`
    /// URLs where the path is the directory to probe. `object_store` exposes no
    /// bucket-management API, so this is implemented per backend:
    ///
    /// - `file://` — checks that the path exists and is a directory.
    /// - `s3://`, `gs://`, `az://` (and variants) — issues the provider's
    ///   dedicated metadata probe (S3 `HeadBucket`, Azure `Get Container
    ///   Properties`, GCS `buckets.get`) rather than listing objects. Success
    ///   means the bucket exists and `404 Not Found` that it is missing. `401`
    ///   and `403` (also the answer to a wrong key or signature) are errors:
    ///   existence is unknown.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme does not support bucket existence checks.
    /// - The backend fails for a reason other than the bucket not existing.
    pub async fn bucket_exists(&self, url: &str) -> Result<bool> {
        let r = self.resolve_prefix(url)?;
        r.backend.bucket_exists(&r.loc.path).await
    }

    /// Copies an object from one URL to another.
    /// Supports cross-provider copies. Copying an object onto itself does
    /// nothing.
    ///
    /// The plain client first reads the start of the source with one extra
    /// ranged request. It refuses an encrypted object that is bound to its
    /// name when the destination name differs, with [`Error::InvalidInput`]:
    /// copy it with the encrypted client. The encrypted client always decrypts
    /// and re-encrypts, never copying server-side, even inside one bucket.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Either URL is invalid.
    /// - Schemes are unsupported.
    /// - There is an error copying between stores.
    pub async fn copy(&self, from_url: &str, to_url: &str) -> Result<()> {
        let (src, dst) = self.resolve_pair(from_url, to_url)?;
        self.codec
            .copy(&src, &dst, Transfer::Copy { size: None })
            .await
    }

    /// Moves an object from one URL to another.
    /// Supports cross-provider moves. Moving an object onto itself does
    /// nothing. The checks and costs of [`copy`](Self::copy) apply.
    ///
    /// Every move, server-side or streamed, deletes the source only if it
    /// still matches what was copied: the object's metadata is compared before
    /// the delete. If it was gone, nothing is deleted; if it changed, for
    /// instance because a writer replaced it or the destination is another
    /// name for the source, the source is kept and [`Error::SourceChanged`] is
    /// returned; the destination stays written. A rewrite with identical bytes
    /// in the same second, on a store reporting no e-tag or version, is
    /// indistinguishable. Only a move inside one `file://` file system is an
    /// atomic rename.
    ///
    /// On `http(s)://` a `PROPFIND` first checks the source: a `WebDAV`
    /// collection is refused with [`Error::InvalidInput`].
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Either URL is invalid.
    /// - Schemes are unsupported.
    /// - There is an error moving between stores.
    /// - The source changed during the move ([`Error::SourceChanged`]).
    pub async fn move_object(&self, from_url: &str, to_url: &str) -> Result<()> {
        let (src, dst) = self.resolve_pair(from_url, to_url)?;
        // A store's rename is copy then delete, which would delete the object.
        // Other aliases of one object (symlinks) are left to the codec: the
        // encrypted one must still re-bind the object to its new name.
        if same_name(&src.loc, &dst.loc) {
            return Ok(());
        }
        self.move_resolved(&src, &dst).await
    }

    /// Moves between resolved ends: refuses a `WebDAV` collection, which the
    /// delete would remove with everything in it, then copies and deletes.
    async fn move_resolved(&self, src: &Resolved, dst: &Resolved) -> Result<()> {
        refuse_collection(
            src,
            "moving it would remove everything in it; move the objects in it one by one",
        )
        .await?;
        self.codec.copy(src, dst, Transfer::Move).await
    }
}

impl Default for Client<Plain> {
    fn default() -> Self {
        Self {
            registry: Arc::default(),
            codec: Plain,
        }
    }
}

#[cfg(feature = "encryption")]
impl Client<Envelope> {
    /// A standalone encrypted client with its own store registry. It takes no
    /// AWS profile; to use one, call
    /// `ObjectStorageClient::new().with_s3_profile(p)?.with_encryption(cfg)`.
    #[must_use]
    pub fn new(cfg: EncryptionConfig) -> Self {
        Self {
            registry: Arc::default(),
            codec: Envelope::new(cfg),
        }
    }

    /// Reads the envelope details of an encrypted object from its header with
    /// one ranged read. Needs no keys.
    ///
    /// The result is **unauthenticated**: the header tag is not verified, so
    /// anyone able to modify the stored object can change what is reported.
    /// Use a read to authenticate it.
    ///
    /// # Errors
    ///
    /// [`Error::NotEncrypted`] for objects that are not envelope messages,
    /// [`Error::Decryption`] for malformed headers, and storage errors.
    pub async fn inspect_encryption(&self, url: &str) -> Result<EncryptionInfo> {
        let r = self.resolve(url)?;
        self.codec.inspect(r.backend.as_ref(), &r.loc).await
    }

    /// Rewrites an object encrypted under the key `opts.from` so that it is
    /// encrypted under the active key, at the same URL and with the same
    /// plaintext and caller context. See [`Reencrypted`] for the outcomes.
    ///
    /// The object is read once for its header (which also yields its version
    /// and modification time; the cutoff and the dry run are decided on that
    /// version), then read in full pinned to that version, decrypted with full
    /// authentication and encrypted again with a fresh data key and message
    /// ID. The result replaces the object only if it is still the version that
    /// was read; otherwise nothing is written and the outcome is
    /// [`Reencrypted::Changed`]. A final header read checks that the new
    /// object names a key of the keyring and no longer `opts.from`.
    ///
    /// As with a re-encrypting copy, the content type and user metadata of
    /// the object are not carried over.
    ///
    /// The object keeps its encryption context and its object-key binding
    /// (`osc:key`, or none), whatever the client's `bind_object_key`. A
    /// binding client refuses an object bound to another name, also in a dry
    /// run, as its reads would.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidInput`] if `opts.from` is the active key (rotate the
    /// keyring first), [`Error::Key`] with `UnknownId` if the
    /// keyring does not hold `opts.from`, both before any I/O, an error if the
    /// object cannot be decrypted (it is left untouched), or a storage or key
    /// error.
    pub async fn reencrypt(&self, url: &str, opts: &ReencryptOptions) -> Result<Reencrypted> {
        let r = self.resolve(url)?;
        self.codec.reencrypt(&r, opts).await
    }

    /// Like [`Self::get`], and the object must carry every pair of `required`
    /// in its encryption context (extra stored pairs are allowed). The check
    /// happens on the header, before any key is unwrapped; a stored context
    /// value that was edited to match fails authentication afterwards.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidInput`] if `required` holds a reserved (`osc:`,
    /// `aws-crypto-`) key, before any I/O; [`Error::Decryption`] with
    /// [`DecryptError::ContextMismatch`](crate::encryption::DecryptError::ContextMismatch)
    /// if a pair is missing or differs; otherwise as [`Self::get`].
    pub async fn get_with_context(&self, url: &str, required: &CallerContext) -> Result<Bytes> {
        Envelope::check_required(required)?;
        let r = self.resolve(url)?;
        let result = r.backend.store().get(&r.loc.path).await?;
        self.codec
            .get_bytes_requiring(&r.loc, result, required.clone())
            .await
    }

    /// Like [`Self::get_stream`], and the object must carry every pair of
    /// `required` in its encryption context. A mismatch is the first item of
    /// the stream, before any plaintext.
    ///
    /// # Errors
    ///
    /// As [`Self::get_with_context`].
    pub async fn get_stream_with_context(
        &self,
        url: &str,
        required: &CallerContext,
    ) -> Result<ByteStream> {
        Envelope::check_required(required)?;
        let r = self.resolve(url)?;
        let result = r.backend.store().get(&r.loc.path).await?;
        Ok(self
            .codec
            .decode_requiring(r.loc, body_stream(result), required.clone()))
    }

    /// A plain view sharing this client's store registry.
    #[must_use]
    pub fn without_encryption(&self) -> Client<Plain> {
        Client {
            registry: Arc::clone(&self.registry),
            codec: Plain,
        }
    }

    /// Like [`Self::put`], binding `ctx` into the encryption context. Keys
    /// starting with `osc:` or `aws-crypto-` are rejected before any I/O.
    ///
    /// # Errors
    ///
    /// Returns an error if the context is rejected, the URL is invalid, key
    /// wrapping fails or the store rejects the upload.
    pub async fn put_with_context(
        &self,
        url: &str,
        data: impl Into<Bytes>,
        ctx: &CallerContext,
    ) -> Result<()> {
        self.put_inner(url, data.into(), ctx).await
    }

    /// Like [`Self::put_stream`], binding `ctx` into the encryption context.
    /// A rejected context fails before any request is made.
    ///
    /// # Errors
    ///
    /// Returns an error if the context is rejected, the URL is invalid, the
    /// input yields an error, key wrapping fails or the store rejects the upload.
    pub async fn put_stream_with_context<S>(
        &self,
        url: &str,
        data: S,
        ctx: CallerContext,
    ) -> Result<()>
    where
        S: Stream<Item = Result<Bytes>> + Send + 'static,
    {
        self.put_stream_inner(url, data.boxed(), &ctx, &UploadOptions::default())
            .await
    }
}

impl Client<Plain> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A client whose backends read their configuration from `vars` instead of
    /// the process environment.
    ///
    /// Test-only: credentials normally come from the environment, never from
    /// constructor arguments. This exists so integration tests can point a
    /// client at a local container without mutating global state.
    #[doc(hidden)]
    #[must_use]
    pub fn with_vars(vars: std::collections::HashMap<String, String>) -> Self {
        Self {
            registry: Arc::new(StoreRegistry::with_vars(vars)),
            codec: Plain,
        }
    }

    /// Like [`Self::with_vars`], but the backends honour the system proxy
    /// setting.
    #[cfg(feature = "gui")]
    #[must_use]
    pub(crate) fn isolated(vars: std::collections::HashMap<String, String>) -> Self {
        Self {
            registry: Arc::new(StoreRegistry::isolated(vars)),
            codec: Plain,
        }
    }

    /// A client whose S3 stores take their credentials from the AWS profile
    /// `profile` (static keys, SSO, assumed roles and `credential_process`
    /// helpers, from `~/.aws/config` and `~/.aws/credentials`).
    ///
    /// The profile is the only credential source: static keys in
    /// `S3_ACCESS_KEY_ID` / `AWS_ACCESS_KEY_ID` are not used, `AWS_PROFILE` is
    /// not read, and `AWS_ENDPOINT_URL` is refused (use `S3_ENDPOINT`). A
    /// `credential_process` entry makes the library run that command, so the
    /// profile files must be trusted. The profile is resolved on the first
    /// signed request; a profile that cannot be resolved is an error, never a fall back
    /// to instance metadata. Unlike [`Self::with_encryption`] this does not
    /// share the store registry: the result has its own store registry, but
    /// keeps this client's configuration source.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidInput`] when the profile name is empty or only
    /// whitespace.
    pub fn with_s3_profile(&self, profile: impl Into<String>) -> Result<Self> {
        let profile = profile.into();
        if profile.trim().is_empty() {
            return Err(Error::InvalidInput("the AWS profile name is empty".into()));
        }
        Ok(Self {
            registry: Arc::new(self.registry.with_profile(profile)),
            codec: Plain,
        })
    }

    /// An encrypting view sharing this client's store registry.
    #[cfg(feature = "encryption")]
    #[must_use]
    pub fn with_encryption(&self, cfg: EncryptionConfig) -> Client<Envelope> {
        Client {
            registry: Arc::clone(&self.registry),
            codec: Envelope::new(cfg),
        }
    }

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
    pub async fn get_pre_signed_urls(
        &self,
        urls: &[&str],
        method: SignMethod,
        expires_in: Duration,
        options: &SignOptions,
    ) -> Result<Vec<String>> {
        check_presign_expiry(expires_in)?;
        let Some((first, rest)) = urls.split_first() else {
            return Err(Error::InvalidInput("No URLs provided for signing".into()));
        };

        let first = self.resolve_checked(first, Dots::Everywhere, true)?;

        let mut paths = Vec::with_capacity(urls.len());
        let Resolved { backend, loc, .. } = first;
        paths.push(loc.path);

        for url in rest {
            let parsed = parse_checked(url, Dots::Everywhere, true)?;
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

/// Parses `raw` and runs [`check_input`] on it, so no entry point can parse a
/// URL without checking it. The URL is parsed once and its object path built
/// once.
fn parse_checked(raw: &str, dots: Dots, needs_object: bool) -> Result<Location> {
    let (url, is_url) = parse_url_form(raw)?;
    check_input(raw, &url, is_url, dots)?;
    // A trailing `/` would be dropped from the object path, so the operation
    // would address a different object than the one typed.
    if needs_object && url.path().ends_with('/') {
        return Err(not_an_object(&url));
    }
    let path = object_path(&url)?;
    if needs_object && path.as_ref().is_empty() {
        return Err(not_an_object(&url));
    }
    Ok(Location { url, path })
}

/// The error for a URL that names a bucket or a prefix where an object is
/// needed.
fn not_an_object(url: &Url) -> Error {
    Error::InvalidInput(format!(
        "{} names a bucket or a prefix, not an object",
        crate::url::redacted(url)
    ))
}

/// The name of `location` relative to `prefix`, or `None` when it is not
/// strictly below it: the prefix's own marker (`p/` is the path `p`), a key
/// `/` at the bucket root, or an entry outside the prefix.
fn relative_str<'a>(location: &'a ObjectPath, prefix: &ObjectPath) -> Option<&'a str> {
    let rest = location.as_ref().strip_prefix(prefix.as_ref())?;
    let rest = if prefix.as_ref().is_empty() {
        rest
    } else {
        rest.strip_prefix('/')?
    };
    (!rest.is_empty()).then_some(rest)
}

/// The directory a recursive `file://` delete starts at, refusing the file
/// system root: a root (`/`, or a drive root on Windows) has no parent.
fn delete_root(path: &ObjectPath) -> Result<std::path::PathBuf> {
    let root = crate::backend::fs_path(path)?;
    if root.parent().is_none() {
        return Err(Error::InvalidInput(
            "delete_by_prefix refuses the file system root".into(),
        ));
    }
    Ok(root)
}

/// Maps a metadata listing to the names strictly below `prefix` and the
/// listed sizes.
fn relative_listing(
    listing: BoxStream<'static, object_store::Result<object_store::ObjectMeta>>,
    prefix: ObjectPath,
) -> impl Stream<Item = Result<(String, u64)>> + Send + 'static {
    listing
        .try_filter_map(move |meta| {
            let Some(name) = relative_str(&meta.location, &prefix) else {
                return std::future::ready(Ok(None));
            };
            let size = meta.size;
            // With no prefix the name is the whole location: take its buffer.
            // Otherwise copy, so a collected name carries no spare capacity.
            let name = if prefix.as_ref().is_empty() {
                String::from(meta.location)
            } else {
                name.to_owned()
            };
            std::future::ready(Ok(Some((name, size))))
        })
        .map_err(Error::from)
}

#[cfg(test)]
mod tests;
