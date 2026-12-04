//! Azure Blob Storage backend.

use super::{
    Backend, BucketClient, Shared, Transport, Vars, bucket_exists_from_response,
    conditional_delete_outcome, create_failed, error_body, raw::ms_error_code, send_signed,
};
#[cfg(feature = "gui")]
use super::{
    ListPage, ListedObject, ObjectState, encode,
    listing::{collect_pages, xml_elements, xml_last_text, xml_listing_page, xml_text},
    read_listing,
};
use crate::error::{Error, Result};
use http::Method;
#[cfg(feature = "gui")]
use object_store::ClientConfigKey;
use object_store::azure::{
    AzureAuthorizer, AzureConfigKey, AzureCredential, MicrosoftAzure, MicrosoftAzureBuilder,
};
use object_store::client::{HttpRequest, HttpRequestBody};
use object_store::path::Path as ObjectPath;
use object_store::signer::Signer;
use object_store::{ObjectMeta, ObjectStore};
#[cfg(feature = "gui")]
use std::borrow::Cow;
#[cfg(feature = "gui")]
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

// Unit tests run on the real clock against a loopback stub and use shorter
// values. A paused tokio clock jumps to the HTTP timeouts while a loopback
// connect is still pending on macOS, so it cannot be used for these.

/// The first pause between two polls of a pending server-side copy.
const COPY_POLL_START: Duration = Duration::from_millis(if cfg!(test) { 5 } else { 250 });
/// The longest pause between two polls; the pause doubles up to this.
const COPY_POLL_MAX: Duration = Duration::from_millis(if cfg!(test) { 40 } else { 4000 });
/// How long a copy may stay pending before the call fails. The copy itself is
/// not aborted and may still finish.
const COPY_WAIT_MAX: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 120 });

/// Azure backend. Retains the concrete [`MicrosoftAzure`] store so its storage
/// credentials can be read for the `Create Container` call and for pre-signing.
pub struct AzureBackend {
    store: Arc<dyn ObjectStore>,
    inner: Arc<MicrosoftAzure>,
    scheme: String,
    container: String,
    /// The target of the container calls, read from the configured builder, or
    /// why there is none (reported when a call needs it).
    endpoint: std::result::Result<Endpoint, String>,
    /// Set by `AZURE_SKIP_SIGNATURE`: requests are sent unsigned.
    skip_signature: bool,
    /// The client of the container calls, with the store's transport settings.
    http: BucketClient,
    /// `AZURE_STORAGE_ENCRYPTION_KEY` is set: the store's own requests carry the
    /// customer-provided key headers, the hand-built copy request does not.
    customer_key: bool,
}

/// What the container-management requests are sent to: the account and the
/// blob endpoint, resolved once when the backend is built.
#[derive(Debug, PartialEq)]
struct Endpoint {
    account: String,
    /// The endpoint without a trailing slash, as the request URIs extend it.
    base: String,
    /// The endpoint, parsed once: blob URLs extend a copy of it.
    url: Url,
}

impl Endpoint {
    /// The `(account, blob endpoint)` the container-management requests
    /// target, as the store's builder was configured: the account name and
    /// endpoint with every alias `object_store` accepts.
    ///
    /// # Errors
    ///
    /// Returns the message of the error if the account name is unset, if the
    /// emulator or the Fabric endpoint is selected without an explicit
    /// endpoint (the store derives its own address then, which these calls do
    /// not), if the endpoint is plain `http://` while `AZURE_ALLOW_HTTP` does
    /// not allow it (the credential, key, SAS or bearer token, would travel in
    /// the clear; that is the setting `object_store` requires for the object
    /// path too), or if the endpoint is no URL blobs can be addressed under.
    fn read(
        builder: &MicrosoftAzureBuilder,
        allow_http: bool,
    ) -> std::result::Result<Self, String> {
        let get = |key: &AzureConfigKey| builder.get_config_value(key);
        let flag = |key: &AzureConfigKey| super::flag(get(key));
        let endpoint = get(&AzureConfigKey::Endpoint);
        // The setting that moves the store's endpoint in a way these calls do
        // not follow, if one is set.
        let mode = if flag(&AzureConfigKey::UseEmulator) {
            Some("AZURE_STORAGE_USE_EMULATOR")
        } else if flag(&AzureConfigKey::UseFabricEndpoint) {
            Some("AZURE_USE_FABRIC_ENDPOINT")
        } else {
            None
        };
        if let Some(mode) = mode
            && endpoint.is_none()
        {
            return Err(format!(
                "Azure container operations do not follow {mode}; set AZURE_STORAGE_ENDPOINT"
            ));
        }
        let account = get(&AzureConfigKey::AccountName).ok_or_else(|| {
            "Azure container operations require AZURE_STORAGE_ACCOUNT_NAME".to_owned()
        })?;
        let endpoint =
            endpoint.unwrap_or_else(|| format!("https://{account}.blob.core.windows.net"));
        let plain = endpoint
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("http://"));
        if plain && !allow_http {
            return Err(
                "Azure container operations over plain http need AZURE_ALLOW_HTTP=true".into(),
            );
        }
        let url = Url::parse(&endpoint).map_err(|e| format!("Invalid Azure endpoint: {e}"))?;
        if url.cannot_be_a_base() {
            return Err("Invalid Azure endpoint".into());
        }
        Ok(Self {
            account,
            base: endpoint.trim_end_matches('/').to_owned(),
            url,
        })
    }
}

impl AzureBackend {
    /// Build the Azure store with the HTTP clients and credential provider of
    /// `shared`, from `vars` (the environment, via
    /// [`MicrosoftAzureBuilder::from_env`], unless injected).
    ///
    /// # Errors
    ///
    /// Returns an error if the container (URL host) is missing or the store
    /// fails to build.
    pub fn with_shared(
        scheme: &str,
        host: Option<&str>,
        vars: &Vars,
        shared: &Shared,
    ) -> Result<Self> {
        let container =
            host.ok_or_else(|| Error::InvalidInput("Missing container in Azure URL".into()))?;
        let mut builder = configured(container, vars).with_http_connector(shared.connector());
        let skip_signature = super::flag(builder.get_config_value(&AzureConfigKey::SkipSignature));
        let customer_key = builder
            .get_config_value(&AzureConfigKey::EncryptionKey)
            .is_some();
        let transport = Transport::read(
            |k| builder.get_config_value(&AzureConfigKey::Client(k)),
            vars,
        );
        let endpoint = Endpoint::read(&builder, transport.allow_http);
        let http = BucketClient::new(transport, &shared.clients);
        // The registry's one provider, except for a store that skips signing,
        // whose provider must never be called.
        let share = !skip_signature;
        if share && let Some(credentials) = shared.azure.get() {
            builder = builder.with_credentials(Arc::clone(credentials));
        }
        let inner = Arc::new(builder.build()?);
        if share {
            // A racing store loses; both hold equivalent providers.
            let _ = shared.azure.set(Arc::clone(inner.credentials()));
        }
        Ok(Self {
            store: Arc::clone(&inner) as Arc<dyn ObjectStore>,
            inner,
            scheme: scheme.to_string(),
            container: container.to_string(),
            endpoint,
            skip_signature,
            http,
            customer_key,
        })
    }

    /// As [`Self::with_shared`], with providers and clients of its own.
    #[cfg(test)]
    pub fn new(scheme: &str, host: Option<&str>, vars: &Vars) -> Result<Self> {
        Self::with_shared(scheme, host, vars, &Shared::default())
    }

    /// The account and blob endpoint the container-management requests target.
    ///
    /// # Errors
    ///
    /// Returns the error found when the backend was built, see
    /// [`Endpoint::read`].
    fn endpoint(&self) -> Result<&Endpoint> {
        self.endpoint
            .as_ref()
            .map_err(|message| Error::Generic(message.clone()))
    }

    /// The storage credential, or `None` when signing is skipped.
    ///
    /// Under `skip_signature` this never consults the credential provider:
    /// [`MicrosoftAzure::credentials`] hands back the raw provider, which for a
    /// store without credentials is the instance metadata service.
    async fn credential(&self) -> Result<Option<Arc<AzureCredential>>> {
        if self.skip_signature {
            return Ok(None);
        }
        Ok(Some(self.inner.credentials().get_credential().await?))
    }

    /// A container-level request (`<method> /<container>?restype=container`),
    /// authorized with `object_store`'s `SharedKey` / SAS / Bearer scheme
    /// unless signing is skipped.
    async fn container_request(&self, method: Method) -> Result<HttpRequest> {
        let uri = format!(
            "{}/{}?restype=container",
            self.endpoint()?.base,
            self.container
        );
        self.signed_request(method, &uri, &[]).await
    }

    /// `List Containers` (`GET /?comp=list` on the account endpoint): the names
    /// of all containers of the account, sorted, following `NextMarker`.
    #[cfg(feature = "gui")]
    pub async fn list_buckets(&self) -> Result<Vec<String>> {
        collect_pages(|marker| async move {
            let mut uri = format!("{}/?comp=list", self.endpoint()?.base);
            if let Some(marker) = marker {
                let _ = write!(uri, "&marker={}", encode(&marker));
            }
            let request = self.signed_request(Method::GET, &uri, &[]).await?;
            xml_listing_page(
                self.http.get()?,
                request,
                "Azure List Containers",
                "NextMarker",
            )
            .await
        })
        .await
    }

    /// A blob-level request for `path`, built and authorized like
    /// [`container_request`](Self::container_request), with `headers` set
    /// before the request is authorized, so that they are signed. The path is
    /// encoded as `object_store` encodes it.
    async fn blob_request(
        &self,
        method: Method,
        path: &ObjectPath,
        headers: &[(&'static str, http::HeaderValue)],
    ) -> Result<HttpRequest> {
        let url = self.blob_url(path)?;
        self.signed_request(method, url.as_str(), headers).await
    }

    /// The URL of the blob `path` in this container.
    fn blob_url(&self, path: &ObjectPath) -> Result<Url> {
        let mut url = self.endpoint()?.url.clone();
        url.path_segments_mut()
            .map_err(|()| Error::Generic("Invalid Azure endpoint".into()))?
            .pop_if_empty()
            .push(&self.container)
            .extend(path.parts());
        Ok(url)
    }

    /// An empty-bodied request to `uri` with `headers`, signed unless signing
    /// is skipped.
    async fn signed_request(
        &self,
        method: Method,
        uri: &str,
        headers: &[(&'static str, http::HeaderValue)],
    ) -> Result<HttpRequest> {
        let account = &self.endpoint()?.account;
        let credential = self.credential().await?;
        let mut builder = http::Request::builder().method(&method).uri(uri);
        if method == Method::PUT {
            builder = builder.header(http::header::CONTENT_LENGTH, "0");
        }
        for (name, value) in headers {
            builder = builder.header(*name, value);
        }
        let mut request: HttpRequest = builder
            .body(HttpRequestBody::empty())
            .map_err(|e| Error::Generic(format!("Failed to build Azure request: {e}")))?;

        if let Some(credential) = credential {
            AzureAuthorizer::new(credential.as_ref(), account)
                .try_authorize(&mut request)
                .map_err(|e| Error::Generic(format!("Failed to sign Azure request: {e}")))?;
        }
        Ok(request)
    }

    /// `source` as the backend a `Copy Blob` into this container may read
    /// from, or `None` when it must stream. It must sign, with the very same
    /// credential provider, in the same account (the same endpoint). The
    /// store's endpoint must be usable for direct calls too, and neither side
    /// has a customer-provided encryption key, which the copy request would not
    /// carry.
    fn copy_source<'a>(&self, source: &'a dyn Backend) -> Option<&'a Self> {
        let other = (source as &dyn std::any::Any).downcast_ref::<Self>()?;
        let usable = !self.skip_signature
            && !other.skip_signature
            && !self.customer_key
            && !other.customer_key
            && Arc::ptr_eq(self.inner.credentials(), other.inner.credentials())
            && self.endpoint.as_ref().ok()? == other.endpoint.as_ref().ok()?;
        usable.then_some(other)
    }

    /// One `Get Blob Properties` on `path`: whether its copy is still pending.
    /// A copy that failed or was aborted is an error.
    async fn copy_pending(&self, path: &ObjectPath) -> Result<bool> {
        let request = self.blob_request(Method::HEAD, path, &[]).await?;
        let response = send_signed(self.http.get()?, request).await?;
        let status = response.status();
        let header = |name: &str| response.headers().get(name).and_then(|v| v.to_str().ok());
        if !status.is_success() {
            let code =
                crate::text::escape(ms_error_code(response.headers()).unwrap_or_default(), 64)
                    .into_owned();
            return Err(create_failed("Azure Get Blob Properties", status, &code));
        }
        let copy = header("x-ms-copy-status").unwrap_or_default();
        match copy {
            "" | "success" => Ok(false),
            "pending" => Ok(true),
            _ => {
                let description = header("x-ms-copy-status-description").unwrap_or_default();
                Err(Error::Generic(format!(
                    "Azure copy to {}/{} ended as {}: {}; the source was kept",
                    self.container,
                    crate::text::escape(path.as_ref(), 256),
                    crate::text::escape(copy, 32),
                    crate::text::escape(description, 256),
                )))
            }
        }
    }
}

#[async_trait::async_trait]
impl Backend for AzureBackend {
    #[cfg(feature = "gui")]
    fn paginated(&self) -> Option<&dyn object_store::list::PaginatedListStore> {
        Some(self.inner.as_ref())
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    fn scheme(&self) -> &str {
        &self.scheme
    }

    /// `List Blobs` with delimiter `/`, which reports each blob's access tier
    /// and rehydration: `Archive` is archived, `rehydrate-pending-*` is
    /// restoring. Directory entries of a hierarchical namespace are skipped,
    /// as `object_store` skips them.
    #[cfg(feature = "gui")]
    async fn list_page(
        &self,
        dir: &ObjectPath,
        max: usize,
        token: Option<String>,
    ) -> Result<ListPage> {
        let endpoint = self.endpoint()?;
        let prefix = if dir.as_ref().is_empty() {
            String::new()
        } else {
            format!("{dir}/")
        };
        let mut uri = format!(
            "{}/{}?restype=container&comp=list&delimiter=%2F&maxresults={max}",
            endpoint.base, self.container
        );
        if !prefix.is_empty() {
            let _ = write!(uri, "&prefix={}", encode(&prefix));
        }
        if let Some(token) = token {
            let _ = write!(uri, "&marker={}", encode(&token));
        }
        let response = self
            .http
            .send_retrying(|| self.signed_request(Method::GET, &uri, &[]))
            .await?;
        let body = read_listing(response, "Azure List Blobs").await?;
        let xml = String::from_utf8_lossy(&body);
        let invalid = |e: object_store::path::Error| object_store::Error::from(e);
        let objects = xml_elements(&xml, "Blob")
            .filter_map(|block| listed_blob(block, prefix.len()).transpose())
            .collect::<Result<Vec<_>>>()?;
        let prefixes = xml_elements(&xml, "BlobPrefix")
            .filter_map(|block| xml_text(block, "Name"))
            .map(|p| ObjectPath::parse(p).map_err(invalid))
            .collect::<std::result::Result<_, _>>()?;
        let next = xml_last_text(&xml, "NextMarker")
            .filter(|t| !t.is_empty())
            .map(Cow::into_owned);
        Ok(ListPage {
            prefixes,
            objects,
            next,
            ..ListPage::default()
        })
    }

    /// Issues an Azure `Create Container` request
    /// (`PUT /<container>?restype=container`), signed with `object_store`'s
    /// [`AzureAuthorizer`]. Containers are scoped to the storage account, so
    /// HTTP 409 with the `x-ms-error-code` `ContainerAlreadyExists` means the
    /// container is already ours (success). Any other 409, such as
    /// `ContainerBeingDeleted`, is an error.
    async fn create_bucket(&self, _path: &ObjectPath) -> Result<()> {
        let request = self.container_request(Method::PUT).await?;
        let response = send_signed(self.http.get()?, request).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }

        if status.as_u16() == 409 {
            let code = ms_error_code(response.headers()).unwrap_or_default();
            if code == "ContainerAlreadyExists" {
                return Ok(());
            }
            let code = crate::text::escape(code, 64);
            return Err(Error::Generic(format!(
                "Azure CreateContainer failed (HTTP 409, {code}): the container is not usable"
            )));
        }

        let text = error_body(response).await;
        Err(create_failed("Azure CreateContainer", status, &text))
    }

    /// Issues an Azure `Get Container Properties` request
    /// (`HEAD /<container>?restype=container`), signed with `object_store`'s
    /// [`AzureAuthorizer`]. This metadata-only probe avoids listing the
    /// container's blobs: HTTP `200` means it exists, `404` that it does not.
    async fn bucket_exists(&self, _path: &ObjectPath) -> Result<bool> {
        let request = self.container_request(Method::HEAD).await?;
        let response = send_signed(self.http.get()?, request).await?;
        // Azure answers an anonymous request for a private container with 404,
        // so under `skip_signature` a 404 does not show the container is absent.
        if self.skip_signature && response.status().as_u16() == 404 {
            return Err(Error::Generic(
                "Azure container not found, or not anonymously readable \
                 (this store runs unsigned)"
                    .into(),
            ));
        }
        bucket_exists_from_response(response, "Azure").await
    }

    fn signer(&self) -> Option<&dyn Signer> {
        Some(self.inner.as_ref())
    }

    fn copies_from(&self, src: &dyn Backend) -> bool {
        self.copy_source(src).is_some()
    }

    /// An Azure `Copy Blob` (`PUT <blob>` with `x-ms-copy-source: <source blob
    /// URL>`), for a source container of the same account, authorized with this
    /// backend's credential: the same `SharedKey` or bearer token reads the
    /// source. `x-ms-source-if-match` carries the e-tag in `known`. The
    /// properties and metadata of the source are copied, and no access tier is
    /// sent, as a streamed copy keeps none either. A SAS token is for one
    /// container and cannot read the source, so that store streams.
    /// `CannotVerifyCopySource` means the credential cannot read the source,
    /// and the caller streams as well. A `412` with the error code `SourceConditionNotMet` is
    /// [`Error::SourceChanged`]. Transient failures are retried, see
    /// [`send_with_retry`](super::send_with_retry).
    ///
    /// The copy may still be pending when this returns; `server_side_copy`
    /// waits for it in [`finish_copy`](Backend::finish_copy).
    async fn copy_from(
        &self,
        src: &dyn Backend,
        src_path: &ObjectPath,
        dst_path: &ObjectPath,
        known: Option<&ObjectMeta>,
    ) -> Result<bool> {
        let Some(source) = self.copy_source(src) else {
            return Ok(false);
        };
        if matches!(
            self.credential().await?.as_deref(),
            Some(AzureCredential::SASToken(_))
        ) {
            return Ok(false);
        }
        let source_url = source.blob_url(src_path)?;
        let value = |text: &str| {
            http::HeaderValue::from_str(text)
                .map_err(|_| Error::Generic("Azure copy source is not a header value".into()))
        };
        let mut headers = vec![("x-ms-copy-source", value(source_url.as_str())?)];
        if let Some(etag) = known.and_then(|meta| meta.e_tag.as_deref()) {
            // An e-tag that is no header value cannot be matched: stream.
            let Ok(etag) = value(etag) else {
                return Ok(false);
            };
            headers.push(("x-ms-source-if-match", etag));
        }
        let response = self
            .http
            .send_retrying(|| self.blob_request(Method::PUT, dst_path, &headers))
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(true);
        }
        let code = crate::text::escape(ms_error_code(response.headers()).unwrap_or_default(), 64)
            .into_owned();
        if status.as_u16() == 412 && code == "SourceConditionNotMet" {
            return Err(Error::SourceChanged { url: String::new() });
        }
        if code == "CannotVerifyCopySource" {
            return Ok(false);
        }
        let text = error_body(response).await;
        Err(create_failed(
            "Azure Copy Blob",
            status,
            &format!("{code} {text}"),
        ))
    }

    /// A `Delete Blob` with `If-Match: <e-tag>`, the e-tag in `read`. A `412`
    /// with the error code `ConditionNotMet` is [`Error::SourceChanged`] (other
    /// `412`s are lease errors, and a `409` means snapshots exist: errors), and
    /// `404` is success. No snapshot header is sent, as `object_store`'s own
    /// delete sends none. Without an e-tag, with
    /// one that is no header value, or on a `501` or `NotImplemented` answer
    /// this returns `false`, so that [`delete_if_unchanged`](super::delete_if_unchanged)
    /// falls back to the plain delete of the store. Transient failures are
    /// retried, see [`send_with_retry`](super::send_with_retry).
    async fn try_delete_if_unchanged(&self, path: &ObjectPath, read: &ObjectMeta) -> Result<bool> {
        let Some(etag) = read
            .e_tag
            .as_deref()
            .and_then(|etag| http::HeaderValue::from_str(etag).ok())
        else {
            return Ok(false);
        };
        let headers = [("If-Match", etag)];
        let response = self
            .http
            .send_retrying(|| self.blob_request(Method::DELETE, path, &headers))
            .await?;
        let status = response.status();
        let code = crate::text::escape(ms_error_code(response.headers()).unwrap_or_default(), 64)
            .into_owned();
        let text = if status.is_success() || status.as_u16() == 404 {
            String::new()
        } else {
            format!("{code} {}", error_body(response).await)
        };
        conditional_delete_outcome(
            "Azure Delete Blob",
            status,
            status.as_u16() == 412 && code == "ConditionNotMet",
            code == "NotImplemented",
            &text,
        )
    }

    /// Waits for the `Copy Blob` that wrote `path` to finish. Azure may answer
    /// it `202` with `x-ms-copy-status: pending` and finish later, which
    /// `object_store` does not see. The destination is polled with
    /// `Get Blob Properties`, pausing 250 ms and doubling up to 4 s, for at
    /// most 120 s. A copy that failed or was aborted is an error, and so is
    /// one still pending after that; neither deletes the source.
    async fn finish_copy(&self, path: &ObjectPath) -> Result<()> {
        let mut waited = Duration::ZERO;
        let mut pause = COPY_POLL_START;
        while self.copy_pending(path).await? {
            if waited >= COPY_WAIT_MAX {
                return Err(Error::Generic(format!(
                    "Azure copy to {}/{} is still pending after {} s; the source was kept",
                    self.container,
                    crate::text::escape(path.as_ref(), 256),
                    COPY_WAIT_MAX.as_secs(),
                )));
            }
            let pause_now = pause.min(COPY_WAIT_MAX.saturating_sub(waited));
            tokio::time::sleep(pause_now).await;
            waited += pause_now;
            pause = (pause * 2).min(COPY_POLL_MAX);
        }
        Ok(())
    }
}

/// The object of one `<Blob>` element of a listing, or `None` for a blob that
/// is a directory marker or the prefix itself.
#[cfg(feature = "gui")]
fn listed_blob(block: &str, prefix_len: usize) -> Result<Option<ListedObject>> {
    let invalid = |e: object_store::path::Error| object_store::Error::from(e);
    let Some(name) = xml_text(block, "Name") else {
        return Ok(None);
    };
    let props = xml_elements(block, "Properties").next().unwrap_or_default();
    let text = |tag| xml_text(props, tag);
    if text("ResourceType").as_deref() == Some("directory") || name.len() <= prefix_len {
        return Ok(None);
    }
    let bad = |what: &str, v: &str| Error::Generic(format!("Azure listing: bad {what} {v:?}"));
    let (Some(size), Some(modified)) = (text("Content-Length"), text("Last-Modified")) else {
        return Err(Error::Generic(
            "Azure listing: a blob has no properties".into(),
        ));
    };
    let class = text("AccessTier").map(Cow::into_owned);
    let state = if text("ArchiveStatus").is_some_and(|s| s.starts_with("rehydrate-pending")) {
        ObjectState::Restoring
    } else if class.as_deref() == Some("Archive") {
        ObjectState::Archived
    } else {
        ObjectState::Online
    };
    Ok(Some(ListedObject {
        location: ObjectPath::parse(&name).map_err(invalid)?,
        size: size.parse().map_err(|_| bad("Content-Length", &size))?,
        modified: chrono::NaiveDateTime::parse_from_str(&modified, "%a, %d %b %Y %H:%M:%S GMT")
            .map_err(|_| bad("Last-Modified", &modified))?
            .and_utc(),
        state,
        class,
    }))
}

/// The builder for `container` with `vars` and the crate's defaults applied.
fn configured(container: &str, vars: &Vars) -> MicrosoftAzureBuilder {
    let start = if vars.is_env() {
        MicrosoftAzureBuilder::from_env()
    } else {
        MicrosoftAzureBuilder::new()
    };
    vars.entries("AZURE_", AzureConfigKey::Client)
        .fold(start, |b, (k, v)| b.with_config(k, v))
        .with_container_name(container)
}

/// The TLS settings `vars` give an Azure store: the blob endpoint (the
/// storage emulator is plain `http`) and the builder's certificate setting.
#[cfg(feature = "gui")]
pub(super) fn tls(vars: &Vars) -> super::Tls {
    let builder = configured("", vars);
    let flag = |key: &AzureConfigKey| super::flag(builder.get_config_value(key));
    let plain = builder
        .get_config_value(&AzureConfigKey::Endpoint)
        .map_or_else(
            || flag(&AzureConfigKey::UseEmulator),
            |endpoint| super::listing::is_plain(&endpoint),
        );
    super::Tls {
        https: !plain,
        allow_invalid_certificates: flag(&AzureConfigKey::Client(
            ClientConfigKey::AllowInvalidCertificates,
        )),
    }
}

#[cfg(test)]
mod tests;
