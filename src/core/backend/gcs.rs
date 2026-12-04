//! Google Cloud Storage backend.

use super::{
    Backend, BucketClient, Shared, Transport, Vars, bucket_exists_from_response,
    conditional_delete_outcome, create_failed, encode, error_body,
    raw::{read_capped, request_failed},
    send_with_retry,
};
#[cfg(feature = "gui")]
use super::{listing::collect_pages, read_listing};
use crate::error::{Error, Result};
use crate::sign::{SignMethod, SignOptions};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::gcp::{
    GcpCredential, GoogleCloudStorage, GoogleCloudStorageBuilder, GoogleConfigKey,
};
use object_store::path::Path as ObjectPath;
use object_store::signer::Signer;
use object_store::{ObjectMeta, ObjectStore};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

/// GCS backend. Retains the concrete [`GoogleCloudStorage`] store so its
/// `OAuth2` bearer credential can be read for the `buckets.insert` call and for
/// pre-signing.
pub struct GcsBackend {
    store: Arc<dyn ObjectStore>,
    inner: Arc<GoogleCloudStorage>,
    scheme: String,
    bucket: String,
    base_url: String,
    /// The project `buckets.insert` and `buckets.list` are scoped to.
    project: Option<String>,
    /// Set by `GOOGLE_SKIP_SIGNATURE`: requests carry no bearer token.
    skip_signature: bool,
    /// The client of the bucket calls, with the store's transport settings.
    http: BucketClient,
}

impl GcsBackend {
    /// Build the GCS store with the HTTP clients and credential providers of
    /// `shared`, from `vars` (the environment, via
    /// [`GoogleCloudStorageBuilder::from_env`], unless injected).
    ///
    /// # Errors
    ///
    /// Returns an error if the bucket (URL host) is missing or the store fails
    /// to build.
    pub fn with_shared(
        scheme: &str,
        host: Option<&str>,
        vars: &Vars,
        shared: &Shared,
    ) -> Result<Self> {
        let bucket = host.ok_or_else(|| Error::InvalidInput("Missing bucket in GCS URL".into()))?;
        let mut builder = configured(bucket, vars).with_http_connector(shared.connector());
        let base_url = base_url(vars, &builder);
        let skip_signature = super::flag(builder.get_config_value(&GoogleConfigKey::SkipSignature));
        let http = BucketClient::new(
            Transport::read(
                |k| builder.get_config_value(&GoogleConfigKey::Client(k)),
                vars,
            ),
            &shared.clients,
        );
        // The registry's one pair of providers, except for a store that skips
        // signing, whose provider must never be called. A service-account key
        // is still parsed on every build; it also sets the base URL.
        let share = !skip_signature;
        if share && let Some((credentials, signing)) = shared.gcs.get() {
            builder = builder
                .with_credentials(Arc::clone(credentials))
                .with_signing_credentials(Arc::clone(signing));
        }
        let inner = Arc::new(builder.build()?);
        if share {
            // A racing store loses; both hold equivalent providers.
            let _ = shared.gcs.set((
                Arc::clone(inner.credentials()),
                Arc::clone(inner.signing_credentials()),
            ));
        }
        Ok(Self {
            store: Arc::clone(&inner) as Arc<dyn ObjectStore>,
            inner,
            scheme: scheme.to_string(),
            bucket: bucket.to_string(),
            base_url,
            // buckets.insert requires the enclosing project; object_store does
            // not track it (it is irrelevant to object operations).
            project: vars
                .get("GOOGLE_CLOUD_PROJECT")
                .or_else(|| vars.get("GCS_PROJECT_ID")),
            skip_signature,
            http,
        })
    }

    /// As [`Self::with_shared`], with providers and clients of its own.
    #[cfg(test)]
    pub fn new(scheme: &str, host: Option<&str>, vars: &Vars) -> Result<Self> {
        Self::with_shared(scheme, host, vars, &Shared::default())
    }

    /// The `OAuth2` credential, or `None` (no header is sent) when signing is
    /// skipped. Under `skip_signature` this never consults the credential
    /// provider, which for a store without credentials is the GCE metadata
    /// server.
    async fn credential(&self) -> Result<Option<Arc<GcpCredential>>> {
        if self.skip_signature {
            return Ok(None);
        }
        Ok(Some(self.inner.credentials().get_credential().await?))
    }

    /// Sends `request`, with the bearer token as [`with_bearer`] attaches it.
    /// `what` names the call in the error.
    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        bearer: Option<&str>,
        what: &str,
    ) -> Result<reqwest::Response> {
        with_bearer(request, &self.base_url, bearer)
            .send()
            .await
            .map_err(|e| request_failed(what, e))
    }

    /// `buckets.list` for the project: the names of all its buckets, sorted,
    /// following `nextPageToken`.
    #[cfg(feature = "gui")]
    pub async fn list_buckets(&self) -> Result<Vec<String>> {
        let project = self.project.as_deref().ok_or_else(|| {
            Error::Generic(
                "listing GCS buckets requires GOOGLE_CLOUD_PROJECT (or GCS_PROJECT_ID); \
                 a bucket can still be opened by its URL, gs://bucket"
                    .into(),
            )
        })?;
        let credential = self.credential().await?;
        let bearer = credential.as_deref().map(|c| c.bearer.as_str());
        collect_pages(|token| async move {
            let mut uri = format!(
                "{}/storage/v1/b?project={}&fields=items/name,nextPageToken",
                self.base_url,
                encode(project)
            );
            if let Some(token) = token {
                let _ = write!(uri, "&pageToken={}", encode(&token));
            }
            let response = self
                .send(
                    self.http.get()?.get(uri),
                    bearer,
                    "GCS buckets.list request",
                )
                .await?;
            let body = read_listing(response, "GCS buckets.list").await?;
            let page: serde_json::Value = serde_json::from_slice(&body).map_err(|_| {
                Error::Generic("GCS buckets.list answered a document that is not JSON".into())
            })?;
            let names = page["items"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item["name"].as_str().map(str::to_owned))
                .collect();
            let next = page["nextPageToken"]
                .as_str()
                .filter(|t| !t.is_empty())
                .map(str::to_owned);
            Ok((names, next))
        })
        .await
    }

    /// `source` as the backend an `objects.rewrite` into this bucket may read
    /// from, or `None` when it must stream. Both sides must sign, with the very
    /// same credential providers, against the same JSON API origin.
    fn copy_source<'a>(&self, source: &'a dyn Backend) -> Option<&'a Self> {
        let other = (source as &dyn std::any::Any).downcast_ref::<Self>()?;
        let usable = !self.skip_signature
            && !other.skip_signature
            && self.base_url == other.base_url
            && Arc::ptr_eq(self.inner.credentials(), other.inner.credentials());
        usable.then_some(other)
    }

    /// After a `409` from `buckets.insert`: succeeds only if `project` lists
    /// the bucket. `buckets.get` would not do, because another project's
    /// bucket can be readable by anyone. The request is
    /// `buckets.list?prefix=<bucket>&maxResults=1`: names sort, so the bucket
    /// is the first item when it is in the project. Anything else, a failed
    /// answer included, is an error.
    async fn check_owned(&self, bearer: Option<&str>, project: &str) -> Result<()> {
        let uri = format!(
            "{}/storage/v1/b?project={}&prefix={}&maxResults=1&fields=items/name",
            self.base_url,
            encode(project),
            encode(&self.bucket)
        );
        let response = self
            .send(
                self.http.get()?.get(uri),
                bearer,
                "GCS buckets.list request",
            )
            .await?;
        let status = response.status();
        let listed = if status.is_success() {
            let body = read_capped(response, LIST_LIMIT).await;
            serde_json::from_slice::<serde_json::Value>(&body)
                .is_ok_and(|v| v["items"][0]["name"].as_str() == Some(self.bucket.as_str()))
        } else {
            false
        };
        if listed {
            return Ok(());
        }
        Err(Error::Generic(format!(
            "GCS bucket `{}` already exists and belongs to another project, or these \
             credentials cannot list the project's buckets (HTTP {status})",
            self.bucket
        )))
    }
}

/// The most `objects.rewrite` calls one copy may take. A copy that stays
/// within one location and storage class is done by the first call; a large
/// one across locations or classes takes several, each moving a bounded part.
/// A copy that is still not done after this many calls fails and leaves no
/// destination object, because GCS creates it only when the rewrite is done.
const REWRITE_CALLS_MAX: usize = 1000;

/// The most of a `buckets.list` answer that is read. A longer one is cut and
/// then fails to parse. The request asks for one item, so a real answer is
/// small; an emulator that ignores `maxResults` may send more.
const LIST_LIMIT: usize = 256 * 1024;

/// Default origin of the GCS JSON API.
const DEFAULT_BASE_URL: &str = "https://storage.googleapis.com";

/// The builder for `bucket` with `vars` and the crate's defaults applied.
fn configured(bucket: &str, vars: &Vars) -> GoogleCloudStorageBuilder {
    let start = if vars.is_env() {
        GoogleCloudStorageBuilder::from_env()
    } else {
        GoogleCloudStorageBuilder::new()
    };
    vars.entries("GOOGLE_", GoogleConfigKey::Client)
        .fold(start, |b, (k, v)| b.with_config(k, v))
        .with_bucket_name(bucket)
}

/// The JSON API origin (without a trailing slash): `GCS_BASE_URL`, else the
/// `GOOGLE_BASE_URL` the store was configured with, else the public default.
fn base_url(vars: &Vars, builder: &GoogleCloudStorageBuilder) -> String {
    vars.get("GCS_BASE_URL")
        .filter(|u| !u.trim().is_empty())
        .or_else(|| {
            builder
                .get_config_value(&GoogleConfigKey::BaseUrl)
                .filter(|u| !u.trim().is_empty())
        })
        .map_or_else(
            || DEFAULT_BASE_URL.to_string(),
            |u| u.trim().trim_end_matches('/').to_string(),
        )
}

/// The TLS settings `vars` give a GCS store: the JSON API origin and the
/// builder's certificate setting.
#[cfg(feature = "gui")]
pub(super) fn tls(vars: &Vars) -> super::Tls {
    let builder = configured("", vars);
    super::Tls {
        https: !super::listing::is_plain(&base_url(vars, &builder)),
        allow_invalid_certificates: super::flag(builder.get_config_value(
            &GoogleConfigKey::Client(object_store::ClientConfigKey::AllowInvalidCertificates),
        )),
    }
}

/// Attaches the bearer token to `request`, but only when `base` is an https
/// origin so a token is never sent in clear text to a custom `GCS_BASE_URL`.
/// No token (signing skipped) or `disable_oauth` (emulators, an empty bearer)
/// sends no header.
fn with_bearer(
    request: reqwest::RequestBuilder,
    base: &str,
    bearer: Option<&str>,
) -> reqwest::RequestBuilder {
    match bearer {
        Some(token) if !token.is_empty() && super::has_scheme(base, "https") => {
            request.bearer_auth(token)
        }
        _ => request,
    }
}

#[async_trait::async_trait]
impl Backend for GcsBackend {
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

    /// Creates a GCS bucket via the JSON API `buckets.insert`, authenticated
    /// with the backend's `OAuth2` bearer token (the service-account / metadata
    /// flow already implemented by `object_store`). On HTTP 409 the name is
    /// taken, so the project's bucket list is read with the same credential:
    /// the call succeeds only if the project lists the bucket, anything else
    /// means another project owns it. That needs `storage.buckets.list`.
    async fn create_bucket(&self, _path: &ObjectPath) -> Result<()> {
        let project = self.project.as_deref().ok_or_else(|| {
            Error::Generic(
                "GCS bucket creation requires GOOGLE_CLOUD_PROJECT (or GCS_PROJECT_ID)".into(),
            )
        })?;

        let credential = self.credential().await?;
        let bearer = credential.as_deref().map(|c| c.bearer.as_str());
        let body = Bytes::from(serde_json::json!({ "name": self.bucket }).to_string());
        let uri = format!("{}/storage/v1/b?project={}", self.base_url, encode(project));

        let request = self
            .http
            .get()?
            .post(uri)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(body);
        let response = self
            .send(request, bearer, "GCS buckets.insert request")
            .await?;

        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        if status.as_u16() == 409 {
            return self.check_owned(bearer, project).await;
        }
        let text = error_body(response).await;
        Err(create_failed("GCS buckets.insert", status, &text))
    }

    /// Checks bucket existence via the JSON API `buckets.get`
    /// (`GET /storage/v1/b/<bucket>`), authenticated with the backend's `OAuth2`
    /// bearer token. This metadata-only probe avoids listing the bucket's
    /// objects: HTTP `200` means it exists and `404` that it does not. A `403` or
    /// `401` is an error: existence is unknown.
    async fn bucket_exists(&self, _path: &ObjectPath) -> Result<bool> {
        let credential = self.credential().await?;
        let bearer = credential.as_deref().map(|c| c.bearer.as_str());
        let uri = format!("{}/storage/v1/b/{}", self.base_url, encode(&self.bucket));
        let response = self
            .send(self.http.get()?.get(uri), bearer, "GCS buckets.get request")
            .await?;
        bucket_exists_from_response(response, "GCS").await
    }

    fn copies_from(&self, src: &dyn Backend) -> bool {
        self.copy_source(src).is_some()
    }

    /// The JSON API `objects.rewrite`
    /// (`POST /storage/v1/b/<src bucket>/o/<src object>/rewriteTo/b/<bucket>/o/<object>`)
    /// with the backend's bearer token, and `ifSourceGenerationMatch` when
    /// `known` has the source's generation. The call is repeated with the
    /// `rewriteToken` of each answer until the answer says `done`, at most
    /// [`REWRITE_CALLS_MAX`] times. With no request body the destination takes
    /// the source's metadata; no storage class is sent, as a streamed copy
    /// keeps none either. A `412` is [`Error::SourceChanged`].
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
        let object_uri = format!(
            "{}/storage/v1/b/{}/o/{}/rewriteTo/b/{}/o/{}",
            self.base_url,
            encode(&source.bucket),
            encode(src_path.as_ref()),
            encode(&self.bucket),
            encode(dst_path.as_ref()),
        );
        let mut uri = object_uri;
        // What starts the next query pair.
        let sep = known
            .and_then(|meta| meta.version.as_deref())
            .map_or('?', |generation| {
                let _ = write!(uri, "?ifSourceGenerationMatch={}", encode(generation));
                '&'
            });
        let fixed = uri.len();
        let client = self.http.get()?;
        for _ in 0..REWRITE_CALLS_MAX {
            // A long rewrite outlives one token, so ask the cache every call.
            let credential = self.credential().await?;
            let bearer = credential.as_deref().map(|c| c.bearer.as_str());
            let response = send_with_retry(|| async {
                self.send(
                    client.post(&uri).body(Bytes::new()),
                    bearer,
                    "GCS objects.rewrite request",
                )
                .await
            })
            .await?;
            let status = response.status();
            if status.as_u16() == 412 {
                return Err(Error::SourceChanged { url: String::new() });
            }
            if !status.is_success() {
                let text = error_body(response).await;
                return Err(create_failed("GCS objects.rewrite", status, &text));
            }
            let body = read_capped(response, LIST_LIMIT).await;
            let answer = serde_json::from_slice::<serde_json::Value>(&body).map_err(|_| {
                Error::Generic("GCS objects.rewrite answered with a body that is not JSON".into())
            })?;
            if answer["done"].as_bool() == Some(true) {
                return Ok(true);
            }
            let token = answer["rewriteToken"]
                .as_str()
                .filter(|t| !t.is_empty())
                .ok_or_else(|| {
                    Error::Generic(
                        "GCS objects.rewrite is not done and gave no rewriteToken".into(),
                    )
                })?;
            uri.truncate(fixed);
            let _ = write!(uri, "{sep}rewriteToken={}", encode(token));
        }
        Err(Error::Generic(format!(
            "GCS objects.rewrite was not done after {REWRITE_CALLS_MAX} calls; the source was kept"
        )))
    }

    /// The JSON API `objects.delete`
    /// (`DELETE /storage/v1/b/<bucket>/o/<object>`) with the backend's bearer
    /// token and `ifGenerationMatch`, the generation in `read`. A `412` is
    /// [`Error::SourceChanged`], and `404` is success. Without a generation
    /// (`0` means "no live object" and is never sent), or on a `501` answer,
    /// this returns `false`, so that [`delete_if_unchanged`](super::delete_if_unchanged)
    /// falls back to the plain delete of the store. Transient failures are
    /// retried, see [`send_with_retry`].
    async fn try_delete_if_unchanged(&self, path: &ObjectPath, read: &ObjectMeta) -> Result<bool> {
        let Some(generation) = read
            .version
            .as_deref()
            .filter(|v| v.parse::<u64>().is_ok_and(|g| g > 0))
        else {
            return Ok(false);
        };
        let credential = self.credential().await?;
        let bearer = credential.as_deref().map(|c| c.bearer.as_str());
        let uri = format!(
            "{}/storage/v1/b/{}/o/{}?ifGenerationMatch={}",
            self.base_url,
            encode(&self.bucket),
            encode(path.as_ref()),
            encode(generation),
        );
        let client = self.http.get()?;
        let response = send_with_retry(|| async {
            self.send(client.delete(&uri), bearer, "GCS objects.delete request")
                .await
        })
        .await?;
        let status = response.status();
        let text = if status.is_success() || status.as_u16() == 404 {
            String::new()
        } else {
            error_body(response).await
        };
        conditional_delete_outcome(
            "GCS objects.delete",
            status,
            status.as_u16() == 412,
            false,
            &text,
        )
    }

    /// `None` under `skip_signature`: the store's signer would read the
    /// credential provider, which for a store without credentials is the GCE
    /// metadata server.
    fn signer(&self) -> Option<&dyn Signer> {
        (!self.skip_signature).then_some(self.inner.as_ref() as &dyn Signer)
    }

    /// Host-only signing, several URLs at a time: without a private key each
    /// URL is a `signBlob` request, which the store's own batch loop sends one
    /// after another.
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
        sign_paths(signer, paths, method, expires_in).await
    }
}

/// Signatures made at a time at most, since `signBlob` is limited per project.
const SIGN_CONCURRENCY: usize = 8;

/// The URLs of `paths`, signed with `signer`, in order, see [`sign_ordered`].
/// The futures are made as `buffered` polls them, not all at once.
fn sign_paths<'a>(
    signer: &'a dyn Signer,
    paths: &'a [ObjectPath],
    method: SignMethod,
    expires_in: Duration,
) -> impl Future<Output = Result<Vec<String>>> + Send + 'a {
    // The closure is named so its argument keeps the lifetime of `paths`.
    let sign = move |path: &'a ObjectPath| signer.signed_url(method.into_http(), path, expires_in);
    sign_ordered(paths.iter().map(sign))
}

/// The URLs `signing` makes, in its order. The first failure is returned and
/// the signatures still running are dropped.
async fn sign_ordered<Fut>(signing: impl IntoIterator<Item = Fut>) -> Result<Vec<String>>
where
    Fut: Future<Output = object_store::Result<Url>>,
{
    Ok(futures::stream::iter(signing)
        .buffered(SIGN_CONCURRENCY)
        .map_ok(String::from)
        .try_collect()
        .await?)
}

#[cfg(test)]
mod tests;
