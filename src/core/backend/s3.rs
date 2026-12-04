//! Amazon S3 (and S3-compatible, e.g. `MinIO` / `SeaweedFS`) backend.

use super::aws_profile;
use super::{
    AwsProfile, Backend, BucketClient, ERROR_TEXT_LIMIT, Shared, Transport, Vars,
    bucket_exists_from_response, conditional_delete_outcome, create_failed, error_body, flag,
    parse_bool, read_document, redact_error_body, send_signed,
};
#[cfg(feature = "gui")]
use super::{
    ListPage, ListedObject, ObjectState, encode, list_through_store,
    listing::{collect_pages, xml_elements, xml_last_text, xml_listing_page, xml_text},
    read_listing,
};
use crate::error::{Error, Result};
use crate::sign::{self, SignMethod, SignOptions};
use bytes::Bytes;
use http::Method;
use object_store::aws::{
    AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsAuthorizer, AwsCredential,
};
use object_store::client::{HttpRequest, HttpRequestBody};
use object_store::path::Path as ObjectPath;
use object_store::signer::Signer;
use object_store::{ObjectMeta, ObjectStore, StaticCredentialProvider};
use std::borrow::Cow;
#[cfg(feature = "gui")]
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

/// Why a profile refuses a global `AWS_ENDPOINT_URL`. The SDK's SSO and STS
/// clients honour it too, so the profile's tokens would go to the storage
/// endpoint. The GUI's connections refuse it with the same text.
pub const PROFILE_ENDPOINT_REFUSED: &str = "AWS_ENDPOINT_URL also redirects the AWS profile's SSO and STS requests and \
     their tokens; set the S3 endpoint with S3_ENDPOINT or AWS_ENDPOINT_URL_S3";

/// The encryption settings behind [`S3Backend`]'s `provider_policy`. They are
/// names, because `object_store` does not export their key type.
const ENCRYPTION_KEYS: [&str; 4] = [
    "aws_server_side_encryption",
    "aws_sse_kms_key_id",
    "aws_sse_bucket_key_enabled",
    "aws_sse_customer_key_base64",
];

/// What [`S3Backend`]'s `provider_policy` found in the settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Policy {
    None,
    /// Encryption settings, which the store's own requests turn into headers.
    Encryption,
    /// `AWS_S3_EXPRESS`: a directory bucket, which needs the store's session auth.
    Express,
}

/// How requests address the bucket. `S3_ADDRESSING_STYLE` sets it; when that is
/// unset, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` decides, and path is the default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AddressingStyle {
    /// `https://<endpoint>/<bucket>/<key>`: the bucket is in the path.
    Path,
    /// `https://<bucket>.<endpoint>/<key>`: the bucket is in the host.
    Virtual,
}

impl AddressingStyle {
    /// Parses `path` or `virtual`, ignoring case.
    fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "path" => Some(Self::Path),
            "virtual" => Some(Self::Virtual),
            _ => None,
        }
    }

    const fn is_virtual(self) -> bool {
        matches!(self, Self::Virtual)
    }
}

/// The URLs a store targets, resolved once in [`S3Backend::with_shared`].
struct Urls {
    /// The endpoint path-style requests target: the configured custom endpoint
    /// without a trailing `/`, else the regional AWS one. The AWS default
    /// endpoint is always https, whatever `S3_ALLOW_HTTP` says: that setting is
    /// for custom endpoints. A custom endpoint is used as configured (an
    /// `http://` endpoint enables plain HTTP for the store, see
    /// [`S3Backend::with_shared`]).
    endpoint: Box<str>,
    /// Whether `endpoint` is a configured custom endpoint rather than AWS.
    custom: bool,
    /// The URL of the bucket without a trailing `/`, as `object_store` forms
    /// it: a custom endpoint is used as is in virtual-hosted style and gets the
    /// bucket as a path otherwise; AWS gets the bucket as a subdomain in
    /// virtual-hosted style and as a path otherwise.
    bucket_url: Box<str>,
}

impl Urls {
    fn resolve(
        endpoint: Option<String>,
        addressing: AddressingStyle,
        bucket: &str,
        region: &str,
    ) -> Self {
        let custom = endpoint.is_some();
        let endpoint: Box<str> = endpoint.map_or_else(
            || format!("https://s3.{region}.amazonaws.com").into(),
            |ep| ep.trim_end_matches('/').into(),
        );
        let bucket_url = match (addressing, custom) {
            (AddressingStyle::Virtual, true) => endpoint.clone(),
            (AddressingStyle::Virtual, false) => {
                format!("https://{bucket}.s3.{region}.amazonaws.com").into()
            }
            (AddressingStyle::Path, _) => format!("{endpoint}/{bucket}").into(),
        };
        Self {
            endpoint,
            custom,
            bucket_url,
        }
    }
}

/// S3 backend. Retains the concrete [`AmazonS3`] store so credentials can be
/// read for header-bound signing and `CreateBucket`, alongside the type-erased
/// store used for generic object operations.
pub struct S3Backend {
    store: Arc<dyn ObjectStore>,
    inner: Arc<AmazonS3>,
    /// When set, requests are sent unsigned (anonymous) and the credential
    /// provider is never consulted. This is what keeps a non-AWS store from
    /// reaching for IMDS (`http://169.254.169.254`); see [`S3Backend::with_shared`].
    skip_signature: bool,
    bucket: String,
    /// The region, resolved once: it signs object and bucket requests alike.
    region: String,
    /// The registry's learned bucket regions: a redirect's answer is recorded
    /// here, see [`Self::wrong_region`].
    #[cfg(feature = "gui")]
    regions: Arc<super::BucketRegions>,
    /// The endpoint and bucket URL, resolved once.
    urls: Urls,
    /// How the bucket is addressed, for object and bucket requests alike.
    addressing: AddressingStyle,
    /// The client of the bucket calls, with the store's transport settings.
    http: BucketClient,
    /// `AWS_REQUEST_PAYER`: pre-signed URLs carry `x-amz-request-payer`.
    request_payer: bool,
    /// A setting that the store's own requests turn into encryption headers
    /// (`AWS_SERVER_SIDE_ENCRYPTION` and its key settings), or `AWS_S3_EXPRESS`:
    /// the hand-built copy request does not carry them, so such a store streams.
    provider_policy: Policy,
}

impl S3Backend {
    /// Build the S3 store from the environment, with the HTTP clients and
    /// credential provider of `shared`, mirroring the configuration the
    /// rest of the client reads (`S3_REGION`, `S3_ACCESS_KEY_ID`,
    /// `S3_SECRET_ACCESS_KEY`, `S3_ALLOW_HTTP`) on top of
    /// [`AmazonS3Builder::from_env`].
    ///
    /// Most settings are left to `object_store`'s own env handling (region,
    /// `AWS_ENDPOINT_URL_S3`, path-style addressing). The one behaviour it gets
    /// wrong for S3-compatible stores is the *credential* fallback: with no
    /// credentials configured it defaults to the EC2 instance-metadata provider
    /// (`http://169.254.169.254`), which against a non-AWS endpoint merely hangs.
    /// So when a custom endpoint is configured and no credential source is
    /// present, signing is skipped (anonymous access) rather than falling back
    /// to IMDS. An explicit `AWS_SKIP_SIGNATURE` (the variable `object_store`
    /// itself honours) overrides this either way.
    ///
    /// With a `profile`, credentials come from that AWS profile only (SSO and
    /// assumed roles and `credential_process` helpers included), whatever static
    /// keys the environment holds; `AWS_PROFILE` is never read. The profile is
    /// resolved lazily on the first signed request and never falls back to
    /// IMDS. The region is `S3_REGION`, then `AWS_REGION` / `AWS_DEFAULT_REGION`,
    /// then the profile's `region`, else `us-east-1`. The profile's S3
    /// `endpoint_url` (the `services` entry, else the global one) comes after
    /// the endpoint variables, unless `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` or
    /// the profile's `ignore_configured_endpoint_urls` is true. A global
    /// `AWS_ENDPOINT_URL` is refused with a profile, because the SDK would send
    /// the profile's SSO and STS tokens there.
    ///
    /// # Errors
    ///
    /// Returns an error if the bucket (URL host) is missing, a profile is
    /// combined with `AWS_ENDPOINT_URL`, the profile's files cannot be read, or
    /// the store fails to build.
    pub fn with_shared(
        host: Option<&str>,
        vars: &Vars,
        profile: Option<&AwsProfile>,
        shared: &Shared,
    ) -> Result<Self> {
        let s3_allow_http = vars.get("S3_ALLOW_HTTP").unwrap_or_else(|| "false".into());
        let bucket = host.ok_or_else(|| Error::InvalidInput("Missing bucket in S3 URL".into()))?;
        let addressing_override = Self::addressing_override(vars)?;
        // One boolean decides both this check and whether the profile signs. An
        // explicit profile is the only credential source.
        let uses_profile = profile.is_some();
        if uses_profile && vars.get("AWS_ENDPOINT_URL").is_some_and(|v| !v.is_empty()) {
            return Err(Error::InvalidInput(PROFILE_ENDPOINT_REFUSED.into()));
        }
        let mut builder = configured(vars).with_bucket_name(bucket);

        // The profile files are read once, and only when a setting is missing
        // from the variables: the region or the endpoint.
        let variable_region = Self::variable_region(vars);
        let variable_endpoint = Self::configured_endpoint(vars);
        let settings = match profile {
            Some(profile) if variable_region.is_none() || variable_endpoint.is_none() => {
                Some(profile.settings()?)
            }
            _ => None,
        };
        // A region that S3 itself reported for this bucket beats the guess.
        let region = shared
            .regions
            .get(bucket)
            .or(variable_region)
            .or_else(|| settings.and_then(|s| s.region.clone()))
            .unwrap_or_else(|| "us-east-1".into());
        builder = builder.with_region(&region);

        // Honour the crate's own `S3_ENDPOINT` alongside the `AWS_*` names, then
        // the profile's S3 endpoint. `object_store` prefers the `S3Endpoint` key
        // over every generic endpoint key, so the store and the bucket requests
        // use one server.
        let endpoint = variable_endpoint.or_else(|| settings.and_then(|s| s.s3_endpoint.clone()));
        if let Some(ep) = endpoint.as_deref() {
            builder = builder.with_config(AmazonS3ConfigKey::S3Endpoint, ep);
        }
        // The store reads the same setting for object calls, so writing the
        // resolved style back keeps bucket and object requests in agreement.
        let addressing = addressing_override.unwrap_or_else(|| {
            if flag(builder.get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest)) {
                AddressingStyle::Virtual
            } else {
                AddressingStyle::Path
            }
        });
        builder = builder.with_config(
            AmazonS3ConfigKey::VirtualHostedStyleRequest,
            addressing.is_virtual().to_string(),
        );

        builder = Self::with_s3_keys(vars, builder);

        if let Some(profile) = profile {
            // The registry's one provider: every bucket shares its cache.
            builder = builder.with_credentials(profile.credentials());
        }

        if s3_allow_http == "true"
            || endpoint
                .as_deref()
                .is_some_and(|ep| super::has_scheme(ep, "http"))
        {
            builder = builder.with_allow_http(true);
        }

        let skip_signature = Self::explicit_skip_signature(vars)
            .unwrap_or_else(|| endpoint.is_some() && !Self::has_credentials(vars, uses_profile));
        if skip_signature {
            builder = builder.with_skip_signature(true);
        }
        // The registry's one provider for the other sources (static keys, web
        // identity, container credentials, IMDS), except for a profile, which
        // has its own, and for a store that skips signing, whose provider must
        // never be called.
        let share = !uses_profile && !skip_signature;
        if share && let Some(credentials) = shared.aws.get() {
            builder = builder.with_credentials(Arc::clone(credentials));
        }

        let request_payer = flag(builder.get_config_value(&AmazonS3ConfigKey::RequestPayer));
        let provider_policy = Self::provider_policy(&builder);
        let client_key = |k| builder.get_config_value(&AmazonS3ConfigKey::Client(k));
        let http = BucketClient::new(Transport::read(client_key, vars), &shared.clients);
        let inner = Arc::new(builder.with_http_connector(shared.connector()).build()?);
        if share {
            // A racing store loses; both hold equivalent providers.
            let _ = shared.aws.set(Arc::clone(inner.credentials()));
        }
        Ok(Self {
            store: Arc::clone(&inner) as Arc<dyn ObjectStore>,
            inner,
            skip_signature,
            bucket: bucket.to_string(),
            urls: Urls::resolve(endpoint, addressing, bucket, &region),
            region,
            #[cfg(feature = "gui")]
            regions: Arc::clone(&shared.regions),
            addressing,
            http,
            request_payer,
            provider_policy,
        })
    }

    /// The region this backend signs with.
    #[cfg(feature = "gui")]
    pub fn region(&self) -> &str {
        &self.region
    }

    /// If `response` says that the bucket lives in another region (status 301,
    /// or 400 for `AuthorizationHeaderMalformed`, with an `x-amz-bucket-region`
    /// header that is a valid region and not the one used), records that region
    /// for the bucket and returns the error to report.
    #[cfg(feature = "gui")]
    fn wrong_region(&self, response: &reqwest::Response) -> Option<Error> {
        if !matches!(response.status().as_u16(), 301 | 400) {
            return None;
        }
        let region = response
            .headers()
            .get("x-amz-bucket-region")?
            .to_str()
            .ok()?;
        let valid = (1..=32).contains(&region.len())
            && region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !valid || region == self.region {
            return None;
        }
        self.regions.learn(&self.bucket, region);
        Some(Error::Generic(format!(
            "S3 bucket `{}` is in region `{region}`, not `{}`",
            self.bucket, self.region
        )))
    }

    /// The setting behind `provider_policy` that `builder` holds, if any.
    fn provider_policy(builder: &AmazonS3Builder) -> Policy {
        if flag(builder.get_config_value(&AmazonS3ConfigKey::S3Express)) {
            Policy::Express
        } else if ENCRYPTION_KEYS.iter().any(|name| {
            name.parse::<AmazonS3ConfigKey>()
                .ok()
                .and_then(|key| builder.get_config_value(&key))
                .is_some()
        }) {
            Policy::Encryption
        } else {
            Policy::None
        }
    }

    /// As [`Self::with_shared`], with providers and clients of its own.
    #[cfg(test)]
    pub fn new(host: Option<&str>, vars: &Vars, profile: Option<&AwsProfile>) -> Result<Self> {
        Self::with_shared(host, vars, profile, &Shared::default())
    }

    /// Applies `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` to `builder`.
    ///
    /// `S3_*` keys are long-lived, so they never carry a session token:
    /// `AWS_SESSION_TOKEN` belongs to the ambient `AWS_*` identity. The builder
    /// cannot unset a token, which is why the credential is explicit. Its
    /// secret is `S3_SECRET_ACCESS_KEY`, else the builder's own; with neither,
    /// the builder reports the missing secret when it builds.
    fn with_s3_keys(vars: &Vars, mut builder: AmazonS3Builder) -> AmazonS3Builder {
        if let Some(access_key_id) = vars.get("S3_ACCESS_KEY_ID") {
            let secret_key = vars
                .get("S3_SECRET_ACCESS_KEY")
                .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::SecretAccessKey));
            if let Some(secret_key) = secret_key {
                builder = builder.with_credentials(Arc::new(StaticCredentialProvider::new(
                    AwsCredential {
                        key_id: access_key_id.clone(),
                        secret_key,
                        token: None,
                    },
                )));
            }
            builder = builder.with_access_key_id(access_key_id);
        }
        if let Some(secret_access_key) = vars.get("S3_SECRET_ACCESS_KEY") {
            builder = builder.with_secret_access_key(secret_access_key);
        }
        builder
    }

    /// The addressing style `S3_ADDRESSING_STYLE` names, if it is set. Empty is
    /// unset. Any other value is an error, so a typo cannot silently fall back
    /// to the default.
    fn addressing_override(vars: &Vars) -> Result<Option<AddressingStyle>> {
        let Some(value) = vars.get("S3_ADDRESSING_STYLE").filter(|v| !v.is_empty()) else {
            return Ok(None);
        };
        AddressingStyle::parse(&value).map(Some).ok_or_else(|| {
            Error::InvalidInput(format!(
                "S3_ADDRESSING_STYLE must be \"path\" or \"virtual\", not \"{value}\""
            ))
        })
    }

    /// The S3 endpoint explicitly configured in the variables: the crate's
    /// own `S3_ENDPOINT`, then `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT` and
    /// `AWS_ENDPOINT_URL`; empty values are ignored. `None` means "no custom
    /// endpoint" — i.e. real AWS, where the IMDS credential fallback is valid.
    fn configured_endpoint(vars: &Vars) -> Option<String> {
        [
            "S3_ENDPOINT",
            "AWS_ENDPOINT_URL_S3",
            "AWS_ENDPOINT",
            "AWS_ENDPOINT_URL",
        ]
        .into_iter()
        .find_map(|key| vars.get(key).filter(|v| !v.is_empty()))
    }

    /// The region a variable names: `S3_REGION`, `AWS_REGION`, then
    /// `AWS_DEFAULT_REGION`; empty values are ignored.
    fn variable_region(vars: &Vars) -> Option<String> {
        vars.get("S3_REGION")
            .filter(|v| !v.is_empty())
            .or_else(|| aws_profile::env_region(vars))
    }

    /// Whether the environment provides any credential source other than the
    /// instance-metadata (IMDS) fallback: a named profile, static keys (either
    /// `S3_*` or `AWS_*`), web identity (IRSA) or container credentials. It
    /// mirrors `object_store` 0.14's provider order, which uses web identity
    /// only with `AWS_ROLE_ARN` and pod identity only with
    /// `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`; any other combination ends at
    /// IMDS. When none of these is set against a guest endpoint, IMDS is the
    /// only thing left for `object_store` to try — which is exactly what we
    /// want to avoid.
    fn has_credentials(vars: &Vars, uses_profile: bool) -> bool {
        let set = |key: &str| vars.get(key).is_some_and(|v| !v.is_empty());
        uses_profile
            || set("S3_ACCESS_KEY_ID")
            || set("AWS_ACCESS_KEY_ID")
            || (set("AWS_WEB_IDENTITY_TOKEN_FILE") && set("AWS_ROLE_ARN"))
            || set("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
            || (set("AWS_CONTAINER_CREDENTIALS_FULL_URI")
                && set("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"))
    }

    /// An explicit signing override from `AWS_SKIP_SIGNATURE` — the same
    /// variable `object_store` reads for the object data path — so our
    /// bucket-management and pre-signing paths stay in lockstep with the built
    /// store. `None` means the variable is unset (decide automatically); an
    /// unrecognised value is also `None` here and surfaces as a build error from
    /// `object_store` itself. Parsing mirrors `object_store`'s boolean grammar.
    fn explicit_skip_signature(vars: &Vars) -> Option<bool> {
        parse_bool(&vars.get("AWS_SKIP_SIGNATURE")?)
    }

    /// The signing credential, or `None` when signing is skipped.
    ///
    /// When `skip_signature` is set this returns `None` *without* consulting the
    /// credential provider. That matters because [`AmazonS3::credentials`] hands
    /// back the raw provider (the IMDS provider for an unconfigured store), so
    /// calling `get_credential` on it directly — as the bucket-management and
    /// pre-signing paths do — would defeat `skip_signature` and hit
    /// `http://169.254.169.254` even when object reads/writes do not.
    async fn credential(&self) -> Result<Option<Arc<AwsCredential>>> {
        if self.skip_signature {
            return Ok(None);
        }
        Ok(Some(self.inner.credentials().get_credential().await?))
    }

    /// The endpoint path-style requests target, see [`Urls`].
    #[cfg(any(test, feature = "gui"))]
    fn endpoint(&self) -> &str {
        &self.urls.endpoint
    }

    /// A bucket-level request (`/<bucket>`) carrying `body`, `SigV4`-signed
    /// unless signing is skipped. The credential comes from
    /// [`S3Backend::credential`], so `skip_signature` never reaches IMDS.
    async fn bucket_request(&self, method: Method, body: Bytes) -> Result<HttpRequest> {
        self.signed_request(method, &self.bucket_uri(), body, &[])
            .await
    }

    /// The URI of the bucket (`/<bucket>`) in the addressing style of the
    /// store. Path-style addressing keeps the request endpoint-agnostic, which
    /// is what `MinIO` / `SeaweedFS` expect and AWS also accepts.
    fn bucket_uri(&self) -> Cow<'_, str> {
        if self.addressing.is_virtual() {
            Cow::Owned(format!("{}/", self.urls.bucket_url))
        } else {
            Cow::Borrowed(&self.urls.bucket_url)
        }
    }

    /// The header of a requester-pays store, for object and listing calls only:
    /// bucket and account-level requests do not carry it.
    fn payer(&self) -> Option<(&'static str, &'static str)> {
        self.request_payer
            .then_some(("x-amz-request-payer", "requester"))
    }

    /// A request to `uri` carrying `body`, `SigV4`-signed unless signing is
    /// skipped, with `headers` set before signing, so that they are signed.
    async fn signed_request(
        &self,
        method: Method,
        uri: &str,
        body: Bytes,
        headers: &[(&'static str, &str)],
    ) -> Result<HttpRequest> {
        let mut builder = http::Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let mut request: HttpRequest = builder
            .body(HttpRequestBody::from(body))
            .map_err(|e| Error::Generic(format!("Failed to build S3 request: {e}")))?;

        // Reuse object_store's SigV4 implementation — no signing reimplemented.
        // When signing is skipped (anonymous store) the request is sent as-is.
        if let Some(credential) = self.credential().await? {
            AwsAuthorizer::new(credential.as_ref(), "s3", &self.region)
                .try_authorize(&mut request, None)
                .map_err(|e| Error::Generic(format!("Failed to sign S3 request: {e}")))?;
        }
        Ok(request)
    }

    /// `ListBuckets` (`GET /` on the endpoint): the names of all buckets of the
    /// account, sorted, following the continuation token.
    #[cfg(feature = "gui")]
    pub async fn list_buckets(&self) -> Result<Vec<String>> {
        collect_pages(|token| async move {
            let mut uri = format!("{}/", self.endpoint());
            if let Some(token) = token {
                let _ = write!(uri, "?continuation-token={}", encode(&token));
            }
            let request = self
                .signed_request(Method::GET, &uri, Bytes::new(), &[])
                .await?;
            xml_listing_page(
                self.http.get()?,
                request,
                "S3 ListBuckets",
                "ContinuationToken",
            )
            .await
        })
        .await
    }

    /// `source` as the backend a `CopyObject` into this bucket may read from,
    /// or `None` when it must stream. Both sides must sign, with the very same
    /// credential provider, and reach the same endpoint and region in the same
    /// addressing style. Requester-pays buckets stream, so do stores with provider-side
    /// encryption settings or S3 Express (see `provider_policy`), and so does a custom
    /// endpoint in virtual-hosted style, where the endpoint names one bucket.
    fn copy_source<'a>(&self, source: &'a dyn Backend) -> Option<&'a Self> {
        let other = (source as &dyn std::any::Any).downcast_ref::<Self>()?;
        let usable = !self.skip_signature
            && !other.skip_signature
            && !self.request_payer
            && !other.request_payer
            && self.provider_policy == Policy::None
            && other.provider_policy == Policy::None
            && self.region == other.region
            && self.urls.endpoint == other.urls.endpoint
            && self.urls.custom == other.urls.custom
            && self.addressing == other.addressing
            && !(self.addressing.is_virtual() && self.urls.custom)
            && Arc::ptr_eq(self.inner.credentials(), other.inner.credentials());
        usable.then_some(other)
    }

    /// The URI of the object `path` in this bucket, in the addressing style of
    /// the store. The key is encoded as `object_store` encodes it.
    fn object_uri(&self, path: &ObjectPath) -> String {
        // The spare room is for a few percent-encoded characters.
        let mut uri =
            String::with_capacity(self.urls.bucket_url.len() + 1 + path.as_ref().len() + 8);
        uri.push_str(&self.urls.bucket_url);
        uri.push('/');
        uri.extend(percent_encoding::utf8_percent_encode(path.as_ref(), KEY));
        uri
    }
}

/// The TLS settings `vars` give an S3 store: the endpoint [`S3Backend::with_shared`]
/// picks from the variables, and the builder's certificate setting. An endpoint
/// that only an AWS profile names is not read here (that takes file I/O).
#[cfg(feature = "gui")]
pub(super) fn tls(vars: &Vars) -> super::Tls {
    let builder = configured(vars);
    super::Tls {
        https: !S3Backend::configured_endpoint(vars)
            .is_some_and(|ep| super::listing::is_plain(&ep)),
        allow_invalid_certificates: flag(builder.get_config_value(&AmazonS3ConfigKey::Client(
            object_store::ClientConfigKey::AllowInvalidCertificates,
        ))),
    }
}

/// The builder with `vars` and the crate's defaults applied; the bucket is the
/// caller's to set.
fn configured(vars: &Vars) -> AmazonS3Builder {
    let start = if vars.is_env() {
        AmazonS3Builder::from_env()
    } else {
        AmazonS3Builder::new()
    };
    vars.entries("AWS_", AmazonS3ConfigKey::Client)
        .fold(start, |b, (k, v)| b.with_config(k, v))
}

/// Everything but unreserved characters and `/` is percent-encoded in the key
/// of an object in a URI path, as `object_store` does for its own requests.
const KEY: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'/');

/// The key of `path` as a URI path, see [`KEY`].
fn encode_key(path: &ObjectPath) -> String {
    percent_encoding::utf8_percent_encode(path.as_ref(), KEY).to_string()
}

/// Whether `text`, the start of a `200` answer, is a `CopyObjectResult`
/// document. Only that counts as a copy that happened.
fn is_copy_result(text: &str) -> bool {
    let mut rest = text.trim_start_matches(|c: char| c == '\u{feff}' || c.is_whitespace());
    if rest.starts_with("<?xml")
        && let Some(end) = rest.find("?>")
    {
        rest = rest[end + 2..].trim_start();
    }
    rest.strip_prefix("<CopyObjectResult")
        .and_then(|after| after.chars().next())
        .is_some_and(|c| c == '>' || c == '/' || c.is_whitespace())
}

/// The inner text of the first `<Code>` element of an S3 error document, if
/// any. Redaction keeps it.
fn s3_error_code(text: &str) -> Option<&str> {
    text.split_once("<Code>")?
        .1
        .split_once("</Code>")
        .map(|(code, _)| code)
}

/// What `CopyObject` answered, as the caller of [`Backend::copy_from`] sees it,
/// when it is not a copy that happened (`text` is redacted and escaped).
/// S3 may answer `200` and put an `<Error>` document in the body, after white
/// space that keeps a long request alive, so the body decides, not only the
/// status: a `2xx` is a copy only if the body is a `CopyObjectResult`, see
/// [`is_copy_result`]. Any other body, an empty one included, is an error. `501` and `NotImplemented` (some
/// S3-compatible servers) mean the server cannot copy, and the caller streams.
fn copy_outcome(status: reqwest::StatusCode, text: &str) -> Result<bool> {
    let code = s3_error_code(text);
    if status.as_u16() == 501 || code == Some("NotImplemented") {
        return Ok(false);
    }
    if status.as_u16() == 412 || code == Some("PreconditionFailed") {
        return Err(Error::SourceChanged { url: String::new() });
    }
    if status.is_success() {
        return Err(Error::Generic(format!(
            "S3 CopyObject did not report a copy (HTTP {status}): {text}"
        )));
    }
    Err(create_failed("S3 CopyObject", status, text))
}

/// The state of an object of storage class `class`, given its `RestoreStatus`
/// block (`None` when the listing has none). Only `GLACIER` and `DEEP_ARCHIVE`
/// are offline; every other class is readable.
#[cfg(feature = "gui")]
fn object_state(class: Option<&str>, restore: Option<&str>) -> ObjectState {
    if !matches!(class, Some("GLACIER" | "DEEP_ARCHIVE")) {
        return ObjectState::Online;
    }
    match restore.and_then(|r| xml_last_text(r, "IsRestoreInProgress")) {
        Some(running) if running == "true" => ObjectState::Restoring,
        Some(_) => ObjectState::Online,
        None => ObjectState::Archived,
    }
}

#[async_trait::async_trait]
impl Backend for S3Backend {
    #[cfg(feature = "gui")]
    fn paginated(&self) -> Option<&dyn object_store::list::PaginatedListStore> {
        Some(self.inner.as_ref())
    }

    /// `ListObjectsV2` with `RestoreStatus`, so that `GLACIER` and
    /// `DEEP_ARCHIVE` objects show as archived, restoring or restored. An
    /// S3 Express bucket lists through the store, which has its session auth.
    #[cfg(feature = "gui")]
    async fn list_page(
        &self,
        dir: &ObjectPath,
        max: usize,
        token: Option<String>,
    ) -> Result<ListPage> {
        if self.provider_policy == Policy::Express {
            return list_through_store(self, dir, max, token).await;
        }
        let mut uri = format!("{}?list-type=2&delimiter=%2F", self.bucket_uri());
        if !dir.as_ref().is_empty() {
            let _ = write!(uri, "&prefix={}", encode(&format!("{dir}/")));
        }
        let _ = write!(uri, "&max-keys={max}");
        if let Some(token) = token {
            let _ = write!(uri, "&continuation-token={}", encode(&token));
        }
        let attrs = ("x-amz-optional-object-attributes", "RestoreStatus");
        let with_payer;
        let headers: &[_] = match self.payer() {
            Some(payer) => {
                with_payer = [attrs, payer];
                &with_payer
            }
            None => &[attrs],
        };
        let response = self
            .http
            .send_retrying(|| self.signed_request(Method::GET, &uri, Bytes::new(), headers))
            .await?;
        if let Some(err) = self.wrong_region(&response) {
            return Err(err);
        }
        let body = read_listing(response, "S3 listing").await?;
        let xml = String::from_utf8_lossy(&body);
        let bad = |what: &str, v: &str| Error::Generic(format!("S3 listing: bad {what} {v:?}"));
        let mut objects = Vec::new();
        for block in xml_elements(&xml, "Contents") {
            let text = |tag| xml_text(block, tag);
            let (Some(key), Some(size), Some(modified)) =
                (text("Key"), text("Size"), text("LastModified"))
            else {
                continue;
            };
            let class = text("StorageClass").map(Cow::into_owned);
            let restore = xml_elements(block, "RestoreStatus").next();
            objects.push(ListedObject {
                location: ObjectPath::parse(&key).map_err(object_store::Error::from)?,
                size: size.parse().map_err(|_| bad("Size", &size))?,
                modified: chrono::DateTime::parse_from_rfc3339(&modified)
                    .map_err(|_| bad("LastModified", &modified))?
                    .to_utc(),
                state: object_state(class.as_deref(), restore),
                class,
            });
        }
        let prefixes = xml_elements(&xml, "CommonPrefixes")
            .filter_map(|block| xml_last_text(block, "Prefix"))
            .map(|p| ObjectPath::parse(p).map_err(object_store::Error::from))
            .collect::<std::result::Result<_, _>>()?;
        let truncated = xml_last_text(&xml, "IsTruncated").as_deref() == Some("true");
        let next = xml_last_text(&xml, "NextContinuationToken")
            .filter(|t| truncated && !t.is_empty())
            .map(Cow::into_owned);
        Ok(ListPage {
            prefixes,
            objects,
            next,
            ..ListPage::default()
        })
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    #[cfg(test)]
    fn s3_signing(&self) -> Option<(*const (), String)> {
        Some((
            Arc::as_ptr(self.inner.credentials()).cast(),
            self.region.clone(),
        ))
    }

    fn scheme(&self) -> &'static str {
        "s3"
    }

    fn copies_from(&self, src: &dyn Backend) -> bool {
        self.copy_source(src).is_some()
    }

    /// A signed `CopyObject`: `PUT` of the destination key with
    /// `x-amz-copy-source: /<bucket>/<key>`, and `x-amz-copy-source-if-match`
    /// with the source's e-tag when `known` has one. The source's metadata is
    /// copied (the default `MetadataDirective`); no storage class is sent, as
    /// a streamed copy keeps none either. See [`S3Backend::copy_source`] for
    /// when this runs; a source over 5 GiB never gets here (the caller
    /// streams it). A `501` answer means the server has no `CopyObject`, and
    /// the caller streams. A `200` whose body is an `<Error>` document is a
    /// failure, and `412` is [`Error::SourceChanged`].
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
        let copy_source = format!("/{}/{}", source.bucket, encode_key(src_path));
        // An e-tag that is no header value cannot be matched: stream. Without
        // one the copy is not conditional.
        let etag = match known.and_then(|meta| meta.e_tag.as_deref()) {
            Some(etag) if http::HeaderValue::from_str(etag).is_err() => return Ok(false),
            etag => etag,
        };
        let with_etag;
        let headers: &[_] = match etag {
            Some(etag) => {
                with_etag = [
                    ("x-amz-copy-source", copy_source.as_str()),
                    ("x-amz-copy-source-if-match", etag),
                ];
                &with_etag
            }
            None => &[("x-amz-copy-source", copy_source.as_str())],
        };
        let dst = self.object_uri(dst_path);
        let response = self
            .http
            .send_retrying(|| self.signed_request(Method::PUT, &dst, Bytes::new(), headers))
            .await?;
        let status = response.status();
        let text = if status.is_success() {
            let text = read_document(response).await?;
            if is_copy_result(&text) {
                return Ok(true);
            }
            crate::text::escape(&redact_error_body(&text), ERROR_TEXT_LIMIT).into_owned()
        } else {
            error_body(response).await
        };
        copy_outcome(status, &text)
    }

    /// A signed `DELETE` of the object with `If-Match: <e-tag>`, the e-tag in
    /// `read`, signed with the other headers (unsigned when the store skips
    /// signing). The server rejects it when the object changed: `412`, or `409`
    /// when a concurrent write or delete won, is [`Error::SourceChanged`], and
    /// `404` is success. Without an e-tag, with one that is no header value, or
    /// on a `501` or `NotImplemented` answer (a server without conditional
    /// deletes) this returns `false`, so that
    /// [`delete_if_unchanged`](super::delete_if_unchanged) falls back to the plain
    /// delete of the store, as it does for an S3 Express store, which has
    /// session auth only through the store. A
    /// requester-pays store sends `x-amz-request-payer: requester`. Transient
    /// failures are retried, see [`send_with_retry`](super::send_with_retry).
    async fn try_delete_if_unchanged(&self, path: &ObjectPath, read: &ObjectMeta) -> Result<bool> {
        if self.provider_policy == Policy::Express {
            return Ok(false);
        }
        let Some(etag) = read
            .e_tag
            .as_deref()
            .filter(|etag| http::HeaderValue::from_str(etag).is_ok())
        else {
            return Ok(false);
        };
        let uri = self.object_uri(path);
        let with_payer;
        let headers: &[_] = match self.payer() {
            Some(payer) => {
                with_payer = [("if-match", etag), payer];
                &with_payer
            }
            None => &[("if-match", etag)],
        };
        let response = self
            .http
            .send_retrying(|| self.signed_request(Method::DELETE, &uri, Bytes::new(), headers))
            .await?;
        let status = response.status();
        let text = if status.is_success() || status.as_u16() == 404 {
            String::new()
        } else {
            error_body(response).await
        };
        let code = s3_error_code(&text);
        conditional_delete_outcome(
            "S3 DeleteObject",
            status,
            matches!(status.as_u16(), 409 | 412) || code == Some("PreconditionFailed"),
            code == Some("NotImplemented"),
            &text,
        )
    }

    /// Issues an S3 `CreateBucket` request, signed with `object_store`'s
    /// [`AwsAuthorizer`] (`SigV4`). A `LocationConstraint` body is sent for every
    /// region except `us-east-1`, per the S3 API. Succeeds for a `2xx` response
    /// and for a `409` whose error document carries `BucketAlreadyOwnedByYou`
    /// (the bucket is already ours, so the call is idempotent). Every other
    /// response is an error, including `BucketAlreadyExists`: another account
    /// owns that global name.
    async fn create_bucket(&self, _path: &ObjectPath) -> Result<()> {
        let region = &self.region;
        let body = if region == "us-east-1" {
            Bytes::new()
        } else {
            Bytes::from(format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <LocationConstraint>{region}</LocationConstraint>\
                 </CreateBucketConfiguration>"
            ))
        };

        let request = self.bucket_request(Method::PUT, body).await?;
        let response = send_signed(self.http.get()?, request).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }

        let text = error_body(response).await;
        let code = s3_error_code(&text);
        if status.as_u16() == 409 && code == Some("BucketAlreadyOwnedByYou") {
            return Ok(());
        }
        if code == Some("BucketAlreadyExists") {
            return Err(Error::Generic(format!(
                "S3 bucket `{}` already exists and belongs to another account, \
                 or these credentials cannot use it (BucketAlreadyExists)",
                self.bucket
            )));
        }
        Err(create_failed("S3 CreateBucket", status, &text))
    }

    /// Issues an S3 `HeadBucket` request (`HEAD /<bucket>`), signed with
    /// `object_store`'s [`AwsAuthorizer`] (`SigV4`). This is a metadata-only
    /// probe that avoids the `ListBucket` payload: HTTP `200` means the bucket
    /// exists and `404` that it does not. A `403` (also the answer to a wrong
    /// key or signature) or `401` is an error: existence is unknown.
    async fn bucket_exists(&self, _path: &ObjectPath) -> Result<bool> {
        let request = self.bucket_request(Method::HEAD, Bytes::new()).await?;
        let response = send_signed(self.http.get()?, request).await?;
        bucket_exists_from_response(response, "S3").await
    }

    /// Host-only signing via the object store's signer, re-signed with the bound
    /// `Content-Length` / `Content-Type` headers when `options` requests them.
    async fn pre_signed_urls(
        &self,
        paths: &[ObjectPath],
        method: SignMethod,
        expires_in: Duration,
        options: &SignOptions,
    ) -> Result<Vec<String>> {
        // `object_store`'s signer reads the raw credential provider, so under
        // `skip_signature` it would hit IMDS. Pre-signing is meaningless without
        // credentials anyway, so fail clearly instead. This must stay the first
        // statement, and this override never falls through to the default.
        if self.skip_signature {
            return Err(Error::Generic(
                "Cannot pre-sign S3 URLs without credentials (this store runs unsigned)".into(),
            ));
        }

        // The bound header values are signed, so they must be valid header values.
        if let Some(ty) = &options.content_type
            && http::HeaderValue::from_str(ty).is_err()
        {
            return Err(Error::InvalidInput(
                "content_type is not a valid HTTP header value".into(),
            ));
        }

        let http_method = method.into_http();
        let bases = self
            .inner
            .signed_urls(http_method.clone(), paths, expires_in)
            .await?;

        if options.is_empty() {
            return Ok(bases.into_iter().map(Into::into).collect());
        }

        // Resolve credentials once, then re-sign each URL with the bound headers.
        let credential = self.inner.credentials().get_credential().await?;
        let region = &self.region;
        bases
            .into_iter()
            .map(|mut base| {
                // Drop the host-only query produced by the object store's signer;
                // we generate our own SigV4 query over the bound headers.
                base.set_query(None);
                // The signer added this parameter, and it must be signed too.
                if self.request_payer {
                    base.query_pairs_mut()
                        .append_pair("x-amz-request-payer", "requester");
                }
                sign::presign_s3(
                    &base,
                    &http_method,
                    expires_in,
                    &credential,
                    region,
                    options,
                )
                .map(Into::into)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
