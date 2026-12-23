use super::super::aws_profile;
use super::super::{AwsProfile, BucketClient, Shared, Transport, Vars, flag, parse_bool};
use super::{
    AddressingStyle, ENCRYPTION_KEYS, Error, ObjectStore, PROFILE_ENDPOINT_REFUSED, Policy, Result,
    S3Backend, Urls,
};
use object_store::StaticCredentialProvider;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredential};
use std::sync::Arc;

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
                .is_some_and(|ep| super::super::has_scheme(ep, "http"))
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

        let dualstack = flag(builder.get_config_value(&AmazonS3ConfigKey::UseDualstackEndpoint));
        let request_payer = flag(builder.get_config_value(&AmazonS3ConfigKey::RequestPayer));
        let provider_policy = Self::provider_policy(&builder);
        let client_key = |k| builder.get_config_value(&AmazonS3ConfigKey::Client(k));
        let http = BucketClient::new(Transport::read(client_key, vars), &shared.clients);
        let inner = Arc::new(
            builder
                .with_retry(shared.retry.clone())
                .with_http_connector(shared.connector())
                .build()?,
        );
        if share {
            // A racing store loses; both hold equivalent providers.
            let _ = shared.aws.set(Arc::clone(inner.credentials()));
        }
        Ok(Self {
            store: Arc::clone(&inner) as Arc<dyn ObjectStore>,
            inner,
            skip_signature,
            bucket: bucket.to_string(),
            urls: Urls::resolve(endpoint, addressing, bucket, &region, dualstack),
            region,
            #[cfg(feature = "gui")]
            regions: Arc::clone(&shared.regions),
            addressing,
            http,
            request_payer,
            provider_policy,
        })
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
}

/// The TLS settings `vars` give an S3 store: the endpoint [`S3Backend::with_shared`]
/// picks from the variables, and the builder's certificate setting. An endpoint
/// that only an AWS profile names is not read here (that takes file I/O).
#[cfg(feature = "gui")]
pub fn tls(vars: &Vars) -> super::super::Tls {
    let builder = configured(vars);
    super::super::Tls {
        https: !S3Backend::configured_endpoint(vars)
            .is_some_and(|ep| super::super::listing::is_plain(&ep)),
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
