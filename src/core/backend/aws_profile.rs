//! Credentials from a named AWS profile (static keys, SSO, assumed roles, ...).
//!
//! The profile is resolved by the AWS SDK's `ProfileFileCredentialsProvider`,
//! which supports `sso_*` keys and `sso-session` sections. It reads the shared
//! config and credentials files only: there is no environment chain, and no
//! implicit fallback to instance metadata (IMDS) or any other source, so a
//! profile that is missing or cannot be resolved is an error rather than a
//! silent switch to another identity. A `credential_source` set in the profile
//! itself (`Ec2InstanceMetadata`, `EcsContainer`, `Environment`) is honoured,
//! because it is explicit user configuration.
//!
//! The files are the SDK defaults (`AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`,
//! `~/.aws`) for [`Vars::Env`]; an injected [`Vars::Map`] reads only the files it
//! names (see [`files`]), never the real home directory.
//!
//! Role and web-identity profiles call STS, which needs a region: the
//! environment's `AWS_REGION`, else the profile's `region`, else `us-east-1`.
//! Configuration errors show their cause; every other failure shows a fixed
//! text, because a `credential_process` helper's stderr or a response body can
//! carry secrets. A failed lookup drops the SDK provider, so the next call
//! re-reads the profile files and reports the real reason. While the cached
//! credential has at least a minute left, a slow or failed refresh is not an
//! error: the cached credential is served and the refresh is retried after 30
//! seconds.

use super::{Vars, flag, parse_bool};
use crate::error::{Error, Result};
use async_trait::async_trait;
use aws_config::Region;
use aws_config::profile::{Profile, ProfileFileCredentialsProvider, ProfileSet};
use aws_config::provider_config::ProviderConfig;
use aws_credential_types::provider::ProvideCredentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_runtime::env_config::property::PropertiesKey;
use aws_types::os_shim_internal::{Env, Fs};
use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared};
use object_store::aws::AwsCredential;
use object_store::{CredentialProvider, Error as StoreError};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::time::Instant;
use tracing::instrument::WithSubscriber;
use tracing::subscriber::NoSubscriber;

/// Refresh credentials this long before they expire.
const REFRESH_MARGIN: Duration = Duration::from_mins(5);

/// A cached credential with less than this left is no longer served in place of
/// a refresh, so a pre-signed URL never starts with a few seconds to live.
const MIN_LEFT: Duration = Duration::from_mins(1);

/// How long a failed refresh is not retried while the cached credential is
/// still usable.
const RETRY_BACKOFF: Duration = Duration::from_secs(30);

/// How long a lookup that nobody finished may still be joined. A helper that
/// hangs forever then does not block a new lookup until the process restarts.
const STALE_LOOKUP: Duration = Duration::from_mins(5);

/// The longest one credential lookup may take, lock wait included. It equals
/// the registry's request budget; the SDK clients have no read timeout.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// The legacy global STS region, used when nothing names one.
const FALLBACK_STS_REGION: &str = "us-east-1";

/// The profile files `vars` selects.
///
/// [`Vars::Env`] returns the SDK defaults, so production reads the files the
/// AWS CLI reads. An injected map reads only `AWS_CONFIG_FILE` and
/// `AWS_SHARED_CREDENTIALS_FILE` from itself, and never the real `~/.aws`.
pub fn files(vars: &Vars) -> EnvConfigFiles {
    let Vars::Map { .. } = vars else {
        return EnvConfigFiles::default();
    };
    let path = |key| vars.get(key).filter(|v| !v.is_empty());
    let (config, credentials) = (path("AWS_CONFIG_FILE"), path("AWS_SHARED_CREDENTIALS_FILE"));
    files_at(
        config.as_deref().map(Path::new),
        credentials.as_deref().map(Path::new),
    )
}

/// Only the profile files at the given paths, never the real `~/.aws`. The
/// paths are used as they are, so a name that is no UTF-8 text works too.
pub fn files_at(config: Option<&Path>, credentials: Option<&Path>) -> EnvConfigFiles {
    // `build` panics on an empty set, so an empty config file is always present.
    let mut builder = EnvConfigFiles::builder()
        .include_default_config_file(false)
        .include_default_credentials_file(false)
        .with_contents(EnvConfigFileKind::Config, "");
    for (path, kind) in [
        (config, EnvConfigFileKind::Config),
        (credentials, EnvConfigFileKind::Credentials),
    ] {
        if let Some(path) = path {
            builder = builder.with_file(kind, path);
        }
    }
    builder.build()
}

/// `AWS_REGION`, then `AWS_DEFAULT_REGION`; empty values are ignored. This is
/// the AWS-only region, the one `STS` is called in.
pub fn env_region(vars: &Vars) -> Option<String> {
    ["AWS_REGION", "AWS_DEFAULT_REGION"]
        .into_iter()
        .find_map(|key| vars.get(key).filter(|v| !v.is_empty()))
}

/// A resolved credential and when it stops being usable.
#[derive(Clone)]
struct Cached {
    credential: Arc<AwsCredential>,
    expires: Option<SystemTime>,
}

impl Cached {
    fn is_fresh(&self, now: SystemTime) -> bool {
        self.expires.is_none_or(|at| now + REFRESH_MARGIN < at)
    }

    /// Whether it may stand in for a refresh that is slow or failed.
    fn is_usable(&self, now: SystemTime) -> bool {
        self.expires.is_none_or(|at| now + MIN_LEFT < at)
    }
}

/// One credential lookup that every caller can await. The error is text, so
/// the output is `Clone` and no SDK error escapes.
type Lookup = Shared<BoxFuture<'static, std::result::Result<Cached, String>>>;

/// A lookup that has started and not been finished by any caller.
struct InFlight {
    id: u64,
    started: Instant,
    lookup: Lookup,
}

impl InFlight {
    /// Waits for this lookup, with `fallback` as the answer to use if it fails.
    fn join(&self, fallback: Option<Arc<AwsCredential>>) -> Step {
        Step::Await {
            id: self.id,
            lookup: self.lookup.clone(),
            fallback,
        }
    }
}

/// What the lock guards. It is never held across an await.
#[derive(Default)]
struct State {
    /// The SDK provider, dropped after any failure.
    provider: Option<Arc<ProfileFileCredentialsProvider>>,
    /// The last good credential.
    cached: Option<Cached>,
    in_flight: Option<InFlight>,
    /// Ids for `in_flight`.
    started: u64,
    /// No refresh before this, while the cached credential is usable.
    retry_after: Option<Instant>,
}

/// What a caller does next.
enum Step {
    Ready(Arc<AwsCredential>),
    /// Await the lookup. `fallback` replaces its failure.
    Await {
        id: u64,
        lookup: Lookup,
        fallback: Option<Arc<AwsCredential>>,
    },
}

/// The first half of a decision, taken under the lock.
enum Plan {
    Done(Step),
    /// Start a lookup. The provider is the cached one, if any; building a new
    /// one reads the profile files, which must not happen under the lock.
    Start {
        provider: Option<Arc<ProfileFileCredentialsProvider>>,
        fallback: Option<Arc<AwsCredential>>,
    },
}

/// Test seams: replacements for what the SDK would reach over the network or
/// the process environment.
#[cfg(test)]
#[derive(Default)]
struct Hooks {
    /// The HTTP client the SDK's STS and SSO clients use.
    http_client: Option<aws_smithy_runtime_api::client::http::SharedHttpClient>,
    /// Named credential sources, registered on every (re)built provider. A
    /// source named like a built-in (`Environment`) replaces it.
    sources: Vec<(
        &'static str,
        aws_credential_types::provider::SharedCredentialsProvider,
    )>,
}

/// An [`object_store`] credential provider backed by one AWS profile.
///
/// Construction does no I/O; the SDK provider is built on the first
/// [`get_credential`](CredentialProvider::get_credential). Resolved credentials
/// are reused until shortly before they expire (SSO credentials are temporary).
pub struct ProfileCredentials {
    profile: String,
    /// `AWS_REGION` / `AWS_DEFAULT_REGION`, the first choice for STS.
    env_region: Option<String>,
    /// The profile files, see [`files`].
    files: EnvConfigFiles,
    #[cfg(test)]
    hooks: Hooks,
    state: Mutex<State>,
}

// Only the profile name: never anything that could carry key material, which
// includes the contents of in-memory profile files.
impl fmt::Debug for ProfileCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProfileCredentials")
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl ProfileCredentials {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Decide what the caller does: use the cache, or await a lookup, starting
    /// one if none is running.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "one lock checks for a running lookup and registers the new one"
    )]
    fn step(&self) -> Step {
        let (provider, fallback) = match self.plan() {
            Plan::Done(step) => return step,
            Plan::Start { provider, fallback } => (provider, fallback),
        };
        // Building reads the profile files, and the SDK logs that.
        let provider = provider.unwrap_or_else(|| {
            tracing::subscriber::with_default(NoSubscriber::default(), || {
                Arc::new(self.build_provider())
            })
        });
        let tick = Instant::now();
        let mut state = self.state();
        // Another caller may have started one meanwhile.
        if let Some(f) = &state.in_flight {
            return f.join(fallback);
        }
        let provider = Arc::clone(state.provider.get_or_insert(provider));
        let lookup = Self::start(self.profile.clone(), provider);
        state.started += 1;
        let id = state.started;
        state.in_flight = Some(InFlight {
            id,
            started: tick,
            lookup: lookup.clone(),
        });
        Step::Await {
            id,
            lookup,
            fallback,
        }
    }

    fn plan(&self) -> Plan {
        let (now, tick) = (SystemTime::now(), Instant::now());
        let mut state = self.state();
        if let Some(c) = state.cached.as_ref().filter(|c| c.is_fresh(now)) {
            return Plan::Done(Step::Ready(Arc::clone(&c.credential)));
        }
        let fallback = state
            .cached
            .as_ref()
            .filter(|c| c.is_usable(now))
            .map(|c| Arc::clone(&c.credential));
        // A lookup that nobody finishes (its caller was dropped, or it hung) is
        // abandoned. With a fallback it may run for one lookup timeout; without
        // one it is joined longer, so a helper that is still running is not
        // started twice.
        let limit = if fallback.is_some() {
            LOOKUP_TIMEOUT
        } else {
            STALE_LOOKUP
        };
        if state
            .in_flight
            .as_ref()
            .is_some_and(|f| tick.duration_since(f.started) >= limit)
        {
            state.in_flight = None;
            state.provider = None;
            if fallback.is_some() {
                tracing::warn!(
                    "AWS profile `{}` credential refresh did not finish; using the cached credential",
                    self.profile
                );
            }
        }
        // A usable credential never waits for a refresh that is already running
        // or that failed a moment ago.
        if let Some(credential) = &fallback
            && (state.in_flight.is_some() || state.retry_after.is_some_and(|t| tick < t))
        {
            return Plan::Done(Step::Ready(Arc::clone(credential)));
        }
        if let Some(f) = &state.in_flight {
            return Plan::Done(f.join(fallback));
        }
        Plan::Start {
            provider: state.provider.clone(),
            fallback,
        }
    }

    /// The lookup itself. The SDK traces each request with its headers, and the
    /// redaction list of aws-smithy-runtime-api leaves out
    /// `x-amz-sso_bearer_token`, so it runs without a subscriber: no host log
    /// may see that token, nor a helper's error text.
    fn start(profile: String, provider: Arc<ProfileFileCredentialsProvider>) -> Lookup {
        async move {
            let creds = provider
                .provide_credentials()
                .await
                .map_err(|e| describe(&profile, &e))?;
            Ok(Cached {
                credential: Arc::new(AwsCredential {
                    key_id: creds.access_key_id().to_owned(),
                    secret_key: creds.secret_access_key().to_owned(),
                    token: creds.session_token().map(str::to_owned),
                }),
                expires: creds.expiry(),
            })
        }
        .with_subscriber(NoSubscriber::default())
        .boxed()
        .shared()
    }

    /// Record the outcome of lookup `id`; only the first caller to see it does.
    /// A failed provider is dropped and rebuilt, re-reading the files.
    fn finish(&self, id: u64, result: &std::result::Result<Cached, String>) {
        let mut state = self.state();
        if state.in_flight.as_ref().is_none_or(|f| f.id != id) {
            return;
        }
        state.in_flight = None;
        if let Ok(cached) = result {
            state.cached = Some(cached.clone());
            state.retry_after = None;
        } else {
            state.provider = None;
            state.retry_after = Some(Instant::now() + RETRY_BACKOFF);
        }
    }

    /// Resolve the credential: the cached one while it is fresh, else the
    /// shared lookup. Callers share one lookup, so a SSO request or a
    /// `credential_process` helper runs once however many wait.
    async fn lookup(&self) -> object_store::Result<Arc<AwsCredential>> {
        let (id, lookup, fallback) = match self.step() {
            Step::Ready(credential) => return Ok(credential),
            Step::Await {
                id,
                lookup,
                fallback,
            } => (id, lookup, fallback),
        };
        // Every caller is bounded by its own 30 s. With a fallback, a timeout
        // abandons the lookup, so the refresh is retried after the back-off.
        // Without one the lookup stays for the next caller to join (see
        // `STALE_LOOKUP`). The helper process it started is not killed. The
        // text is fixed: nothing from the SDK.
        let waited = tokio::time::timeout(LOOKUP_TIMEOUT, lookup).await;
        let timed_out = waited.is_err();
        let result = waited.unwrap_or_else(|_| {
            Err(format!(
                "AWS profile `{}` credentials unavailable: timed out after {} s",
                self.profile,
                LOOKUP_TIMEOUT.as_secs()
            ))
        });
        if !timed_out || fallback.is_some() {
            self.finish(id, &result);
        }
        match result {
            Ok(cached) => Ok(cached.credential),
            // The text is already redacted, so it may be logged.
            Err(text) => {
                let Some(credential) = fallback else {
                    return Err(StoreError::Generic {
                        store: "S3",
                        source: text.into(),
                    });
                };
                tracing::warn!("{text}; using the cached credential");
                Ok(credential)
            }
        }
    }

    /// A provider for `profile`. Reads nothing until credentials are requested.
    ///
    /// `env_region` is the region STS is called in; without it the profile's
    /// own `region` (or `us-east-1`) is used. `files` are the profile files
    /// (see [`files`]).
    pub fn new(profile: String, env_region: Option<String>, files: EnvConfigFiles) -> Self {
        Self {
            profile,
            env_region,
            files,
            #[cfg(test)]
            hooks: Hooks::default(),
            state: Mutex::new(State::default()),
        }
    }

    /// The SDK provider. Building it does no I/O apart from the profile lookup.
    fn build_provider(&self) -> ProfileFileCredentialsProvider {
        let region = self.env_region.clone().unwrap_or_else(|| {
            settings(&self.profile, &self.files, true)
                .ok()
                .and_then(|s| s.region)
                .unwrap_or_else(|| FALLBACK_STS_REGION.to_owned())
        });
        // `without_region` keeps the sleep implementation retries need; the
        // default region chain would end at IMDS.
        let config = ProviderConfig::without_region().with_region(Some(Region::new(region)));
        #[cfg(test)]
        let config = match &self.hooks.http_client {
            Some(client) => config.with_http_client(client.clone()),
            None => config,
        };
        let builder = ProfileFileCredentialsProvider::builder()
            .profile_name(&self.profile)
            .configure(&config);
        #[cfg(test)]
        let builder = self
            .hooks
            .sources
            .iter()
            .fold(builder, |b, (name, source)| {
                b.with_custom_provider(*name, source.clone())
            });
        builder.profile_files(self.files.clone()).build()
    }
}

/// The state of one named AWS profile, built once per registry and shared by
/// every S3 backend it creates: the S3 settings are read once, the credential
/// provider re-reads the profile files when it is (re)built, and all backends
/// sign through one credential cache.
pub struct AwsProfile {
    /// `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS`: skip the profile's endpoint.
    ignore_endpoints: bool,
    /// Kept only after a successful read, so a fixed file is picked up later.
    settings: OnceLock<Settings>,
    credentials: Arc<ProfileCredentials>,
}

// Only the profile name: the in-memory files could carry key material.
impl fmt::Debug for AwsProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsProfile")
            .field("name", &self.credentials.profile)
            .finish_non_exhaustive()
    }
}

impl AwsProfile {
    /// The profile `name`, with its files and STS region taken from `vars`.
    /// Does no I/O.
    pub fn new(name: String, vars: &Vars) -> Self {
        let env_region = env_region(vars);
        let ignore_endpoints = flag(vars.get("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"));
        Self {
            credentials: Arc::new(ProfileCredentials::new(name, env_region, files(vars))),
            ignore_endpoints,
            settings: OnceLock::new(),
        }
    }

    /// The profile's region and S3 endpoint, read on first use.
    ///
    /// # Errors
    ///
    /// As [`settings`]; a failed read is retried by the next call.
    pub fn settings(&self) -> Result<&Settings> {
        if let Some(settings) = self.settings.get() {
            return Ok(settings);
        }
        let read = settings(
            &self.credentials.profile,
            &self.credentials.files,
            self.ignore_endpoints,
        )?;
        Ok(self.settings.get_or_init(|| read))
    }

    /// The shared credential provider.
    pub fn credentials(&self) -> Arc<ProfileCredentials> {
        Arc::clone(&self.credentials)
    }
}

/// What a profile says about S3, read in one pass.
#[derive(Debug, PartialEq, Eq)]
pub struct Settings {
    /// The profile's `region`, following `source_profile`.
    pub region: Option<String>,
    /// The profile's S3 `endpoint_url`: the `services` S3 entry, else the
    /// global `endpoint_url`.
    pub s3_endpoint: Option<String>,
}

/// The messages of `error` and its causes, without repeats.
fn causes(error: &(dyn std::error::Error + 'static)) -> Vec<String> {
    let mut causes: Vec<String> = Vec::new();
    let mut source = error.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        if causes.last() != Some(&text) {
            causes.push(text);
        }
        source = cause.source();
    }
    causes
}

/// The region and S3 endpoint of `profile`, loaded from `files`.
/// `ignore_endpoints` skips the endpoint lookup, as
/// `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` asks; the profile's own
/// `ignore_configured_endpoint_urls` does the same.
///
/// The SDK's loader is async but performs plain blocking file reads and uses
/// no runtime primitive, so one poll completes it: this works on any thread,
/// inside a runtime or not.
///
/// # Errors
///
/// Returns [`Error::Generic`] naming the profile when its files cannot be read
/// or parsed, or when the load does not complete in one poll (an SDK change).
/// A missing profile is not an error here: its credentials report it.
pub fn settings(profile: &str, files: &EnvConfigFiles, ignore_endpoints: bool) -> Result<Settings> {
    let loaded = aws_config::profile::load(
        &Fs::real(),
        &Env::real(),
        files,
        Some(profile.to_owned().into()),
    )
    .now_or_never()
    .ok_or_else(|| {
        Error::Generic(format!(
            "AWS profile `{profile}` could not be read: the profile loader did not finish"
        ))
    })?;
    let set = loaded.map_err(|e| {
        let mut parts = vec![e.to_string()];
        parts.extend(causes(&e));
        Error::Generic(format!(
            "AWS profile `{profile}` could not be read: {}",
            parts.join(": ")
        ))
    })?;

    Ok(settings_of(&set, profile, ignore_endpoints))
}

/// The profiles `name` takes settings from: itself, then each `source_profile`
/// in turn. A profile is yielded once, so a cycle ends the chain. The names
/// are borrowed from `set`.
pub fn profile_chain<'a>(set: &'a ProfileSet, name: &str) -> impl Iterator<Item = &'a Profile> {
    let mut seen: Vec<&'a str> = Vec::new();
    std::iter::successors(set.get_profile(name), move |p| {
        seen.push(p.name());
        p.get("source_profile")
            .filter(|next| !seen.contains(next))
            .and_then(|next| set.get_profile(next))
    })
}

/// What `set` says about S3 for the profile `profile`, which need not be the
/// set's selected one. The endpoint is looked up as the SDK's `EnvConfigValue`
/// does for the selected profile (service `S3`, key `endpoint_url`): the
/// `services` section the profile names first, then the profile's own
/// `endpoint_url`. The environment is left out of this lookup: the caller
/// reads `AWS_ENDPOINT_URL*` through `Vars`. `ignore_endpoints` and the
/// profile's own `ignore_configured_endpoint_urls` skip the endpoint.
pub fn settings_of(set: &ProfileSet, profile: &str, ignore_endpoints: bool) -> Settings {
    let region = profile_chain(set, profile)
        .find_map(|p| p.get("region"))
        .map(str::to_owned);
    let s3_endpoint = set
        .get_profile(profile)
        .filter(|p| {
            !ignore_endpoints
                && !p
                    .get("ignore_configured_endpoint_urls")
                    .and_then(parse_bool)
                    .unwrap_or(false)
        })
        .and_then(|p| {
            p.get("services")
                .and_then(|section| {
                    let key = PropertiesKey::builder()
                        .section_key("services")
                        .section_name(section)
                        .property_name("s3")
                        .sub_property_name("endpoint_url")
                        .build()
                        .ok()?;
                    set.other_sections()
                        .get(&key)
                        .map(String::as_str)
                        .filter(|v| !v.is_empty())
                })
                .or_else(|| p.get("endpoint_url"))
        })
        .filter(|v| !v.is_empty())
        .map(str::to_owned);
    Settings {
        region,
        s3_endpoint,
    }
}

/// What to tell the caller about a failed credential lookup.
///
/// Configuration errors (profile not found, SSO settings missing) show the
/// text of their causes: profile and section names, paths and line numbers.
/// Every other kind, notably provider and unhandled errors, can carry the
/// stderr of a `credential_process` or a response body, so only a fixed hint is
/// shown. The SDK's `Debug` output is never used: it prints raw responses.
fn describe(profile: &str, error: &CredentialsError) -> String {
    let prefix = format!("AWS profile `{profile}` credentials unavailable");
    match error {
        CredentialsError::CredentialsNotLoaded(_) | CredentialsError::InvalidConfiguration(_) => {
            let causes = causes(error);
            if causes.iter().any(|c| c.contains("credentials-login")) {
                return format!(
                    "AWS profile `{profile}` uses login_session, which object-storage-client \
                     does not support; export its credentials with `aws configure \
                     export-credentials --profile {profile} --format process` and use the \
                     result as a credential_process"
                );
            }
            if causes.is_empty() {
                format!("{prefix}: no credentials found")
            } else {
                format!("{prefix}: {}", causes.join(": "))
            }
        }
        _ => format!(
            "{prefix}: the credential source or role assumption failed \
             (for an SSO profile, run `aws sso login --profile {profile}`)"
        ),
    }
}

#[async_trait]
impl CredentialProvider for ProfileCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        self.lookup().await
    }
}

#[cfg(test)]
mod tests;
