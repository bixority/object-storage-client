//! AWS IAM Identity Center (SSO) device login.
//!
//! [`start`] registers a public client and asks for a device code, so the GUI
//! can show the user code; [`finish`] polls until the user approves and writes
//! the token to the cache the AWS CLI and the SDK share, where `aws_profile.rs`
//! finds it on the next call.

use crate::client::Error;
use crate::{Result, hex, text};
use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use aws_sdk_ssooidc::config::{BehaviorVersion, Region};
use aws_sdk_ssooidc::error::SdkError;
use aws_sdk_ssooidc::operation::create_token::CreateTokenOutput;
use chrono::{DateTime, Utc};
use std::fmt;
use std::fmt::Write as _;
use std::future::Future;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::Instant;

const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";
/// `slow_down` adds this much to the polling interval (RFC 8628, 3.5).
const SLOW_DOWN: Duration = Duration::from_secs(5);
/// The cap on provider text in an error.
const ERROR_TEXT_MAX: usize = 300;

/// What a device login needs to know about an SSO profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsoLogin {
    /// The name of the `sso-session` section, or the start URL of a legacy
    /// profile: the AWS CLI hashes it to name the token cache file.
    pub identifier: String,
    pub start_url: String,
    pub region: String,
    /// The `sso_registration_scopes` of the session; empty for a legacy
    /// profile.
    pub scopes: Vec<String>,
}

/// A started device login, waiting for the user to approve it.
pub struct Pending {
    /// The code the user types at [`Pending::url`] if the page does not
    /// already carry it.
    pub user_code: String,
    /// The page to approve the login on (with the code filled in when the
    /// service provides that).
    pub url: String,
    client: aws_sdk_ssooidc::Client,
    login: SsoLogin,
    device_code: String,
    client_id: String,
    client_secret: String,
    registration_expires: DateTime<Utc>,
    interval: Duration,
    deadline: Instant,
}

// Hand-written: the device code and the client secret must not be printed.
impl fmt::Debug for Pending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pending")
            .field("user_code", &self.user_code)
            .field("url", &self.url)
            .field("login", &self.login)
            .finish_non_exhaustive()
    }
}

/// `<home>/.aws/sso/cache`, where the AWS CLI keeps SSO tokens.
pub fn default_cache_dir(host: &super::Host) -> Option<PathBuf> {
    Some(host.home()?.join(".aws/sso/cache"))
}

/// Registers the client and starts the device authorization.
pub async fn start(login: &SsoLogin) -> Result<Pending> {
    start_at(login, None).await
}

/// [`start`] against another SSO OIDC endpoint (tests).
async fn start_at(login: &SsoLogin, endpoint: Option<&str>) -> Result<Pending> {
    let mut config = aws_sdk_ssooidc::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(login.region.clone()));
    if let Some(endpoint) = endpoint {
        config = config.endpoint_url(endpoint);
    }
    let client = aws_sdk_ssooidc::Client::from_conf(config.build());

    let mut register = client
        .register_client()
        .client_name("osc")
        .client_type("public");
    for scope in &login.scopes {
        register = register.scopes(scope);
    }
    let registered = register
        .send()
        .await
        .map_err(|e| failure("registering the client", &e))?;
    let (Some(client_id), Some(client_secret)) = (registered.client_id, registered.client_secret)
    else {
        return Err(Error::Generic(
            "SSO login failed: the service returned no client".into(),
        ));
    };
    let registration_expires = DateTime::from_timestamp(registered.client_secret_expires_at, 0)
        .ok_or_else(|| Error::Generic("SSO login failed: bad client expiry".into()))?;

    let started = client
        .start_device_authorization()
        .client_id(&client_id)
        .client_secret(&client_secret)
        .start_url(&login.start_url)
        .send()
        .await
        .map_err(|e| failure("starting the device authorization", &e))?;
    let (Some(device_code), Some(user_code), Some(url)) = (
        started.device_code,
        started.user_code,
        started
            .verification_uri_complete
            .or(started.verification_uri),
    ) else {
        return Err(Error::Generic(
            "SSO login failed: the service returned no device code".into(),
        ));
    };

    Ok(Pending {
        user_code,
        url,
        client,
        login: login.clone(),
        device_code,
        client_id,
        client_secret,
        registration_expires,
        interval: Duration::from_secs(u64::try_from(started.interval).unwrap_or(0).max(1)),
        deadline: Instant::now()
            + Duration::from_secs(u64::try_from(started.expires_in).unwrap_or(0)),
    })
}

/// Runs a whole device login: starts it, hands the user code and the page to
/// `on_code`, then waits for the approval and writes the token into the
/// default cache directory.
pub async fn login<F>(
    login: &SsoLogin,
    host: &super::Host,
    on_code: impl FnOnce(String, String) -> F,
) -> Result<()>
where
    F: Future<Output = ()>,
{
    let mut pending = start(login).await?;
    on_code(
        std::mem::take(&mut pending.user_code),
        std::mem::take(&mut pending.url),
    )
    .await;
    let dir = default_cache_dir(host)
        .ok_or_else(|| Error::InvalidInput("the home directory is unknown".to_owned()))?;
    finish(pending, &dir).await
}

/// Waits for the user to approve the login and writes the token into
/// `cache_dir` (see [`default_cache_dir`]).
pub async fn finish(mut pending: Pending, cache_dir: &Path) -> Result<()> {
    let token = poll(&mut pending).await?;
    let Some(access_token) = token.access_token else {
        return Err(Error::Generic(
            "SSO login failed: the service returned no token".into(),
        ));
    };
    let now = Utc::now();
    let mut cached = serde_json::json!({
        "startUrl": pending.login.start_url,
        "region": pending.login.region,
        "accessToken": access_token,
        "expiresAt": timestamp(now + Duration::from_secs(u64::try_from(token.expires_in).unwrap_or(0))),
        "clientId": pending.client_id,
        "clientSecret": pending.client_secret,
        "registrationExpiresAt": timestamp(pending.registration_expires),
    });
    if let Some(refresh_token) = token.refresh_token {
        cached["refreshToken"] = refresh_token.into();
    }
    write_cache(
        cache_dir,
        &pending.login.identifier,
        cached.to_string().as_bytes(),
    )?;
    Ok(())
}

/// Calls `CreateToken` every interval until it succeeds, fails for good, or the
/// device code expires.
async fn poll(pending: &mut Pending) -> Result<CreateTokenOutput> {
    loop {
        if Instant::now() >= pending.deadline {
            return Err(Error::Generic(
                "SSO login timed out: the login was not approved in time".into(),
            ));
        }
        tokio::time::sleep(pending.interval).await;
        let sent = pending
            .client
            .create_token()
            .grant_type(DEVICE_GRANT)
            .client_id(&pending.client_id)
            .client_secret(&pending.client_secret)
            .device_code(&pending.device_code)
            .send()
            .await;
        let err = match sent {
            Ok(token) => return Ok(token),
            Err(err) => err,
        };
        match err.as_service_error() {
            Some(e) if e.is_authorization_pending_exception() => {}
            Some(e) if e.is_slow_down_exception() => pending.interval += SLOW_DOWN,
            Some(e) if e.is_expired_token_exception() => {
                return Err(Error::Generic(
                    "SSO login expired: the device code expired before it was approved".into(),
                ));
            }
            Some(e) if e.is_access_denied_exception() => {
                return Err(Error::Denied("the SSO login was denied".into()));
            }
            _ => return Err(failure("waiting for the approval", &err)),
        }
    }
}

/// An error without secrets: only the SDK's error chain, which carries the
/// service's error code and message. The SDK's own debug rendering (the raw
/// response, body included) is deliberately not used.
fn failure<E, R>(what: &str, err: &SdkError<E, R>) -> Error
where
    E: std::error::Error + 'static,
    R: fmt::Debug,
{
    let mut chain = err.to_string();
    let mut source = std::error::Error::source(err);
    while let Some(e) = source {
        let _ = write!(chain, ": {e}");
        source = e.source();
    }
    Error::Generic(format!(
        "SSO login failed while {what}: {}",
        text::escape(&chain, ERROR_TEXT_MAX)
    ))
}

/// `YYYY-MM-DDTHH:MM:SSZ`, the form the SDK's cache reader accepts.
fn timestamp(time: DateTime<Utc>) -> String {
    time.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Writes `<cache_dir>/<hex sha1(identifier)>.json` with mode 0600: to a new
/// temporary file in the same directory, renamed over the target. The rename
/// replaces a symlink at the target instead of writing through it.
fn write_cache(cache_dir: &Path, identifier: &str, contents: &[u8]) -> std::io::Result<()> {
    create_private_dir(cache_dir)?;
    let name = hex::encode(digest(&SHA1_FOR_LEGACY_USE_ONLY, identifier.as_bytes()).as_ref());
    let target = cache_dir.join(format!("{name}.json"));
    let temp = cache_dir.join(format!(".{name}.{}.tmp", std::process::id()));
    let written = create_private_file(&temp)
        .and_then(|mut file| file.write_all(contents).and_then(|()| file.sync_all()))
        .and_then(|()| std::fs::rename(&temp, &target));
    if written.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    written
}

fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

fn create_private_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
