//! AWS connections: the environment and the profiles in `~/.aws`.

use super::{Connection, Discovery, Host, Login, Provider, Source, SsoLogin};
use crate::backend::{profile_chain, profile_files_at, profile_settings_of};
use aws_config::profile::{Profile, ProfileSet};
use aws_types::os_shim_internal::Fs;
use futures::FutureExt;
use std::path::PathBuf;

/// The scope the AWS CLI registers a session with when it names none.
const DEFAULT_SCOPE: &str = "sso:account:access";

/// The keys that give a profile a credential source in the AWS SDK; a profile
/// with none of them fails with "no credentials found", as with the AWS CLI.
const CREDENTIAL_KEYS: [&str; 13] = [
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "credential_process",
    "credential_source",
    "login_session",
    "role_arn",
    "web_identity_token_file",
    "sso_session",
    "sso_start_url",
    "sso_account_id",
    "sso_role_name",
    "sso_region",
];

/// The first key a profile sets decides its label hint.
const HINTS: [(&str, &str); 5] = [
    ("sso_session", " · SSO"),
    ("sso_start_url", " · SSO"),
    ("role_arn", " · role"),
    ("credential_process", " · process"),
    ("aws_access_key_id", " · keys"),
];

/// The region variables the S3 backend reads, which a profile connection
/// takes from the process environment as the AWS CLI does.
const REGION_VARS: [&str; 3] = ["S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"];

/// The environment connection, when the variables hold credentials or an
/// endpoint.
pub(super) fn env(host: &Host) -> Option<Connection> {
    host.any(&[
        "AWS_ACCESS_KEY_ID",
        "S3_ACCESS_KEY_ID",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "S3_ENDPOINT",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ])
    .then(|| Connection::env("aws-env", "AWS · environment", Provider::S3))
}

/// One connection per profile of the config and credentials files, sorted by
/// name. The files are those the AWS CLI reads (`AWS_CONFIG_FILE` and
/// `AWS_SHARED_CREDENTIALS_FILE` honoured). A profile without credentials
/// (only settings such as `region`) is left out and named in a note.
pub(super) fn profiles(host: &Host, out: &mut Discovery) {
    let file = |var: &str, default: &str| -> Option<PathBuf> {
        let path = host.var(var).map_or_else(
            || host.home().map(|home| home.join(".aws").join(default)),
            |v| Some(host.path(&v)),
        )?;
        path.is_file().then_some(path)
    };
    let config = file("AWS_CONFIG_FILE", "config");
    let credentials = file("AWS_SHARED_CREDENTIALS_FILE", "credentials");
    // The files every connection's client reads, loaded once: the profiles and
    // their endpoints all come from this one set.
    let files = profile_files_at(config.as_deref(), credentials.as_deref());
    // The loader only does blocking file reads, so one poll completes it.
    let loaded = aws_config::profile::load(&Fs::real(), &host.env, &files, None).now_or_never();
    let set = match loaded
        .ok_or_else(|| "the loader did not finish".to_owned())
        .and_then(|result| result.map_err(|e| e.to_string()))
    {
        Ok(set) => set,
        Err(why) => {
            out.notes
                .push(format!("AWS profiles could not be read: {why}"));
            return;
        }
    };

    let mut listed: Vec<&Profile> = set.profiles().filter_map(|n| set.get_profile(n)).collect();
    listed.sort_unstable_by_key(|profile| profile.name());
    // The same for every profile.
    let process_endpoint = host.any(&["AWS_ENDPOINT_URL"]);
    let regions: Vec<(&'static str, String)> = REGION_VARS
        .iter()
        .filter_map(|key| Some((*key, host.var(key)?)))
        .collect();
    let mut without = Vec::new();
    for profile in listed {
        let name = profile.name();
        if !CREDENTIAL_KEYS.iter().any(|key| profile.get(key).is_some()) {
            without.push(name);
            continue;
        }
        out.notes.extend(misplaced_sso_keys(name, profile));
        let hint = HINTS
            .iter()
            .find(|(key, _)| profile.get(key).is_some())
            .map_or("", |(_, hint)| hint);
        out.connections.push(Connection {
            id: format!("aws-profile:{name}"),
            label: format!("AWS · {name}{hint}"),
            provider: Provider::S3,
            source: Source::AwsProfile {
                name: name.to_owned(),
                config: config.clone(),
                credentials: credentials.clone(),
                process_endpoint,
                regions: regions.clone(),
                // Read now, so the TLS indicator never reads files while drawing.
                endpoint: profile_settings_of(&set, name, false).s3_endpoint,
            },
            login: sso_login(&set, name).map(Login::AwsSso),
        });
    }
    if !without.is_empty() {
        out.notes.push(format!(
            "AWS profiles without credentials: {}; add keys or SSO settings to use them",
            without.join(", ")
        ));
    }
}

/// The note for a profile that sets `sso_start_url` or `sso_region` next to
/// `sso_session`; they belong in the session section.
fn misplaced_sso_keys(name: &str, profile: &Profile) -> Option<String> {
    let session = profile.get("sso_session")?;
    let keys: Vec<&str> = ["sso_start_url", "sso_region"]
        .into_iter()
        .filter(|key| profile.get(key).is_some())
        .collect();
    (!keys.is_empty()).then(|| {
        format!(
            "AWS profile {name} sets {} next to sso_session {session}; \
             remove them from the profile, they belong in [sso-session {session}]",
            keys.join(" and ")
        )
    })
}

/// Whether `profile` names SSO settings itself.
fn is_sso(profile: &Profile) -> bool {
    profile.get("sso_session").is_some() || profile.get("sso_start_url").is_some()
}

/// The device-login settings of an SSO profile, or of the SSO profile a role
/// profile takes its credentials from (`source_profile`, a few hops at most):
/// from its `sso-session` section when it names one, else (legacy) from the
/// profile itself.
fn sso_login(set: &ProfileSet, name: &str) -> Option<SsoLogin> {
    let profile = profile_chain(set, name).take(5).find(|p| is_sso(p))?;
    if let Some(session_name) = profile.get("sso_session") {
        let session = set.sso_session(session_name)?;
        let scopes: Vec<String> = session
            .get("sso_registration_scopes")
            .map(|s| {
                s.split(|c: char| c == ',' || c.is_whitespace())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .filter(|s: &Vec<String>| !s.is_empty())
            .unwrap_or_else(|| vec![DEFAULT_SCOPE.to_owned()]);
        return Some(SsoLogin {
            identifier: session_name.to_owned(),
            start_url: session.get("sso_start_url")?.to_owned(),
            region: session.get("sso_region")?.to_owned(),
            scopes,
        });
    }
    let start_url = profile.get("sso_start_url")?;
    Some(SsoLogin {
        identifier: start_url.to_owned(),
        start_url: start_url.to_owned(),
        region: profile.get("sso_region")?.to_owned(),
        scopes: Vec::new(),
    })
}

#[cfg(test)]
mod tests;
