//! GCS connections: the environment and the gcloud configurations.

use super::{Connection, Discovery, Host, Login, Provider, Source, read_discovery_file};
use serde::Deserialize;
use std::cell::OnceCell;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

/// What the user runs to create the application default credentials.
const LOGIN: &str = "gcloud auth application-default login";

/// The environment connection, when a variable names credentials or a
/// server.
pub(super) fn env(host: &Host) -> Option<Connection> {
    host.any(&[
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_SERVICE_ACCOUNT",
        "GOOGLE_SERVICE_ACCOUNT_PATH",
        "GOOGLE_SERVICE_ACCOUNT_KEY",
        "GOOGLE_BEARER_TOKEN",
        "GOOGLE_BASE_URL",
        "GCS_BASE_URL",
    ])
    .then(|| Connection::env("gcs-env", "GCS · environment", Provider::Gcs))
}

/// One connection per gcloud configuration with usable credentials, sorted by
/// name. The credentials are the configuration's `credential_file_override`,
/// else the application default credentials of the gcloud directory (both must
/// be `authorized_user` or `service_account` files, the only types the store
/// reads). A configuration without any gets a note naming the login command.
pub(super) fn configurations(host: &Host, out: &mut Discovery) {
    let Some(dir) = gcloud_dir(host) else {
        return;
    };
    let Ok(entries) = std::fs::read_dir(dir.join("configurations")) else {
        return;
    };
    let mut found: Vec<(String, PathBuf)> = entries
        .filter_map(|e| {
            let e = e.ok()?;
            let file = e.file_name().into_string().ok()?;
            let name = file.strip_prefix("config_")?.to_owned();
            Some((name, e.path()))
        })
        .collect();
    found.sort_unstable();
    let adc = dir.join("application_default_credentials.json");
    // The application default credentials are shared by the configurations
    // without an override: look at the file once, on first use.
    let adc_file = OnceCell::new();
    let adc_type = OnceCell::new();
    let mut without = Vec::new();
    for (name, path) in found {
        let Ok(bytes) = read_discovery_file(&path) else {
            continue;
        };
        let text = std::str::from_utf8(&bytes).unwrap_or_default();
        let project = ini_get(text, "core", "project");
        let (credentials, kind) =
            if let Some(file) = ini_get(text, "auth", "credential_file_override") {
                let credentials = host.path(file);
                let kind = credential_type(&credentials);
                (credentials, kind)
            } else if *adc_file.get_or_init(|| adc.is_file()) {
                let kind = adc_type.get_or_init(|| credential_type(&adc)).clone();
                (adc.clone(), kind)
            } else {
                without.push(name);
                continue;
            };
        match kind {
            Some(t) if t == "authorized_user" || t == "service_account" => {}
            Some(t) => {
                out.notes.push(format!(
                    "GCS configuration `{name}`: credentials of type {t:?} are not supported \
                     (use authorized_user or service_account)"
                ));
                continue;
            }
            None => {
                out.notes.push(format!(
                    "GCS configuration `{name}`: {} is not a readable credentials file",
                    credentials.display()
                ));
                continue;
            }
        }
        let project = project.map(str::to_owned);
        let label = project.as_ref().map_or_else(
            || format!("GCS · {name}"),
            |p| format!("GCS · {name} ({p})"),
        );
        out.connections.push(Connection {
            id: format!("gcs-gcloud:{name}"),
            label,
            provider: Provider::Gcs,
            source: Source::Gcs {
                credentials,
                project,
            },
            login: Some(Login::Command(LOGIN)),
        });
    }
    if !without.is_empty() {
        out.notes.push(format!(
            "GCS: no credentials for gcloud configuration {}; run `{LOGIN}`",
            without.join(", ")
        ));
    }
}

/// `$CLOUDSDK_CONFIG`, else `~/.config/gcloud` (`%APPDATA%\gcloud` on Windows).
fn gcloud_dir(host: &Host) -> Option<PathBuf> {
    if let Some(dir) = host.var("CLOUDSDK_CONFIG") {
        return Some(host.path(&dir));
    }
    if cfg!(windows) {
        return Some(PathBuf::from(host.var("APPDATA")?).join("gcloud"));
    }
    Some(host.home()?.join(".config").join("gcloud"))
}

/// The `type` of a credentials JSON file; `None` when unreadable. Secret fields
/// are ignored by the deserializer, and the raw input is wiped on return.
fn credential_type(path: &Path) -> Option<String> {
    #[derive(Deserialize)]
    struct Kind<'a> {
        #[serde(rename = "type")]
        kind: Option<&'a str>,
    }

    let bytes = Zeroizing::new(read_discovery_file(path).ok()?);
    serde_json::from_slice::<Kind>(&bytes)
        .ok()?
        .kind
        .map(str::to_owned)
}

/// The value of `key` in `[section]` of an INI text: `key = value` lines, `#`
/// and `;` comments. The first match wins.
fn ini_get<'a>(text: &'a str, section: &str, key: &str) -> Option<&'a str> {
    let mut current = "";
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with(['#', ';']) {
            continue;
        }
        if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            current = name.trim();
        } else if current == section
            && let Some((k, v)) = line.split_once('=')
            && k.trim() == key
            && !v.trim().is_empty()
        {
            return Some(v.trim());
        }
    }
    None
}

#[cfg(test)]
mod tests;
