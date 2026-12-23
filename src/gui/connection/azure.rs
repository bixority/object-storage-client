//! Azure connections: the environment and the accounts of the Azure CLI.
//!
//! Two phases: [`subscriptions`] reads `azureProfile.json` locally, and
//! [`discover_azure`] asks the Azure Resource Manager (ARM) for the storage
//! accounts of each subscription, with a token from `az`.

use super::{Connection, Discovery, Host, Login, Provider, Source, read_discovery_file};
use crate::backend::{read_listing, request_failed};
use serde::Deserialize;
use std::ffi::OsStr;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt as _;
use url::Url;

const LOGIN: &str = "az login";

/// How long `az` may take to print a token.
const AZ_TIMEOUT: Duration = Duration::from_secs(30);
const AZ_OUTPUT_LIMIT: usize = 1024 * 1024;
const MAX_ARM_PAGES: usize = 1024;

#[derive(Deserialize)]
struct Profile {
    #[serde(default)]
    subscriptions: Vec<ProfileSubscription>,
}

/// Owned: `az` escapes every non-ASCII character, and serde cannot lend an
/// escaped string.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProfileSubscription {
    id: Option<String>,
    name: Option<String>,
    state: Option<String>,
    tenant_id: Option<String>,
    is_default: Option<bool>,
    environment_name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccessToken<'a> {
    access_token: Option<&'a str>,
}

/// A subscription to list the storage accounts of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    /// A validated GUID: it is passed to `az` and put in a URL.
    id: String,
    name: String,
    /// The ARM base URL of the subscription's cloud.
    arm: &'static str,
}

/// The environment connection, when an account name is set. Only
/// `AZURE_STORAGE_ACCOUNT_NAME` counts: the store does not read the `az` CLI's
/// shorter `AZURE_STORAGE_ACCOUNT`.
pub(super) fn env(host: &Host) -> Option<Connection> {
    host.any(&["AZURE_STORAGE_ACCOUNT_NAME"])
        .then(|| Connection::env("azure-env", "Azure · environment", Provider::Azure))
}

/// The enabled subscriptions of the Azure CLI profile that sit in the default
/// subscription's tenant (the tenant `object_store`'s `az` credential uses).
/// Subscriptions of other tenants, clouds this crate does not know and a
/// profile that cannot be read become notes. No profile is no result.
pub(super) fn subscriptions(host: &Host, out: &mut Discovery) -> Vec<Subscription> {
    let Some(dir) = host
        .var("AZURE_CONFIG_DIR")
        .map(|d| host.path(&d))
        .or_else(|| host.home().map(|h| h.join(".azure")))
    else {
        return Vec::new();
    };
    let bytes = match read_discovery_file(&dir.join("azureProfile.json")) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(_) => {
            out.notes.push(
                "Azure: azureProfile.json is not a readable regular file of at most 1 MiB".into(),
            );
            return Vec::new();
        }
    };
    // `az` writes a UTF-8 byte order mark.
    let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&bytes);
    let Ok(profile) = serde_json::from_slice::<Profile>(bytes) else {
        out.notes
            .push("Azure: azureProfile.json is not valid JSON".into());
        return Vec::new();
    };
    let all = profile.subscriptions;
    let Some(tenant) = all
        .iter()
        .find(|s| s.is_default == Some(true))
        .and_then(|s| s.tenant_id.as_deref())
    else {
        if !all.is_empty() {
            out.notes.push(
                "Azure: no default subscription; run `az account set --subscription <id>`".into(),
            );
        }
        return Vec::new();
    };

    let mut found = Vec::new();
    let mut elsewhere = 0;
    for s in all.iter().filter(|s| s.state.as_deref() == Some("Enabled")) {
        let (Some(id), Some(name)) = (s.id.as_deref(), s.name.as_deref()) else {
            continue;
        };
        if !is_guid(id) {
            continue;
        }
        if s.tenant_id.as_deref() != Some(tenant) {
            elsewhere += 1;
            continue;
        }
        let cloud = s.environment_name.as_deref().unwrap_or("AzureCloud");
        let Some(arm) = arm_base(cloud) else {
            out.notes.push(format!(
                "Azure subscription {name}: the cloud {cloud:?} is not supported"
            ));
            continue;
        };
        found.push(Subscription {
            id: id.to_owned(),
            name: name.to_owned(),
            arm,
        });
    }
    if elsewhere > 0 {
        out.notes.push(format!(
            "Azure: {elsewhere} subscription(s) in other tenants skipped; \
             `az account set --subscription <id>` to use them"
        ));
    }
    found
}

/// The ARM base URL of an `az` cloud name.
fn arm_base(cloud: &str) -> Option<&'static str> {
    Some(match cloud {
        "AzureCloud" => "https://management.azure.com",
        "AzureChinaCloud" => "https://management.chinacloudapi.cn",
        "AzureUSGovernment" => "https://management.usgovcloudapi.net",
        _ => return None,
    })
}

/// Whether `id` is a GUID in the 8-4-4-4-12 form.
fn is_guid(id: &str) -> bool {
    id.len() == 36
        && id.char_indices().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == '-',
            _ => c.is_ascii_hexdigit(),
        })
}

/// The storage accounts of `subscriptions`, one connection each, sorted by
/// label. Any failure (no `az`, not logged in, no permission) becomes a note.
pub async fn discover_azure(subscriptions: &[Subscription]) -> Discovery {
    accounts(subscriptions, None, async |id| {
        az_token(OsStr::new("az"), id).await
    })
    .await
}

/// `az account get-access-token` for `subscription`, run without a shell
/// (`cmd /C` on Windows, where `az` is a script) through `program` (`az`, or a
/// stand-in in tests). The error text never holds the token or `az`'s output.
async fn az_token(program: &OsStr, subscription: String) -> Result<String, String> {
    let mut command = if cfg!(windows) {
        let mut command = tokio::process::Command::new("cmd");
        command.arg("/C").arg(program);
        command
    } else {
        tokio::process::Command::new(program)
    };
    command
        .args(["account", "get-access-token", "--subscription"])
        .arg(subscription)
        .args(["--output", "json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = match command.spawn() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err("`az` is not installed".into());
        }
        Err(_) => return Err("`az` could not be run".into()),
        Ok(child) => child,
    };
    let Some(mut stdout) = child.stdout.take() else {
        return Err("`az` could not be run".into());
    };
    let finished = async {
        let mut output = Vec::new();
        (&mut stdout)
            .take(AZ_OUTPUT_LIMIT as u64 + 1)
            .read_to_end(&mut output)
            .await
            .map_err(|_| "`az` output could not be read".to_owned())?;
        if output.len() > AZ_OUTPUT_LIMIT {
            return Err("`az` printed too much output".into());
        }
        let status = child
            .wait()
            .await
            .map_err(|_| "`az` could not be run".to_owned())?;
        Ok((output, status))
    };
    let (output, status) = match tokio::time::timeout(AZ_TIMEOUT, finished).await {
        Err(_) => return Err("`az` timed out".into()),
        Ok(Err(e)) => return Err(e),
        Ok(Ok(done)) => done,
    };
    if !status.success() {
        return Err(format!("`az` could not get a token; run `{LOGIN}`"));
    }
    serde_json::from_slice::<AccessToken>(&output)
        .ok()
        .and_then(|v| v.access_token.map(str::to_owned))
        .ok_or_else(|| "`az` printed no access token".into())
}

/// [`discover_azure`] with its seams: `arm_override` replaces every ARM base
/// URL (and allows plain `http`), `token` gets the ARM token of a subscription.
async fn accounts(
    subscriptions: &[Subscription],
    arm_override: Option<&str>,
    token: impl AsyncFn(String) -> Result<String, String>,
) -> Discovery {
    let mut out = Discovery::default();
    if subscriptions.is_empty() {
        return out;
    }
    let http = match crate::backend::http_client(arm_override.is_some()) {
        Ok(http) => http,
        Err(e) => {
            out.notes.push(format!("Azure: {e}"));
            return out;
        }
    };
    for sub in subscriptions {
        let note = |why: &str| format!("Azure subscription {}: {why}", sub.name);
        let token = match token(sub.id.clone()).await {
            Ok(token) => token,
            Err(why) => {
                out.notes.push(note(&why));
                continue;
            }
        };
        let first = format!(
            "subscriptions/{}/providers/Microsoft.Storage/storageAccounts?api-version=2023-05-01",
            sub.id
        );
        let Ok(base) = Url::parse(arm_override.unwrap_or(sub.arm)) else {
            out.notes.push(note("the ARM address is invalid"));
            continue;
        };
        let Ok(first) = base.join(&first) else {
            out.notes.push(note("the ARM address is invalid"));
            continue;
        };
        let mut notes = Vec::new();
        for (account, endpoint) in list_accounts(&http, &base, first, &token, &mut notes).await {
            out.connections.push(Connection {
                id: format!("azure-cli:{}/{account}", sub.id),
                label: format!("Azure · {account} ({})", sub.name),
                provider: Provider::Azure,
                source: Source::AzureCli { account, endpoint },
                login: Some(Login::Command(LOGIN)),
            });
        }
        out.notes.extend(notes.iter().map(|why| note(why)));
    }
    out.connections.sort_by(|a, b| a.label.cmp(&b.label));
    out
}

/// The `(name, https blob endpoint)` of every account, following `nextLink`
/// only to the origin of `base` (the token goes nowhere else). Problems go to
/// `notes`; what was listed before one is kept.
async fn list_accounts(
    http: &reqwest::Client,
    base: &Url,
    first: Url,
    token: &str,
    notes: &mut Vec<String>,
) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut next = Some(first);
    let mut pages = 0;
    while let Some(url) = next.take() {
        if pages == MAX_ARM_PAGES {
            notes.push("the storage account listing has too many pages; it was stopped".into());
            break;
        }
        pages += 1;
        if !seen.insert(url.clone()) {
            notes.push("the storage account pages repeat; the listing was stopped".into());
            break;
        }
        let what = "listing the storage accounts";
        let body = match http.get(url).bearer_auth(token).send().await {
            Ok(response) => read_listing(response, what).await,
            Err(e) => Err(request_failed("Listing the storage accounts", e)),
        };
        let body = match body {
            Ok(body) => body,
            Err(e) => {
                notes.push(e.to_string());
                break;
            }
        };
        let Ok(page) = serde_json::from_slice::<serde_json::Value>(&body) else {
            notes.push("ARM sent an unreadable answer".into());
            break;
        };
        for account in page["value"].as_array().map_or(&[][..], Vec::as_slice) {
            let name = account["name"].as_str().filter(|n| !n.is_empty());
            let blob = account["properties"]["primaryEndpoints"]["blob"]
                .as_str()
                .filter(|b| Url::parse(b).is_ok_and(|u| u.scheme() == "https"));
            if let (Some(name), Some(blob)) = (name, blob) {
                found.push((name.to_owned(), blob.to_owned()));
            }
        }
        if let Some(link) = page["nextLink"].as_str().filter(|l| !l.is_empty()) {
            match base.join(link) {
                Ok(url) if url.origin() == base.origin() => next = Some(url),
                _ => notes.push("a page link pointing elsewhere was not followed".into()),
            }
        }
    }
    found
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
