use super::super::tests::{host, write};
use super::*;
use crate::backend::stub::{Reply, serve};

const TENANT: &str = "11111111-1111-1111-1111-111111111111";
const SUB_A: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const SUB_B: &str = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";

fn sub(id: &str, name: &str, state: &str, tenant: &str, default: bool) -> String {
    format!(
        r#"{{"id":"{id}","name":"{name}","state":"{state}","tenantId":"{tenant}","isDefault":{default},"environmentName":"AzureCloud"}}"#
    )
}

fn profile(dir: &std::path::Path, subs: &[String]) {
    write(
        &dir.join(".azure/azureProfile.json"),
        &format!("\u{feff}{{\"subscriptions\":[{}]}}", subs.join(",")),
    );
}

fn scan(dir: &std::path::Path) -> (Vec<Subscription>, Discovery) {
    let mut out = Discovery::default();
    let subs = subscriptions(&host(dir, &[]), &mut out);
    (subs, out)
}

/// `az` writes the profile with every non-ASCII character escaped.
#[test]
fn an_escaped_subscription_name_is_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    profile(
        dir.path(),
        &[
            sub(SUB_A, "Prod", "Enabled", TENANT, true),
            sub(SUB_B, "Z\\u00fcrich \\\"x\\\"", "Enabled", TENANT, false),
        ],
    );
    let (subs, out) = scan(dir.path());
    assert_eq!(out.notes, Vec::<String>::new());
    let names: Vec<_> = subs.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["Prod", "Zürich \"x\""]);
}

#[test]
fn the_profile_gives_enabled_subscriptions_of_the_default_tenant() {
    let dir = tempfile::tempdir().expect("tempdir");
    profile(
        dir.path(),
        &[
            sub(SUB_A, "Prod", "Enabled", TENANT, true),
            sub(SUB_B, "Dev", "Enabled", TENANT, false),
            sub(
                "cccccccc-cccc-cccc-cccc-cccccccccccc",
                "Old",
                "Disabled",
                TENANT,
                false,
            ),
            sub(
                "dddddddd-dddd-dddd-dddd-dddddddddddd",
                "Other",
                "Enabled",
                "22222222",
                false,
            ),
            sub(
                "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
                "Other2",
                "Enabled",
                "22222222",
                false,
            ),
            sub("not a guid; rm -rf /", "Bad", "Enabled", TENANT, false),
        ],
    );
    let (subs, out) = scan(dir.path());
    let ids: Vec<_> = subs
        .iter()
        .map(|s| (s.id.as_str(), s.name.as_str()))
        .collect();
    assert_eq!(ids, [(SUB_A, "Prod"), (SUB_B, "Dev")]);
    assert_eq!(out.notes.len(), 1);
    assert!(
        out.notes[0].starts_with("Azure: 2 subscription(s) in other tenants"),
        "{:?}",
        out.notes
    );
    assert!(out.notes[0].contains("az account set"));
}

#[test]
fn an_unknown_cloud_is_a_note() {
    let dir = tempfile::tempdir().expect("tempdir");
    profile(
        dir.path(),
        &[sub(SUB_A, "Far", "Enabled", TENANT, true).replace("AzureCloud", "AzureGermanCloud")],
    );
    let (subs, out) = scan(dir.path());
    assert_eq!(subs, Vec::new());
    assert!(out.notes[0].contains("AzureGermanCloud"), "{:?}", out.notes);
}

#[test]
fn a_broken_profile_is_a_note() {
    let dir = tempfile::tempdir().expect("tempdir");
    write(&dir.path().join(".azure/azureProfile.json"), "{");
    let (subs, out) = scan(dir.path());
    assert!(subs.is_empty() && out.notes.len() == 1);
}

#[test]
fn an_oversized_profile_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let body = format!(
        "{{\"padding\":\"{}\",\"subscriptions\":[{}]}}",
        "x".repeat(1024 * 1024),
        sub(SUB_A, "Prod", "Enabled", TENANT, true)
    );
    write(&dir.path().join(".azure/azureProfile.json"), &body);
    let (subs, _) = scan(dir.path());
    assert_eq!(subs, Vec::new());
}

#[test]
fn azure_config_dir_moves_the_profile() {
    let dir = tempfile::tempdir().expect("tempdir");
    let custom = dir.path().join("az");
    write(
        &custom.join("azureProfile.json"),
        &format!(
            "{{\"subscriptions\":[{}]}}",
            sub(SUB_A, "P", "Enabled", TENANT, true)
        ),
    );
    let mut out = Discovery::default();
    let host = host(
        dir.path(),
        &[("AZURE_CONFIG_DIR", custom.to_str().expect("utf8"))],
    );
    assert_eq!(subscriptions(&host, &mut out).len(), 1);
}

#[test]
fn guids_are_checked_strictly() {
    assert!(is_guid(SUB_A) && is_guid("AbCdEf01-2345-6789-abcd-ef0123456789"));
    for bad in [
        "",
        "x",
        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa",
        "aaaaaaaa_aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "gaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "--output",
    ] {
        assert!(!is_guid(bad), "{bad}");
    }
}

#[test]
fn the_environment_connection_needs_an_account_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(env(&host(dir.path(), &[])).is_none());
    assert!(env(&host(dir.path(), &[("AZURE_STORAGE_ACCOUNT", "a")])).is_none());
    assert!(env(&host(dir.path(), &[("AZURE_STORAGE_ACCOUNT_NAME", "a")])).is_some());
}

fn subscription(id: &str, name: &str) -> Subscription {
    Subscription {
        id: id.into(),
        name: name.into(),
        arm: "https://management.azure.com",
    }
}

async fn token(_: String) -> Result<String, String> {
    Ok("SECRET-TOKEN".into())
}

fn page(accounts: &[(&str, &str)], next: Option<&str>) -> String {
    let value: Vec<_> = accounts
        .iter()
        .map(|(n, b)| {
            format!(r#"{{"name":"{n}","properties":{{"primaryEndpoints":{{"blob":"{b}"}}}}}}"#)
        })
        .collect();
    let next = next.map_or(String::new(), |n| format!(r#","nextLink":"{n}""#));
    format!(r#"{{"value":[{}]{next}}}"#, value.join(","))
}

#[tokio::test]
async fn accounts_are_paged_and_sorted_and_non_https_endpoints_skipped() {
    let first = page(
        &[
            ("zeta", "https://zeta.blob.core.windows.net/"),
            ("plain", "http://plain.blob.core.windows.net/"),
        ],
        Some("/page2?token=x"),
    );
    let second = page(&[("alpha", "https://alpha.blob.core.windows.net/")], None);
    let stub = serve(vec![Reply::new(200, first), Reply::new(200, second)]).await;
    let found = accounts(&[subscription(SUB_A, "Prod")], Some(&stub.base), token).await;
    assert!(found.notes.is_empty(), "{:?}", found.notes);
    let got: Vec<_> = found
        .connections
        .iter()
        .map(|c| (c.id.clone(), c.label.clone(), c.source.clone()))
        .collect();
    assert_eq!(
        got,
        [
            (
                format!("azure-cli:{SUB_A}/alpha"),
                "Azure · alpha (Prod)".to_owned(),
                Source::AzureCli {
                    account: "alpha".into(),
                    endpoint: "https://alpha.blob.core.windows.net/".into()
                }
            ),
            (
                format!("azure-cli:{SUB_A}/zeta"),
                "Azure · zeta (Prod)".to_owned(),
                Source::AzureCli {
                    account: "zeta".into(),
                    endpoint: "https://zeta.blob.core.windows.net/".into()
                }
            ),
        ]
    );
    assert_eq!(found.connections[0].login, Some(Login::Command("az login")));
    let requests = stub.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].line.starts_with(&format!(
            "GET /subscriptions/{SUB_A}/providers/Microsoft.Storage/storageAccounts?api-version=2023-05-01 "
        )), "{}", requests[0].line);
    assert!(requests[1].line.starts_with("GET /page2?token=x "));
    assert!(
        requests[0]
            .headers
            .to_ascii_lowercase()
            .contains("authorization: bearer secret-token")
    );
    assert!(!format!("{found:?}").contains("SECRET-TOKEN"));
}

#[tokio::test]
async fn a_next_link_to_another_host_is_refused_and_the_token_stays_home() {
    let foreign = serve(vec![Reply::new(200, page(&[], None))]).await;
    let link = format!("{}/steal", foreign.base);
    let body = page(&[("a", "https://a.blob.core.windows.net/")], Some(&link));
    let stub = serve(vec![Reply::new(200, body)]).await;
    let found = accounts(&[subscription(SUB_A, "Prod")], Some(&stub.base), token).await;
    assert_eq!(found.connections.len(), 1);
    assert_eq!(found.notes.len(), 1);
    assert!(found.notes[0].contains("not followed"), "{:?}", found.notes);
    assert!(foreign.requests().is_empty());
    assert!(!found.notes[0].contains("SECRET"));
}

#[tokio::test]
async fn repeating_page_links_stop_the_listing() {
    let one = page(&[("a", "https://a.blob.core.windows.net/")], Some("/p2"));
    let two = page(&[("b", "https://b.blob.core.windows.net/")], Some("/p2"));
    let stub = serve(vec![Reply::new(200, one), Reply::new(200, two)]).await;
    let found = accounts(&[subscription(SUB_A, "Prod")], Some(&stub.base), token).await;
    assert_eq!(found.connections.len(), 2);
    assert_eq!(stub.requests().len(), 2);
    assert!(found.notes[0].contains("repeat"), "{:?}", found.notes);
}

#[tokio::test]
async fn too_many_distinct_page_links_stop_the_listing() {
    let replies = (0..1025)
        .map(|index| {
            let next = (index < 1024).then(|| format!("/page{}", index + 1));
            Reply::new(200, page(&[], next.as_deref()))
        })
        .collect();
    let stub = serve(replies).await;
    let found = accounts(&[subscription(SUB_A, "Prod")], Some(&stub.base), token).await;
    assert_eq!(stub.requests().len(), 1024);
    assert!(
        found
            .notes
            .iter()
            .any(|note| note.contains("too many pages")),
        "{:?}",
        found.notes
    );
}

#[tokio::test]
async fn failures_become_notes_without_the_token() {
    let stub = serve(vec![Reply::new(403, "AuthorizationFailed")]).await;
    let found = accounts(
        &[subscription(SUB_A, "Prod"), subscription(SUB_B, "Dev")],
        Some(&stub.base),
        |id: String| async move {
            if id == SUB_B {
                Err("`az` could not get a token; run `az login`".to_owned())
            } else {
                Ok("SECRET-TOKEN".to_owned())
            }
        },
    )
    .await;
    assert_eq!(found.connections, Vec::new());
    assert_eq!(
        found.notes,
        [
            "Azure subscription Prod: Access denied: listing the storage accounts was denied \
                 (HTTP 403 Forbidden): AuthorizationFailed",
            "Azure subscription Dev: `az` could not get a token; run `az login`",
        ]
    );
}

#[tokio::test]
async fn no_subscriptions_means_no_requests_and_an_unreachable_arm_is_a_note() {
    assert_eq!(accounts(&[], None, token).await, Discovery::default());
    let base = format!("http://127.0.0.1:{}", crate::backend::stub::closed_port());
    let found = accounts(&[subscription(SUB_A, "Prod")], Some(&base), token).await;
    assert_eq!(found.notes.len(), 1);
    assert!(
            found.notes[0].starts_with("Azure subscription Prod: Generic error: Listing the storage accounts to http://127.0.0.1:"),
            "{:?}",
            found.notes
        );
    assert!(found.notes[0].ends_with("failed: error sending request"));
}

/// Writes an executable `az` stand-in and returns its path.
#[cfg(unix)]
fn fake_az(dir: &std::path::Path, script: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("az");
    write(&path, &format!("#!/bin/sh\n{script}\n"));
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// [`az_token`] on a script just written: a child that another test
/// thread forked while the script was open for writing keeps it busy
/// (ETXTBSY) until that child execs, so a failed spawn is tried again.
#[cfg(unix)]
async fn run_fake(az: &std::path::Path) -> Result<String, String> {
    for _ in 0..50 {
        match az_token(az.as_os_str(), SUB_A.into()).await {
            Err(e) if e == "`az` could not be run" => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            done => return done,
        }
    }
    Err("`az` stayed busy".into())
}

#[cfg(unix)]
#[tokio::test]
async fn az_is_asked_for_the_subscription_token_without_a_shell() {
    let dir = tempfile::tempdir().unwrap();
    let args = dir.path().join("args");
    let az = fake_az(
        dir.path(),
        &format!(
            "printf '%s\\n' \"$@\" > {}\necho '{{\"accessToken\":\"T\"}}'",
            args.display()
        ),
    );
    assert_eq!(run_fake(&az).await, Ok("T".into()));
    let args = std::fs::read_to_string(args).unwrap();
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        [
            "account",
            "get-access-token",
            "--subscription",
            SUB_A,
            "--output",
            "json"
        ]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn az_failures_never_show_its_output() {
    let dir = tempfile::tempdir().unwrap();
    let az = fake_az(dir.path(), "echo SECRET; echo SECRET >&2; exit 1");
    let err = run_fake(&az).await.unwrap_err();
    assert!(err.contains("az login") && !err.contains("SECRET"), "{err}");
    let missing = dir.path().join("nonexistent");
    assert_eq!(
        az_token(missing.as_os_str(), SUB_A.into()).await,
        Err("`az` is not installed".into())
    );
}

#[cfg(unix)]
#[tokio::test]
async fn az_output_is_capped() {
    let dir = tempfile::tempdir().unwrap();
    let az = fake_az(dir.path(), "head -c 1048577 /dev/zero | tr '\\000' 'x'");
    let err = run_fake(&az).await.unwrap_err();
    assert!(err.contains("too much output"), "{err}");
}
