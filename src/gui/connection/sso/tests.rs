use super::*;
use crate::backend::stub::{self, Reply};
use serde_json::Value;

const REGISTERED: &str = r#"{"clientId":"cid","clientSecret":"csecret","clientIdIssuedAt":1767225600,"clientSecretExpiresAt":1893456000}"#;
const TOKEN: &str =
    r#"{"accessToken":"atoken","tokenType":"Bearer","expiresIn":28800,"refreshToken":"rtoken"}"#;

fn login() -> SsoLogin {
    SsoLogin {
        identifier: "my-sso".into(),
        start_url: "https://example.awsapps.com/start".into(),
        region: "eu-west-1".into(),
        scopes: vec!["sso:account:access".into()],
    }
}

fn started(interval: u32) -> Reply {
    Reply::new(
        200,
        format!(
            r#"{{"deviceCode":"dcode","userCode":"ABCD-EFGH","verificationUri":"https://device.sso.example/","verificationUriComplete":"https://device.sso.example/?user_code=ABCD-EFGH","expiresIn":600,"interval":{interval}}}"#
        ),
    )
}

/// SSO OIDC answers an OAuth error with HTTP 400, an OAuth-style body and
/// the modelled exception name in `x-amzn-errortype`. The SDK takes the
/// code from that header (or the body's `code` / `__type`), not from the
/// body's `error` (aws-sdk-ssooidc `json_errors.rs`, `parse_error_metadata`).
fn oauth_error(oauth: &str, exception: &'static str) -> Reply {
    Reply::new(
        400,
        format!(r#"{{"error":"{oauth}","error_description":"stub"}}"#),
    )
    .header("x-amzn-errortype", exception)
}

fn pending() -> Reply {
    oauth_error("authorization_pending", "AuthorizationPendingException")
}

/// Starts a login against a stub that answers `polls` to `CreateToken`.
async fn started_login(polls: Vec<Reply>) -> (stub::Stub, Pending) {
    let mut replies = vec![Reply::new(200, REGISTERED), started(0)];
    replies.extend(polls);
    let stub = stub::serve(replies).await;
    let mut pending = start_at(&login(), Some(&stub.base)).await.unwrap();
    pending.interval = Duration::ZERO;
    (stub, pending)
}

/// The AWS CLI's name for the cache file of `my-sso` (`sha1sum`).
fn cache_file(dir: &Path) -> PathBuf {
    dir.join("cache/0ad374308c5a4e22f723adf10145eafad7c4031c.json")
}

#[tokio::test]
async fn start_registers_and_returns_the_code() {
    let stub = stub::serve(vec![Reply::new(200, REGISTERED), started(0)]).await;
    let pending = start_at(&login(), Some(&stub.base)).await.unwrap();
    assert_eq!(pending.user_code, "ABCD-EFGH");
    assert_eq!(
        pending.url,
        "https://device.sso.example/?user_code=ABCD-EFGH"
    );
    assert_eq!(pending.interval, Duration::from_secs(1), "at least 1 s");

    let requests = stub.requests();
    assert!(requests[0].line.starts_with("POST /client/register "));
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["clientName"], "osc");
    assert_eq!(body["clientType"], "public");
    assert_eq!(body["scopes"][0], "sso:account:access");
    assert!(requests[1].line.starts_with("POST /device_authorization "));
    let body: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(body["startUrl"], "https://example.awsapps.com/start");
    assert_eq!(body["clientSecret"], "csecret");
}

#[tokio::test]
async fn debug_hides_the_secrets() {
    let (_stub, pending) = started_login(vec![]).await;
    let shown = format!("{pending:?}");
    assert!(shown.contains("ABCD-EFGH"));
    for secret in ["csecret", "dcode", "cid"] {
        assert!(!shown.contains(secret), "{secret} leaked: {shown}");
    }
}

#[tokio::test]
async fn finish_writes_the_token_cache() {
    let dir = tempfile::tempdir().unwrap();
    let (stub, pending) = started_login(vec![pending(), Reply::new(200, TOKEN)]).await;
    finish(pending, &dir.path().join("cache")).await.unwrap();

    let polls: Vec<_> = stub.requests().split_off(2);
    assert_eq!(polls.len(), 2);
    assert!(polls[0].line.starts_with("POST /token "));
    let body: Value = serde_json::from_slice(&polls[1].body).unwrap();
    assert_eq!(body["grantType"], DEVICE_GRANT);
    assert_eq!(body["deviceCode"], "dcode");
    assert_eq!(body["clientId"], "cid");

    let cached: Value =
        serde_json::from_slice(&std::fs::read(cache_file(dir.path())).unwrap()).unwrap();
    let object = cached.as_object().unwrap();
    assert_eq!(object.len(), 8, "{cached}");
    assert_eq!(cached["startUrl"], "https://example.awsapps.com/start");
    assert_eq!(cached["region"], "eu-west-1");
    assert_eq!(cached["accessToken"], "atoken");
    assert_eq!(cached["clientId"], "cid");
    assert_eq!(cached["clientSecret"], "csecret");
    assert_eq!(cached["refreshToken"], "rtoken");
    assert_eq!(cached["registrationExpiresAt"], "2030-01-01T00:00:00Z");
    // aws-config parses it as RFC 3339 UTC without an offset
    // (`DateTime::from_str(.., Format::DateTime)`, sso/cache.rs).
    let expires = cached["expiresAt"].as_str().unwrap();
    let parsed = DateTime::parse_from_rfc3339(expires).unwrap();
    assert!(expires.ends_with('Z') && expires.len() == 20, "{expires}");
    let left = (parsed.to_utc() - Utc::now()).num_seconds();
    assert!((28_700..=28_800).contains(&left), "{left}");
}

#[tokio::test]
async fn refresh_token_is_optional() {
    let dir = tempfile::tempdir().unwrap();
    let token = r#"{"accessToken":"atoken","tokenType":"Bearer","expiresIn":60}"#;
    let (_stub, pending) = started_login(vec![Reply::new(200, token)]).await;
    finish(pending, &dir.path().join("cache")).await.unwrap();
    let cached: Value =
        serde_json::from_slice(&std::fs::read(cache_file(dir.path())).unwrap()).unwrap();
    assert!(cached.get("refreshToken").is_none());
}

#[tokio::test]
async fn slow_down_adds_five_seconds_to_the_interval() {
    let (stub, mut pending) =
        started_login(vec![oauth_error("slow_down", "SlowDownException")]).await;
    pending.interval = Duration::from_millis(1);
    // The wait after the slow-down is longer than 5 s: stop there and look.
    let waited = tokio::time::timeout(Duration::from_millis(500), poll(&mut pending)).await;
    assert!(waited.is_err(), "still polling");
    assert_eq!(pending.interval, Duration::from_millis(1) + SLOW_DOWN);
    assert_eq!(stub.requests().len(), 3);
}

#[tokio::test]
async fn polling_stops_at_the_deadline() {
    let (stub, mut pending) = started_login(vec![pending()]).await;
    pending.deadline = Instant::now();
    let err = finish(pending, Path::new("/nonexistent"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timed out"), "{err}");
    assert_eq!(stub.requests().len(), 2, "no CreateToken call");
}

#[tokio::test]
async fn start_falls_back_to_the_plain_uri_and_uses_the_interval() {
    let body = r#"{"deviceCode":"d","userCode":"U","verificationUri":"https://device.sso.example/","expiresIn":600,"interval":7}"#;
    let stub = stub::serve(vec![Reply::new(200, REGISTERED), Reply::new(200, body)]).await;
    let pending = start_at(&login(), Some(&stub.base)).await.unwrap();
    assert_eq!(pending.url, "https://device.sso.example/");
    assert_eq!(pending.interval, Duration::from_secs(7));
}

#[tokio::test]
async fn a_legacy_login_registers_without_scopes() {
    let stub = stub::serve(vec![Reply::new(200, REGISTERED), started(0)]).await;
    let legacy = SsoLogin {
        scopes: Vec::new(),
        ..login()
    };
    start_at(&legacy, Some(&stub.base)).await.unwrap();
    let body: Value = serde_json::from_slice(&stub.requests()[0].body).unwrap();
    assert!(body.get("scopes").is_none(), "{body}");
}

#[tokio::test]
async fn secrets_in_a_malformed_answer_stay_out_of_errors() {
    let bad_register =
        r#"{"clientId":"cid","clientSecret":"csecret","clientSecretExpiresAt":"oops"}"#;
    let stub = stub::serve(vec![Reply::new(200, bad_register)]).await;
    let err = start_at(&login(), Some(&stub.base)).await.unwrap_err();
    assert!(!err.to_string().contains("csecret"), "{err}");

    let bad_token = r#"{"accessToken":"atoken","refreshToken":"rtoken","expiresIn":"oops"}"#;
    let (_stub, pending) = started_login(vec![Reply::new(200, bad_token)]).await;
    let err = finish(pending, Path::new("/nonexistent"))
        .await
        .unwrap_err()
        .to_string();
    for secret in ["atoken", "rtoken", "csecret"] {
        assert!(!err.contains(secret), "{err}");
    }
}

#[cfg(unix)]
#[test]
fn a_failed_write_leaves_no_temp_file() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    std::fs::create_dir_all(cache_file(dir.path())).unwrap();
    assert!(write_cache(&cache, "my-sso", b"{}").is_err());
    let names: Vec<_> = std::fs::read_dir(&cache)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["0ad374308c5a4e22f723adf10145eafad7c4031c.json"]);
}

#[tokio::test]
async fn expired_code_fails_without_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let (_stub, pending) = started_login(vec![oauth_error(
        "expired_token",
        "ExpiredTokenException:http://internal.amazon.com/coral/",
    )])
    .await;
    let err = finish(pending, &dir.path().join("cache"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("expired"), "{err}");
    assert!(!dir.path().join("cache").exists());
}

#[tokio::test]
async fn denied_login_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (_stub, pending) =
        started_login(vec![oauth_error("access_denied", "AccessDeniedException")]).await;
    let err = finish(pending, dir.path()).await.unwrap_err();
    assert!(matches!(err, Error::Denied(_)), "{err}");
}

#[tokio::test]
async fn other_failures_name_the_case_without_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let (_stub, pending) =
        started_login(vec![oauth_error("invalid_grant", "InvalidGrantException")]).await;
    let err = finish(pending, dir.path()).await.unwrap_err().to_string();
    assert!(err.contains("InvalidGrant"), "{err}");
    for secret in ["csecret", "dcode"] {
        assert!(!err.contains(secret), "{err}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn cache_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let (_stub, pending) = started_login(vec![Reply::new(200, TOKEN)]).await;
    finish(pending, &dir.path().join("cache")).await.unwrap();
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&dir.path().join("cache")), 0o700);
    assert_eq!(mode(&cache_file(dir.path())), 0o600);
    let entries = std::fs::read_dir(dir.path().join("cache")).unwrap().count();
    assert_eq!(entries, 1, "no temp file left behind");
}

#[cfg(unix)]
#[tokio::test]
async fn a_symlink_at_the_target_is_replaced_not_followed() {
    let dir = tempfile::tempdir().unwrap();
    let victim = dir.path().join("victim");
    std::fs::write(&victim, "keep").unwrap();
    std::fs::create_dir(dir.path().join("cache")).unwrap();
    std::os::unix::fs::symlink(&victim, cache_file(dir.path())).unwrap();

    let (_stub, pending) = started_login(vec![Reply::new(200, TOKEN)]).await;
    finish(pending, &dir.path().join("cache")).await.unwrap();

    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "keep");
    let meta = std::fs::symlink_metadata(cache_file(dir.path())).unwrap();
    assert!(meta.is_file());
}
