use super::*;
use crate::backend::stub::{Reply, Request, serve, serve_cut};
use crate::backend::{AwsProfile, Shared, Vars};
use crate::codec::Transfer;
use object_store::ObjectStoreExt;
use url::Url;

mod config;
mod copy;
mod delete;
#[cfg(feature = "gui")]
mod listing;
mod presign;

/// A backend for bucket `bkt` that talks to the stub at `base`.
fn stubbed(base: &str) -> S3Backend {
    S3Backend::new(
        Some("bkt"),
        &Vars::from_pairs(&[
            ("S3_ENDPOINT", base),
            ("S3_ALLOW_HTTP", "true"),
            ("S3_REGION", "us-east-1"),
            ("S3_ACCESS_KEY_ID", "k"),
            ("S3_SECRET_ACCESS_KEY", "s"),
        ]),
        None,
    )
    .expect("build")
}

/// A backend with static keys and no profile, built from `pairs`.
fn keyed(pairs: &[(&str, &str)]) -> S3Backend {
    let mut all = vec![("S3_ACCESS_KEY_ID", "k"), ("S3_SECRET_ACCESS_KEY", "s")];
    all.extend_from_slice(pairs);
    S3Backend::new(Some("bkt"), &Vars::from_pairs(&all), None).expect("build")
}

async fn signed(backend: &S3Backend) -> Url {
    backend
        .inner
        .signed_url(Method::GET, &ObjectPath::from("o"), Duration::from_secs(60))
        .await
        .expect("sign")
}

fn error_document(code: &str, message: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code>\
             <Message>{message}</Message><BucketName>bkt</BucketName>\
             <RequestId>r</RequestId></Error>"
    )
}

/// Backends for buckets `bkt` (destination) and `src bkt` on the stub at
/// `base`, of one registry.
fn copy_pair(base: &str) -> (S3Backend, S3Backend) {
    let vars = Vars::from_pairs(&copy_vars(base));
    let shared = Shared::default();
    let build = |bucket| S3Backend::with_shared(Some(bucket), &vars, None, &shared).expect("build");
    (build("bkt"), build("src"))
}

fn meta(etag: Option<&str>) -> ObjectMeta {
    ObjectMeta {
        location: ObjectPath::from("a"),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 1,
        e_tag: etag.map(str::to_owned),
        version: None,
    }
}

fn copy_vars(base: &str) -> Vec<(&str, &str)> {
    vec![
        ("S3_ENDPOINT", base),
        ("S3_ALLOW_HTTP", "true"),
        ("S3_REGION", "us-east-1"),
        ("S3_ACCESS_KEY_ID", "k"),
        ("S3_SECRET_ACCESS_KEY", "s"),
    ]
}

const DEV: &str = "[profile dev]\nregion = eu-west-3\naws_access_key_id = AKIDDEV\n\
                       aws_secret_access_key = devsecret\naws_session_token = tok\n";

/// Variables that name profile files written to a temporary directory
/// (kept alive by the returned guard), plus `extra`.
fn profiled(
    config: &str,
    credentials: Option<&str>,
    extra: &[(&str, &str)],
) -> (tempfile::TempDir, Vars) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut map: std::collections::HashMap<String, String> = extra
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let config_path = dir.path().join("config");
    std::fs::write(&config_path, config).expect("write config");
    map.insert("AWS_CONFIG_FILE".into(), config_path.display().to_string());
    if let Some(credentials) = credentials {
        let path = dir.path().join("credentials");
        std::fs::write(&path, credentials).expect("write credentials");
        map.insert(
            "AWS_SHARED_CREDENTIALS_FILE".into(),
            path.display().to_string(),
        );
    }
    (dir, Vars::map(map))
}

/// A backend for bucket `bkt` signing through the AWS profile `profile`.
fn with_aws_profile(vars: &Vars, profile: &str) -> Result<S3Backend> {
    S3Backend::new(
        Some("bkt"),
        vars,
        Some(&AwsProfile::new(profile.to_owned(), vars)),
    )
}

/// A backend for profile `profile` of `DEV`, with `extra` variables.
fn dev_backend(profile: &str, extra: &[(&str, &str)]) -> (tempfile::TempDir, S3Backend) {
    let (dir, vars) = profiled(DEV, None, extra);
    let backend = with_aws_profile(&vars, profile).expect("build");
    (dir, backend)
}
