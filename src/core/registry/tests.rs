use super::*;
use crate::url::object_path;
use object_store::path::Path as ObjectPath;

#[cfg(feature = "gui")]
#[test]
fn an_isolated_registry_honours_the_system_proxy() {
    let proxy = |r: &StoreRegistry| {
        matches!(
            r.vars,
            Vars::Map {
                system_proxy: true,
                ..
            }
        )
    };
    let isolated = StoreRegistry::isolated(HashMap::new());
    assert!(proxy(&isolated));
    assert!(proxy(&isolated.with_profile("p".into())));
    assert!(!proxy(&StoreRegistry::with_vars(HashMap::new())));
}

/// A stub that answers bucket calls with 302 to a second stub: they fail
/// and the second stub receives nothing.
#[tokio::test]
async fn bucket_calls_do_not_follow_redirects() {
    use crate::backend::stub::{Reply, serve};
    let target = serve(vec![Reply::new(200, "")]).await;
    let location: &'static str = Box::leak(format!("{}/bkt", target.base).into_boxed_str());
    let first = serve(vec![
        Reply::new(302, "").header("Location", location),
        Reply::new(302, "").header("Location", location),
    ])
    .await;
    let vars = HashMap::from(
        [
            ("S3_ENDPOINT", first.base.as_str()),
            ("S3_ALLOW_HTTP", "true"),
            ("S3_REGION", "us-east-1"),
            ("S3_ACCESS_KEY_ID", "k"),
            ("S3_SECRET_ACCESS_KEY", "s"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned())),
    );
    let registry = StoreRegistry::with_vars(vars);
    let url = Url::parse("s3://bkt").expect("url");
    let backend = registry.backend(&url).expect("resolve");
    let err = backend
        .bucket_exists(&ObjectPath::default())
        .await
        .expect_err("302");
    assert!(err.to_string().contains("302"), "{err}");
    let err = backend
        .create_bucket(&ObjectPath::default())
        .await
        .expect_err("302");
    assert!(err.to_string().contains("302"), "{err}");
    assert_eq!(first.requests().len(), 2);
    assert!(target.requests().is_empty());
}

#[cfg(feature = "http")]
#[test]
fn backends_are_keyed_on_scheme_userinfo_host_and_port() {
    let registry = StoreRegistry::default();
    let build = |url: &str| {
        registry
            .backend(&Url::parse(url).expect("url"))
            .expect("resolve");
        registry.len()
    };
    assert_eq!(build("http://h/a?x=1"), 1);
    // Path and query do not matter.
    assert_eq!(build("http://h/b"), 1);
    assert_eq!(build("https://h/a"), 2);
    assert_eq!(build("http://h:8080/a"), 3);
    assert_eq!(build("http://u@h/a"), 4);
    assert_eq!(build("http://u:p@h/a"), 5);
    assert_eq!(build("http://other/a"), 6);
}

/// Variables naming a config file in `dir` that holds profile `p` with
/// static keys and a region.
fn profile_vars(dir: &tempfile::TempDir) -> (std::path::PathBuf, HashMap<String, String>) {
    let path = dir.path().join("config");
    std::fs::write(
        &path,
        "[profile p]\nregion = eu-west-3\naws_access_key_id = AKIDP\n\
             aws_secret_access_key = s\n",
    )
    .expect("write");
    let vars = HashMap::from([("AWS_CONFIG_FILE".to_owned(), path.display().to_string())]);
    (path, vars)
}

fn s3(registry: &StoreRegistry, bucket: &str) -> Arc<dyn Backend> {
    let url = Url::parse(&format!("s3://{bucket}/x")).expect("url");
    registry.backend(&url).expect("resolve")
}

#[test]
fn one_registry_shares_profile_credentials_across_buckets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, vars) = profile_vars(&dir);
    let registry = StoreRegistry::with_vars(vars).with_profile("p".into());
    let (a, b) = (s3(&registry, "a"), s3(&registry, "b"));
    let (id, region) = a.s3_signing().expect("s3 backend");
    assert_eq!(region, "eu-west-3");
    assert_eq!(Some((id, region)), b.s3_signing());
    let shared = registry.profile.as_ref().expect("profile").credentials();
    assert_eq!(id, Arc::as_ptr(&shared).cast());
}

#[test]
fn credentials_survive_eviction_and_belong_to_one_registry() {
    let vars = || {
        Vars::map(HashMap::from([
            ("AWS_REGION".to_owned(), "eu-west-1".to_owned()),
            ("AWS_ACCESS_KEY_ID".to_owned(), "k".to_owned()),
            ("AWS_SECRET_ACCESS_KEY".to_owned(), "s".to_owned()),
        ]))
    };
    let registry = StoreRegistry::with_capacity(1, vars());
    let first = s3(&registry, "a").s3_signing().expect("s3 backend");
    // Each of these evicts the previous backend.
    let (b, c) = (s3(&registry, "b"), s3(&registry, "c"));
    assert_eq!(registry.len(), 1);
    assert_eq!(b.s3_signing(), Some(first.clone()));
    assert_eq!(c.s3_signing(), Some(first.clone()));
    assert_eq!(s3(&registry, "a").s3_signing(), Some(first.clone()));
    let other = StoreRegistry::with_capacity(1, vars());
    assert_ne!(s3(&other, "a").s3_signing().expect("s3 backend").0, first.0);
}

#[cfg(feature = "gui")]
#[test]
fn a_learned_bucket_region_replaces_the_backend_and_the_resolved_chain() {
    let registry = StoreRegistry::with_vars(HashMap::from([
        ("AWS_REGION".to_owned(), "eu-west-1".to_owned()),
        ("AWS_ACCESS_KEY_ID".to_owned(), "k".to_owned()),
        ("AWS_SECRET_ACCESS_KEY".to_owned(), "s".to_owned()),
    ]));
    let url = Url::parse("s3://a/x").expect("url");
    let region = |b: &Arc<dyn Backend>| b.s3_signing().expect("s3 backend").1;
    let first = s3(&registry, "a");
    assert_eq!(region(&first), "eu-west-1");
    // Nothing learned: nothing is evicted.
    assert!(!registry.evict_for_learned_region(&url));
    registry.shared.learn_region("a", "eu-central-1");
    assert!(registry.evict_for_learned_region(&url));
    assert_eq!(registry.len(), 0);
    let second = s3(&registry, "a");
    assert_eq!(region(&second), "eu-central-1");
    // The rebuilt backend already agrees: no further eviction.
    assert!(!registry.evict_for_learned_region(&url));
    assert!(Arc::ptr_eq(&second, &s3(&registry, "a")));
    // Other buckets and other schemes are untouched.
    assert_eq!(region(&s3(&registry, "b")), "eu-west-1");
    let gs = Url::parse("gs://a/x").expect("url");
    assert!(!registry.evict_for_learned_region(&gs));
}

#[test]
fn profile_files_are_read_once_per_registry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (path, vars) = profile_vars(&dir);
    let registry = StoreRegistry::with_capacity(1, Vars::map(vars)).with_profile("p".into());
    let first = s3(&registry, "a").s3_signing().expect("s3 backend");
    assert_eq!(registry.len(), 1);
    std::fs::remove_file(&path).expect("remove");
    // Each of these evicts the previous backend; the deleted file is not
    // read again because the profile state belongs to the registry.
    let (b, c) = (s3(&registry, "b"), s3(&registry, "c"));
    assert_eq!(registry.len(), 1);
    assert!(!Arc::ptr_eq(&b, &c));
    assert_eq!(first.1, "eu-west-3");
    assert_eq!(b.s3_signing(), Some(first.clone()));
    assert_eq!(c.s3_signing(), Some(first));
}

#[test]
fn each_profile_registry_has_its_own_stores() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, vars) = profile_vars(&dir);
    let plain = StoreRegistry::with_vars(vars);
    let (a, b) = (
        plain.with_profile("p".into()),
        plain.with_profile("p".into()),
    );
    let (a1, b1) = (s3(&a, "bkt"), s3(&b, "bkt"));
    assert!(!Arc::ptr_eq(&a1, &b1));
    assert!(Arc::ptr_eq(&a1, &s3(&a, "bkt")));
    assert!(Arc::ptr_eq(&b1, &s3(&b, "bkt")));
    assert_eq!((a.len(), b.len(), plain.len()), (1, 1, 0));
}

#[cfg(feature = "http")]
#[test]
fn a_pair_of_one_origin_shares_a_backend_in_a_full_cache() {
    let registry = StoreRegistry::with_capacity(1, Vars::map(HashMap::new()));
    let url = |u: &str| Url::parse(u).expect("url");
    registry.backend(&url("http://full/x")).expect("fill");

    // A pair of one origin shares one backend.
    let (a, b) = registry
        .backends(&url("http://c/x"), &url("http://c/y%20z"))
        .expect("pair");
    assert!(Arc::ptr_eq(&a, &b));

    // Other origins stay separate: no normalisation beyond the cache key.
    let (a, b) = registry
        .backends(&url("http://c/x"), &url("http://d/x"))
        .expect("pair");
    assert!(!Arc::ptr_eq(&a, &b));
    assert_eq!(registry.len(), 1);
}

#[cfg(feature = "http")]
#[test]
fn lru_evicts_the_least_recently_used_backend() {
    let registry = StoreRegistry::with_capacity(2, Vars::map(HashMap::new()));
    let resolve = |url: &str| {
        registry
            .backend(&Url::parse(url).expect("url"))
            .expect("resolve")
    };
    let (a, b) = (resolve("http://a/x"), resolve("http://b/x"));
    // Using `a` again makes `b` the oldest.
    assert!(Arc::ptr_eq(&a, &resolve("http://a/y")));
    let c = resolve("http://c/x");
    assert_eq!(registry.len(), 2);

    assert!(Arc::ptr_eq(&a, &resolve("http://a/z")));
    assert!(Arc::ptr_eq(&c, &resolve("http://c/y")));
    assert_eq!(registry.len(), 2);
    // `b` was evicted: it is rebuilt, and the old Arc stays usable.
    let b2 = resolve("http://b/y");
    assert!(!Arc::ptr_eq(&b, &b2));
    assert_eq!(b.scheme(), "http");
    assert_eq!(registry.len(), 2);
}

fn mapped() -> StoreRegistry {
    StoreRegistry::with_vars(HashMap::from([(
        "AWS_REGION".to_owned(),
        "us-east-1".to_owned(),
    )]))
}

#[test]
fn s3_bucket_only_urls_have_an_empty_path() {
    // This used to panic on `&url.path()[1..]`.
    let url = Url::parse("s3://bucket").expect("url");
    let backend = mapped().backend(&url).expect("resolve");
    let path = object_path(&url).expect("path");
    assert_eq!(backend.scheme(), "s3");
    assert_eq!(path.as_ref(), "");
}

#[test]
fn s3_keys_drop_the_leading_slash() {
    let url = Url::parse("s3://bucket/path").expect("url");
    let backend = mapped().backend(&url).expect("resolve");
    let path = object_path(&url).expect("path");
    assert_eq!(backend.scheme(), "s3");
    assert_eq!(path.as_ref(), "path");
}

#[test]
fn s3_backends_are_cached_by_bucket() {
    let registry = mapped();
    let resolve = |url: &str| {
        registry
            .backend(&Url::parse(url).expect("url"))
            .expect("resolve")
    };
    let (a, b) = (resolve("s3://bucket"), resolve("s3://bucket/path"));
    assert!(Arc::ptr_eq(&a, &b));
    assert!(!Arc::ptr_eq(&a, &resolve("s3://other/path")));
    assert_eq!(registry.len(), 2);
}

#[test]
fn file_urls_ignore_the_host() {
    // The authority ("tmp") is the host and "/path" the path; the file
    // backend ignores the host.
    let url = Url::parse("file://tmp/path").expect("url");
    let backend = mapped().backend(&url).expect("resolve");
    let path = object_path(&url).expect("path");
    assert_eq!(backend.scheme(), "file");
    assert_eq!(path.as_ref(), "path");
}
