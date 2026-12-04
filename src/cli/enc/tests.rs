use super::*;
use crate::backend::marker::MarkerStore;
use crate::encryption::{Keyring, new_keyring, rotate_keyring};
use chrono::NaiveDate;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

fn day() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 1, 1).expect("date")
}

fn write_ring(dir: &std::path::Path, text: &str) -> PathBuf {
    let path = dir.join("keyring");
    std::fs::write(&path, text).expect("write");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("mode");
    }
    path
}

/// A client over a `MarkerStore` holding `p/sub/x` encrypted under the old
/// key, and a keyring file that has been rotated since.
async fn fixture(dir: &std::path::Path) -> (ObjectStorageClient, Arc<MarkerStore>, KeyFixture) {
    let store = Arc::new(MarkerStore::default());
    let client = ObjectStorageClient::with_vars(std::collections::HashMap::new());
    client.preload_store("s3://b/", store.clone());

    let old_text = new_keyring("old", day()).expect("keyring");
    let old = Keyring::parse(&old_text).expect("parse");
    let old_id = old.status().active;
    let sealed = client.with_encryption(EncryptionConfig::new(Arc::new(old)));
    sealed
        .put("s3://b/p/sub/x", b"payload".to_vec())
        .await
        .expect("put");

    let new_text = rotate_keyring(&old_text, "new", day()).expect("rotate");
    let file = write_ring(dir, &new_text);
    (client, store, KeyFixture { file, old_id })
}

struct KeyFixture {
    file: PathBuf,
    old_id: String,
}

impl KeyFixture {
    fn source(&self) -> keyring::Source {
        keyring::Source::File(self.file.clone())
    }
}

#[tokio::test]
async fn scan_counts_a_listed_empty_marker_as_not_encrypted() {
    let dir = tempdir().expect("dir");
    let (client, store, _keys) = fixture(dir.path()).await;
    for json in [false, true] {
        let got = scan(&client, "s3://b/p/", 4, None, json).await;
        assert!(got.is_ok(), "json {json}: {got:?}");
    }
    // The marker was never read.
    assert!(
        !store
            .reads
            .lock()
            .expect("lock")
            .iter()
            .any(|p| p == "p/sub")
    );
}

#[tokio::test]
async fn reencrypt_counts_a_listed_empty_marker_as_not_encrypted() {
    let dir = tempdir().expect("dir");
    let (client, store, keys) = fixture(dir.path()).await;

    for dry_run in [true, false] {
        let opts = ReencryptOptions {
            from: keys.old_id.clone(),
            before: None,
            dry_run,
        };
        let got = reencrypt(&client, Some(keys.source()), "s3://b/p/", opts, 4).await;
        assert!(got.is_ok(), "dry_run {dry_run}: {got:?}");
    }
    assert!(
        !store
            .reads
            .lock()
            .expect("lock")
            .iter()
            .any(|p| p == "p/sub")
    );
}

#[tokio::test]
async fn a_large_object_takes_the_large_weight_only_when_it_is_rewritten() {
    use std::time::Duration;
    let dir = tempdir().expect("dir");
    let (client, _store, keys) = fixture(dir.path()).await;
    let ring = keyring::open(keys.source()).await.expect("ring");
    client
        .put("s3://b/plain", b"text".to_vec())
        .await
        .expect("put");
    let client = client.with_encryption(EncryptionConfig::new(ring));
    let large = 16 * 1024 * 1024;
    let jobs = 4;
    // Three of the four permits are taken, so only a one-permit call can run.
    let budget = Semaphore::new(jobs);
    let held = budget.acquire_many(3).await.expect("permits");
    let run = |url: &'static str| {
        let opts = ReencryptOptions {
            from: keys.old_id.clone(),
            before: None,
            dry_run: false,
        };
        let probe = ReencryptOptions {
            dry_run: true,
            ..opts.clone()
        };
        let (client, budget) = (&client, &budget);
        async move {
            let got = reencrypt_one(client, budget, url, large, &opts, &probe, jobs);
            tokio::time::timeout(Duration::from_millis(300), got).await
        }
    };

    // A plain object is decided on the probe alone.
    let got = run("s3://b/plain").await.expect("no large weight");
    assert_eq!(got.expect("outcome"), Reencrypted::NotEncrypted);

    // Under the `from` key: the rewrite waits for the large weight.
    assert!(run("s3://b/p/sub/x").await.is_err());
    drop(held);
    let got = run("s3://b/p/sub/x").await.expect("free");
    assert_eq!(got.expect("outcome"), Reencrypted::Rewritten);
}

#[test]
fn scan_counts_move_each_key_id_in_and_tally_the_rest() {
    let mut counts = ScanCounts::default();
    counts.add(Scanned::Encrypted(vec!["a".into(), "b".into()]));
    counts.add(Scanned::Encrypted(vec!["a".into()]));
    counts.add(Scanned::Encrypted(vec![]));
    counts.add(Scanned::NotEncrypted);
    counts.add(Scanned::Unreadable("x".into()));
    let keys: Vec<_> = counts.keys.iter().map(|(k, n)| (k.as_str(), *n)).collect();
    assert_eq!(keys, [("a", 2), ("b", 1)]);
    assert_eq!(
        (counts.no_key, counts.not_encrypted, counts.unreadable),
        (1, 1, 1)
    );
}

#[test]
fn scan_lines_name_the_status_and_filter_by_key() {
    let encrypted = Scanned::Encrypted(vec!["k1".into()]);
    assert_eq!(
        scan_line("s3://b/o", &encrypted, true, None).as_deref(),
        Some(r#"{"url":"s3://b/o","key_ids":["k1"],"status":"encrypted"}"#)
    );
    assert_eq!(
        scan_line("s3://b/o", &Scanned::Unreadable("bad".into()), true, None).as_deref(),
        Some(r#"{"url":"s3://b/o","key_ids":[],"status":"unreadable","error":"bad"}"#)
    );
    assert_eq!(
        scan_line("s3://b/o", &encrypted, false, Some("k1")).as_deref(),
        Some("s3://b/o")
    );
    assert_eq!(scan_line("s3://b/o", &encrypted, false, Some("k2")), None);
    assert_eq!(scan_line("s3://b/o", &encrypted, false, None), None);
}

#[tokio::test]
async fn drain_reports_items_in_flight_when_the_listing_fails() {
    use futures::FutureExt;
    let in_flight: Vec<futures::future::BoxFuture<'static, Result<i32, StorageError>>> = vec![
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(1)
        }
        .boxed(),
        async { Err(StorageError::Generic("listing failed".into())) }.boxed(),
    ];
    let results = futures::stream::iter(in_flight).buffer_unordered(2);

    let mut seen = Vec::new();
    let listing = drain(results, |n| {
        seen.push(n);
        None
    })
    .await
    .expect("drain");

    assert_eq!(seen, [1], "the item in flight is still reported");
    assert_eq!(listing.errors, 1);
    assert!(matches!(listing.first, Some(StorageError::Generic(_))));
}

#[tokio::test]
async fn drain_counts_every_listing_error_and_keeps_the_first() {
    let results = futures::stream::iter([
        Err(StorageError::Generic("first".into())),
        Ok(7),
        Err(StorageError::Generic("second".into())),
    ]);
    let mut seen = Vec::new();
    let listing = drain(results, |n| {
        seen.push(n);
        None
    })
    .await
    .expect("drain");
    assert_eq!(seen, [7]);
    assert_eq!(listing.errors, 2);
    assert_eq!(
        listing.first.expect("first").to_string(),
        "Generic error: first"
    );
}
