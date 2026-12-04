use super::*;
use futures::TryStreamExt;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

fn store(dir: &tempfile::TempDir) -> LocalFileSystem {
    LocalFileSystem::new_with_prefix(dir.path()).unwrap()
}

#[tokio::test]
async fn whole_files_and_ranges_are_read_byte_exact() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir);
    let want = data(3 * usize::try_from(FILE_CHUNK).unwrap() + 12_345);
    let path = ObjectPath::from("f");
    store.put(&path, want.clone().into()).await.unwrap();

    let all = body_stream(store.get(&path).await.unwrap());
    let chunks: Vec<Bytes> = all.try_collect().await.unwrap();
    assert!(chunks.iter().all(|c| c.len() as u64 <= FILE_CHUNK));
    assert!(chunks.len() <= 5, "{} chunks", chunks.len());
    assert_eq!(chunks.concat(), want);

    for (start, end) in [
        (0, 1),
        (7, 7 + FILE_CHUNK),
        (FILE_CHUNK - 1, 2 * FILE_CHUNK + 1),
        (100, want.len() as u64),
    ] {
        let options = GetOptions {
            range: Some(GetRange::Bounded(start..end)),
            ..GetOptions::default()
        };
        let got = store.get_opts(&path, options).await.unwrap();
        let body: Vec<Bytes> = body_stream(got).try_collect().await.unwrap();
        assert_eq!(
            body.concat(),
            want[usize::try_from(start).unwrap()..usize::try_from(end).unwrap()],
            "{start}..{end}"
        );
    }
}

#[tokio::test]
async fn a_file_that_shrinks_mid_read_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir);
    let path = ObjectPath::from("f");
    let len = 4 * usize::try_from(FILE_CHUNK).unwrap();
    store.put(&path, data(len).into()).await.unwrap();

    let mut body = body_stream(store.get(&path).await.unwrap());
    let first = body.next().await.unwrap().unwrap();
    assert_eq!(first.len() as u64, FILE_CHUNK);
    let local = dir.path().join("f");
    std::fs::OpenOptions::new()
        .write(true)
        .open(local)
        .unwrap()
        .set_len(FILE_CHUNK + 10)
        .unwrap();

    let mut got = first.len();
    let mut failed = false;
    while let Some(item) = body.next().await {
        match item {
            Ok(chunk) => got += chunk.len(),
            Err(e) => {
                assert!(e.to_string().contains("shortened"), "{e}");
                failed = true;
                break;
            }
        }
    }
    assert!(failed, "a shrunken file must not end the body cleanly");
    assert!(got < len);
}

#[tokio::test]
async fn a_file_shorter_than_its_range_is_an_error_not_eof() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir);
    let path = ObjectPath::from("f");
    store.put(&path, data(1000).into()).await.unwrap();
    let got = store.get(&path).await.unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("f"))
        .unwrap()
        .set_len(10)
        .unwrap();
    assert!(body_stream(got).try_collect::<Vec<_>>().await.is_err());
}

#[tokio::test]
async fn into_parts_moves_the_metadata_out_with_the_body() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir);
    let path = ObjectPath::from("f");
    store.put(&path, data(1000).into()).await.unwrap();

    let got = store.get(&path).await.unwrap();
    let want = got.meta.clone();
    let (meta, attributes, body) = into_parts(got);
    assert_eq!(meta, want);
    assert!(attributes.is_empty());
    let body: Vec<Bytes> = body.try_collect().await.unwrap();
    assert_eq!(body.concat(), data(1000));
}

#[tokio::test]
async fn a_prefix_is_cut_at_the_limit_and_a_short_body_is_whole() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir);
    let path = ObjectPath::from("f");
    store.put(&path, data(1000).into()).await.unwrap();
    let body = body_stream(store.get(&path).await.unwrap());
    assert_eq!(read_prefix(body, 10).await.unwrap(), data(1000)[..10]);
    let body = body_stream(store.get(&path).await.unwrap());
    assert_eq!(read_prefix(body, 5000).await.unwrap().len(), 1000);
}
