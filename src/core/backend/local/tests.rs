use super::*;

#[cfg(unix)]
#[test]
fn fs_path_matches_object_store() {
    let fs = LocalFileSystem::new();
    for p in ["tmp/a b", "a", "a/b/c", "with space/x%20y"] {
        let path = ObjectPath::from(p);
        assert_eq!(
            fs_path(&path).expect("maps"),
            fs.path_to_filesystem(&path).expect("maps"),
            "{p}"
        );
    }
}

#[cfg(windows)]
#[test]
fn windows_drive_paths_map_to_drive_paths() {
    assert_eq!(
        fs_path(&ObjectPath::from("C:/x")).expect("maps"),
        PathBuf::from(r"C:\x")
    );
    assert_eq!(
        fs_path(&ObjectPath::from("C:")).expect("maps"),
        PathBuf::from(r"C:\")
    );
    let err = fs_path(&ObjectPath::from("x")).err();
    assert!(matches!(err, Some(Error::InvalidInput(_))), "{err:?}");
}

#[tokio::test]
async fn buckets_round_trip_on_a_temp_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = ObjectPath::from_absolute_path(dir.path().join("new/bucket")).expect("path");
    let backend = LocalBackend::new();
    assert!(!backend.bucket_exists(&path).await.expect("exists"));
    backend.create_bucket(&path).await.expect("create");
    assert!(backend.bucket_exists(&path).await.expect("exists"));
}

/// One read of a directory gives its folders, files and link names; a
/// staging-named link is hidden, a token gives an empty page, and a
/// missing directory or a file is an empty page.
#[cfg(all(unix, feature = "gui"))]
#[tokio::test]
async fn list_page_names_the_links_from_one_walk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let top = dir.path().join("top");
    std::fs::create_dir_all(top.join("sub")).expect("mkdir");
    std::fs::write(top.join("real.txt"), b"r").expect("write");
    std::os::unix::fs::symlink("real.txt", top.join("link")).expect("link");
    std::os::unix::fs::symlink("real.txt", top.join("hidden#123")).expect("link");
    std::os::unix::fs::symlink("sub", top.join("dirlink")).expect("link");
    let backend = LocalBackend::new();
    let at = |p: &std::path::Path| ObjectPath::from_absolute_path(p).expect("path");
    let page = backend.list_page(&at(&top), 10, None).await.expect("page");
    assert_eq!(page.prefixes, [at(&top.join("sub"))]);
    let objects: Vec<_> = page.objects.iter().map(|o| o.location.clone()).collect();
    assert_eq!(objects, [at(&top.join("real.txt"))]);
    let mut links = page.links.clone();
    links.sort();
    assert_eq!(links, ["dirlink", "link"]);
    assert_eq!(page.next, None);

    let token = backend.list_page(&at(&top), 10, Some("t".into())).await;
    assert_eq!(token.expect("token"), ListPage::default());
    for gone in [top.join("missing"), top.join("real.txt")] {
        let page = backend.list_page(&at(&gone), 10, None).await;
        assert_eq!(page.expect("empty"), ListPage::default(), "{gone:?}");
    }
}

/// `outside/{x,y/z}` beside `top/{real.txt,sub/inner.txt,data -> ../outside,
/// f -> ../outside/x}`.
#[cfg(unix)]
fn linked_tree() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    std::fs::create_dir_all(root.join("outside/y")).expect("mkdir");
    std::fs::create_dir_all(root.join("top/sub")).expect("mkdir");
    std::fs::write(root.join("outside/x"), "x").expect("write");
    std::fs::write(root.join("outside/y/z"), "z").expect("write");
    std::fs::write(root.join("top/real.txt"), "r").expect("write");
    std::fs::write(root.join("top/sub/inner.txt"), "i").expect("write");
    std::os::unix::fs::symlink("../outside", root.join("top/data")).expect("link");
    std::os::unix::fs::symlink("../outside/x", root.join("top/f")).expect("link");
    dir
}

#[cfg(unix)]
fn object_path_of(path: &std::path::Path) -> ObjectPath {
    ObjectPath::from_absolute_path(path).expect("absolute")
}

#[cfg(unix)]
async fn names(store: &Arc<dyn ObjectStore>, prefix: &ObjectPath) -> Vec<String> {
    use futures::TryStreamExt;
    let mut names: Vec<_> = store
        .list(Some(prefix))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .expect("list");
    names.sort();
    names
}

#[cfg(unix)]
#[tokio::test]
async fn list_skips_symlinks() {
    let dir = linked_tree();
    let store = LocalBackend::new().store().clone();
    let top = object_path_of(&dir.path().join("top"));
    let got = names(&store, &top).await;
    let want: Vec<_> = ["real.txt", "sub/inner.txt"]
        .iter()
        .map(|n| format!("{top}/{n}"))
        .collect();
    assert_eq!(got, want);
}

#[cfg(unix)]
#[tokio::test]
async fn list_resolves_a_symlinked_prefix_as_named() {
    let dir = linked_tree();
    let store = LocalBackend::new().store().clone();
    let data = object_path_of(&dir.path().join("top/data"));
    let got = names(&store, &data).await;
    assert_eq!(got, [format!("{data}/x"), format!("{data}/y/z")]);
}

#[cfg(unix)]
#[tokio::test]
async fn list_with_delimiter_skips_symlinks() {
    let dir = linked_tree();
    let store = LocalBackend::new().store().clone();
    let top = object_path_of(&dir.path().join("top"));
    let listed = store.list_with_delimiter(Some(&top)).await.expect("list");
    let folders: Vec<_> = listed
        .common_prefixes
        .iter()
        .map(ToString::to_string)
        .collect();
    let objects: Vec<_> = listed
        .objects
        .iter()
        .map(|m| m.location.to_string())
        .collect();
    assert_eq!(folders, [format!("{top}/sub")]);
    assert_eq!(objects, [format!("{top}/real.txt")]);
}

#[cfg(unix)]
#[tokio::test]
async fn list_names_with_percent_and_space_round_trip() {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("d")).expect("mkdir");
    std::fs::write(dir.path().join("d/a b%20c.txt"), "v").expect("write");
    let store = LocalBackend::new().store().clone();
    let prefix = object_path_of(&dir.path().join("d"));
    let listed: Vec<_> = store.list(Some(&prefix)).try_collect().await.expect("list");
    let [meta] = listed.as_slice() else {
        panic!("{listed:?}");
    };
    assert_eq!(meta.location.filename(), Some("a b%20c.txt"));
    let got = store.get(&meta.location).await.expect("get");
    assert_eq!(got.bytes().await.expect("bytes").as_ref(), b"v");
}

#[cfg(unix)]
#[tokio::test]
async fn listed_e_tag_equals_head_e_tag() {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    let dir = linked_tree();
    let store = LocalBackend::new().store().clone();
    let top = object_path_of(&dir.path().join("top"));
    let listed: Vec<_> = store.list(Some(&top)).try_collect().await.expect("list");
    assert_eq!(listed.len(), 2);
    for meta in listed {
        let head = store.head(&meta.location).await.expect("head");
        assert!(meta.e_tag.is_some());
        assert_eq!(meta, head);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn list_with_offset_honours_the_offset() {
    use futures::TryStreamExt;
    let dir = tempfile::tempdir().expect("tempdir");
    for n in ["a", "b", "c"] {
        std::fs::write(dir.path().join(n), n).expect("write");
    }
    // A link after the offset is still skipped.
    #[cfg(unix)]
    std::os::unix::fs::symlink(dir.path().join("a"), dir.path().join("d")).expect("link");
    let store = LocalBackend::new().store().clone();
    let prefix = object_path_of(dir.path());
    let offset = prefix.clone().join("a");
    let mut got: Vec<_> = store
        .list_with_offset(Some(&prefix), &offset)
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .expect("list");
    got.sort();
    assert_eq!(got, [format!("{prefix}/b"), format!("{prefix}/c")]);
}

#[cfg(unix)]
#[tokio::test]
async fn a_missing_prefix_lists_empty() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalBackend::new().store().clone();
    let prefix = object_path_of(&dir.path().join("gone"));
    assert_eq!(names(&store, &prefix).await, Vec::<String>::new());
    let listed = store
        .list_with_delimiter(Some(&prefix))
        .await
        .expect("list");
    assert!(listed.objects.is_empty() && listed.common_prefixes.is_empty());
}

#[cfg(unix)]
#[test]
fn list_without_a_runtime_skips_symlinks() {
    use futures::TryStreamExt;
    let dir = linked_tree();
    let store = LocalBackend::new().store().clone();
    let top = object_path_of(&dir.path().join("top"));
    let listed: Vec<_> =
        futures::executor::block_on(store.list(Some(&top)).try_collect()).expect("list");
    assert_eq!(listed.len(), 2, "{listed:?}");
}
