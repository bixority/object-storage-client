use super::*;

fn loc(text: &str) -> Location {
    Location::parse(text).expect("parses")
}

#[test]
fn contains_ignores_how_a_path_is_encoded() {
    // `parse` keeps `(` and `+`; `child_dir` encodes them.
    for name in ["a (1)", "a+b"] {
        let child = loc("file:///u/").child_dir(name).expect("valid name");
        let below = loc(&format!("file:///u/{name}/b/"));
        assert!(child.contains(&below), "{name}: {below:?}");
        assert!(child.same_folder(&loc(&format!("file:///u/{name}/"))));
    }
    assert!(!loc("file:///u/a/").contains(&loc("file:///u/ab/")));
    assert!(!loc("file:///u/a/").same_folder(&loc("file:///u/a/b/")));
    assert!(!loc("s3://b/a/").contains(&loc("gs://b/a/")));
}

#[test]
fn parse_adds_trailing_slash() {
    assert_eq!(loc("s3://b/p").as_str(), "s3://b/p/");
}

#[test]
fn parse_error_is_text() {
    let err = Location::parse("nope://x").expect_err("must fail");
    assert_ne!(err, "");
}

#[test]
fn parse_refuses_a_query_or_fragment() {
    for text in ["file:///tmp/x?q=1", "s3://b/p#f", "s3://b/?"] {
        assert!(Location::parse(text).is_err(), "{text}");
    }
}

#[test]
fn parent_stops_at_bucket_root() {
    let a = loc("s3://b/p/q/");
    let b = a.parent().expect("parent");
    assert_eq!(b.as_str(), "s3://b/p/");
    let c = b.parent().expect("parent");
    assert_eq!(c.as_str(), "s3://b/");
    assert!(c.is_root());
    assert!(!c.is_provider_root());
    let root = c.parent().expect("provider root");
    assert_eq!(root.as_str(), "s3:///");
    assert_eq!(root.parent(), None);
}

#[test]
fn has_parent_agrees_with_parent() {
    for text in [
        "s3://",
        "gs:///",
        "s3://b/",
        "s3://b/p/",
        "az://c/p/q/",
        "file:///",
        "file:///a/",
        "file:///a/b/",
    ] {
        let at = loc(text);
        assert_eq!(at.has_parent(), at.parent().is_some(), "{text}");
    }
}

#[test]
fn a_provider_root_is_a_location_that_opens_buckets() {
    for (text, root) in [
        ("s3://", "s3:///"),
        ("gs:///", "gs:///"),
        ("az://", "az:///"),
    ] {
        let at = loc(text);
        assert_eq!(at.as_str(), root);
        assert!(at.is_root() && at.is_provider_root());
        assert_eq!(at.parent(), None);
    }
    assert_eq!(loc("s3://").scheme(), "s3");
    let bucket = loc("s3://").child_dir("My_bucket.1").expect("bucket");
    assert_eq!(bucket.as_str(), "s3://My_bucket.1/");
    assert_eq!(bucket.parent(), Some(loc("s3://")));
    assert_eq!(
        loc("gs://").child_dir("b").expect("bucket").as_str(),
        "gs://b/"
    );
    assert_eq!(loc("s3://").child_dir("a/b"), None);
    assert_eq!(loc("s3://").child_dir(".."), None);
    assert!(!loc("file:///").is_provider_root());
    assert_eq!(loc("file:///").parent(), None);
}

#[test]
fn file_root() {
    assert_eq!(loc("file:///").parent(), None);
}

#[test]
fn child_round_trip() {
    let root = loc("s3://b/");
    let dir = root.child_dir("a b").expect("plain name");
    assert_eq!(dir.as_str(), "s3://b/a%20b/");
    assert_eq!(
        root.child_object("x/y z").as_deref(),
        Some("s3://b/x/y%20z")
    );
}

#[test]
fn child_rejects_dot_segments() {
    let p = loc("s3://b/p/");
    assert_eq!(p.child_dir(".."), None);
    assert_eq!(p.child_dir("."), None);
    assert_eq!(p.child_dir(""), None);
    assert_eq!(p.child_object("a/../b"), None);
    assert_eq!(p.child_object("./a"), None);
    assert_eq!(p.child_object(".."), None);
    assert_eq!(p.child_object("a//b"), None);
    assert_eq!(p.child_object(""), None);
    assert_eq!(
        p.child_object("a.b/..c").as_deref(),
        Some("s3://b/p/a.b/..c")
    );
}

#[test]
fn contains_self_and_below() {
    let p = loc("s3://b/p/");
    assert!(p.contains(&p));
    assert!(p.contains(&loc("s3://b/p/q/")));
    assert!(!p.contains(&loc("s3://b/pq/")));
}

#[test]
fn display_hides_credentials() {
    assert!(!loc("https://u:pw@h/x/").display().contains("pw"));
}

#[cfg(windows)]
#[test]
fn windows_drive_path() {
    assert!(loc(r"C:\data").as_str().starts_with("file:///C:/data/"));
}

#[test]
fn parent_chain_of_empty_segments_ends_at_the_bucket_root() {
    let mut at = loc("s3://b//p/");
    let mut chain = vec![at.as_str().to_owned()];
    while let Some(up) = at.parent() {
        chain.push(up.as_str().to_owned());
        at = up;
    }
    assert_eq!(chain, ["s3://b//p/", "s3://b//", "s3://b/", "s3:///"]);
    assert!(at.is_provider_root());
}
