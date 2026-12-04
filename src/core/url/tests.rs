use super::*;
use std::path::PathBuf;

#[test]
fn child_url_encodes_each_segment() {
    assert_eq!(
        child_url("s3://b/p/", ["a b", "c%d", "é#?"]),
        "s3://b/p/a%20b/c%25d/%C3%A9%23%3F"
    );
    assert_eq!(child_url("file:///t/", ["x"]), "file:///t/x");
    assert_eq!(child_url("s3://b/", ["d", "e.txt"]), "s3://b/d/e.txt");
}

#[cfg(feature = "gui")]
#[test]
fn provider_roots_are_bucket_schemes_without_a_bucket() {
    let root = |u: &str| provider_root(&Url::parse(u).expect("url")).map(str::to_owned);
    for (url, scheme) in [
        ("s3://", "s3"),
        ("s3:///", "s3"),
        ("gs:///", "gs"),
        ("gcs://", "gcs"),
        ("az:///", "az"),
        ("abfss:///", "abfss"),
    ] {
        assert_eq!(root(url).as_deref(), Some(scheme), "{url}");
    }
    for url in [
        "s3://b",
        "s3://b/",
        "s3:///x",
        "file:///",
        "http://h/",
        "ftp://h/",
    ] {
        assert_eq!(root(url), None, "{url}");
    }
}

fn parts(url: &str) -> Result<Vec<String>> {
    let url = Url::parse(url).expect("url");
    let path = object_path(&url)?;
    Ok(path.parts().map(|p| p.as_ref().to_owned()).collect())
}

#[cfg(unix)]
#[test]
fn local_dot_segments_resolve_lexically() {
    let url = parse_url("/a/b/../c").expect("parse");
    assert_eq!(url.as_str(), "file:///a/c");
    assert_eq!(parts(url.as_str()).expect("parts"), ["a", "c"]);
    assert_eq!(parse_url("/a/./b").expect("parse").as_str(), "file:///a/b");
    // `from_file_path` escapes the percent sign, so this is a file name.
    let url = parse_url("/a/%2e%2e").expect("parse");
    assert_eq!(parts(url.as_str()).expect("parts"), ["a", "%2e%2e"]);
}

#[test]
fn a_control_character_in_a_path_is_escaped_in_the_error() {
    let url = Url::parse("s3://b/%1b]52;c;x%07").expect("url");
    let Err(Error::InvalidInput(message)) = object_path(&url) else {
        panic!("a control character in the path is invalid");
    };
    assert!(message.contains("\\u{1b}"), "{message}");
    assert!(
        !message.chars().any(crate::text::is_unsafe_char),
        "{message}"
    );
}

fn no_cwd() -> std::io::Result<PathBuf> {
    panic!("the working directory was read")
}

#[cfg(unix)]
#[test]
fn tilde_paths_use_the_given_home() {
    let home = || Some(PathBuf::from("/home/u"));
    let parse = |p| parse_url_with(p, home, no_cwd).expect("parse").0;
    assert_eq!(parse("~").as_str(), "file:///home/u");
    assert_eq!(parse("~/t.txt").as_str(), "file:///home/u/t.txt");
    assert!(matches!(
        parse_url_with("~", || None, no_cwd),
        Err(Error::Generic(_))
    ));
}

#[cfg(unix)]
#[test]
fn relative_paths_use_the_given_cwd() {
    let cwd = || Ok(PathBuf::from("/w"));
    let no_home = || -> Option<PathBuf> { panic!("the home directory was read") };
    let parse = |p| parse_url_with(p, no_home, cwd).expect("parse").0;
    assert_eq!(parse("rel/x").as_str(), "file:///w/rel/x");
    assert_eq!(parse("../x").as_str(), "file:///x");
    assert_eq!(parse("out/").as_str(), "file:///w/out/");
}

#[cfg(unix)]
#[test]
fn a_single_letter_scheme_is_a_local_path() {
    // `c:/x` is not the URL scheme `c`: below the working directory on Unix.
    let (url, is_url) = parse_url_with("c:/x", || None, || Ok(PathBuf::from("/w"))).expect("parse");
    assert_eq!(url.as_str(), "file:///w/c:/x");
    assert!(!is_url);
}

#[cfg(windows)]
#[test]
fn a_single_letter_scheme_is_a_local_path() {
    let (url, is_url) =
        parse_url_with("c:/x", || None, || Ok(PathBuf::from("c:/w"))).expect("parse");
    assert_eq!(url.as_str(), "file:///C:/x");
    assert!(!is_url);
}

#[test]
fn the_form_tells_a_url_from_a_local_path() {
    assert!(!parse_url_form("/a/b").expect("path").1);
    assert!(!parse_url_form("rel/x").expect("path").1);
    let (url, is_url) = parse_url_form("file:///a/b").expect("url");
    assert_eq!((url.as_str(), is_url), ("file:///a/b", true));
    assert!(parse_url_form("s3://b/k").expect("url").1);
    assert!(parse_url_form("http://[::").is_err());
}

#[test]
fn urls_never_read_home_or_cwd() {
    let no_home = || -> Option<PathBuf> { panic!("the home directory was read") };
    let (url, is_url) = parse_url_with("s3://b/k", no_home, no_cwd).expect("parse");
    assert_eq!(url.as_str(), "s3://b/k");
    assert!(is_url);
}

#[test]
fn a_leading_tilde_is_the_home_directory() {
    let home = || Some(PathBuf::from("/home/u"));
    let expand = |p| expand_tilde(p, home).expect("expand");
    assert_eq!(expand("~"), Some(PathBuf::from("/home/u")));
    assert_eq!(expand("~/x/y"), Some(PathBuf::from("/home/u/x/y")));
    assert_eq!(expand("~u/x"), None);
    assert_eq!(expand("a/~/x"), None);
    assert!(expand_tilde("~/x", || None).is_err());
    assert_eq!(expand_tilde("/x", || None).expect("expand"), None);
}

#[test]
fn url_paths_are_percent_decoded_once() {
    let got = parts("file:///tmp/dir%20a/x%20%25%C3%BC.bin").expect("resolve");
    assert_eq!(got, ["tmp", "dir a", "x %\u{fc}.bin"]);
}

#[test]
fn plus_is_literal_and_invalid_utf8_is_rejected() {
    let got = parts("file:///tmp/a+b").expect("resolve");
    assert_eq!(got, ["tmp", "a+b"]);
    assert!(matches!(
        parts("file:///tmp/%FF"),
        Err(Error::InvalidInput(_))
    ));
}
#[test]
fn redact_url_drops_secrets() {
    assert_eq!(
        redact_url("https://user:secret@host.example/a/b?X-Amz-Signature=abc#frag"),
        "https://host.example/a/b?…"
    );
    assert_eq!(redact_url("s3://bucket/key"), "s3://bucket/key");
    assert_eq!(redact_url("https://h/x?sig=1"), "https://h/x?…");
    assert_eq!(redact_url("https://:pw@h/x"), "https://h/x");
    assert_eq!(redact_url("https://tok@h/x?q=1"), "https://h/x?…");
    // Not parseable as a URL: still cut.
    let odd = redact_url("http://u:pw@[bad/x?token=1");
    assert!(!odd.contains("pw") && !odd.contains("token"), "{odd}");
}

fn store_eq(a: &str, b: &str) -> bool {
    same_store(&Url::parse(a).expect("url"), &Url::parse(b).expect("url"))
}

#[test]
fn store_identity_normalises_aliases() {
    assert!(store_eq("gs://b/x", "gcs://b/y"));
    assert!(store_eq("gs://B/x", "gcs://b/x"));
    assert!(!store_eq("gs://b/x", "gcs://c/x"));
    for s in ["az", "wasb", "wasbs", "abfs", "abfss"] {
        assert!(store_eq("az://c/x", &format!("{s}://c/x")), "{s}");
        assert!(!store_eq("az://c/x", &format!("{s}://d/x")), "{s}");
    }
    assert!(!store_eq("az://b/x", "gs://b/x"));
    assert!(!store_eq("s3://b/x", "gs://b/x"));
    assert!(store_eq("http://h/x", "https://H/x"));
    assert!(store_eq("http://h:8080/x", "https://h:8080/x"));
    assert!(!store_eq("http://h:8080/x", "http://h/x"));
    assert!(!store_eq("http://h/x", "http://other/x"));
    assert!(!store_eq("http://h:1/x", "http://h:2/x"));
    // S3 bucket names are case-sensitive on legacy and compatible stores.
    assert!(!store_eq("s3://Bucket/x", "s3://bucket/x"));
    assert!(store_eq("s3://bucket/x", "s3://bucket/y"));
    // One trailing dot of an HTTP host is the same host.
    assert!(store_eq("http://h./x", "http://h/x"));
    assert!(store_eq("https://H.:8080/x", "http://h:8080/x"));
    assert!(!store_eq("http://h../x", "http://h/x"));
    assert!(!store_eq("s3://one/x", "s3://two/x"));
}
