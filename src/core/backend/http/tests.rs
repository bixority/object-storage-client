use super::*;

#[test]
fn base_url_keeps_only_the_origin() {
    let url = Url::parse("https://Example.com:8443/a/b%20c?token=1#frag").unwrap();
    assert_eq!(base_url(&url).as_str(), "https://example.com:8443/");
    let plain = Url::parse("http://h/x/y").unwrap();
    assert_eq!(base_url(&plain).as_str(), "http://h/");
}

/// A store built from the base URL of one request serves every path on
/// that origin: each request targets its own path, with no prefix or query
/// from the first URL.
#[tokio::test]
async fn requests_use_each_urls_own_path() {
    use object_store::ObjectStoreExt as _;
    use object_store::path::Path as ObjectPath;
    let reply = || stub::Reply::new(200, "hi");
    let stub = stub::serve(vec![reply(), reply()]).await;

    // The real constructor: an `http://` URL must work without TLS.
    let first = Url::parse(&format!("{}/first/a?token=secret", stub.base)).unwrap();
    let backend = HttpBackend::new(&first).unwrap();
    let store = backend.store();
    for path in ["first/a", "second/b"] {
        let got = store.get(&ObjectPath::from(path)).await.unwrap();
        assert_eq!(got.bytes().await.unwrap().as_ref(), b"hi");
    }
    let requests = stub.requests();
    assert_eq!(requests[0].line, "GET /first/a HTTP/1.1");
    assert_eq!(requests[1].line, "GET /second/b HTTP/1.1");
}

#[test]
fn collections_are_found_whatever_the_prefix_and_spacing() {
    let reply = |ty: &str| {
        format!(
            "<?xml version=\"1.0\"?><D:multistatus xmlns:D=\"DAV:\"><D:response>\
                 <D:propstat><D:prop>{ty}</D:prop></D:propstat></D:response></D:multistatus>"
        )
    };
    for ty in [
        "<D:resourcetype><D:collection/></D:resourcetype>",
        "<resourcetype><collection/></resourcetype>",
        "<d:resourcetype>\n  <d:collection />\n</d:resourcetype>",
        "<ns0:resourcetype><ns0:collection></ns0:collection></ns0:resourcetype>",
        "<D:resourcetype ><D:other/><D:collection\n/></D:resourcetype >",
    ] {
        assert!(names_collection(&reply(ty)).unwrap(), "{ty}");
    }
    for ty in [
        "<D:resourcetype/>",
        "<D:resourcetype></D:resourcetype>",
        "<D:resourcetype><D:other/></D:resourcetype>",
        // Outside `resourcetype`, in a comment or in text.
        "<D:displayname><D:collection/></D:displayname><D:resourcetype/>",
        "<D:resourcetype/><!-- <D:collection/> -->",
        "<D:resourcetype/><D:displayname><![CDATA[<collection/>]]></D:displayname>",
        "<D:resourcetype/><D:displayname>collection</D:displayname>",
    ] {
        assert!(!names_collection(&reply(ty)).unwrap(), "{ty}");
    }
    assert!(!names_collection("").unwrap());
    // Not well formed: it does not say that there is no collection.
    for cut in [
        "<resourcetype><collection",
        "<a><resourcetype/>",
        "<a><resourcetype/></b></a>",
        "</a>",
    ] {
        assert!(names_collection(cut).is_err(), "{cut}");
    }
}

async fn collection_answer(replies: Vec<stub::Reply>) -> (Result<bool>, stub::Stub) {
    let stub = stub::serve(replies).await;
    let url = Url::parse(&format!("{}/x", stub.base)).unwrap();
    let backend = HttpBackend::new(&url).unwrap();
    let answer = backend.is_collection(&ObjectPath::from("d/a b")).await;
    (answer, stub)
}

const COLLECTION: &str = "<D:multistatus xmlns:D=\"DAV:\"><D:response><D:propstat><D:prop>\
        <D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>\
        </D:multistatus>";

#[tokio::test]
async fn propfind_names_the_object_url_and_reads_the_resource_type() {
    let (answer, stub) = collection_answer(vec![stub::Reply::new(207, COLLECTION)]).await;
    assert!(answer.unwrap());
    let request = &stub.requests()[0];
    assert_eq!(request.line, "PROPFIND /d/a%20b HTTP/1.1");
    assert!(
        request.headers.to_ascii_lowercase().contains("depth: 0"),
        "{}",
        request.headers
    );
    let plain = "<D:multistatus xmlns:D=\"DAV:\"><D:response><D:propstat><D:prop>\
            <D:resourcetype/></D:prop></D:propstat></D:response></D:multistatus>";
    let (answer, _) = collection_answer(vec![stub::Reply::new(207, plain)]).await;
    assert!(!answer.unwrap());
}

#[tokio::test]
async fn no_webdav_or_no_resource_is_not_a_collection() {
    for status in [404, 405, 501] {
        let (answer, _) = collection_answer(vec![stub::Reply::new(status, "")]).await;
        assert!(!answer.unwrap(), "{status}");
    }
}

#[tokio::test]
async fn any_other_answer_fails_closed() {
    for status in [200, 302, 401, 403, 500, 503] {
        let (answer, _) = collection_answer(vec![stub::Reply::new(status, COLLECTION)]).await;
        let err = answer.expect_err(&status.to_string());
        assert!(err.to_string().contains(&status.to_string()), "{err}");
    }
}

use super::super::stub;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as ObjectPath;
use std::time::Duration;

async fn get_bytes(base: &str) -> object_store::Result<bytes::Bytes> {
    let url = Url::parse(&format!("{base}/slow")).unwrap();
    let backend = HttpBackend::new(&url).unwrap();
    backend
        .store()
        .get(&ObjectPath::from("slow"))
        .await?
        .bytes()
        .await
}

#[tokio::test(start_paused = true)]
async fn a_slow_body_is_not_cut_off() {
    // 120 s of virtual time in all: well past the old 30 s total deadline.
    let base = stub::serve_slow(6, 6, Duration::from_secs(20)).await;
    let got = get_bytes(&base).await.unwrap();
    assert_eq!(got.as_ref(), vec![b'x'; 6 * stub::CHUNK].as_slice());
}

#[tokio::test]
async fn a_stalled_body_fails_within_the_read_timeout() {
    // The request runs on real sockets. A paused clock would jump ahead
    // while the runtime waits for them, and object_store would retry each
    // jump as a failed request. So the clock is paused once the head is in:
    // only the body read is left, nothing is pending, and the read timeout
    // fires at exactly READ_TIMEOUT.
    let base = stub::serve_slow(1, 0, Duration::ZERO).await;
    let url = Url::parse(&format!("{base}/slow")).unwrap();
    let backend = HttpBackend::new(&url).unwrap();
    let got = backend
        .store()
        .get(&ObjectPath::from("slow"))
        .await
        .expect("the head");
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let err = got.bytes().await.unwrap_err();
    let text = format!("{err:?}").to_lowercase();
    assert!(
        text.contains("timed out") || text.contains("timeout"),
        "{text}"
    );
    assert!(
        start.elapsed() <= READ_TIMEOUT + Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    assert!(start.elapsed() >= READ_TIMEOUT, "{:?}", start.elapsed());
}

/// A reply over the limit may hide the collection in the part not read, so it
/// is an error and the delete is not sent.
#[tokio::test]
async fn an_oversized_propfind_reply_fails_closed() {
    let padding = " ".repeat(4 * PROPFIND_LIMIT);
    let body = COLLECTION.replace("<D:propstat>", &format!("{padding}<D:propstat>"));
    let stub = stub::serve(vec![stub::Reply::new(207, body), stub::Reply::new(200, "")]).await;
    let client = crate::ObjectStorageClient::new();
    let deleted = client.delete(&format!("{}/dir", stub.base)).await;
    let lines: Vec<_> = stub.requests().into_iter().map(|r| r.line).collect();
    assert!(deleted.is_err(), "{lines:?}");
    assert_eq!(lines, ["PROPFIND /dir HTTP/1.1"]);
}
