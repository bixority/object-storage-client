//! Deterministic performance guards: allocation counts and peak heap of the
//! public streaming paths on `file://` (and a listing over a local HTTP
//! stub server), measured with a counting allocator
//! that is installed in this test binary only.
//!
//! Ceilings are the numbers measured at the time of writing (release and
//! debug builds allocate the same amount) plus about 50% headroom, so they
//! catch a change that makes a path copy or allocate per frame, not noise.
//! Run with `-- --nocapture` to see the measured values.
//!
//! Not covered here because the public API cannot reach it: request counts per
//! operation (encrypted get is one GET, a re-encrypting copy at most two) and
//! the multipart part count and buffering of `upload_stream`; `file://` has
//! neither. The `src/core/upload.rs` and `src/core/encryption/envelope.rs` tests pin
//! those with instrumented stores.
//!
//! Three blind spots to keep in mind:
//! - The counter sees only the Rust heap. AWS-LC's AEAD contexts come from libc
//!   malloc (today one per message, built in `suite::derive`), so a per-frame
//!   key rebuild would not show here, although per-frame HKDF re-derivation
//!   would.
//! - `realloc` is counted by its net size change; a moving realloc's transient
//!   old-plus-new allocation is not. Compare process RSS for buffer-growth work.
//! - `file://` writes never take the multipart path and `file://` reads arrive
//!   in 512 KiB chunks, not the ~16 KiB HTTP chunks. Multipart bytes in flight
//!   and small-chunk decoding are guarded by the `src/core/upload.rs` and
//!   `src/core/encryption/frame.rs` unit tests instead.

#[path = "../benches/common/mod.rs"]
mod common;

use alloc_counter::Usage;
use bytes::Bytes;
use common::{MIB, chunked, drain_len, encrypted, measure, payload, plain, url};
use object_storage_client::{EncryptedObjectStorageClient, ObjectStorageClient};
use std::sync::{Mutex, MutexGuard};
use tempfile::TempDir;

#[global_allocator]
static ALLOC: alloc_counter::Counting = alloc_counter::Counting;

/// The counters are process-wide, so one guard runs at a time.
static SERIAL: Mutex<()> = Mutex::new(());

const SIZE: usize = 64 * MIB;
const CHUNK: usize = 64 * 1024;

struct Fixture {
    _dir: TempDir,
    out: std::path::PathBuf,
    plain: ObjectStorageClient,
    enc: EncryptedObjectStorageClient,
    data: Bytes,
    // Last field: the lock is released only after everything else is dropped.
    _serial: MutexGuard<'static, ()>,
}

fn fixture(len: usize) -> Fixture {
    let serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("out");
    std::fs::create_dir(&out).expect("out");
    Fixture {
        _serial: serial,
        plain: plain(),
        enc: encrypted("guard"),
        data: payload(len),
        out,
        _dir: dir,
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        // A busy machine starts a thread more for a blocking call when the last one
        // is not idle yet, and each start allocates: the counts would vary.
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime")
}

fn show(name: &str, u: &Usage) {
    println!(
        "{name}: allocs={} bytes={} peak_above_base={}",
        u.allocs, u.bytes, u.peak_above_base
    );
}

/// Fails with the measured value if `got > limit`.
fn at_most(what: &str, got: usize, limit: usize) {
    assert!(got <= limit, "{what}: {got} exceeds the ceiling {limit}");
}

async fn seed(f: &Fixture, secure: bool, u: &str) {
    let s = chunked(&f.data, CHUNK);
    if secure {
        f.enc.put_stream(u, s).await.expect("seed");
    } else {
        f.plain.put_stream(u, s).await.expect("seed");
    }
}

#[test]
fn get_stream_allocates_per_frame_and_holds_a_few_mib() {
    let f = fixture(SIZE);
    runtime().block_on(async {
        let (up, ue) = (url(&f.out, "p"), url(&f.out, "e"));
        seed(&f, false, &up).await;
        seed(&f, true, &ue).await;

        let (n, plain_use) =
            measure(async || drain_len(f.plain.get_stream(&up).await.expect("stream")).await).await;
        assert_eq!(n, SIZE);
        let (n, enc_use) =
            measure(async || drain_len(f.enc.get_stream(&ue).await.expect("stream")).await).await;
        assert_eq!(n, SIZE);
        show("plain get_stream 64 MiB", &plain_use);
        show("enc get_stream 64 MiB", &enc_use);

        // Measured: plain 281, enc 305 allocations (about 5 per MiB).
        at_most("plain get_stream allocs", plain_use.allocs, 450);
        at_most("enc get_stream allocs", enc_use.allocs, 470);
        at_most("plain get_stream peak", plain_use.peak_above_base, 4 * MIB);
        at_most("enc get_stream peak", enc_use.peak_above_base, 4 * MIB);
    });
}

#[test]
fn get_holds_the_object_and_a_few_mib() {
    let f = fixture(SIZE);
    runtime().block_on(async {
        let (up, ue) = (url(&f.out, "p"), url(&f.out, "e"));
        seed(&f, false, &up).await;
        seed(&f, true, &ue).await;

        let (b, plain_use) = measure(async || f.plain.get(&up).await.expect("get")).await;
        assert_eq!(b.len(), SIZE);
        drop(b);
        let (b, enc_use) = measure(async || f.enc.get(&ue).await.expect("get")).await;
        assert_eq!(b.len(), SIZE);
        drop(b);
        show("plain get 64 MiB", &plain_use);
        show("enc get 64 MiB", &enc_use);

        // Measured: the result buffer plus about 2.5 MiB (enc).
        at_most("plain get peak", plain_use.peak_above_base, SIZE + 4 * MIB);
        at_most("enc get peak", enc_use.peak_above_base, SIZE + 4 * MIB);
        // Measured: plain 23, enc 306.
        at_most("plain get allocs", plain_use.allocs, 35);
        at_most("enc get allocs", enc_use.allocs, 460);
    });
}

#[test]
fn put_stream_allocates_per_frame_and_holds_a_few_mib() {
    let f = fixture(SIZE);
    runtime().block_on(async {
        let (up, ue) = (url(&f.out, "p"), url(&f.out, "e"));
        let (plain_use, enc_use) = {
            let ((), p) = measure(async || {
                f.plain
                    .put_stream(&up, chunked(&f.data, CHUNK))
                    .await
                    .expect("put");
            })
            .await;
            let ((), e) = measure(async || {
                f.enc
                    .put_stream(&ue, chunked(&f.data, CHUNK))
                    .await
                    .expect("put");
            })
            .await;
            (p, e)
        };
        show("plain put_stream 64 MiB", &plain_use);
        show("enc put_stream 64 MiB", &enc_use);

        // Measured: plain 300, enc 1336 allocations (two per 512 KiB written,
        // and one ciphertext buffer for each of the 1024 chunks).
        at_most("plain put_stream allocs", plain_use.allocs, 460);
        at_most("enc put_stream allocs", enc_use.allocs, 2000);
        // Measured: plain 56 KB, enc 67.2 MB: chunks are written as they are,
        // and the ciphertext is allocated once and never copied.
        at_most("plain put_stream bytes", plain_use.bytes, 256 * 1024);
        at_most("enc put_stream bytes", enc_use.bytes, SIZE + SIZE / 2);
        // Local staging writes in bounded chunks; a part is 8 MiB elsewhere,
        // but there is no multipart here, so nothing near that is held.
        at_most("plain put_stream peak", plain_use.peak_above_base, 4 * MIB);
        at_most("enc put_stream peak", enc_use.peak_above_base, 4 * MIB);
    });
}

#[test]
fn put_of_a_buffer_holds_a_few_mib_beside_it() {
    let f = fixture(SIZE);
    runtime().block_on(async {
        let (up, ue) = (url(&f.out, "p"), url(&f.out, "e"));
        let ((), plain_use) =
            measure(async || f.plain.put(&up, f.data.clone()).await.expect("put")).await;
        let ((), enc_use) =
            measure(async || f.enc.put(&ue, f.data.clone()).await.expect("put")).await;
        show("plain put 64 MiB", &plain_use);
        show("enc put 64 MiB", &enc_use);

        // The caller's buffer is not counted: the ciphertext is never held whole.
        at_most("plain put peak", plain_use.peak_above_base, 4 * MIB);
        at_most("enc put peak", enc_use.peak_above_base, 4 * MIB);
        // Measured: 67.2 MB, the ciphertext once.
        at_most("enc put bytes", enc_use.bytes, SIZE + SIZE / 2);

        let n = drain_len(f.enc.get_stream(&ue).await.expect("stream")).await;
        assert_eq!(n, SIZE);
    });
}

#[test]
fn small_caller_chunks_do_not_multiply_allocations() {
    let f = fixture(8 * MIB);
    // The file:// writer gathers 512 KiB, so 4 KiB chunks cost no blocking-pool
    // hop each (measured: plain 83 and 41, enc 217 and 69 allocations). macOS
    // needs about 25 more: there each lock of std allocates on its first use.
    runtime().block_on(async {
        for (chunk, plain_max, enc_max) in [(4 * 1024, 120, 350), (MIB, 70, 140)] {
            let (up, ue) = (url(&f.out, "p"), url(&f.out, "e"));
            let ((), p) = measure(async || {
                f.plain
                    .put_stream(&up, chunked(&f.data, chunk))
                    .await
                    .expect("put");
            })
            .await;
            let ((), e) = measure(async || {
                f.enc
                    .put_stream(&ue, chunked(&f.data, chunk))
                    .await
                    .expect("put");
            })
            .await;
            show(&format!("plain put_stream 8 MiB, {chunk} B chunks"), &p);
            show(&format!("enc put_stream 8 MiB, {chunk} B chunks"), &e);
            at_most("plain allocs", p.allocs, plain_max);
            at_most("enc allocs", e.allocs, enc_max);
            at_most("plain peak", p.peak_above_base, 4 * MIB);
            at_most("enc peak", e.peak_above_base, 4 * MIB);
        }
    });
}

#[test]
fn reencrypting_copy_streams_in_bounded_memory() {
    let f = fixture(SIZE);
    runtime().block_on(async {
        let (src, dst) = (url(&f.out, "src"), url(&f.out, "dst"));
        // A large caller context: a clone of it per stored chunk would add
        // thousands of allocations to the copy.
        let ctx: std::collections::BTreeMap<String, String> = (0..64)
            .map(|i| (format!("key-{i:02}"), format!("{i:02}-{}", "v".repeat(100))))
            .collect();
        f.enc
            .put_stream_with_context(&src, chunked(&f.data, CHUNK), ctx)
            .await
            .expect("seed");

        let ((), usage) = measure(async || f.enc.copy(&src, &dst).await.expect("copy")).await;
        show("enc copy (re-encrypt) 64 MiB", &usage);
        // Measured: 1826 allocations (with a 64-entry caller context).
        at_most("copy allocs", usage.allocs, 2600);
        // Measured: 135.5 MB, the plaintext and the ciphertext once each.
        at_most("copy bytes", usage.bytes, 2 * SIZE + SIZE / 2);
        at_most("copy peak", usage.peak_above_base, 4 * MIB);

        let n = drain_len(f.enc.get_stream(&dst).await.expect("stream")).await;
        assert_eq!(n, SIZE, "the copy must hold the whole object");
    });
}

#[test]
fn many_small_objects_cost_a_bounded_number_of_allocations() {
    let f = fixture(4096);
    runtime().block_on(async {
        let n = 1000;
        let ((), plain_use) = measure(async || {
            for i in 0..n {
                let u = url(&f.out, &format!("p{i}"));
                f.plain.put(&u, f.data.clone()).await.expect("put");
                assert_eq!(f.plain.get(&u).await.expect("get").len(), 4096);
            }
        })
        .await;
        let ((), enc_use) = measure(async || {
            for i in 0..n {
                let u = url(&f.out, &format!("e{i}"));
                f.enc.put(&u, f.data.clone()).await.expect("put");
                assert_eq!(f.enc.get(&u).await.expect("get").len(), 4096);
            }
        })
        .await;
        show("plain 1000 x 4 KiB put+get", &plain_use);
        show("enc 1000 x 4 KiB put+get", &enc_use);
        // Measured: 52 (plain) and 91 (enc) allocations per object, a few more
        // with a deeper temporary directory.
        at_most("plain small objects allocs", plain_use.allocs, 90 * n);
        at_most("enc small objects allocs", enc_use.allocs, 150 * n);
        // No buffer of a fixed size, larger than the object.
        at_most("plain small objects bytes", plain_use.bytes, 16 * 1024 * n);
        at_most("enc small objects bytes", enc_use.bytes, 40 * 1024 * n);
        at_most("small objects peak", enc_use.peak_above_base, 256 * 1024);
    });
}

/// An S3 client for a stub that answers every request with an empty 200, on
/// threads of its own and with buffers on their stacks, so it adds next to
/// nothing to the counters. One thread per connection: on a busy machine the
/// client opens a second one before the first is idle again.
fn s3_sink() -> ObjectStorageClient {
    use std::io::{Read as _, Write as _};
    const ANSWER: &[u8] = b"HTTP/1.1 200 OK\r\nETag: \"x\"\r\nContent-Length: 0\r\n\r\n";
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    std::thread::spawn(move || {
        for mut socket in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut buf = [0_u8; 16 * 1024];
                while let Ok(n @ 1..) = socket.read(&mut buf) {
                    // The objects of the guard end in the byte no head contains.
                    if buf[n - 1] == 0 {
                        let _ = socket.write_all(ANSWER);
                    }
                }
            });
        }
    });
    ObjectStorageClient::with_vars(std::collections::HashMap::from([
        ("S3_ENDPOINT".into(), format!("http://127.0.0.1:{port}")),
        ("S3_REGION".into(), "us-east-1".into()),
        ("S3_ACCESS_KEY_ID".into(), "guard".into()),
        ("S3_SECRET_ACCESS_KEY".into(), "guard-secret".into()),
        ("S3_ALLOW_HTTP".into(), "true".into()),
    ]))
}

/// A small streamed object costs a small buffer: not the 64 KiB block that
/// the chunks of a large one are gathered in.
#[test]
fn a_small_streamed_object_costs_a_small_buffer() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let n = 100;
    runtime().block_on(async {
        let client = s3_sink();
        let chunks = [Bytes::from(vec![1_u8; 300]), Bytes::from(vec![0_u8; 1024])];
        let put = async || {
            let input = futures::stream::iter(chunks.clone().map(Ok));
            client.put_stream("s3://guard/o", input).await.expect("put");
        };
        put().await;
        let ((), used) = measure(async || {
            for _ in 0..n {
                put().await;
            }
        })
        .await;
        show("plain 100 x 1.3 KiB put_stream to S3", &used);
        // Measured: about 46 KiB per object, all but 2 KiB of it the request.
        at_most("small streamed object bytes", used.bytes, 60 * 1024 * n);
    });
}

/// A canned `ListObjectsV2` page of `n` objects.
#[cfg(feature = "gui")]
fn s3_page(n: usize) -> String {
    use std::fmt::Write as _;
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>\
         <Name>guard</Name><IsTruncated>false</IsTruncated>",
    );
    for i in 0..n {
        let _ = write!(
            xml,
            "<Contents><Key>object-{i:05}.bin</Key>\
             <LastModified>2026-01-02T03:04:05.000Z</LastModified>\
             <ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag>\
             <Size>{i}</Size><StorageClass>STANDARD</StorageClass></Contents>"
        );
    }
    xml.push_str("</ListBucketResult>");
    xml
}

/// Serves `body` to every request on a local port until the runtime ends.
#[cfg(feature = "gui")]
async fn serve_listing(body: String) -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let reply = reply.clone();
            tokio::spawn(async move {
                let mut seen = Vec::new();
                let mut buf = [0_u8; 4096];
                while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => seen.extend_from_slice(&buf[..n]),
                    }
                }
                let _ = socket.write_all(&reply).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    port
}

#[cfg(feature = "gui")]
#[test]
fn listing_a_page_allocates_a_bounded_number_per_entry() {
    use object_storage_client::gui::{location::Location, ops::list_page};
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let n = 1000;
    runtime().block_on(async {
        let port = serve_listing(s3_page(n)).await;
        let client = ObjectStorageClient::with_vars(std::collections::HashMap::from([
            ("S3_ENDPOINT".into(), format!("http://127.0.0.1:{port}")),
            ("S3_REGION".into(), "us-east-1".into()),
            ("S3_ACCESS_KEY_ID".into(), "guard".into()),
            ("S3_SECRET_ACCESS_KEY".into(), "guard-secret".into()),
            ("S3_ALLOW_HTTP".into(), "true".into()),
        ]));
        let dir = Location::parse("s3://guard/").expect("location");
        // Warm the signer and the client, so the count is the page.
        list_page(&client, &dir, None, 1000).await.expect("warm-up");
        let (page, used) = measure(async || list_page(&client, &dir, None, 1000).await).await;
        assert_eq!(page.expect("page").entries.len(), n);
        show("list_page of 1000 S3 entries", &used);
        // Measured: about 2.2 allocations per entry (the key, the path and the
        // class); parsing allocated about 35 per entry before it borrowed.
        at_most("S3 listing allocs", used.allocs, 5 * n);
    });
}

/// Executing a 100k-item plan that skips nothing splits it without copying
/// it: no second plan-sized Vec is built. Only the first poll runs; it also
/// starts the first `OP_CONCURRENCY` transfers, which fail on paths that do not
/// exist.
#[cfg(feature = "gui")]
#[test]
fn executing_a_large_plan_works_in_place() {
    use futures::FutureExt;
    use object_storage_client::gui::model::{Item, OnExisting, OpKind, Plan};
    use object_storage_client::gui::ops::{Progress, execute};
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let n = 100_000;
    let items: Vec<Item> = (0..n)
        .map(|i| Item::Transfer {
            src: format!("file:///nowhere/{i}"),
            dst: format!("file:///elsewhere/{i}"),
            rel: i.to_string(),
            size: 0,
            exists: Some(false),
        })
        .collect();
    let plan = Plan {
        kind: OpKind::Copy,
        items,
        checked: true,
        failures: Vec::new(),
    };
    runtime().block_on(async {
        let client = ObjectStorageClient::new();
        let progress = Progress::new(Vec::new());
        let (_, used) = measure(async || {
            execute(
                &client,
                &client,
                plan,
                OnExisting::Skip,
                &progress,
                &mut |_, _, _| {},
            )
            .now_or_never()
        })
        .await;
        show("execute first poll of 100k items", &used);
        // Measured: about 22 KB. Copying the plan out of its buffer would add
        // about 8 MB, and the old `partition` peaked at about 11.5 MB.
        at_most("execute peak", used.peak_above_base, 256 * 1024);
    });
}

/// Planning a 100k-entry delete keeps at most a window of entry futures, not
/// one per selected entry, so the heap holds little beyond the items.
#[cfg(feature = "gui")]
#[test]
fn planning_a_large_batch_keeps_a_bounded_window() {
    use object_storage_client::gui::location::Location;
    use object_storage_client::gui::model::{Batch, Entry, Item, OpKind};
    use object_storage_client::gui::ops::plan;
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let n = 100_000;
    let dir = Location::parse("file:///nowhere/").expect("location");
    let entries: Vec<Entry> = (0..n)
        .map(|i| Entry::Folder {
            name: format!("folder-{i}"),
        })
        .collect();
    let batch = Batch {
        kind: OpKind::Delete,
        src_dir: dir.clone(),
        entries,
        dst_dir: dir,
        rename_to: None,
    };
    runtime().block_on(async {
        let client = ObjectStorageClient::new();
        let (planned, used) =
            measure(async || plan(&client, &client, batch, 1_000_000).await).await;
        assert_eq!(planned.failures.len(), 0);
        assert_eq!(planned.items.len(), n);
        assert!(
            planned
                .items
                .iter()
                .all(|item| matches!(item, Item::DeletePrefix { .. }))
        );
        show("plan of 100k folder deletes", &used);
        // Measured: about 15.6 MB (the items, their strings and the growing
        // result Vec). Creating one entry future per selected entry up front,
        // as before, peaked at about 58 MB.
        at_most("plan peak", used.peak_above_base, 24_000_000);
    });
}
