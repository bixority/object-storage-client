use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime")
}

/// Fills `shared` until the end, draining the slot after every fill.
/// Returns the batches, and checks that a fill never holds more than one
/// batch and never pulls more than one item past it (the carry).
fn drain(shared: &Shared<String>, pulled: &AtomicUsize) -> Vec<Vec<String>> {
    let rt = runtime();
    let mut batches = Vec::new();
    loop {
        rt.block_on(shared.fill());
        let mut slot = shared.lock_slot();
        let held = slot.chunks.len();
        assert!(held <= BATCH_NAMES, "{held} names in one batch");
        assert!(slot.buffered <= BATCH_BYTES, "{} bytes", slot.buffered);
        let carried = usize::from(slot.carry.is_some());
        assert_eq!(
            pulled.load(Ordering::SeqCst),
            batches.iter().map(Vec::len).sum::<usize>() + held + carried,
            "the fill pulled more than it stored"
        );
        if held == 0 {
            assert!(matches!(slot.terminal, Some(Terminal::Eof)));
            return batches;
        }
        slot.buffered = 0;
        batches.push(slot.chunks.drain(..).collect());
    }
}

fn names_of(len: usize, count: usize, pulled: &Arc<AtomicUsize>) -> Shared<String> {
    let pulled = Arc::clone(pulled);
    Shared::new(
        futures::stream::iter((0..count).map(move |i| {
            pulled.fetch_add(1, Ordering::SeqCst);
            Ok(format!("{i:0len$}"))
        }))
        .boxed(),
    )
}

#[test]
fn fill_holds_at_most_one_batch_of_names() {
    // Short names: the item cap binds.
    let pulled = Arc::new(AtomicUsize::new(0));
    let batches = drain(&names_of(8, 5_000, &pulled), &pulled);
    assert_eq!(batches.iter().map(Vec::len).sum::<usize>(), 5_000);
    assert_eq!(batches.iter().map(Vec::len).max(), Some(BATCH_NAMES));
    let flat: Vec<_> = batches.concat();
    assert!(
        flat.iter()
            .enumerate()
            .all(|(i, n)| *n == format!("{i:08}"))
    );
}

#[test]
fn fill_holds_at_most_one_batch_of_name_bytes() {
    // 1000-byte names: the byte cap binds (262 of them fit in 256 KiB).
    let pulled = Arc::new(AtomicUsize::new(0));
    let batches = drain(&names_of(1000, 2_000, &pulled), &pulled);
    assert_eq!(batches.iter().map(Vec::len).sum::<usize>(), 2_000);
    assert_eq!(batches[0].len(), BATCH_BYTES / 1000);
    assert!(batches.iter().all(|b| b.len() <= BATCH_BYTES / 1000));
}

fn bytes_shared(items: Vec<crate::Result<Bytes>>) -> Arc<Shared<Bytes>> {
    Arc::new(Shared::new(futures::stream::iter(items).boxed()))
}

fn collect(shared: Arc<Shared<Bytes>>) -> Vec<crate::Result<Bytes>> {
    runtime().block_on(shared_to_stream(shared).collect())
}

#[test]
fn the_native_adapter_yields_chunks_then_ends() {
    let shared = bytes_shared(vec![Ok(Bytes::from("ab")), Ok(Bytes::from("cd"))]);
    let got = collect(shared);
    let got: Vec<_> = got.into_iter().map(|r| r.expect("chunk")).collect();
    assert_eq!(got, [Bytes::from("ab"), Bytes::from("cd")]);
}

#[test]
fn the_native_adapter_forwards_an_error_after_the_chunks() {
    let shared = bytes_shared(vec![
        Ok(Bytes::from("ab")),
        Err(crate::Error::InvalidInput("boom".into())),
        Ok(Bytes::from("after")),
    ]);
    let got = collect(Arc::clone(&shared));
    // Consumers stop at the first error, so nothing is cut off behind it.
    assert_eq!(got.len(), 3);
    assert_eq!(got[0].as_ref().expect("chunk"), &Bytes::from("ab"));
    assert!(matches!(&got[1], Err(crate::Error::InvalidInput(m)) if m == "boom"));
    assert_eq!(got[2].as_ref().expect("chunk"), &Bytes::from("after"));
}

#[test]
fn the_native_adapter_yields_parked_chunks_first() {
    let shared = bytes_shared(vec![Ok(Bytes::from("rest"))]);
    {
        let mut slot = shared.lock_slot();
        slot.buffered = 4;
        slot.chunks.push_back(Bytes::from("park"));
    }
    let got: Vec<_> = collect(shared)
        .into_iter()
        .map(|r| r.expect("chunk"))
        .collect();
    assert_eq!(got, [Bytes::from("park"), Bytes::from("rest")]);
}

#[test]
fn the_native_adapter_yields_the_carry_and_a_parked_end() {
    let shared = bytes_shared(vec![Ok(Bytes::from("after"))]);
    {
        let mut slot = shared.lock_slot();
        slot.chunks.push_back(Bytes::from("a"));
        slot.carry = Some(Bytes::from("b"));
    }
    let got: Vec<_> = collect(Arc::clone(&shared))
        .into_iter()
        .map(|r| r.expect("chunk"))
        .collect();
    assert_eq!(
        got,
        [Bytes::from("a"), Bytes::from("b"), Bytes::from("after")]
    );

    // An end parked behind the chunks hides the source.
    let shared = bytes_shared(vec![Ok(Bytes::from("never"))]);
    {
        let mut slot = shared.lock_slot();
        slot.chunks.push_back(Bytes::from("a"));
        slot.terminal = Some(Terminal::Err(crate::Error::InvalidInput("boom".into())));
    }
    let got = collect(shared);
    assert_eq!(got.len(), 2);
    assert!(matches!(&got[1], Err(crate::Error::InvalidInput(m)) if m == "boom"));
}

#[test]
fn the_native_adapter_waits_out_a_fill_still_running() {
    let shared = Arc::new(Shared::new(
        futures::stream::unfold(0_u8, |i| async move {
            if i == 4 {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            Some((Ok(Bytes::from(vec![i])), i + 1))
        })
        .boxed(),
    ));
    let got: Vec<u8> = runtime().block_on(async {
        let fill = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move { shared.fill().await }
        });
        // Let the fill take the stream mutex before the adapter starts.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let got = shared_to_stream(Arc::clone(&shared))
            .collect::<Vec<_>>()
            .await;
        fill.await.expect("fill");
        got.into_iter().map(|r| r.expect("chunk")[0]).collect()
    });
    assert_eq!(got, [0, 1, 2, 3]);
}

#[test]
fn a_slow_source_ends_the_batch_after_the_wait() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime");
    let shared = Shared::new(
        futures::stream::unfold(0_u32, |i| async move {
            if i == 3 {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(if i == 0 { 0 } else { 10 })).await;
            Some((Ok(i.to_string()), i + 1))
        })
        .boxed(),
    );
    rt.block_on(shared.fill());
    // The first item is taken at once; the second misses the 1 ms wait.
    assert_eq!(shared.lock_slot().chunks, ["0"]);
}

#[test]
fn the_batch_deadline_counts_from_the_first_item() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime");
    let shared = Shared::new(
        futures::stream::unfold(0_u32, |i| async move {
            if i == 5 {
                return None;
            }
            tokio::time::sleep(Duration::from_micros(if i == 0 { 0 } else { 600 })).await;
            Some((Ok(i.to_string()), i + 1))
        })
        .boxed(),
    );
    rt.block_on(shared.fill());
    // Items 0.6 ms apart: a timer re-armed per item would gather all
    // five, one armed once at the first item ends the batch at 1 ms.
    assert_eq!(shared.lock_slot().chunks, ["0", "1"]);
}

#[test]
fn an_error_is_parked_behind_the_names_pulled_before_it() {
    let shared = Shared::new(
        futures::stream::iter([
            Ok("a".to_owned()),
            Ok("b".to_owned()),
            Err(crate::Error::InvalidInput("boom".into())),
        ])
        .boxed(),
    );
    runtime().block_on(shared.fill());
    let (names, failed) = {
        let slot = shared.lock_slot();
        (
            slot.chunks.clone(),
            matches!(slot.terminal, Some(Terminal::Err(_))),
        )
    };
    assert_eq!(names, ["a", "b"]);
    assert!(failed);
}
