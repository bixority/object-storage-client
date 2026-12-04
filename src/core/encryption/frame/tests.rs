use super::*;
use crate::encryption::context::CallerContext;
use crate::encryption::fixtures::{
    ESDK, EsdkVector, dek, drive, edk, encrypt, esdk_provider, plain,
};
use crate::hex;

const F: u32 = 4096;
const FU: usize = F as usize;

/// Appends the queued plaintext of `d` to `out`.
fn take_plaintext(d: &mut Decryptor, out: &mut Vec<u8>) {
    while let Some(f) = d.pop_plaintext() {
        out.extend_from_slice(&f);
    }
}

/// Feeds `msg` in `piece`-sized chunks (0 = whole) and returns the plaintext.
fn decrypt(msg: &[u8], piece: usize, key: Option<&str>) -> Result<Vec<u8>, DecryptError> {
    let d = Decryptor::new(DecodeLimits::default(), key.map(str::to_owned));
    let piece = if piece == 0 { usize::MAX } else { piece };
    let (out, r) = drive(d, msg, || piece, |d| d.set_data_key(&dek(0x42)));
    r.map(|()| out)
}

/// Largest buffer capacity the decryptor held after any feed of `piece`
/// bytes, with the round-tripped plaintext.
fn peak_buffer(msg: &[u8], piece: usize) -> (usize, Vec<u8>) {
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    let (mut peak, mut out) = (0, Vec::new());
    for chunk in msg.chunks(piece) {
        let step = d.feed(Bytes::copy_from_slice(chunk)).expect("feed");
        if matches!(step, Progress::NeedKey) {
            d.set_data_key(&dek(0x42)).expect("key");
        }
        take_plaintext(&mut d, &mut out);
        peak = peak.max(d.buf.capacity());
    }
    d.finish().expect("complete message");
    (peak, out)
}

#[test]
fn small_feeds_keep_the_decryptor_buffer_bounded() {
    let data = plain(8 * FU + 10, 0);
    let (msg, _) = encrypt(&data, F);
    assert!(msg.len() > 8 * FU, "a message of at least 5 frames");
    for piece in [1024, 4096, 16 * 1024] {
        let (peak, out) = peak_buffer(&msg, piece);
        assert_eq!(out, data, "{piece}");
        // Measured at about one frame for small pieces and the whole
        // message for 16 KiB ones. The ceiling is two framed frames plus
        // one piece, with 50% headroom; a buffer that grew with the
        // number of feeds would exceed it for the small pieces.
        let ceiling = (2 * (FU + 64) + piece) * 3 / 2;
        assert!(
            peak <= ceiling,
            "pieces of {piece}: buffer capacity {peak} > {ceiling}"
        );
    }
}

fn sizes() -> Vec<usize> {
    vec![0, 1, FU - 1, FU, FU + 1, 3 * FU, 3 * FU + 7]
}

#[test]
fn seal_whole_equals_update_and_finish() {
    let limits = DecodeLimits::default();
    let new = || {
        Encryptor::with_limits(
            &dek(0x42),
            [9; 32],
            EncryptionContext::new_reserved(Some("obj/key")),
            vec![edk()],
            F,
            &limits,
        )
        .expect("encryptor")
        .1
    };
    for n in [
        0,
        1,
        FU - 1,
        FU,
        FU + 1,
        2 * FU - 1,
        2 * FU,
        2 * FU + 1,
        5 * FU - 1,
        5 * FU,
        5 * FU + 1,
    ] {
        let data = plain(n, 0);
        let (mut a, mut b) = (BytesMut::new(), BytesMut::new());
        new().seal_whole(&data, &mut a);
        let mut enc = new();
        enc.update(&data, &mut b);
        enc.finish(&mut b);
        assert_eq!(a, b, "{n}");
    }
}

#[test]
fn roundtrip_whole_and_byte_at_a_time() {
    for n in sizes() {
        let data = plain(n, 0);
        let (msg, hl) = encrypt(&data, F);
        assert_eq!(decrypt(&msg, 0, None).expect("whole"), data, "{n}");
        assert_eq!(decrypt(&msg, 1, None).expect("bytes"), data, "{n}");
        let layout = FrameLayout {
            header_len: hl as u64,
            frame_length: F,
        };
        assert_eq!(
            layout.plaintext_size(msg.len() as u64),
            Some(n as u64),
            "{n}"
        );
    }
}

#[test]
fn incomplete_header_is_not_reparsed_on_every_byte() {
    let (msg, hl) = encrypt(&plain(10, 0), F);
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    for b in &msg[..hl] {
        let _ = d.feed(Bytes::copy_from_slice(&[*b])).expect("feed");
    }
    assert!(matches!(d.state, State::AwaitKey { .. }));
    // One parse per header field boundary at most, not one per byte.
    assert!(
        d.header_parses < hl / 4,
        "{} parses for {hl} bytes",
        d.header_parses
    );
}

#[test]
fn encryptor_output_is_independent_of_update_chunking() {
    let data = plain(3 * FU + 123, 0);
    let (whole, _) = encrypt(&data, F);
    for step in [1usize, 7, 1000, FU, FU + 1, 10 * FU] {
        let ctx = EncryptionContext::new_reserved(Some("obj/key"));
        let (header, mut enc) =
            Encryptor::new(&dek(0x42), [9; 32], ctx, vec![edk()], F).expect("encryptor");
        let mut out = BytesMut::from(&header[..]);
        for c in data.chunks(step) {
            enc.update(c, &mut out);
        }
        enc.finish(&mut out);
        assert_eq!(out.to_vec(), whole, "step {step}");
    }
}

#[test]
fn feed_adopts_an_unshared_chunk_and_copies_a_shared_one() {
    let data = plain(3 * FU + 5, 0);
    let (msg, _) = encrypt(&data, F);
    let leaked: &'static [u8] = Box::leak(msg.clone().into_boxed_slice());
    let shared = Bytes::copy_from_slice(&msg);
    let keep = shared.clone();
    // Unshared, shared and static inputs: each decrypts in place or on a
    // copy, and a chunk the caller still holds is never modified.
    let inputs = [
        Bytes::copy_from_slice(&msg),
        shared,
        Bytes::from_static(leaked),
    ];
    for chunk in inputs {
        let mut d = Decryptor::new(DecodeLimits::default(), None);
        let mut out = Vec::new();
        let step = d.feed(chunk).expect("feed");
        assert!(matches!(step, Progress::NeedKey));
        d.set_data_key(&dek(0x42)).expect("key");
        take_plaintext(&mut d, &mut out);
        d.finish().expect("finish");
        assert_eq!(out, data);
    }
    assert_eq!(
        &keep[..],
        &msg[..],
        "the shared chunk was decrypted in place"
    );
    assert_eq!(leaked, &msg[..]);
}

#[test]
fn emitted_len_is_exactly_what_update_writes() {
    let data = plain(5 * FU + 99, 0);
    for step in [1usize, 7, 1000, FU - 1, FU, FU + 1, 10 * FU] {
        let ctx = EncryptionContext::new_reserved(Some("obj/key"));
        let (_, mut enc) =
            Encryptor::new(&dek(0x42), [9; 32], ctx, vec![edk()], F).expect("encryptor");
        for c in data.chunks(step) {
            let want = enc.emitted_len(c.len());
            let mut out = BytesMut::with_capacity(want);
            let cap = out.capacity();
            enc.update(c, &mut out);
            assert_eq!(out.len(), want, "step {step}");
            // Exactly sized: sealing never had to grow the buffer.
            assert_eq!(out.capacity(), cap, "step {step}");
        }
    }
}

#[test]
fn layout_rejects_impossible_sizes() {
    let l = FrameLayout {
        header_len: 100,
        frame_length: F,
    };
    assert_eq!(l.plaintext_size(99), None);
    assert_eq!(l.plaintext_size(100 + 39), None);
    assert_eq!(l.plaintext_size(100 + 40), Some(0));
    // r = F + 1 is not a valid remainder.
    assert_eq!(l.plaintext_size(100 + 40 + u64::from(F) + 1), None);
    assert_eq!(
        l.plaintext_size(100 + 40 + u64::from(F)),
        Some(u64::from(F))
    );
}

#[test]
fn final_frame_of_full_length_is_accepted() {
    let data = plain(3 * FU, 0);
    let keys = derive(&dek(0x42), &[9; 32]);
    let ctx = EncryptionContext::new_reserved(Some("obj/key"));
    let (header, _) = Encryptor::new(&dek(0x42), [9; 32], ctx, vec![edk()], F).expect("encryptor");
    let mut out = BytesMut::from(&header[..]);
    let mut cipher = FrameCipher::new(keys, [9; 32], FU);
    cipher.seal(false, &data[..FU], &mut out);
    cipher.seal(false, &data[FU..2 * FU], &mut out);
    cipher.seal(true, &data[2 * FU..], &mut out);
    let msg = out.to_vec();
    assert_eq!(decrypt(&msg, 0, None).expect("decrypt"), data);
    assert_eq!(decrypt(&msg, 13, None).expect("decrypt"), data);
    let layout = FrameLayout {
        header_len: header.len() as u64,
        frame_length: F,
    };
    assert_eq!(
        layout.plaintext_size(msg.len() as u64),
        Some(data.len() as u64)
    );
}

#[test]
fn the_final_frame_does_not_take_a_sequence_number() {
    // The last sequence number a regular frame can have is 0xFFFF_FFFD, so
    // a final frame at 0xFFFF_FFFE is valid and must not overflow the counter.
    let seq = 0xFFFF_FFFE;
    let mut sealer = FrameCipher::new(derive(&dek(7), &[3; 32]), [3; 32], FU);
    sealer.next_seq = seq;
    let mut out = BytesMut::new();
    sealer.seal(true, b"tail", &mut out);
    assert_eq!(sealer.next_seq, seq);
    let mut opener = FrameCipher::new(derive(&dek(7), &[3; 32]), [3; 32], FU);
    opener.next_seq = seq;
    let o = opener.open(&mut out).expect("open").expect("whole frame");
    assert!(o.is_final);
    assert_eq!(&out[o.prefix..o.prefix + o.content_len], b"tail");
}

#[test]
fn missing_final_frame() {
    let (mut msg, _) = encrypt(&plain(FU, 0), F);
    msg.truncate(msg.len() - 40); // drop the empty final frame
    assert!(matches!(
        decrypt(&msg, 0, None),
        Err(DecryptError::MissingFinalFrame)
    ));
    // A frame cut in the middle is also a missing final frame.
    let (mut msg, _) = encrypt(&plain(10, 0), F);
    msg.pop();
    assert!(matches!(
        decrypt(&msg, 0, None),
        Err(DecryptError::MissingFinalFrame)
    ));
}

#[test]
fn truncated_header_is_a_format_error() {
    let (msg, hl) = encrypt(&plain(10, 0), F);
    assert!(matches!(
        decrypt(&msg[..hl - 1], 0, None),
        Err(DecryptError::Format(_))
    ));
    // Ended inside the context region (version, suite, message ID, aad_len, then 3 bytes).
    assert!(matches!(
        decrypt(&msg[..40], 0, None),
        Err(DecryptError::Format(FormatError::Truncated))
    ));
}

#[test]
fn trailing_bytes() {
    let (mut msg, _) = encrypt(&plain(10, 0), F);
    msg.push(0);
    assert!(matches!(
        decrypt(&msg, 0, None),
        Err(DecryptError::TrailingBytes)
    ));
    // Arriving in a later feed, one byte at a time.
    assert!(matches!(
        decrypt(&msg, 1, None),
        Err(DecryptError::TrailingBytes)
    ));
}

#[test]
fn swapped_frames_are_a_bad_sequence() {
    let (mut msg, hl) = encrypt(&plain(3 * FU, 0), F);
    let stride = FU + 32;
    let a = msg[hl..hl + stride].to_vec();
    let b = msg[hl + stride..hl + 2 * stride].to_vec();
    msg[hl..hl + stride].copy_from_slice(&b);
    msg[hl + stride..hl + 2 * stride].copy_from_slice(&a);
    assert!(matches!(
        decrypt(&msg, 0, None),
        Err(DecryptError::BadSequence {
            expected: 1,
            got: 2
        })
    ));
}

#[test]
fn required_context_is_a_subset_match_checked_before_any_key() {
    let ctx = EncryptionContext::new_reserved(None)
        .with_caller(&CallerContext::from([
            ("region".to_owned(), "eu".to_owned()),
            ("tenant".to_owned(), "acme".to_owned()),
        ]))
        .expect("context");
    let (header, enc) =
        Encryptor::new(&dek(0x42), [9; 32], ctx, vec![edk()], F).expect("encryptor");
    let mut msg = BytesMut::from(&header[..]);
    enc.finish(&mut msg);
    let feed = |required: &[(&str, &str)]| {
        let required = required
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Decryptor::new(DecodeLimits::default(), None)
            .require_context(required)
            .feed(Bytes::copy_from_slice(&msg))
    };
    // Matching, a subset and nothing at all reach the key step.
    for required in [
        &[("region", "eu"), ("tenant", "acme")][..],
        &[("region", "eu")],
        &[],
    ] {
        assert!(matches!(feed(required), Ok(Progress::NeedKey)));
    }
    // A wrong value and a missing key fail at the header, naming the key.
    for (required, key) in [
        (&[("region", "us")][..], "region"),
        (&[("zone", "a")], "zone"),
    ] {
        match feed(required) {
            Err(DecryptError::ContextMismatch { key: k }) => assert_eq!(k, key),
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn binding_mismatch() {
    let (msg, _) = encrypt(&plain(10, 0), F);
    assert_eq!(decrypt(&msg, 0, Some("obj/key")).expect("bound").len(), 10);
    match decrypt(&msg, 0, Some("other")) {
        Err(DecryptError::BindingMismatch { expected, found }) => {
            assert_eq!(expected, "other");
            assert_eq!(found, "obj/key");
        }
        other => panic!("unexpected {other:?}"),
    }
    // A message without osc:key does not satisfy a binding.
    let ctx = EncryptionContext::new_reserved(None);
    let (header, enc) =
        Encryptor::new(&dek(0x42), [9; 32], ctx, vec![edk()], F).expect("encryptor");
    let mut out = BytesMut::from(&header[..]);
    enc.finish(&mut out);
    assert!(matches!(
        decrypt(&out, 0, Some("obj/key")),
        Err(DecryptError::BindingMismatch { .. })
    ));
    assert!(decrypt(&out, 0, None).is_ok());
}

#[test]
fn tampering_is_detected() {
    let data = plain(2 * FU + 5, 0);
    let (msg, hl) = encrypt(&data, F);
    let stride = FU + 32;
    let flip = |at: usize| {
        let mut m = msg.clone();
        m[at] ^= 1;
        m
    };
    // ciphertext and tag of the first frame
    assert!(matches!(
        decrypt(&flip(hl + 16 + 3), 0, None),
        Err(DecryptError::FrameAuth { seq: 1 })
    ));
    assert!(matches!(
        decrypt(&flip(hl + stride - 1), 0, None),
        Err(DecryptError::FrameAuth { seq: 1 })
    ));
    // IV of the second frame
    assert!(matches!(
        decrypt(&flip(hl + stride + 4 + 11), 0, None),
        Err(DecryptError::BadIv { seq: 2 })
    ));
    // final frame: content and length field
    let fin = hl + 2 * stride;
    assert!(matches!(
        decrypt(&flip(fin + 24 + 1), 0, None),
        Err(DecryptError::FrameAuth { seq: 3 })
    ));
    assert!(matches!(
        decrypt(&flip(fin + 23), 0, None),
        Err(DecryptError::FrameAuth { .. } | DecryptError::MissingFinalFrame)
    ));
    // final length above the frame length is rejected from the prefix alone
    let mut m = msg[..fin + FINAL_PREFIX].to_vec();
    m[fin + 20..fin + 24].copy_from_slice(&(F + 1).to_be_bytes());
    assert!(matches!(
        decrypt(&m, 0, None),
        Err(DecryptError::FinalFrameTooLong)
    ));
    // header bytes
    for at in 0..hl {
        let r = decrypt(&flip(at), 0, None);
        assert!(r.is_err(), "header flip at {at} accepted");
    }
}

#[test]
fn wrong_key_fails_the_decryptor() {
    let (msg, _) = encrypt(&plain(10, 0), F);
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        d.feed(Bytes::from(msg)).expect("feed"),
        Progress::NeedKey
    ));
    assert!(matches!(
        d.set_data_key(&DataKey::from_slice(&[1; 32]).expect("key")),
        Err(DecryptError::CommitmentMismatch)
    ));
    assert_failed(d);
}

/// Every operation on a failed decryptor is an error.
#[track_caller]
fn assert_failed(mut d: Decryptor) {
    assert!(matches!(d.feed(Bytes::new()), Err(DecryptError::Failed)));
    assert!(matches!(
        d.feed(Bytes::from_static(b"x")),
        Err(DecryptError::Failed)
    ));
    assert!(matches!(
        d.set_data_key(&dek(0x42)),
        Err(DecryptError::Failed)
    ));
    let provider = esdk_provider();
    assert!(matches!(
        futures::executor::block_on(d.unwrap_with(&provider)),
        Err(DecryptError::Failed)
    ));
    assert!(matches!(d.finish(), Err(DecryptError::Failed)));
}

#[test]
fn any_error_fails_the_decryptor() {
    // Trailing byte after the final frame in the same feed: the error must
    // not be followed by a successful finish.
    let (mut msg, _) = encrypt(&plain(10, 0), F);
    msg.push(0);
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    let first = d.feed(Bytes::from(msg)).expect("header");
    assert!(matches!(first, Progress::NeedKey));
    assert!(matches!(
        d.set_data_key(&dek(0x42)),
        Err(DecryptError::TrailingBytes)
    ));
    assert_failed(d);

    // A bad frame, then a retry that must not release anything.
    let (mut msg, hl) = encrypt(&plain(2 * FU, 0), F);
    msg[hl + 20] ^= 1;
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    let _ = d.feed(Bytes::from(msg)).expect("header");
    assert!(matches!(
        d.set_data_key(&dek(0x42)),
        Err(DecryptError::FrameAuth { seq: 1 })
    ));
    assert_failed(d);

    // A format error while parsing the header.
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        d.feed(Bytes::from_static(b"\x55abc")),
        Err(DecryptError::Format(FormatError::NotOsc))
    ));
    assert_failed(d);

    // Binding mismatch.
    let (msg, _) = encrypt(&plain(10, 0), F);
    let mut d = Decryptor::new(DecodeLimits::default(), Some("other".into()));
    assert!(matches!(
        d.feed(Bytes::from(msg)),
        Err(DecryptError::BindingMismatch { .. })
    ));
    assert_failed(d);
}

#[test]
fn set_data_key_without_header_fails() {
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        d.set_data_key(&dek(0x42)),
        Err(DecryptError::InvalidState(_))
    ));
    assert_failed(d);
}

#[test]
fn input_while_a_key_is_awaited_is_rejected() {
    let (msg, hl) = encrypt(&plain(10, 0), F);
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        d.feed(Bytes::copy_from_slice(&msg[..hl])).expect("header"),
        Progress::NeedKey
    ));
    // Empty feeds are fine, more data is not: buffering stays bounded.
    assert!(matches!(
        d.feed(Bytes::new()).expect("empty"),
        Progress::NeedKey
    ));
    assert!(matches!(
        d.feed(Bytes::copy_from_slice(&msg[hl..])),
        Err(DecryptError::KeyRequired)
    ));
    assert_failed(d);
}

#[test]
fn feed_all_then_key_then_finish() {
    for n in [0, 10, FU, 3 * FU + 7] {
        let data = plain(n, 0);
        let (msg, _) = encrypt(&data, F);
        let mut d = Decryptor::new(DecodeLimits::default(), None);
        assert!(matches!(
            d.feed(Bytes::from(msg)).expect("feed"),
            Progress::NeedKey
        ));
        let mut out = Vec::new();
        d.set_data_key(&dek(0x42)).expect("key");
        take_plaintext(&mut d, &mut out);
        d.finish().expect("complete message after set_data_key");
        assert_eq!(out, data, "{n}");
    }
}

#[test]
fn short_objects_are_not_encrypted_objects() {
    for n in 0..3 {
        let mut d = Decryptor::new(DecodeLimits::default(), None);
        if n > 0 {
            // Valid-looking prefix bytes, so only the length decides.
            assert!(matches!(
                d.feed(Bytes::copy_from_slice(&[2, 4][..n])),
                Ok(Progress::NeedMore)
            ));
        }
        assert!(
            matches!(d.finish(), Err(DecryptError::Format(FormatError::NotOsc))),
            "{n} bytes"
        );
    }
    let (msg, _) = encrypt(&plain(10, 0), F);
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    let _ = d.feed(Bytes::copy_from_slice(&msg[..3])).expect("prefix");
    assert!(matches!(
        d.finish(),
        Err(DecryptError::Format(FormatError::Truncated))
    ));
}

#[test]
fn a_failed_call_releases_no_earlier_frames_of_that_call() {
    let data = plain(3 * FU, 0);
    let (mut msg, _) = encrypt(&data, F);
    // Damage the empty final frame; the three full frames before it
    // verify in the same call.
    let last = msg.len() - 1;
    msg[last] ^= 1;
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        d.feed(Bytes::from(msg)).expect("header"),
        Progress::NeedKey
    ));
    assert!(matches!(
        d.set_data_key(&dek(0x42)),
        Err(DecryptError::FrameAuth { .. })
    ));
    assert!(d.pop_plaintext().is_none(), "nothing after an error");
}

#[test]
fn progress_debug_names_the_states() {
    assert_eq!(format!("{:?}", Progress::NeedKey), "NeedKey");
    assert_eq!(format!("{:?}", Progress::NeedMore), "NeedMore");
}

#[test]
fn encryptor_validates_its_parameters() {
    let new = |f: u32, edks: Vec<EncryptedDataKey>, ctx: EncryptionContext| {
        Encryptor::new(&dek(0x42), [9; 32], ctx, edks, f).map(|_| ())
    };
    let ctx = || EncryptionContext::new_reserved(Some("k"));
    for bad in [0, 1, 4095, 4 * 1024 * 1024 + 1, u32::MAX] {
        assert_eq!(
            new(bad, vec![edk()], ctx()),
            Err(FormatError::FrameLengthOutOfRange(bad))
        );
    }
    for ok in [4096, 4 * 1024 * 1024] {
        assert_eq!(new(ok, vec![edk()], ctx()), Ok(()));
    }
    assert!(matches!(
        new(F, vec![edk(); 9], ctx()),
        Err(FormatError::TooManyEdks(9))
    ));
    assert!(matches!(
        new(F, vec![], ctx()),
        Err(FormatError::Malformed(_))
    ));
    let mut huge = edk();
    huge.provider_info = vec![0; 70_000];
    assert!(matches!(
        new(F, vec![huge], ctx()),
        Err(FormatError::Malformed(_))
    ));
    // Fits the 16-bit fields but not the reader's header limit.
    let mut big = edk();
    big.provider_info = vec![0; 20_000];
    assert_eq!(new(F, vec![big], ctx()), Err(FormatError::HeaderTooLong));
    // Not a panic for a key that skipped `with_caller`.
    assert!(matches!(
        new(
            F,
            vec![edk()],
            EncryptionContext::new_reserved(Some(&"k".repeat(70_000)))
        ),
        Err(FormatError::Malformed(_))
    ));
}

// --- ESDK vectors ---

fn decrypt_vector(v: &EsdkVector, pieces: &mut dyn FnMut() -> usize) -> Vec<u8> {
    let provider = esdk_provider();
    let d = Decryptor::new(DecodeLimits::default(), None);
    let (out, r) = drive(d, &v.bytes, pieces, |d| {
        futures::executor::block_on(d.unwrap_with(&provider))
    });
    r.expect(&v.file);
    out
}

fn sha256(data: &[u8]) -> Vec<u8> {
    aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, data)
        .as_ref()
        .to_vec()
}

#[test]
fn esdk_vectors_decrypt_whole_and_in_random_pieces() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % 97).expect("small") + 1
    };
    for v in &ESDK.vectors {
        let whole = decrypt_vector(v, &mut || usize::MAX / 2);
        assert_eq!(whole.len() as u64, v.size, "{}", v.file);
        assert_eq!(sha256(&whole), v.sha256, "{}", v.file);
        let pieces = decrypt_vector(v, &mut random);
        assert_eq!(whole, pieces, "{}", v.file);
    }
}

#[test]
fn esdk_vectors_layout_matches_manifest() {
    for v in &ESDK.vectors {
        let layout = FrameLayout {
            header_len: v.header_len,
            frame_length: v.frame_length,
        };
        assert_eq!(
            layout.plaintext_size(v.bytes.len() as u64),
            Some(v.size),
            "{}",
            v.file
        );
    }
}

#[test]
fn encryptor_reproduces_esdk_vectors_byte_for_byte() {
    // Frame IVs, the header tag and the commitment are deterministic given
    // the DEK and message ID, so the whole message must be identical.
    let provider = esdk_provider();
    for v in &ESDK.vectors {
        let HeaderParse::Done { header, .. } =
            HeaderCodec::parse(&v.bytes, &DecodeLimits::default()).expect("parse")
        else {
            panic!("{}: header", v.file);
        };
        let dek = futures::executor::block_on(provider.unwrap(&header.edks, &header.context))
            .expect(&v.file);
        let (hdr, mut enc) = Encryptor::new(
            &dek,
            header.message_id,
            header.context.clone(),
            header.edks.clone(),
            header.frame_length,
        )
        .expect(&v.file);
        let mut out = BytesMut::from(&hdr[..]);
        let size = usize::try_from(v.size).expect("size");
        enc.update(&plain(size, 0), &mut out);
        enc.finish(&mut out);
        assert_eq!(out.to_vec(), v.bytes, "{}", v.file);
    }
}

#[test]
fn unwrap_with_wrong_kek_reports_key_error_and_fails() {
    use crate::encryption::keys::{KeyError, Keyring};
    let v = &ESDK.vectors[0];
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        d.feed(Bytes::copy_from_slice(&v.bytes)),
        Ok(Progress::NeedKey)
    ));
    let wrong = Keyring::from_material("kek-test-0001", &[("kek-test-0001", &[9; 32])]);
    assert!(matches!(
        futures::executor::block_on(d.unwrap_with(&wrong)),
        Err(DecryptError::Key(KeyError::UnwrapFailed { .. }))
    ));
    assert_failed(d);

    let mut d = Decryptor::new(DecodeLimits::default(), None);
    let _ = d.feed(Bytes::copy_from_slice(&v.bytes)).expect("feed");
    let other_name = Keyring::from_material("other", &[("other", &[9; 32])]);
    assert!(matches!(
        futures::executor::block_on(d.unwrap_with(&other_name)),
        Err(DecryptError::Key(KeyError::UnknownKey { .. }))
    ));
    assert_failed(d);
}

/// Counts `unwrap` calls of the vector provider.
#[derive(Debug)]
struct Counting {
    inner: crate::encryption::keys::Keyring,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl KeyProvider for Counting {
    fn namespace(&self) -> &str {
        self.inner.namespace()
    }
    fn active_key_name(&self) -> String {
        self.inner.active_key_name()
    }
    async fn wrap(
        &self,
        dek: &DataKey,
        ctx: &EncryptionContext,
    ) -> Result<Vec<EncryptedDataKey>, crate::encryption::keys::KeyError> {
        self.inner.wrap(dek, ctx).await
    }
    async fn unwrap(
        &self,
        edks: &[EncryptedDataKey],
        ctx: &EncryptionContext,
    ) -> Result<DataKey, crate::encryption::keys::KeyError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.unwrap(edks, ctx).await
    }
}

#[test]
fn unwrap_with_checks_the_state_before_calling_the_provider() {
    use std::sync::atomic::Ordering;
    let v = &ESDK.vectors[0];
    let provider = Counting {
        inner: esdk_provider(),
        calls: 0.into(),
    };
    // No header yet.
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    assert!(matches!(
        futures::executor::block_on(d.unwrap_with(&provider)),
        Err(DecryptError::InvalidState(_))
    ));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);

    // Already keyed.
    let mut d = Decryptor::new(DecodeLimits::default(), None);
    let _ = d.feed(Bytes::copy_from_slice(&v.bytes)).expect("feed");
    futures::executor::block_on(d.unwrap_with(&provider)).expect("first");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        futures::executor::block_on(d.unwrap_with(&provider)),
        Err(DecryptError::InvalidState(_))
    ));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

// --- interop with the Python oracle ---

#[test]
#[ignore = "needs uv and the oracle dependency group (uv run --group oracle)"]
fn rust_encrypted_messages_decrypt_with_the_python_oracle() {
    use crate::encryption::keys::Keyring;
    let kek: [u8; 32] = std::array::from_fn(|i| u8::try_from(i).expect("small"));
    let key_name = "kek-test-0001";
    let provider = Keyring::from_material(key_name, &[(key_name, &kek)]);
    let mut caller = CallerContext::new();
    caller.insert("tenant".into(), "acme".into());
    let tmp = tempfile::tempdir().expect("tmp");
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/esdk_oracle.py");

    for (n, f) in [
        (0usize, 4096u32),
        (1, 4096),
        (4096, 4096),
        (200_000, 4096),
        (70_000, 65536),
    ] {
        let ctx = EncryptionContext::new_reserved(Some("dir/file.bin"))
            .with_caller(&caller)
            .expect("ctx");
        // The production wrap path, not a test-local re-implementation.
        // A fresh DEK and message ID per message: one header per (DEK, ID).
        let (dek, message_id) =
            crate::encryption::suite::fresh_message_material().expect("fresh material");
        let edks = futures::executor::block_on(provider.wrap(&dek, &ctx)).expect("wrap");
        let (header, mut enc) = Encryptor::new(&dek, message_id, ctx, edks, f).expect("encryptor");
        let mut out = BytesMut::from(&header[..]);
        let data = plain(n, 0);
        enc.update(&data, &mut out);
        enc.finish(&mut out);

        let input = tmp.path().join("in.bin");
        let output = tmp.path().join("out.bin");
        std::fs::write(&input, &out).expect("write");
        let status = std::process::Command::new("uv")
            .args(["run", "--group", "oracle", "python", script, "decrypt"])
            .args(["--key-hex", &hex::encode(&kek), "--key-name", key_name])
            .args(["--context", "tenant=acme", "--context", "osc:fmt=1"])
            .args(["--context", "osc:key=dir/file.bin"])
            .arg("--in")
            .arg(&input)
            .arg("--out")
            .arg(&output)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            // Do not rebuild the project into the environment.
            .env("UV_NO_SYNC", "1")
            .status()
            .expect("run uv");
        assert!(status.success(), "oracle rejected n={n} f={f}");
        assert_eq!(std::fs::read(&output).expect("read"), data, "n={n} f={f}");
    }
}
