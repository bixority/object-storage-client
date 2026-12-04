use super::*;
use crate::hex;
use std::collections::BTreeMap;

use std::ops::Range;
#[test]
fn unknown_format_is_truncated_in_debug_too() {
    let d = format!("{:?}", FormatError::UnknownFormat("x".repeat(10_000)));
    assert!(d.len() < 300, "{}", d.len());
    assert!(d.starts_with("UnknownFormat"), "{d}");
}

#[test]
fn debug_of_every_format_variant_names_it() {
    let all = [
        (FormatError::NotOsc, "NotOsc"),
        (FormatError::UnsupportedVersion, "UnsupportedVersion"),
        (FormatError::UnsupportedSuite(1), "UnsupportedSuite"),
        (FormatError::NotFramed, "NotFramed"),
        (FormatError::TooManyEdks(9), "TooManyEdks"),
        (
            FormatError::FrameLengthOutOfRange(3),
            "FrameLengthOutOfRange",
        ),
        (FormatError::HeaderTooLong, "HeaderTooLong"),
        (FormatError::MissingFormatMarker, "MissingFormatMarker"),
        (FormatError::UnknownFormat("v".into()), "UnknownFormat"),
        (
            FormatError::ReservedContextKey("k".into()),
            "ReservedContextKey",
        ),
        (FormatError::Truncated, "Truncated"),
        (FormatError::Malformed("why"), "Malformed"),
    ];
    for (e, name) in all {
        assert!(format!("{e:?}").starts_with(name), "{e:?} vs {name}");
    }
}

fn sample() -> Header {
    Header {
        message_id: [7; 32],
        context: EncryptionContext::new_reserved(Some("dir/file.bin")),
        edks: vec![EncryptedDataKey {
            provider_id: "osc-file".into(),
            provider_info: b"key-1".to_vec(),
            ciphertext: vec![9; 48],
        }],
        frame_length: 65536,
        commitment: [3; 32],
        auth_tag: [5; 16],
    }
}

fn parse_ok(bytes: &[u8]) -> (Header, usize, Range<usize>) {
    match HeaderCodec::parse(bytes, &DecodeLimits::default()) {
        Ok(HeaderParse::Done { header, header_len }) => (header, header_len, 0..header_len - 16),
        other => panic!("expected Done, got {other:?}"),
    }
}

fn parse_err(bytes: &[u8]) -> FormatError {
    parse_err_with(bytes, &DecodeLimits::default())
}

fn parse_err_with(bytes: &[u8], limits: &DecodeLimits) -> FormatError {
    HeaderCodec::parse(bytes, limits).expect_err("expected an error")
}

fn ser(h: &Header) -> Vec<u8> {
    HeaderCodec::serialize(h).expect("serialize")
}

fn ctx_len(h: &Header) -> usize {
    h.context.serialize().expect("serialize").len()
}

#[test]
fn roundtrip() {
    let h = sample();
    let bytes = ser(&h);
    let (parsed, len, auth) = parse_ok(&bytes);
    assert_eq!(parsed, h);
    assert_eq!(len, bytes.len());
    assert_eq!(auth, 0..bytes.len() - 16);
    assert_eq!(
        HeaderCodec::serialize_unauthenticated(&h),
        Ok(bytes[..bytes.len() - 16].to_vec())
    );
}

#[test]
fn serialization_is_sized_exactly_with_room_for_the_tag() {
    let h = sample();
    let bytes = HeaderCodec::serialize_unauthenticated(&h).expect("serialize");
    assert_eq!(bytes.capacity(), bytes.len() + 16);
}

#[test]
fn serializer_refuses_lengths_that_do_not_fit() {
    let too_big = 70_000;
    let mut h = sample();
    h.edks[0].provider_info = vec![0; too_big];
    assert!(matches!(
        HeaderCodec::serialize(&h),
        Err(FormatError::Malformed(_))
    ));
    let mut h = sample();
    h.edks[0].ciphertext = vec![0; too_big];
    assert!(HeaderCodec::serialize_unauthenticated(&h).is_err());
    let mut h = sample();
    h.edks[0].provider_id = "p".repeat(too_big);
    assert!(HeaderCodec::serialize(&h).is_err());
    let mut h = sample();
    h.edks = vec![h.edks[0].clone(); 65_536];
    assert!(HeaderCodec::serialize(&h).is_err());
    let mut h = sample();
    h.context = EncryptionContext::new_reserved(Some(&"k".repeat(too_big)));
    assert!(HeaderCodec::serialize(&h).is_err());
    let mut h = sample();
    h.edks.clear();
    assert!(HeaderCodec::serialize(&h).is_err());
}

#[test]
fn unknown_format_message_is_truncated() {
    let long = FormatError::UnknownFormat("x".repeat(10_000));
    let text = long.to_string();
    assert!(text.len() < 200, "{}", text.len());
    assert!(text.ends_with("..."));
    let exact = FormatError::UnknownFormat("y".repeat(64)).to_string();
    assert!(!exact.ends_with("..."));
    // Multi-byte characters are cut on a character boundary.
    let wide = FormatError::UnknownFormat("é".repeat(100)).to_string();
    assert!(wide.ends_with("..."));
}

#[test]
fn trailing_body_bytes_are_not_consumed() {
    let h = sample();
    let mut bytes = ser(&h);
    let hl = bytes.len();
    bytes.extend_from_slice(&[0xAA; 100]);
    let (parsed, len, _) = parse_ok(&bytes);
    assert_eq!((parsed, len), (h, hl));
}

#[test]
fn every_strict_prefix_needs_more() {
    let bytes = ser(&sample());
    for n in 0..bytes.len() {
        // The hint is a buffer length that gets past the stopping point:
        // beyond the prefix, and never beyond the whole header.
        match HeaderCodec::parse(&bytes[..n], &DecodeLimits::default()) {
            Ok(HeaderParse::NeedMore(hint)) => {
                assert!(hint > n && hint <= bytes.len(), "prefix {n}: hint {hint}");
            }
            other => panic!("prefix {n}: {other:?}"),
        }
    }
}

#[test]
fn not_osc_and_version() {
    let mut b = ser(&sample());
    b[0] = 0x55;
    assert_eq!(parse_err(&b), FormatError::NotOsc);
    // Only the whole prefix counts: a bare 0x01 or 0x02 is not an envelope.
    b[0] = 0x01;
    assert_eq!(parse_err(&b), FormatError::NotOsc);
    b[1] = 0x80;
    assert_eq!(parse_err(&b), FormatError::UnsupportedVersion);
    assert_eq!(parse_err(&[0x02, 0x9a, 0x11, 0, 0]), FormatError::NotOsc);
    // Classified from three bytes; fewer always need more.
    for bad in [0x55, 0x01] {
        let limits = DecodeLimits::default();
        assert_eq!(
            HeaderCodec::parse(&[bad], &limits),
            Ok(HeaderParse::NeedMore(CLASSIFY_LEN))
        );
        assert!(HeaderCodec::parse(&[bad, 4, 0x78], &limits).is_err());
    }
}

#[test]
fn unsupported_suite() {
    let mut b = ser(&sample());
    b[1..3].copy_from_slice(&0x0578u16.to_be_bytes());
    assert_eq!(parse_err(&b), FormatError::UnsupportedSuite(0x0578));
    // rejected from the first three bytes alone
    assert_eq!(parse_err(&b[..3]), FormatError::UnsupportedSuite(0x0578));
}

#[test]
fn not_framed() {
    let h = sample();
    let mut b = ser(&h);
    let off = b.len() - TAIL_LEN;
    b[off] = 0x01;
    assert_eq!(parse_err(&b), FormatError::NotFramed);
}

#[test]
fn edk_count_limit_is_checked_before_allocation() {
    let mut h = sample();
    h.context = EncryptionContext::new_reserved(None);
    let mut b = ser(&h);
    let off = 37 + ctx_len(&h);
    b[off..off + 2].copy_from_slice(&0xFFFFu16.to_be_bytes());
    // Only 64 bytes available: must not be NeedMore.
    assert_eq!(parse_err(&b[..64]), FormatError::TooManyEdks(0xFFFF));
    assert_eq!(parse_err(&b), FormatError::TooManyEdks(0xFFFF));
    b[off..off + 2].copy_from_slice(&9u16.to_be_bytes());
    assert_eq!(parse_err(&b), FormatError::TooManyEdks(9));
    b[off..off + 2].copy_from_slice(&0u16.to_be_bytes());
    assert!(matches!(parse_err(&b), FormatError::Malformed(_)));
}

#[test]
fn frame_length_range() {
    for bad in [0u32, 4095, 4 * 1024 * 1024 + 1, u32::MAX] {
        let mut h = sample();
        h.frame_length = bad;
        assert_eq!(parse_err(&ser(&h)), FormatError::FrameLengthOutOfRange(bad));
    }
    // A reader with `min_frame_length: 0` still refuses zero, as the writer does.
    let mut h = sample();
    h.frame_length = 0;
    let limits = DecodeLimits {
        min_frame_length: 0,
        ..DecodeLimits::default()
    };
    assert_eq!(
        parse_err_with(&ser(&h), &limits),
        FormatError::FrameLengthOutOfRange(0)
    );
    for ok in [4096u32, 4 * 1024 * 1024] {
        let mut h = sample();
        h.frame_length = ok;
        parse_ok(&ser(&h));
    }
}

#[test]
fn check_frame_length_rejects_zero_and_out_of_range() {
    let limits = DecodeLimits {
        min_frame_length: 0,
        ..DecodeLimits::default()
    };
    for bad in [0u32, 4 * 1024 * 1024 + 1] {
        assert_eq!(
            limits.check_frame_length(bad),
            Err(FormatError::FrameLengthOutOfRange(bad))
        );
    }
    assert_eq!(limits.check_frame_length(1), Ok(()));
    assert_eq!(limits.check_frame_length(4 * 1024 * 1024), Ok(()));
}

#[test]
fn header_too_long() {
    let b = ser(&sample());
    let limits = DecodeLimits {
        max_header_len: b.len() - 1,
        ..DecodeLimits::default()
    };
    assert_eq!(parse_err_with(&b, &limits), FormatError::HeaderTooLong);
    let exact = DecodeLimits {
        max_header_len: b.len(),
        ..DecodeLimits::default()
    };
    assert!(HeaderCodec::parse(&b, &exact).is_ok());

    // A huge declared aad_len fails without waiting for its bytes.
    let mut head = OSC_PREFIX.to_vec();
    head.extend_from_slice(&[0; 32]);
    head.extend_from_slice(&u16::MAX.to_be_bytes());
    assert_eq!(parse_err(&head), FormatError::HeaderTooLong);

    // A huge EDK field fails without waiting for its bytes.
    let h = sample();
    let mut b = ser(&h);
    let off = 37 + ctx_len(&h) + 2; // provider id length
    b[off..off + 2].copy_from_slice(&u16::MAX.to_be_bytes());
    assert_eq!(parse_err(&b[..off + 2]), FormatError::HeaderTooLong);
}

#[test]
fn format_marker() {
    let mut h = sample();
    h.context.0.remove("osc:fmt");
    assert_eq!(parse_err(&ser(&h)), FormatError::MissingFormatMarker);
    h.context.0.insert("osc:fmt".into(), "2".into());
    assert_eq!(parse_err(&ser(&h)), FormatError::UnknownFormat("2".into()));
    h.context = EncryptionContext(BTreeMap::new());
    assert_eq!(parse_err(&ser(&h)), FormatError::MissingFormatMarker);
}

#[test]
fn overrunning_and_unsorted_context_are_malformed() {
    let mut b = OSC_PREFIX.to_vec();
    b.extend_from_slice(&[0; 32]);
    // aad_len 5: count 1, key length 5 but only one byte left
    b.extend_from_slice(&5u16.to_be_bytes());
    b.extend_from_slice(&[0, 1, 0, 5, b'a']);
    assert_eq!(
        parse_err(&b),
        FormatError::Malformed("context field overruns the context")
    );

    let mut h = sample();
    h.context.0.insert("a".into(), "x".into());
    let mut b = ser(&h);
    // swap order of the two keys' first bytes to break sorting: "a" -> "z"
    let pos = b
        .windows(5)
        .position(|w| w == [0, 1, b'a', 0, 1])
        .expect("a");
    b[pos + 2] = b'z';
    assert!(matches!(parse_err(&b), FormatError::Malformed(_)));
}

#[test]
fn non_utf8_provider_id_is_malformed() {
    let h = sample();
    let mut b = ser(&h);
    let off = 37 + ctx_len(&h) + 2 + 2;
    b[off] = 0xff;
    assert!(matches!(parse_err(&b), FormatError::Malformed(_)));
}

fn unhex(v: &serde_json::Value) -> Vec<u8> {
    hex::decode(v.as_str().expect("string")).expect("hex")
}

#[test]
fn esdk_vectors_parse_and_reserialize() {
    for v in &crate::encryption::fixtures::ESDK.vectors {
        let (file, bytes, insp) = (&v.file, &v.bytes, &v.inspect);
        let (h, header_len, auth) = parse_ok(bytes);

        assert_eq!(
            header_len,
            usize::try_from(insp["header_length"].as_u64().expect("len")).expect("usize"),
            "{file}"
        );
        assert_eq!(auth, 0..header_len - 16, "{file}");
        assert_eq!(
            h.message_id.to_vec(),
            unhex(&insp["message_id_hex"]),
            "{file}"
        );
        assert_eq!(
            h.context.serialize().expect("serialize"),
            unhex(&insp["serialized_context_hex"]),
            "{file}"
        );
        let want_ctx = insp["encryption_context"].as_object().expect("ctx");
        assert_eq!(h.context.len(), want_ctx.len(), "{file}");
        for (k, val) in want_ctx {
            assert_eq!(h.context.get(k), val.as_str(), "{file}");
        }
        let want_edks = insp["edks"].as_array().expect("edks");
        assert_eq!(h.edks.len(), want_edks.len(), "{file}");
        for (got, want) in h.edks.iter().zip(want_edks) {
            assert_eq!(
                got.provider_id,
                want["provider_id"].as_str().expect("id"),
                "{file}"
            );
            assert_eq!(
                got.provider_info,
                unhex(&want["provider_info_hex"]),
                "{file}"
            );
            assert_eq!(got.ciphertext, unhex(&want["ciphertext_hex"]), "{file}");
        }
        assert_eq!(
            u64::from(h.frame_length),
            insp["frame_length"].as_u64().expect("fl"),
            "{file}"
        );
        assert_eq!(insp["content_type"].as_u64(), Some(2), "{file}");
        assert_eq!(
            h.commitment.to_vec(),
            unhex(&insp["suite_data_hex"]),
            "{file}"
        );
        assert_eq!(
            h.auth_tag.to_vec(),
            unhex(&insp["header_auth_tag_hex"]),
            "{file}"
        );

        assert_eq!(
            HeaderCodec::serialize_unauthenticated(&h).expect("serialize"),
            bytes[..header_len - 16],
            "{file}"
        );
        assert_eq!(ser(&h), bytes[..header_len], "{file}");

        // Only the header: still parses (body is ignored)
        let only = HeaderCodec::parse(&bytes[..header_len], &DecodeLimits::default());
        assert!(matches!(only, Ok(HeaderParse::Done { .. })), "{file}");
        assert_eq!(
            HeaderCodec::parse(&bytes[..header_len - 1], &DecodeLimits::default()),
            Ok(HeaderParse::NeedMore(header_len)),
            "{file}"
        );
    }
}

#[test]
fn max_context_header_parses_with_default_limits() {
    let caller: crate::encryption::CallerContext = [(
        "k".to_owned(),
        "v".repeat(crate::encryption::context::MAX_CONTEXT_LEN - 19),
    )]
    .into();
    let mut h = sample();
    h.context = EncryptionContext::new_reserved(None)
        .with_caller(&caller)
        .expect("at cap");
    h.edks = vec![
        EncryptedDataKey {
            provider_id: "osc-file".into(),
            provider_info: vec![1; 200],
            ciphertext: vec![9; 48],
        };
        2
    ];
    let b = ser(&h);
    assert!(b.len() <= DecodeLimits::default().max_header_len);
    let (parsed, len, _) = parse_ok(&b);
    assert_eq!(parsed, h);
    assert_eq!(len, b.len());
}
