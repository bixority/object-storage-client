use std::collections::HashSet;

use super::*;
use crate::encryption::fixtures::{ESDK, dek, esdk_provider};

fn long_binding_mismatch() -> DecryptError {
    DecryptError::BindingMismatch {
        expected: format!("{}real/x", "p/".repeat(50)),
        found: format!("{}link/x", "y".repeat(10_000)),
    }
}

#[test]
fn binding_mismatch_is_truncated_in_debug_and_keeps_the_tail() {
    let d = format!("{:?}", long_binding_mismatch());
    assert!(d.len() < 300, "{}", d.len());
    assert!(d.contains("link/x"), "{d}");
    let long = || FormatError::UnknownFormat("x".repeat(10_000));
    let d = format!("{:?}", DecryptError::Format(long()));
    assert!(d.len() < 300, "{}", d.len());
    let d = format!(
        "{:?}",
        crate::error::Error::Decryption(long_binding_mismatch())
    );
    assert!(d.len() < 300, "{}", d.len());
}

#[test]
fn context_mismatch_is_bounded_in_display_and_debug() {
    let e = DecryptError::ContextMismatch {
        key: "k".repeat(10_000),
    };
    assert!(e.to_string().len() < 300, "{}", e.to_string().len());
    assert!(format!("{e:?}").len() < 300);
}

#[test]
fn debug_of_every_variant_names_it() {
    let all = [
        (DecryptError::CommitmentMismatch, "CommitmentMismatch"),
        (DecryptError::HeaderAuth, "HeaderAuth"),
        (DecryptError::FrameAuth { seq: 1 }, "FrameAuth"),
        (
            DecryptError::BadSequence {
                expected: 1,
                got: 2,
            },
            "BadSequence",
        ),
        (DecryptError::BadIv { seq: 1 }, "BadIv"),
        (DecryptError::FinalFrameTooLong, "FinalFrameTooLong"),
        (DecryptError::MissingFinalFrame, "MissingFinalFrame"),
        (DecryptError::TrailingBytes, "TrailingBytes"),
        (long_binding_mismatch(), "BindingMismatch"),
        (
            DecryptError::ContextMismatch { key: "k".into() },
            "ContextMismatch",
        ),
        (DecryptError::KeyRequired, "KeyRequired"),
        (DecryptError::Failed, "Failed"),
        (DecryptError::Format(FormatError::NotOsc), "Format(NotOsc)"),
        (DecryptError::InvalidState("why"), "InvalidState"),
        (DecryptError::Key(KeyError::Rng), "Key(Rng)"),
    ];
    for (e, name) in all {
        assert!(format!("{e:?}").starts_with(name), "{e:?} vs {name}");
    }
}

#[test]
fn derive_is_deterministic_and_id_dependent() {
    let a = derive(&dek(1), &[2; 32]);
    let b = derive(&dek(1), &[2; 32]);
    let c = derive(&dek(1), &[3; 32]);
    assert_eq!(a.commitment, b.commitment);
    assert_eq!(header_tag(&a, b"h"), header_tag(&b, b"h"));
    assert_ne!(a.commitment, c.commitment);
    assert_ne!(header_tag(&a, b"h"), header_tag(&c, b"h"));
}

/// Header-like bytes ending in `commitment`, as `verify_header` expects.
fn with_commitment(prefix: &[u8], commitment: &[u8; 32]) -> Vec<u8> {
    let mut v = prefix.to_vec();
    v.extend_from_slice(commitment);
    v
}

#[test]
fn verify_header_detects_flips() {
    let k = derive(&dek(1), &[2; 32]);
    let header = with_commitment(b"some header bytes", &k.commitment);
    let tag = header_tag(&k, &header);
    verify_header(&k, &header, &tag).expect("valid");

    // A wrong commitment inside the (consistently tagged) bytes.
    let mut c = k.commitment;
    c[5] ^= 1;
    let bad_commit = with_commitment(b"some header bytes", &c);
    let tag_for_bad = header_tag(&k, &bad_commit);
    assert!(matches!(
        verify_header(&k, &bad_commit, &tag_for_bad),
        Err(DecryptError::CommitmentMismatch)
    ));

    let mut h = header.clone();
    h[0] ^= 1;
    assert!(matches!(
        verify_header(&k, &h, &tag),
        Err(DecryptError::HeaderAuth)
    ));
    let mut t = tag;
    t[15] ^= 0x80;
    assert!(matches!(
        verify_header(&k, &header, &t),
        Err(DecryptError::HeaderAuth)
    ));
}

#[test]
fn commitment_is_checked_before_the_tag() {
    let k = derive(&dek(1), &[2; 32]);
    let mut c = k.commitment;
    c[0] ^= 1;
    let header = with_commitment(b"some header bytes", &c);
    // Both the commitment and the tag are wrong: the commitment wins.
    assert!(matches!(
        verify_header(&k, &header, &[0; 16]),
        Err(DecryptError::CommitmentMismatch)
    ));
    // Too short to hold a commitment.
    assert!(matches!(
        verify_header(&k, &[0; 31], &[0; 16]),
        Err(DecryptError::CommitmentMismatch)
    ));
}

#[test]
fn binding_mismatch_shows_the_differing_tail() {
    let msg = |expected: String, found: String| {
        DecryptError::BindingMismatch { expected, found }.to_string()
    };
    let long = "p/".repeat(50);
    let m = msg(format!("{long}real/x.enc"), format!("{long}link/x.enc"));
    assert!(m.contains("real/x.enc") && m.contains("link/x.enc"), "{m}");
    assert!(m.len() < 200, "{m}");

    let m = msg("é".repeat(100), "b".into());
    assert!(m.contains(&format!("...{:?}", "é".repeat(64))), "{m}");

    let exact = "a".repeat(64);
    let m = msg(exact.clone(), exact.clone());
    assert!(!m.contains("..."), "{m}");
    assert!(m.contains(&exact));
}

#[test]
fn no_repeat_in_1e6() {
    let mut deks = HashSet::new();
    let mut ids = HashSet::new();
    for _ in 0..1_000_000 {
        let (d, id) = fresh_message_material().expect("rng");
        assert!(deks.insert(*d.as_bytes()));
        assert!(ids.insert(id));
    }
}

#[test]
fn esdk_vectors_derive_and_verify() {
    use crate::encryption::header::{DecodeLimits, HeaderCodec, HeaderParse};
    use crate::encryption::keys::KeyProvider;

    let provider = esdk_provider();
    for v in &ESDK.vectors {
        let (file, bytes) = (&v.file, &v.bytes);
        let HeaderParse::Done { header, header_len } =
            HeaderCodec::parse(bytes, &DecodeLimits::default()).expect("parse")
        else {
            panic!("{file}: incomplete header");
        };
        let dek = futures::executor::block_on(provider.unwrap(&header.edks, &header.context))
            .expect(file);
        let keys = derive(&dek, &header.message_id);
        assert_eq!(keys.commitment, header.commitment, "{file}");

        let authenticated_bytes = 0..header_len - 16;
        let auth = &bytes[authenticated_bytes.clone()];
        assert_eq!(auth[auth.len() - 32..], header.commitment, "{file}");
        verify_header(&keys, auth, &header.auth_tag).expect(file);
        assert_eq!(header_tag(&keys, auth), header.auth_tag, "{file}");

        // Flipping any single byte of the authenticated region must fail,
        // whether the flip is detected by the tag or the commitment.
        let mut tampered = auth.to_vec();
        for i in 0..tampered.len() {
            tampered[i] ^= 0x01;
            assert!(
                verify_header(&keys, &tampered, &header.auth_tag).is_err(),
                "{file}: flip at {i} accepted"
            );
            tampered[i] ^= 0x01;
        }
        assert_eq!(header_len, authenticated_bytes.end + 16, "{file}");
    }
}
