use super::*;

#[test]
fn serialization_is_byte_exact_and_sorted() {
    let caller: CallerContext = [("b", "2"), ("a", "1")]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    let mut ctx = EncryptionContext(BTreeMap::new());
    for (k, v) in &caller {
        ctx.0.insert(k.clone(), v.clone());
    }
    let bytes = ctx.serialize().expect("serialize");
    assert_eq!(
        bytes,
        [0, 2, 0, 1, b'a', 0, 1, b'1', 0, 1, b'b', 0, 1, b'2']
    );
    assert_eq!(EncryptionContext::deserialize(&bytes), Ok(ctx));
}

#[test]
fn empty_context_is_zero_bytes() {
    let ctx = EncryptionContext(BTreeMap::new());
    assert_eq!(ctx.serialize(), Ok(Vec::<u8>::new()));
    assert_eq!(EncryptionContext::deserialize(&[]), Ok(ctx.clone()));
    assert!(ctx.is_empty());
    assert_eq!(ctx.len(), 0);
    let one = EncryptionContext(BTreeMap::from([("a".to_owned(), "b".to_owned())]));
    assert!(!one.is_empty() && one.len() == 1);
}

#[test]
fn reserved_context_with_caller_pairs() {
    let caller: CallerContext = [("tenant".to_owned(), "acme".to_owned())].into();
    let ctx = EncryptionContext::new_reserved(Some("dir/f"))
        .with_caller(&caller)
        .expect("valid");
    assert_eq!(ctx.get("osc:fmt"), Some("1"));
    assert_eq!(ctx.get("osc:key"), Some("dir/f"));
    assert_eq!(ctx.get("tenant"), Some("acme"));
    assert_eq!(ctx.len(), 3);
    assert_eq!(EncryptionContext::new_reserved(None).get("osc:key"), None);
}

#[test]
fn reserved_prefixes_are_rejected() {
    for bad in [
        "osc:x",
        "aws-crypto-public-key",
        "osc:fmt",
        "OSC:key",
        "Osc:fmt",
        "oSc:x",
        "Aws-Crypto-x",
        "AWS-CRYPTO-public-key",
    ] {
        let caller: CallerContext = [(bad.to_owned(), "v".to_owned())].into();
        assert_eq!(
            EncryptionContext::new_reserved(None).with_caller(&caller),
            Err(FormatError::ReservedContextKey(bad.to_owned()))
        );
    }
}

#[test]
fn reserved_check_is_ascii_case_insensitive_and_prefix_only() {
    for reserved in ["osc:", "OSC:a", "oSC:", "aws-crypto-", "AWS-Crypto-z"] {
        assert!(is_reserved(reserved), "{reserved}");
    }
    for free in [
        "",
        "os",
        "osc",
        "osc-x",
        "xosc:",
        "aws-crypto",
        "tenant",
        "ÖSC:x",
    ] {
        assert!(!is_reserved(free), "{free}");
    }
}

#[test]
fn oversized_context_is_rejected() {
    let caller: CallerContext = [("k".to_owned(), "v".repeat(70_000))].into();
    assert!(matches!(
        EncryptionContext::new_reserved(None).with_caller(&caller),
        Err(FormatError::Malformed(_))
    ));
}

#[test]
fn context_cap_is_exact() {
    // reserved "osc:fmt" pair is 12 bytes, count prefix 2, "k" pair 4 + 1 + v.
    let at_cap = MAX_CONTEXT_LEN - 19;
    let ok: CallerContext = [("k".to_owned(), "v".repeat(at_cap))].into();
    let ctx = EncryptionContext::new_reserved(None)
        .with_caller(&ok)
        .expect("at cap");
    assert_eq!(ctx.serialize().expect("serialize").len(), MAX_CONTEXT_LEN);
    let over: CallerContext = [("k".to_owned(), "v".repeat(at_cap + 1))].into();
    assert!(matches!(
        EncryptionContext::new_reserved(None).with_caller(&over),
        Err(FormatError::Malformed(_))
    ));
}

#[test]
fn validate_agrees_with_with_caller() {
    let at_cap = MAX_CONTEXT_LEN - 19;
    let cases: Vec<CallerContext> = vec![
        CallerContext::new(),
        [("a".to_owned(), "b".to_owned())].into(),
        [("k".to_owned(), "v".repeat(at_cap))].into(),
        [("k".to_owned(), "v".repeat(at_cap + 1))].into(),
        [("k".to_owned(), "v".repeat(70_000))].into(),
        [("osc:x".to_owned(), "v".to_owned())].into(),
        // A reserved key wins over an oversized entry sorted before it.
        [
            ("big".to_owned(), "v".repeat(70_000)),
            ("osc:x".to_owned(), "v".to_owned()),
        ]
        .into(),
    ];
    for bound in [None, Some("some/object")] {
        for caller in &cases {
            let built = EncryptionContext::new_reserved(bound)
                .with_caller(caller)
                .map(drop);
            assert_eq!(EncryptionContext::validate(bound, caller), built);
        }
    }
}

#[test]
fn validate_counts_the_bound_key() {
    // Without a binding the value fits, with it the pair no longer does.
    let at_cap = MAX_CONTEXT_LEN - 19;
    let caller: CallerContext = [("k".to_owned(), "v".repeat(at_cap))].into();
    assert_eq!(EncryptionContext::validate(None, &caller), Ok(()));
    assert!(matches!(
        EncryptionContext::validate(Some("x"), &caller),
        Err(FormatError::Malformed("context too large"))
    ));
}

#[test]
fn with_caller_takes_borrowed_pairs_and_moves_owned_ones() {
    let from_strs = EncryptionContext::new_reserved(None)
        .with_caller([("a", "1")])
        .expect("strs");
    let caller: CallerContext = [("a".to_owned(), "1".to_owned())].into();
    let from_owned = EncryptionContext::new_reserved(None)
        .with_caller(caller)
        .expect("owned");
    assert_eq!(from_strs, from_owned);
    assert_eq!(from_strs.get("a"), Some("1"));
}

#[test]
fn encoded_len_is_exact_and_serialize_into_appends() {
    let caller: CallerContext = [("a".to_owned(), "bb".to_owned())].into();
    let ctx = EncryptionContext::new_reserved(Some("key/x"))
        .with_caller(&caller)
        .expect("ctx");
    let bytes = ctx.serialize().expect("serialize");
    assert_eq!(ctx.encoded_len(), bytes.len());
    assert_eq!(bytes.capacity(), bytes.len());
    let mut out = vec![9];
    ctx.serialize_into(&mut out).expect("into");
    assert_eq!(&out[1..], &bytes[..]);
    let none = EncryptionContext(BTreeMap::new());
    assert_eq!(none.encoded_len(), 0);
    assert_eq!(none.serialize().expect("empty").len(), 0);
}

#[test]
fn serialize_never_truncates_a_length() {
    // `new_reserved` skips `with_caller`'s validation: the serializer must
    // refuse instead of writing a saturated length.
    let ctx = EncryptionContext::new_reserved(Some(&"k".repeat(70_000)));
    assert!(matches!(ctx.serialize(), Err(FormatError::Malformed(_))));
    let mut out = vec![1];
    assert!(put_len(&mut out, 65_536).is_err());
    assert_eq!(out, [1]);
    put_len(&mut out, 65_535).expect("fits");
    assert_eq!(out, [1, 0xff, 0xff]);
}

#[test]
fn deserialize_rejects_bad_input() {
    // unsorted
    let unsorted = [0, 2, 0, 1, b'b', 0, 0, 0, 1, b'a', 0, 0];
    assert!(matches!(
        EncryptionContext::deserialize(&unsorted),
        Err(FormatError::Malformed(_))
    ));
    // a pair that overruns the region
    assert_eq!(
        EncryptionContext::deserialize(&[0, 1, 0, 5, b'a']),
        Err(FormatError::Malformed("context field overruns the context"))
    );
    // trailing bytes
    assert!(matches!(
        EncryptionContext::deserialize(&[0, 1, 0, 1, b'a', 0, 0, 9]),
        Err(FormatError::Malformed(_))
    ));
    // invalid UTF-8
    assert!(matches!(
        EncryptionContext::deserialize(&[0, 1, 0, 1, 0xff, 0, 0]),
        Err(FormatError::Malformed(_))
    ));
    // duplicate key: the last one must not win
    let duplicate = [0, 2, 0, 1, b'a', 0, 0, 0, 1, b'a', 0, 1, b'x'];
    assert!(matches!(
        EncryptionContext::deserialize(&duplicate),
        Err(FormatError::Malformed(_))
    ));
    // a count prefix with no pairs
    assert!(matches!(
        EncryptionContext::deserialize(&[0, 0]),
        Err(FormatError::Malformed(_))
    ));
}

/// The count prefix and the length-prefixed pairs, in the given order.
fn encode(pairs: &[(String, String)]) -> Vec<u8> {
    let len = |s: &str| u16::try_from(s.len()).expect("short").to_be_bytes();
    let mut out = u16::try_from(pairs.len())
        .expect("few")
        .to_be_bytes()
        .to_vec();
    for (k, v) in pairs {
        out.extend_from_slice(&len(k));
        out.extend_from_slice(k.as_bytes());
        out.extend_from_slice(&len(v));
        out.extend_from_slice(v.as_bytes());
    }
    out
}

proptest::proptest! {
    /// The header tag covers the raw bytes while the unwrap AAD is the
    /// re-serialised context, so parsing must accept exactly the canonical
    /// encoding. The tiny alphabet makes duplicates and disorder common.
    #[test]
    fn deserialize_accepts_exactly_the_canonical_encoding(
        pairs in proptest::collection::vec(("[ab]{0,2}", "[xy]{0,2}"), 1..5),
    ) {
        let bytes = encode(&pairs);
        let strictly_increasing = pairs.windows(2).all(|w| w[0].0.as_bytes() < w[1].0.as_bytes());
        let parsed = EncryptionContext::deserialize(&bytes);
        proptest::prop_assert_eq!(parsed.is_ok(), strictly_increasing);
        if let Ok(ctx) = parsed {
            proptest::prop_assert_eq!(ctx.serialize().expect("serialize"), bytes);
        }
    }
}
