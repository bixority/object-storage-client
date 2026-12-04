use super::*;
use crate::encryption::context::EncryptionContext;
use crate::encryption::keys::KeyProvider;
use crate::encryption::keys::Keyring;
use std::collections::BTreeMap;

const KEK: [u8; 32] = [0x5a; 32];

fn key() -> RawAesKey {
    RawAesKey::new("kek-a".into(), &KEK)
}

fn dek() -> DataKey {
    DataKey::from_slice(&[7; 32]).expect("32 bytes")
}

#[test]
fn key_name_in_ignores_other_namespaces() {
    let edk = key().wrap("osc-file", &dek(), b"ctx").expect("wrap");
    assert_eq!(key_name_in(&edk, "osc-file"), Some("kek-a"));
    assert_eq!(key_name_in(&edk, "aws-kms"), None);
    let kms = EncryptedDataKey {
        provider_id: "aws-kms".to_owned(),
        ..edk
    };
    assert_eq!(key_name_in(&kms, "osc-file"), None);
    // The layout would still yield a bogus name without the namespace check.
    assert!(edk_key_name(&kms).is_some());
}

#[test]
fn wrap_unwrap_round_trip() {
    let k = key();
    let edk = k.wrap("osc-file", &dek(), b"ctx").expect("wrap");
    assert_eq!(edk.provider_id, "osc-file");
    assert_eq!(edk.ciphertext.len(), 48);
    assert_eq!(edk_key_name(&edk), Some("kek-a"));
    assert_eq!(k.unwrap(&edk, b"ctx").expect("unwrap").as_bytes(), &[7; 32]);
    assert_eq!(k.wraps(), 1);
}

#[test]
fn wrap_uses_a_fresh_iv() {
    let k = key();
    let a = k.wrap("osc-file", &dek(), b"").expect("wrap");
    let b = k.wrap("osc-file", &dek(), b"").expect("wrap");
    assert_ne!(a.provider_info, b.provider_info);
    assert_eq!(k.wraps(), 2);
}

#[test]
fn different_context_fails() {
    let k = key();
    let edk = k.wrap("osc-file", &dek(), b"one").expect("wrap");
    assert!(matches!(
        k.unwrap(&edk, b"two"),
        Err(KeyError::UnwrapFailed { key_id }) if key_id == "kek-a"
    ));
}

#[test]
fn malformed_provider_info_fails() {
    let k = key();
    let good = k.wrap("osc-file", &dek(), b"c").expect("wrap");
    let n = "kek-a".len();
    let mutate = |f: &dyn Fn(&mut EncryptedDataKey)| {
        let mut e = good.clone();
        f(&mut e);
        assert!(matches!(
            k.unwrap(&e, b"c"),
            Err(KeyError::UnwrapFailed { .. })
        ));
    };
    mutate(&|e| e.provider_info[n + 7] ^= 1); // iv_len 12 -> 13
    mutate(&|e| e.provider_info[n + 3] ^= 1); // tag bits
    mutate(&|e| e.provider_info[0] ^= 1); // name
    mutate(&|e| e.provider_info.push(0)); // length
    mutate(&|e| e.provider_info.truncate(n + 8));
    mutate(&|e| e.ciphertext.push(0));
    mutate(&|e| e.ciphertext[0] ^= 1); // tampered
    mutate(&|e| e.provider_info[n + 12] ^= 1); // wrong IV
}

#[test]
fn edks_without_a_readable_key_name_are_skipped_not_matched() {
    let k = key();
    let good = k.wrap("osc-file", &dek(), b"c").expect("wrap");
    let keys = BTreeMap::from([("kek-a".to_owned(), key())]);
    let mut short = good.clone();
    short.provider_info.truncate(INFO_SUFFIX - 1);
    let mut not_utf8 = good.clone();
    not_utf8.provider_info[0] = 0xff;
    let err = unwrap_edks("osc-file", |n| keys.get(n), &[short, not_utf8], b"c")
        .err()
        .expect("no usable edk");
    assert!(
        matches!(&err, KeyError::UnknownKey { key_ids, foreign_provider_ids }
                if key_ids.is_empty() && foreign_provider_ids.is_empty()),
        "{err:?}"
    );
    // A usable EDK after the unreadable ones still opens.
    let mut bad = good.clone();
    bad.provider_info.truncate(INFO_SUFFIX - 1);
    let dek = unwrap_edks("osc-file", |n| keys.get(n), &[bad, good], b"c").expect("opens");
    assert_eq!(dek.as_bytes(), &[7; 32]);
}

#[test]
fn debug_hides_key_material() {
    let text = format!("{:?}", key());
    assert!(text.contains("kek-a"));
    assert!(!text.contains(&crate::hex::encode(&KEK)));
    // `Debug` prints a `[u8; 32]` in decimal.
    assert!(!text.contains(&format!("{KEK:?}")));
    assert!(!text.contains("90, 90"));
}

#[tokio::test]
async fn provider_unknown_key_lists_edk_names() {
    let p = Keyring::from_material("kek-a", &[("kek-a", &KEK)]);
    let other = RawAesKey::new("kek-b".into(), &[1; 32]);
    let ctx = EncryptionContext::new_reserved(Some("o"));
    let aad = ctx.serialize().expect("serialize");
    let edk = other.wrap("osc-file", &dek(), &aad).expect("wrap");
    match p.unwrap(&[edk], &ctx).await {
        Err(KeyError::UnknownKey { key_ids, .. }) => assert_eq!(key_ids, ["kek-b"]),
        other => panic!("unexpected: {:?}", other.map(|_| ())),
    }
}

#[tokio::test]
async fn provider_round_trip_and_foreign_namespace_ignored() {
    let p = Keyring::from_material("kek-a", &[("kek-a", &KEK)]);
    let ctx = EncryptionContext::new_reserved(Some("o"));
    let edks = p.wrap(&dek(), &ctx).await.expect("wrap");
    assert_eq!(
        p.unwrap(&edks, &ctx).await.expect("unwrap").as_bytes(),
        &[7; 32]
    );

    let mut foreign = edks.clone();
    foreign[0].provider_id = "aws-kms".into();
    match p.unwrap(&foreign, &ctx).await {
        Err(e @ KeyError::UnknownKey { .. }) => {
            let KeyError::UnknownKey {
                key_ids,
                foreign_provider_ids,
            } = &e
            else {
                unreachable!()
            };
            assert_eq!(key_ids.as_slice(), &[] as &[String]);
            assert_eq!(foreign_provider_ids, &["aws-kms"]);
            assert!(e.to_string().contains("aws-kms"), "{e}");
        }
        other => panic!("unexpected: {:?}", other.map(|_| ())),
    }
}

/// An EDK for `name` wrapped by a key with other material.
fn edk_with(name: &str, material: u8, ctx_aad: &[u8]) -> EncryptedDataKey {
    RawAesKey::new(name.into(), &[material; 32])
        .wrap("osc-file", &dek(), ctx_aad)
        .expect("wrap")
}

fn keys_a() -> BTreeMap<String, RawAesKey> {
    BTreeMap::from([("kek-a".to_owned(), key())])
}

#[test]
fn failing_edk_falls_through_to_the_next() {
    let keys = keys_a();
    let bad = edk_with("kek-a", 0x11, b"ctx"); // same name, wrong material
    let good = edk_with("kek-a", 0x5a, b"ctx");
    let got = unwrap_edks(
        "osc-file",
        |n| keys.get(n),
        &[bad.clone(), good.clone()],
        b"ctx",
    )
    .expect("second EDK opens");
    assert_eq!(got.as_bytes(), &[7; 32]);
    // The same list in the other order, and with unknown / foreign EDKs
    // in front.
    let unknown = edk_with("kek-z", 0x22, b"ctx");
    let mut foreign = good.clone();
    foreign.provider_id = "aws-kms".into();
    let got = unwrap_edks(
        "osc-file",
        |n| keys.get(n),
        &[foreign, unknown, bad, good],
        b"ctx",
    )
    .expect("fallthrough");
    assert_eq!(got.as_bytes(), &[7; 32]);
}

#[test]
fn unwrap_failed_takes_precedence_over_unknown_key() {
    let keys = keys_a();
    let bad = edk_with("kek-a", 0x11, b"ctx");
    let unknown = edk_with("kek-z", 0x22, b"ctx");
    for edks in [[unknown.clone(), bad.clone()], [bad, unknown]] {
        assert!(matches!(
            unwrap_edks("osc-file", |n| keys.get(n), &edks, b"ctx"),
            Err(KeyError::UnwrapFailed { key_id }) if key_id == "kek-a"
        ));
    }
}
