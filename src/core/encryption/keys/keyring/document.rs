use std::fmt::Write as _;

use aws_lc_rs::constant_time::verify_slices_are_equal;
use aws_lc_rs::{hmac, rand};
use chrono::{Datelike, NaiveDate};
use zeroize::Zeroizing;

use super::{CHECK_LABEL, MAGIC, MAX_ID_LEN, MAX_KEYRING_LEN, MAX_KEYS, Material, malformed};
use crate::encryption::keys::KeyError;

pub(super) struct Entry {
    pub(super) id: String,
    pub(super) created: NaiveDate,
    pub(super) material: Material,
}

pub(super) struct Document {
    pub(super) active: String,
    pub(super) keys: Vec<Entry>,
}

/// `HMAC-SHA256(material, CHECK_LABEL)`.
pub(super) fn check_tag(material: &[u8; 32]) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, material);
    let mut out = [0u8; 32];
    out.copy_from_slice(hmac::sign(&key, CHECK_LABEL).as_ref());
    out
}

pub(super) fn check_value(material: &[u8; 32]) -> [u8; 8] {
    let mut out = [0u8; 8];
    out.copy_from_slice(&check_tag(material)[..8]);
    out
}

fn valid_id_chars(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn valid_id(id: &str) -> bool {
    valid_id_chars(id) && id.len() <= MAX_ID_LEN
}

fn valid_prefix(prefix: &str) -> bool {
    valid_id_chars(prefix) && prefix.len() <= MAX_ID_LEN - 32
}

pub(super) fn parse_bytes(raw: &[u8]) -> Result<Document, KeyError> {
    parse_document(std::str::from_utf8(raw).map_err(|_| malformed(0, "not valid UTF-8"))?)
}

pub(super) fn parse_document(text: &str) -> Result<Document, KeyError> {
    if text.len() > MAX_KEYRING_LEN {
        return Err(malformed(0, "larger than 64 KiB"));
    }
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut lines = text
        .lines()
        .enumerate()
        .map(|(i, l)| (i + 1, l.trim()))
        .filter(|(_, l)| !l.is_empty());
    match lines.next() {
        Some((_, MAGIC)) => {}
        Some((n, _)) => return Err(malformed(n, "missing osc-keyring-v1 header")),
        None => return Err(malformed(0, "empty keyring")),
    }
    let mut active = None;
    let mut keys: Vec<Entry> = Vec::new();
    for (n, line) in lines {
        if let Some(id) = line.strip_prefix("active=") {
            if !valid_id(id) {
                return Err(malformed(n, "invalid id"));
            }
            if active.replace(id).is_some() {
                return Err(malformed(n, "repeated active line"));
            }
        } else if let Some(rest) = line.strip_prefix("key=") {
            if keys.len() >= MAX_KEYS {
                return Err(KeyError::TooManyKeys { max: MAX_KEYS });
            }
            let entry = parse_key(n, rest)?;
            if keys.iter().any(|k| k.id == entry.id) {
                return Err(KeyError::DuplicateId { id: entry.id });
            }
            keys.push(entry);
        } else {
            return Err(malformed(n, "unknown line"));
        }
    }
    let active = active.ok_or_else(|| malformed(0, "missing active line"))?;
    if !keys.iter().any(|k| k.id == active) {
        return Err(KeyError::ActiveKeyMissing {
            id: active.to_owned(),
        });
    }
    Ok(Document {
        active: active.to_owned(),
        keys,
    })
}

/// Parses what follows `key=` on line `n`.
fn parse_key(n: usize, rest: &str) -> Result<Entry, KeyError> {
    let (id, fields) = rest.split_once([' ', '\t']).unwrap_or((rest, ""));
    if !valid_id(id) {
        return Err(malformed(n, "invalid id"));
    }
    let (mut created, mut material, mut check) = (None, None, None);
    for field in fields.split([' ', '\t']).filter(|f| !f.is_empty()) {
        let (name, value) = field
            .split_once('=')
            .ok_or_else(|| malformed(n, "field is not name=value"))?;
        let slot = match name {
            "created" => &mut created,
            "material" => &mut material,
            "check" => &mut check,
            _ => return Err(malformed(n, "unknown field")),
        };
        if slot.replace(value).is_some() {
            return Err(malformed(n, "repeated field"));
        }
    }
    let (Some(created), Some(material), Some(check)) = (created, material, check) else {
        return Err(malformed(n, "missing field"));
    };
    let created = NaiveDate::parse_from_str(created, "%Y-%m-%d")
        .map_err(|_| malformed(n, "invalid created date"))?;
    if material.len() != 64 || check.len() != 16 {
        return Err(malformed(n, "material or check has the wrong length"));
    }
    // Decoded straight into the zeroizing box, so no other copy of the key
    // exists (the lengths were checked above).
    let mut bytes = Box::new(Zeroizing::new([0u8; 32]));
    if !crate::hex::decode_into(material, &mut bytes[..]) {
        return Err(malformed(n, "material is not hex"));
    }
    let mut stated = [0u8; 8];
    if !crate::hex::decode_into(check, &mut stated) {
        return Err(malformed(n, "check is not hex"));
    }

    let actual = check_value(&bytes);
    if verify_slices_are_equal(&actual, &stated).is_err() {
        return Err(KeyError::BadCheck { id: id.to_owned() });
    }
    // Exact and case-sensitive: IDs differing only in case are different EDK
    // key names and must not both pass.
    if !id.ends_with(&crate::hex::encode(&actual[..4])) {
        return Err(KeyError::IdMismatch { id: id.to_owned() });
    }
    Ok(Entry {
        id: id.to_owned(),
        created,
        material: bytes,
    })
}

/// The normalized text of `doc`: header, `active`, then the keys in order.
pub(super) fn serialize(doc: &Document) -> Result<Zeroizing<String>, KeyError> {
    let cap = 32 + doc.active.len() + doc.keys.iter().map(|k| k.id.len() + 250).sum::<usize>();
    let mut out = Zeroizing::new(String::with_capacity(cap));
    let _ = writeln!(out, "{MAGIC}\nactive={}", doc.active);
    for k in &doc.keys {
        // Preallocated, so neither buffer reallocates and leaves a copy.
        let material = Zeroizing::new(crate::hex::encode(&k.material[..]));
        let _ = writeln!(
            out,
            "key={} created={} material={} check={}",
            k.id,
            k.created.format("%Y-%m-%d"),
            material.as_str(),
            crate::hex::encode(&check_value(&k.material)),
        );
    }
    if out.len() > MAX_KEYRING_LEN {
        return Err(malformed(0, "the result would be larger than 64 KiB"));
    }
    Ok(out)
}

/// A key with fresh random material and the ID
/// `{prefix}-{YYYY}-{MM}-{check[0..8]}`.
fn fresh_entry(prefix: &str, today: NaiveDate) -> Result<Entry, KeyError> {
    if !valid_prefix(prefix) {
        return Err(malformed(
            0,
            "key id prefix must be ASCII letters, digits, '-', '_' or '.'",
        ));
    }
    let mut material = Box::new(Zeroizing::new([0u8; 32]));
    rand::fill(&mut material[..]).map_err(|_| KeyError::Rng)?;
    let check = crate::hex::encode(&check_value(&material)[..4]);
    Ok(Entry {
        id: format!("{prefix}-{:04}-{:02}-{check}", today.year(), today.month()),
        created: today,
        material,
    })
}

/// A keyring with one fresh active key. The text holds key material.
///
/// # Errors
/// [`KeyError::Malformed`] for an unusable `prefix`, [`KeyError::Rng`] if
/// random generation fails (see that variant).
pub fn new_keyring(prefix: &str, today: NaiveDate) -> Result<Zeroizing<String>, KeyError> {
    let entry = fresh_entry(prefix, today)?;
    serialize(&Document {
        active: entry.id.clone(),
        keys: vec![entry],
    })
}

/// Appends a fresh key to `doc` and returns its ID. The active key stays.
fn push_fresh(doc: &mut Document, prefix: &str, today: NaiveDate) -> Result<String, KeyError> {
    if doc.keys.len() >= MAX_KEYS {
        return Err(KeyError::TooManyKeys { max: MAX_KEYS });
    }
    let entry = fresh_entry(prefix, today)?;
    if doc.keys.iter().any(|k| k.id == entry.id) {
        return Err(KeyError::DuplicateId { id: entry.id });
    }
    let id = entry.id.clone();
    doc.keys.push(entry);
    Ok(id)
}

/// `text` with a fresh key appended and made active; the other keys stay.
///
/// Readers that do not have the new key yet fail every object written under
/// it: use [`add_key`] then [`activate_key`] when more than one process reads
/// the keyring.
///
/// # Errors
/// Any error of parsing `text`, [`KeyError::TooManyKeys`] at 256 keys,
/// [`KeyError::DuplicateId`] on an ID collision, [`KeyError::Malformed`] for
/// an unusable `prefix`, [`KeyError::Rng`].
pub fn rotate_keyring(
    text: &str,
    prefix: &str,
    today: NaiveDate,
) -> Result<Zeroizing<String>, KeyError> {
    let mut doc = parse_document(text)?;
    doc.active = push_fresh(&mut doc, prefix, today)?;
    serialize(&doc)
}

/// `text` with a fresh key appended but not active: first step of a rollout.
///
/// Publish the result, wait until every reader has it, then [`activate_key`].
/// The new ID is `{prefix}-{YYYY}-{MM}-{check[0..8]}` and the last key of the
/// result.
///
/// # Errors
/// The errors of [`rotate_keyring`].
pub fn add_key(text: &str, prefix: &str, today: NaiveDate) -> Result<Zeroizing<String>, KeyError> {
    add_key_with_id(text, prefix, today).map(|(added, _)| added)
}

/// Like [`add_key`], and also returns the ID of the new key.
///
/// [`Keyring::status`](super::Keyring::status) lists keys newest first, so its last entry is not the
/// new key: take the ID from here.
///
/// # Errors
/// The errors of [`rotate_keyring`].
pub fn add_key_with_id(
    text: &str,
    prefix: &str,
    today: NaiveDate,
) -> Result<(Zeroizing<String>, String), KeyError> {
    let mut doc = parse_document(text)?;
    let id = push_fresh(&mut doc, prefix, today)?;
    Ok((serialize(&doc)?, id))
}

/// `text` with the key `id` made active: second step of a rollout. Activating
/// the key that is already active only normalizes the text.
///
/// # Errors
/// Any error of parsing `text`, [`KeyError::UnknownId`] for an ID the keyring
/// does not hold.
pub fn activate_key(text: &str, id: &str) -> Result<Zeroizing<String>, KeyError> {
    let mut doc = parse_document(text)?;
    if !doc.keys.iter().any(|k| k.id == id) {
        return Err(KeyError::UnknownId { id: id.to_owned() });
    }
    id.clone_into(&mut doc.active);
    serialize(&doc)
}

/// `text` without the key `id`.
///
/// # Errors
/// Any error of parsing `text`, [`KeyError::RetireActive`] for the active
/// key, [`KeyError::UnknownId`] for an ID the keyring does not hold.
pub fn retire_key(text: &str, id: &str) -> Result<Zeroizing<String>, KeyError> {
    let mut doc = parse_document(text)?;
    if doc.active == id {
        return Err(KeyError::RetireActive { id: id.to_owned() });
    }
    let at = doc
        .keys
        .iter()
        .position(|k| k.id == id)
        .ok_or_else(|| KeyError::UnknownId { id: id.to_owned() })?;
    doc.keys.remove(at);
    serialize(&doc)
}
