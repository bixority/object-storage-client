//! ESDK Raw AES keyring compatible wrapping of data keys (AES-256-GCM, the
//! wrapping key is used directly, no KDF).
//!
//! `provider_info = key_name | tag_len_bits u32 (128) | iv_len u32 (12) | iv`,
//! `ciphertext = enc(DEK)[32] | tag[16]`, AAD = serialized encryption context.

use std::sync::atomic::{AtomicU64, Ordering};

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use aws_lc_rs::rand;

use super::{DataKey, KeyError};
use crate::encryption::header::EncryptedDataKey;

const TAG_BITS: u32 = 128;
const IV_LEN: usize = 12;
/// `IV_LEN` as written in `provider_info` (a byte count).
const IV_LEN_FIELD: u32 = 12;
const TAG_LEN: usize = 16;
/// `tag_len_bits u32 | iv_len u32 | iv`.
const INFO_SUFFIX: usize = 4 + 4 + IV_LEN;
const WRAPPED_LEN: usize = 32 + TAG_LEN;

/// A named AES-256 wrapping key. `Debug` shows the name only.
pub(crate) struct RawAesKey {
    name: String,
    key: LessSafeKey,
    wraps: AtomicU64,
}

impl std::fmt::Debug for RawAesKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawAesKey")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl RawAesKey {
    /// # Panics
    /// Never in practice: a 32-byte key is always valid for AES-256-GCM.
    pub(crate) fn new(name: String, material: &[u8; 32]) -> Self {
        let key = UnboundKey::new(&AES_256_GCM, material).expect("32-byte AES-256 key");
        Self {
            name,
            key: LessSafeKey::new(key),
            wraps: AtomicU64::new(0),
        }
    }

    /// Number of wrap operations performed with this key.
    pub(crate) fn wraps(&self) -> u64 {
        self.wraps.load(Ordering::Relaxed)
    }

    /// Wraps `dek` with a fresh random IV, binding `aad`.
    ///
    /// # Errors
    /// [`KeyError::Rng`] if random generation fails (see that variant).
    pub(crate) fn wrap(
        &self,
        namespace: &str,
        dek: &DataKey,
        aad: &[u8],
    ) -> Result<EncryptedDataKey, KeyError> {
        let mut iv = [0u8; IV_LEN];
        rand::fill(&mut iv).map_err(|_| KeyError::Rng)?;
        let mut buf = Vec::with_capacity(WRAPPED_LEN);
        buf.extend_from_slice(dek.as_bytes());
        self.key
            .seal_in_place_append_tag(Nonce::assume_unique_for_key(iv), Aad::from(aad), &mut buf)
            .expect("AES-GCM seal of 32 bytes");
        self.wraps.fetch_add(1, Ordering::Relaxed);

        let mut info = Vec::with_capacity(self.name.len() + INFO_SUFFIX);
        info.extend_from_slice(self.name.as_bytes());
        info.extend_from_slice(&TAG_BITS.to_be_bytes());
        info.extend_from_slice(&IV_LEN_FIELD.to_be_bytes());
        info.extend_from_slice(&iv);
        Ok(EncryptedDataKey {
            provider_id: namespace.to_owned(),
            provider_info: info,
            ciphertext: buf,
        })
    }

    /// Validates `provider_info` (exact name, tag bits, IV length, total
    /// length) and the ciphertext length, then opens the EDK.
    ///
    /// # Errors
    /// [`KeyError::UnwrapFailed`] for any mismatch or authentication failure.
    pub(crate) fn unwrap(&self, edk: &EncryptedDataKey, aad: &[u8]) -> Result<DataKey, KeyError> {
        let fail = || KeyError::UnwrapFailed {
            key_id: self.name.clone(),
        };
        let info = &edk.provider_info;
        let name = self.name.as_bytes();
        if info.len() != name.len() + INFO_SUFFIX
            || &info[..name.len()] != name
            || edk.ciphertext.len() != WRAPPED_LEN
        {
            return Err(fail());
        }
        let rest = &info[name.len()..];
        let tag_bits = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
        let iv_len = u32::from_be_bytes([rest[4], rest[5], rest[6], rest[7]]);
        if tag_bits != TAG_BITS || iv_len != IV_LEN_FIELD {
            return Err(fail());
        }
        let mut iv = [0u8; IV_LEN];
        iv.copy_from_slice(&rest[8..]);

        // Decrypted straight into the key's own zeroizing storage. On failure
        // it may hold garbage and is wiped when dropped.
        let (ciphertext, tag) = edk.ciphertext.split_at(32);
        let mut dek = DataKey::zeroed();
        self.key
            .open_separate_gather(
                Nonce::assume_unique_for_key(iv),
                Aad::from(aad),
                ciphertext,
                tag,
                dek.as_mut_bytes(),
            )
            .map_err(|_| fail())?;
        Ok(dek)
    }
}

/// The key name an EDK claims (`provider_info` minus the 20-byte suffix).
pub(crate) fn edk_key_name(edk: &EncryptedDataKey) -> Option<&str> {
    let len = edk.provider_info.len().checked_sub(INFO_SUFFIX)?;
    std::str::from_utf8(&edk.provider_info[..len]).ok()
}

/// The key name an EDK claims, only when it belongs to `namespace`.
pub(crate) fn key_name_in<'a>(edk: &'a EncryptedDataKey, namespace: &str) -> Option<&'a str> {
    (edk.provider_id == namespace)
        .then(|| edk_key_name(edk))
        .flatten()
}

/// Opens the first EDK of `namespace` whose named key is in `keys`; an EDK
/// that fails to open does not stop the search.
///
/// # Errors
/// [`KeyError::UnknownKey`] when no such EDK exists (listing the key names of
/// the EDKs in `namespace` and the provider IDs of the others), otherwise the
/// last [`KeyError::UnwrapFailed`].
pub(crate) fn unwrap_edks<'k>(
    namespace: &str,
    keys: impl Fn(&str) -> Option<&'k RawAesKey>,
    edks: &[EncryptedDataKey],
    aad: &[u8],
) -> Result<DataKey, KeyError> {
    let mut last = None;
    for edk in edks {
        let Some(name) = key_name_in(edk, namespace) else {
            continue;
        };
        if let Some(key) = keys(name) {
            match key.unwrap(edk, aad) {
                Ok(dek) => return Ok(dek),
                Err(e) => last = Some(e),
            }
        }
    }
    Err(last.unwrap_or_else(|| unknown_key(namespace, edks)))
}

/// The error for EDKs that name no key in `keys`, built only on failure: the
/// key names of the EDKs in `namespace` in order, and the provider IDs of the
/// others without repeats.
#[cold]
fn unknown_key(namespace: &str, edks: &[EncryptedDataKey]) -> KeyError {
    let mut seen = Vec::new();
    let mut foreign = Vec::new();
    for edk in edks {
        if edk.provider_id != namespace {
            if !foreign.contains(&edk.provider_id) {
                foreign.push(edk.provider_id.clone());
            }
        } else if let Some(name) = edk_key_name(edk) {
            seen.push(name.to_owned());
        }
    }
    KeyError::UnknownKey {
        key_ids: seen,
        foreign_provider_ids: foreign,
    }
}

#[cfg(test)]
mod tests;
