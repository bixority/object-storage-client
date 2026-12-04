//! Encryption context: sorted string pairs, authenticated but not secret.

use std::collections::BTreeMap;

use super::header::FormatError;
pub use crate::codec::CallerContext;

/// Reserved key marking the profile version.
pub const KEY_FORMAT: &str = "osc:fmt";
/// Reserved key binding the ciphertext to its object key.
pub const KEY_OBJECT: &str = "osc:key";
/// Only supported value of [`KEY_FORMAT`].
pub const FORMAT_V1: &str = "1";

/// Largest serialized context a writer accepts. Chosen so that the header
/// (92 fixed bytes, up to a few KiB of EDKs) stays within the default reader
/// limit `DecodeLimits::default().max_header_len` (16 KiB).
pub const MAX_CONTEXT_LEN: usize = 12 * 1024;

/// The encryption context of one message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EncryptionContext(pub(crate) BTreeMap<String, String>);

impl EncryptionContext {
    /// Context holding only the reserved entries.
    #[must_use]
    pub fn new_reserved(object_key: Option<&str>) -> Self {
        Self(
            reserved_pairs(object_key)
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
        )
    }

    /// Adds caller pairs. Fails on a reserved prefix or when the serialized
    /// context would exceed [`MAX_CONTEXT_LEN`] (so the default reader accepts the
    /// resulting header) or the 16-bit length fields of the format. Writers
    /// must call this (even with an empty map) before serializing.
    ///
    /// # Errors
    /// [`FormatError::ReservedContextKey`] or [`FormatError::Malformed`].
    pub fn with_caller<K, V>(
        mut self,
        caller: impl IntoIterator<Item = (K, V)>,
    ) -> Result<Self, FormatError>
    where
        K: AsRef<str> + Into<String>,
        V: Into<String>,
    {
        for (key, value) in caller {
            if is_reserved(key.as_ref()) {
                return Err(FormatError::ReservedContextKey(key.into()));
            }
            self.0.insert(key.into(), value.into());
        }
        let mut size = Size::default();
        for (key, value) in self.iter() {
            size.add(key, value);
        }
        size.finish()?;
        Ok(self)
    }

    /// Runs the checks of [`Self::with_caller`] on the context of `bound` and
    /// `caller` without building it. Keys of `caller` must be distinct, as
    /// those of a map are.
    ///
    /// # Errors
    /// As [`Self::with_caller`].
    pub(crate) fn validate<K, V>(
        bound: Option<&str>,
        caller: impl IntoIterator<Item = (K, V), IntoIter: Clone>,
    ) -> Result<(), FormatError>
    where
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let caller = caller.into_iter();
        for (key, _) in caller.clone() {
            if is_reserved(key.as_ref()) {
                return Err(FormatError::ReservedContextKey(key.as_ref().to_owned()));
            }
        }
        let mut size = Size::default();
        for (key, value) in reserved_pairs(bound) {
            size.add(key, value);
        }
        for (key, value) in caller {
            size.add(key.as_ref(), value.as_ref());
        }
        size.finish()
    }

    /// Value for `key`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    /// Iterates pairs in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Number of pairs.
    #[cfg(test)]
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// True when there are no pairs.
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// ESDK serialization: `count u16`, then per pair sorted by key bytes
    /// `klen u16 | key | vlen u16 | value`. An empty context is zero bytes.
    ///
    /// # Errors
    /// [`FormatError::Malformed`] when the pair count or a key or value length
    /// does not fit its 16-bit field (never silently truncated).
    pub fn serialize(&self) -> Result<Vec<u8>, FormatError> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.serialize_into(&mut out)?;
        Ok(out)
    }

    /// Exact size of the serialization: zero when empty, else the count plus
    /// four length bytes and the key and value of every pair.
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        if self.0.is_empty() {
            return 0;
        }
        2 + self
            .0
            .iter()
            .map(|(key, value)| 4 + key.len() + value.len())
            .sum::<usize>()
    }

    /// Appends the serialization to `out`, see [`Self::serialize`].
    ///
    /// # Errors
    /// As [`Self::serialize`]. On error `out` may hold a partial write.
    pub fn serialize_into(&self, out: &mut Vec<u8>) -> Result<(), FormatError> {
        if self.0.is_empty() {
            return Ok(());
        }
        put_len(out, self.0.len())?;
        for (key, value) in &self.0 {
            put_len(out, key.len())?;
            out.extend_from_slice(key.as_bytes());
            put_len(out, value.len())?;
            out.extend_from_slice(value.as_bytes());
        }
        Ok(())
    }

    /// Parses exactly `region` (the `aad_len` bytes of a header). Pairs must be
    /// strictly sorted by key bytes so serialization reproduces the input.
    pub(crate) fn deserialize(region: &[u8]) -> Result<Self, FormatError> {
        if region.is_empty() {
            return Ok(Self(BTreeMap::new()));
        }
        let mut r = Reader(region);
        let count = r.u16()?;
        if count == 0 {
            return Err(FormatError::Malformed("empty context with count prefix"));
        }
        let mut map = BTreeMap::new();
        for _ in 0..count {
            let key = r.string()?;
            let value = r.string()?;
            if map.last_key_value().is_some_and(|(prev, _)| *prev >= key) {
                return Err(FormatError::Malformed(
                    "context keys not sorted or duplicated",
                ));
            }
            map.insert(key, value);
        }
        if !r.0.is_empty() {
            return Err(FormatError::Malformed("trailing bytes in context"));
        }
        Ok(Self(map))
    }
}

/// Running size of a context, the one place of the length rules.
#[derive(Default)]
struct Size {
    pairs: usize,
    bytes: usize,
    too_long: bool,
}

impl Size {
    fn add(&mut self, key: &str, value: &str) {
        let fits = |n: usize| u16::try_from(n).is_ok();
        self.too_long |= !fits(key.len()) || !fits(value.len());
        self.pairs += 1;
        self.bytes += 4 + key.len() + value.len();
    }

    /// Fails on an entry too long for its 16-bit field first, then on a
    /// serialization over the pair count or [`MAX_CONTEXT_LEN`].
    fn finish(&self) -> Result<(), FormatError> {
        if self.too_long {
            return Err(FormatError::Malformed("context entry too long"));
        }
        if u16::try_from(self.pairs).is_err() || 2 + self.bytes > MAX_CONTEXT_LEN {
            return Err(FormatError::Malformed("context too large"));
        }
        Ok(())
    }
}

/// Whether `key` is in a reserved namespace. ASCII case-insensitive, so
/// `OSC:key` cannot pose as (or be read as) a library entry.
/// The reserved entries of a context, with `osc:key` when the object key is
/// bound: the one source of [`EncryptionContext::new_reserved`] and
/// [`EncryptionContext::validate`].
fn reserved_pairs(object_key: Option<&str>) -> impl Iterator<Item = (&str, &str)> {
    std::iter::once((KEY_FORMAT, FORMAT_V1)).chain(object_key.map(|key| (KEY_OBJECT, key)))
}

pub(crate) fn is_reserved(key: &str) -> bool {
    let has_prefix = |prefix: &str| {
        key.as_bytes()
            .get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
    };
    has_prefix("osc:") || has_prefix("aws-crypto-")
}

/// Appends a `u16` length.
///
/// # Errors
/// [`FormatError::Malformed`] when `len` does not fit; nothing is appended.
pub(crate) fn put_len(out: &mut Vec<u8>, len: usize) -> Result<(), FormatError> {
    let len = u16::try_from(len)
        .map_err(|_| FormatError::Malformed("field length does not fit 16 bits"))?;
    out.extend_from_slice(&len.to_be_bytes());
    Ok(())
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    const fn take(&mut self, n: usize) -> Result<&'a [u8], FormatError> {
        if self.0.len() < n {
            return Err(FormatError::Malformed("context field overruns the context"));
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }

    fn u16(&mut self) -> Result<u16, FormatError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn string(&mut self) -> Result<String, FormatError> {
        let len = usize::from(self.u16()?);
        std::str::from_utf8(self.take(len)?)
            .map(str::to_owned)
            .map_err(|_| FormatError::Malformed("context is not UTF-8"))
    }
}

#[cfg(test)]
mod tests;
