//! Algorithm suite `0x0478` (AES-256-GCM, HKDF-SHA512, key commitment):
//! key derivation, commitment and header authentication.

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use aws_lc_rs::constant_time::verify_slices_are_equal;
use aws_lc_rs::hkdf::{HKDF_SHA512, KeyType, Salt};
use aws_lc_rs::rand;

use super::header::{FormatError, short_debug, short_debug_tail};
use super::keys::{DataKey, KeyError};
use crate::codec::OSC_PREFIX;

/// The suite ID, the last two bytes of [`OSC_PREFIX`].
const SUITE_ID: [u8; 2] = [OSC_PREFIX[1], OSC_PREFIX[2]];

/// Errors raised while decrypting a message.
#[derive(thiserror::Error)]
#[non_exhaustive]
pub enum DecryptError {
    #[error("key commitment mismatch")]
    CommitmentMismatch,
    #[error("header authentication failed")]
    HeaderAuth,
    #[error("frame {seq} authentication failed")]
    FrameAuth { seq: u32 },
    #[error("unexpected frame sequence number: expected {expected}, got {got}")]
    BadSequence { expected: u32, got: u32 },
    #[error("bad IV in frame {seq}")]
    BadIv { seq: u32 },
    #[error("final frame longer than the frame length")]
    FinalFrameTooLong,
    #[error("missing final frame")]
    MissingFinalFrame,
    #[error("trailing bytes after the final frame")]
    TrailingBytes,
    /// `found` is read from the still unauthenticated header: never present it
    /// as verified data.
    #[error(
        "object key binding mismatch: expected {}, found {}",
        short_debug_tail(.expected),
        short_debug_tail(.found)
    )]
    // `found` comes from the unauthenticated header: always print it through
    // `short_debug_tail`, in `Display` and `Debug` alike.
    BindingMismatch { expected: String, found: String },
    /// A context entry required by the reader is missing from the (still
    /// unauthenticated) header or has another value. Names only the key,
    /// never a value.
    #[error("required encryption context entry {} is missing or differs", short_debug(.key))]
    ContextMismatch { key: String },
    /// Input arrived while the decryptor waits for its data key.
    #[error("the data key must be supplied before more input is fed")]
    KeyRequired,
    /// An earlier call failed; the decryptor accepts nothing more.
    #[error("the decryptor already failed")]
    Failed,
    #[error("format error: {0}")]
    Format(#[from] FormatError),
    /// A call that is not valid in the decryptor's current state (for example
    /// supplying a data key before the header is parsed or twice).
    #[error("decryptor used out of order: {0}")]
    InvalidState(&'static str),
    #[error(transparent)]
    Key(#[from] super::keys::KeyError),
}

// Manual so that the untrusted header strings in `BindingMismatch` and
// `Format` are truncated in `{:?}` too.
impl std::fmt::Debug for DecryptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CommitmentMismatch => f.write_str("CommitmentMismatch"),
            Self::HeaderAuth => f.write_str("HeaderAuth"),
            Self::FrameAuth { seq } => f.debug_struct("FrameAuth").field("seq", seq).finish(),
            Self::BadSequence { expected, got } => f
                .debug_struct("BadSequence")
                .field("expected", expected)
                .field("got", got)
                .finish(),
            Self::BadIv { seq } => f.debug_struct("BadIv").field("seq", seq).finish(),
            Self::FinalFrameTooLong => f.write_str("FinalFrameTooLong"),
            Self::MissingFinalFrame => f.write_str("MissingFinalFrame"),
            Self::TrailingBytes => f.write_str("TrailingBytes"),
            Self::BindingMismatch { expected, found } => f
                .debug_struct("BindingMismatch")
                .field("expected", &format_args!("{}", short_debug_tail(expected)))
                .field("found", &format_args!("{}", short_debug_tail(found)))
                .finish(),
            Self::ContextMismatch { key } => f
                .debug_struct("ContextMismatch")
                .field("key", &format_args!("{}", short_debug(key)))
                .finish(),
            Self::KeyRequired => f.write_str("KeyRequired"),
            Self::Failed => f.write_str("Failed"),
            Self::Format(e) => f.debug_tuple("Format").field(e).finish(),
            Self::InvalidState(m) => f.debug_tuple("InvalidState").field(m).finish(),
            Self::Key(k) => f.debug_tuple("Key").field(k).finish(),
        }
    }
}

/// Keys derived from a data key and message ID.
pub struct MessageKeys {
    pub derived: LessSafeKey,
    pub commitment: [u8; 32],
}

struct Len32;

impl KeyType for Len32 {
    fn len(&self) -> usize {
        32
    }
}

/// Derives the message key and the key commitment (`suite_data`).
///
/// # Panics
/// Never in practice: HKDF-SHA512 can always produce 32 bytes, and a 32-byte
/// key is always valid for AES-256-GCM.
pub fn derive(dek: &DataKey, message_id: &[u8; 32]) -> MessageKeys {
    let prk = Salt::new(HKDF_SHA512, message_id).extract(dek.as_bytes());

    let mut derived = zeroize::Zeroizing::new([0u8; 32]);
    let info = [&SUITE_ID[..], b"DERIVEKEY"];
    prk.expand(&info, Len32)
        .and_then(|okm| okm.fill(&mut derived[..]))
        .expect("HKDF-SHA512 expands to 32 bytes");

    let mut commitment = [0u8; 32];
    prk.expand(&[b"COMMITKEY"], Len32)
        .and_then(|okm| okm.fill(&mut commitment))
        .expect("HKDF-SHA512 expands to 32 bytes");

    let key = UnboundKey::new(&AES_256_GCM, &derived[..]).expect("32-byte AES-256 key");
    MessageKeys {
        derived: LessSafeKey::new(key),
        commitment,
    }
}

/// Computes the header authentication tag over `header_bytes` (version
/// through `suite_data`).
///
/// The tag uses the fixed zero IV that ESDK v2 mandates, so this must be
/// called at most once per (data key, message ID) pair: never re-tag
/// different header bytes under the same message keys. That would reuse an
/// AES-GCM nonce and let an observer of both tags recover the GHASH key.
/// Changing a header's EDKs therefore needs a fresh data key and message ID.
///
/// # Panics
/// Never in practice: sealing an empty plaintext cannot fail.
pub fn header_tag(keys: &MessageKeys, header_bytes: &[u8]) -> [u8; 16] {
    let nonce = Nonce::assume_unique_for_key([0u8; 12]);
    let tag = keys
        .derived
        .seal_in_place_separate_tag(nonce, Aad::from(header_bytes), &mut [])
        .expect("seal empty plaintext");
    let mut out = [0u8; 16];
    out.copy_from_slice(tag.as_ref());
    out
}

/// Verifies the key commitment and then the header tag.
///
/// `header_bytes` is the authenticated region (`version` through
/// `suite_data`); the commitment checked is its last 32 bytes, so the value
/// compared is always the value the tag covers. The tag is checked with
/// AWS-LC's constant-time AEAD open over an empty ciphertext.
///
/// # Errors
/// [`DecryptError::CommitmentMismatch`] (also when `header_bytes` is too short
/// to hold a commitment) or [`DecryptError::HeaderAuth`].
pub fn verify_header(
    keys: &MessageKeys,
    header_bytes: &[u8],
    tag: &[u8; 16],
) -> Result<(), DecryptError> {
    let Some(commitment) = header_bytes
        .len()
        .checked_sub(32)
        .map(|at| &header_bytes[at..])
    else {
        return Err(DecryptError::CommitmentMismatch);
    };
    if verify_slices_are_equal(&keys.commitment, commitment).is_err() {
        return Err(DecryptError::CommitmentMismatch);
    }
    keys.derived
        .open_in_place_separate_tag(
            Nonce::assume_unique_for_key([0u8; 12]),
            Aad::from(header_bytes),
            tag,
            &mut [],
        )
        .map(|_| ())
        .map_err(|_| DecryptError::HeaderAuth)
}

/// Generates a fresh data key and message ID.
///
/// # Errors
/// [`KeyError::Rng`] if random generation fails (see that variant).
pub fn fresh_message_material() -> Result<(DataKey, [u8; 32]), KeyError> {
    let key = DataKey::random()?;
    let mut id = [0u8; 32];
    rand::fill(&mut id).map_err(|_| KeyError::Rng)?;
    Ok((key, id))
}

#[cfg(test)]
mod tests;
