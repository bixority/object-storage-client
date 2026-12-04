//! ESDK message format v2 header (suite `0x0478`, framed) with decode limits.

use super::context::{EncryptionContext, FORMAT_V1, KEY_FORMAT, put_len};
use crate::codec::OSC_PREFIX;

/// Version 2 with the signed suite `0x0578`, which this crate does not
/// support.
const SIGNED_PREFIX: [u8; 3] = [OSC_PREFIX[0], 0x05, OSC_PREFIX[2]];
const CONTENT_FRAMED: u8 = 0x02;
/// `content_type | frame_length | suite_data | auth_tag`
const TAIL_LEN: usize = 1 + 4 + 32 + 16;

/// Bytes needed to classify an object (version byte and suite id); with fewer
/// the object is `NotOsc`, with enough but an incomplete header `Truncated`.
pub const CLASSIFY_LEN: usize = 3;

/// Longest attacker-controlled string echoed into an error message.
const MAX_ECHO_CHARS: usize = 64;

/// `Debug` form of `s`, cut to [`MAX_ECHO_CHARS`] characters (with an
/// ellipsis) so hostile header fields cannot flood logs.
pub fn short_debug(s: &str) -> String {
    match s.char_indices().nth(MAX_ECHO_CHARS) {
        Some((end, _)) => format!("{:?}...", &s[..end]),
        None => format!("{s:?}"),
    }
}

/// Like [`short_debug`] but keeps the last [`MAX_ECHO_CHARS`] characters:
/// object keys and paths share prefixes and differ near the end.
pub fn short_debug_tail(s: &str) -> String {
    match s.char_indices().rev().nth(MAX_ECHO_CHARS - 1) {
        Some((start, _)) if start > 0 => format!("...{:?}", &s[start..]),
        _ => format!("{s:?}"),
    }
}

/// Header format errors. Never carries key material.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum FormatError {
    /// Not an OSC/ESDK message (the first three bytes match no known prefix).
    #[error("not an encrypted object")]
    NotOsc,
    /// ESDK message version other than 2.
    #[error("unsupported message version")]
    UnsupportedVersion,
    /// Algorithm suite `0x0578` (signed variant); other values are `NotOsc`.
    #[error("unsupported algorithm suite 0x{0:04x}")]
    UnsupportedSuite(u16),
    /// Content type other than framed.
    #[error("content is not framed")]
    NotFramed,
    /// More EDKs than the configured limit.
    #[error("too many encrypted data keys: {0}")]
    TooManyEdks(u16),
    /// Frame length outside the configured range.
    #[error("frame length {0} out of range")]
    FrameLengthOutOfRange(u32),
    /// Header larger than the configured limit.
    #[error("header too long")]
    HeaderTooLong,
    /// Context lacks the `osc:fmt` marker.
    #[error("missing osc:fmt marker")]
    MissingFormatMarker,
    /// `osc:fmt` has an unknown value. Unauthenticated header text: print it
    /// through `short_debug` in `Display` and `Debug` alike.
    #[error("unknown osc format {}", short_debug(.0))]
    UnknownFormat(String),
    /// Caller context uses a reserved key.
    #[error("reserved context key {0:?}")]
    ReservedContextKey(String),
    /// Input ended inside a field.
    #[error("truncated header")]
    Truncated,
    /// Structurally invalid header.
    #[error("malformed header: {0}")]
    Malformed(&'static str),
}

// Manual so that untrusted header strings are truncated in `{:?}` too.
impl std::fmt::Debug for FormatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotOsc => f.write_str("NotOsc"),
            Self::UnsupportedVersion => f.write_str("UnsupportedVersion"),
            Self::UnsupportedSuite(v) => f.debug_tuple("UnsupportedSuite").field(v).finish(),
            Self::NotFramed => f.write_str("NotFramed"),
            Self::TooManyEdks(n) => f.debug_tuple("TooManyEdks").field(n).finish(),
            Self::FrameLengthOutOfRange(n) => {
                f.debug_tuple("FrameLengthOutOfRange").field(n).finish()
            }
            Self::HeaderTooLong => f.write_str("HeaderTooLong"),
            Self::MissingFormatMarker => f.write_str("MissingFormatMarker"),
            Self::UnknownFormat(v) => f
                .debug_tuple("UnknownFormat")
                .field(&format_args!("{}", short_debug(v)))
                .finish(),
            // The caller's own context key, not header text.
            Self::ReservedContextKey(k) => f.debug_tuple("ReservedContextKey").field(k).finish(),
            Self::Truncated => f.write_str("Truncated"),
            Self::Malformed(m) => f.debug_tuple("Malformed").field(m).finish(),
        }
    }
}

/// Limits applied while parsing untrusted headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeLimits {
    /// Maximum number of EDKs.
    pub max_edks: u16,
    /// Minimum accepted frame length.
    pub min_frame_length: u32,
    /// Maximum accepted frame length.
    pub max_frame_length: u32,
    /// Maximum header size in bytes, including the auth tag.
    pub max_header_len: usize,
}

impl Default for DecodeLimits {
    fn default() -> Self {
        Self {
            max_edks: 8,
            min_frame_length: 4096,
            max_frame_length: 4 * 1024 * 1024,
            max_header_len: 16 * 1024,
        }
    }
}

impl DecodeLimits {
    /// Checks a frame length being read or about to be written: not zero, within
    /// the limits.
    pub(crate) fn check_frame_length(&self, n: u32) -> Result<(), FormatError> {
        if (self.min_frame_length.max(1)..=self.max_frame_length).contains(&n) {
            Ok(())
        } else {
            Err(FormatError::FrameLengthOutOfRange(n))
        }
    }
}

/// One wrapped data key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedDataKey {
    /// Key namespace (`osc-file`).
    pub provider_id: String,
    /// Key name plus wrap parameters.
    pub provider_info: Vec<u8>,
    /// Wrapped DEK and tag.
    pub ciphertext: Vec<u8>,
}

/// A parsed message header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// Random per-message ID (HKDF salt).
    pub message_id: [u8; 32],
    /// Encryption context.
    pub context: EncryptionContext,
    /// Wrapped data keys.
    pub edks: Vec<EncryptedDataKey>,
    /// Regular frame content length.
    pub frame_length: u32,
    /// Key commitment (`suite_data`).
    pub commitment: [u8; 32],
    /// Header authentication tag.
    pub auth_tag: [u8; 16],
}

/// Result of [`HeaderCodec::parse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderParse {
    /// The buffer is a valid prefix; supply more bytes. The payload is the
    /// smallest buffer length at which parsing can make further progress.
    /// Parsing is sequential and depends only on the bytes before the point it
    /// stopped, so a caller may skip re-parsing until the buffer reaches that
    /// length and still fail at the same moment.
    NeedMore(usize),
    /// A complete header.
    Done {
        /// The header.
        header: Header,
        /// Total header length including the auth tag.
        header_len: usize,
    },
}

/// Header serializer and incremental parser.
pub struct HeaderCodec;

enum Stop {
    /// More bytes are needed; the payload is the smallest total buffer length
    /// that lets the parser get past the field it stopped at.
    More(usize),
    Fail(FormatError),
}

impl From<FormatError> for Stop {
    fn from(e: FormatError) -> Self {
        Self::Fail(e)
    }
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
    max: usize,
}

impl<'a> Cursor<'a> {
    /// Takes `n` bytes. The limit is checked before availability so an
    /// oversized declared field fails without waiting for its bytes.
    fn take(&mut self, n: usize) -> Result<&'a [u8], Stop> {
        let end = self.pos.saturating_add(n);
        if end > self.max {
            return Err(FormatError::HeaderTooLong.into());
        }
        let slice = self.buf.get(self.pos..end).ok_or(Stop::More(end))?;
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, Stop> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, Stop> {
        self.array().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Result<u32, Stop> {
        self.array().map(u32::from_be_bytes)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Stop> {
        let mut out = [0u8; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn vec16(&mut self) -> Result<Vec<u8>, Stop> {
        let len = usize::from(self.u16()?);
        Ok(self.take(len)?.to_vec())
    }
}

impl HeaderCodec {
    /// Parses a header from the start of `buf`, enforcing `limits` before
    /// allocating for each field.
    ///
    /// An empty buffer is `NeedMore`; the caller decides what a short object
    /// means at end of input.
    ///
    /// # Errors
    /// A [`FormatError`] as soon as the bytes seen so far are invalid or
    /// exceed a limit.
    pub fn parse(buf: &[u8], limits: &DecodeLimits) -> Result<HeaderParse, FormatError> {
        match Self::parse_inner(buf, limits) {
            Ok(done) => Ok(done),
            Err(Stop::More(need)) => Ok(HeaderParse::NeedMore(need)),
            Err(Stop::Fail(e)) => Err(e),
        }
    }

    fn parse_inner(buf: &[u8], limits: &DecodeLimits) -> Result<HeaderParse, Stop> {
        // Classification (not OSC, old version) needs three bytes; with fewer
        // every reader sees the same thing: an object too short to judge.
        if buf.len() < CLASSIFY_LEN {
            return Err(Stop::More(CLASSIFY_LEN));
        }
        let mut c = Cursor {
            buf,
            pos: 0,
            max: limits.max_header_len,
        };
        // Classify on the whole prefix so a plain object that merely starts
        // with 0x01 or 0x02 is not mistaken for a damaged envelope.
        match [buf[0], buf[1], buf[2]] {
            OSC_PREFIX => {}
            SIGNED_PREFIX => return Err(FormatError::UnsupportedSuite(0x0578).into()),
            [0x01, 0x80, _] => return Err(FormatError::UnsupportedVersion.into()),
            _ => return Err(FormatError::NotOsc.into()),
        }
        c.take(3)?;
        let message_id = c.array::<32>()?;

        let aad_len = usize::from(c.u16()?);
        let context = EncryptionContext::deserialize(c.take(aad_len)?)?;
        match context.get(KEY_FORMAT) {
            None => return Err(FormatError::MissingFormatMarker.into()),
            Some(FORMAT_V1) => {}
            Some(other) => return Err(FormatError::UnknownFormat(other.to_owned()).into()),
        }

        let edk_count = c.u16()?;
        if edk_count > limits.max_edks {
            return Err(FormatError::TooManyEdks(edk_count).into());
        }
        if edk_count == 0 {
            return Err(FormatError::Malformed("no encrypted data keys").into());
        }
        let mut edks = Vec::with_capacity(usize::from(edk_count));
        for _ in 0..edk_count {
            let provider_id = String::from_utf8(c.vec16()?)
                .map_err(|_| FormatError::Malformed("provider id is not UTF-8"))?;
            let provider_info = c.vec16()?;
            let ciphertext = c.vec16()?;
            edks.push(EncryptedDataKey {
                provider_id,
                provider_info,
                ciphertext,
            });
        }

        // Fail on the declared total before waiting for the tail.
        if c.pos.saturating_add(TAIL_LEN) > c.max {
            return Err(FormatError::HeaderTooLong.into());
        }
        if c.u8()? != CONTENT_FRAMED {
            return Err(FormatError::NotFramed.into());
        }
        let frame_length = c.u32()?;
        limits.check_frame_length(frame_length)?;
        let commitment = c.array::<32>()?;
        let auth_tag = c.array::<16>()?;

        let header_len = c.pos;
        Ok(HeaderParse::Done {
            header: Header {
                message_id,
                context,
                edks,
                frame_length,
                commitment,
                auth_tag,
            },
            header_len,
        })
    }

    /// Serializes everything the header tag covers (`version` through
    /// `suite_data`).
    ///
    /// # Errors
    /// [`FormatError::Malformed`] when the context, the number of EDKs or an
    /// EDK field does not fit its 16-bit length field, or when there is no
    /// EDK (a header the parser would reject). Lengths are never truncated.
    pub fn serialize_unauthenticated(h: &Header) -> Result<Vec<u8>, FormatError> {
        if h.edks.is_empty() {
            return Err(FormatError::Malformed("no encrypted data keys"));
        }
        let ctx_len = h.context.encoded_len();
        // Fixed fields (76 B, with the context and EDK count fields), the
        // context, each EDK and the 16-byte tag, so the buffer never grows and
        // `Bytes::from` takes it without another allocation.
        let size = 76
            + ctx_len
            + h.edks
                .iter()
                .map(|e| 6 + e.provider_id.len() + e.provider_info.len() + e.ciphertext.len())
                .sum::<usize>()
            + 16;
        let mut out = Vec::with_capacity(size);
        out.extend_from_slice(&OSC_PREFIX);
        out.extend_from_slice(&h.message_id);
        put_len(&mut out, ctx_len)?;
        h.context.serialize_into(&mut out)?;
        put_len(&mut out, h.edks.len())?;
        for edk in &h.edks {
            put_len(&mut out, edk.provider_id.len())?;
            out.extend_from_slice(edk.provider_id.as_bytes());
            put_len(&mut out, edk.provider_info.len())?;
            out.extend_from_slice(&edk.provider_info);
            put_len(&mut out, edk.ciphertext.len())?;
            out.extend_from_slice(&edk.ciphertext);
        }
        out.push(CONTENT_FRAMED);
        out.extend_from_slice(&h.frame_length.to_be_bytes());
        out.extend_from_slice(&h.commitment);
        debug_assert_eq!(out.len() + 16, size);
        Ok(out)
    }

    /// Full header bytes: the unauthenticated part plus the auth tag.
    ///
    /// # Errors
    /// As [`Self::serialize_unauthenticated`].
    #[cfg(test)]
    pub fn serialize(h: &Header) -> Result<Vec<u8>, FormatError> {
        let mut out = Self::serialize_unauthenticated(h)?;
        out.extend_from_slice(&h.auth_tag);
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
