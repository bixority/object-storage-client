//! Framed message body: streaming [`Encryptor`] and [`Decryptor`], and
//! [`FrameLayout`] for plaintext-size arithmetic.
//!
//! Frame layout (suite `0x0478`, framed content):
//!
//! ```text
//! regular: seq(4) | iv(12) | ciphertext(frame_length) | tag(16)
//! final:   0xFFFFFFFF | seq(4) | iv(12) | len(4) | ciphertext(len) | tag(16)
//! ```
//!
//! The IV is eight zero bytes followed by the sequence number. The frame AAD
//! is `message_id | frame-type string | seq | content length (u64)`.

use aws_lc_rs::aead::{Aad, Nonce};
use bytes::{Buf, Bytes, BytesMut};
use std::collections::VecDeque;

use super::context::{CallerContext, EncryptionContext};
use super::header::{
    CLASSIFY_LEN, DecodeLimits, EncryptedDataKey, FormatError, Header, HeaderCodec, HeaderParse,
};
use super::keys::{DataKey, KeyProvider};
use super::suite::{DecryptError, MessageKeys, derive, header_tag, verify_header};

const FINAL_MARKER: u32 = 0xFFFF_FFFF;
const STRING_REGULAR: &[u8] = b"AWSKMSEncryptionClient Frame";
const STRING_FINAL: &[u8] = b"AWSKMSEncryptionClient Final Frame";
const IV_LEN: usize = 12;
const TAG_LEN: usize = 16;
/// Bytes of a regular frame besides its content: `seq`, IV and tag.
const REGULAR_OVERHEAD: usize = 4 + IV_LEN + TAG_LEN;
/// Bytes of a final frame before its content: marker, `seq`, IV and length.
const FINAL_PREFIX: usize = 4 + 4 + IV_LEN + 4;
/// Bytes of a final frame besides its content.
const FINAL_OVERHEAD: u64 = (FINAL_PREFIX + TAG_LEN) as u64;

fn frame_iv(seq: u32) -> [u8; IV_LEN] {
    let mut iv = [0u8; IV_LEN];
    iv[8..].copy_from_slice(&seq.to_be_bytes());
    iv
}

/// Longest frame AAD: message ID, the final-frame string, `seq` and the length.
const AAD_MAX: usize = 32 + STRING_FINAL.len() + 4 + 8;

/// The AAD of a frame in a stack array, with the length in use.
fn frame_aad(
    message_id: &[u8; 32],
    is_final: bool,
    seq: u32,
    content_len: u64,
) -> ([u8; AAD_MAX], usize) {
    let kind = if is_final {
        STRING_FINAL
    } else {
        STRING_REGULAR
    };
    let mut aad = [0; AAD_MAX];
    let mut rest = &mut aad[..];
    for part in [
        &message_id[..],
        kind,
        &seq.to_be_bytes(),
        &content_len.to_be_bytes(),
    ] {
        let (head, tail) = rest.split_at_mut(part.len());
        head.copy_from_slice(part);
        rest = tail;
    }
    let used = AAD_MAX - rest.len();
    (aad, used)
}

/// Per-message frame state shared by [`Encryptor`] and [`Decryptor`]: the
/// derived key, the message ID, the frame length and the next sequence number.
struct FrameCipher {
    keys: MessageKeys,
    message_id: [u8; 32],
    frame_length: usize,
    next_seq: u32,
}

impl FrameCipher {
    const fn new(keys: MessageKeys, message_id: [u8; 32], frame_length: usize) -> Self {
        Self {
            keys,
            message_id,
            frame_length,
            next_seq: 1,
        }
    }

    fn take_seq(&mut self) -> u32 {
        let seq = self.next_seq;
        self.next_seq = seq
            .checked_add(1)
            .filter(|s| *s != FINAL_MARKER)
            .expect("message exceeds the maximum number of frames");
        seq
    }

    /// Appends one sealed frame to `out`. A regular frame takes the next
    /// sequence number; the final frame uses the current one and leaves it, as
    /// nothing follows it.
    fn seal(&mut self, is_final: bool, plain: &[u8], out: &mut BytesMut) {
        let seq = if is_final {
            self.next_seq
        } else {
            self.take_seq()
        };
        let len32 = u32::try_from(plain.len()).expect("frame content fits in u32");
        let prefix = if is_final { FINAL_PREFIX } else { 4 + IV_LEN };
        out.reserve(prefix + plain.len() + TAG_LEN);
        if is_final {
            out.extend_from_slice(&FINAL_MARKER.to_be_bytes());
        }
        out.extend_from_slice(&seq.to_be_bytes());
        let iv = frame_iv(seq);
        out.extend_from_slice(&iv);
        if is_final {
            out.extend_from_slice(&len32.to_be_bytes());
        }
        let start = out.len();
        out.extend_from_slice(plain);
        let (aad, aad_len) = frame_aad(&self.message_id, is_final, seq, u64::from(len32));
        let tag = self
            .keys
            .derived
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(iv),
                Aad::from(&aad[..aad_len]),
                &mut out[start..],
            )
            .expect("AES-GCM seal of a bounded frame");
        out.extend_from_slice(tag.as_ref());
    }

    /// Validates the frame at the start of `buf` (sequence, final marker and
    /// length, IV, tag) and opens it in place; its plaintext is then
    /// `buf[prefix..prefix + content_len]`. `None` when `buf` holds less than a
    /// whole frame. The sequence number advances after a verified regular
    /// frame. The one copy of these checks, for the streaming and the
    /// whole-object paths alike.
    fn open(&mut self, buf: &mut [u8]) -> Result<Option<Opened>, DecryptError> {
        let Some(first) = buf.first_chunk::<4>().map(|b| u32::from_be_bytes(*b)) else {
            return Ok(None);
        };
        let frame_length = self.frame_length;
        let is_final = first == FINAL_MARKER;

        let (seq, prefix, content_len) = if is_final {
            if buf.len() < FINAL_PREFIX {
                return Ok(None);
            }
            let seq = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
            let len = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]);
            (seq, FINAL_PREFIX, to_usize(len))
        } else {
            (first, 4 + IV_LEN, frame_length)
        };
        if seq != self.next_seq {
            return Err(DecryptError::BadSequence {
                expected: self.next_seq,
                got: seq,
            });
        }
        if is_final && content_len > frame_length {
            return Err(DecryptError::FinalFrameTooLong);
        }
        let total = prefix
            .checked_add(content_len)
            .and_then(|n| n.checked_add(TAG_LEN))
            .ok_or_else(|| {
                FormatError::FrameLengthOutOfRange(u32::try_from(frame_length).unwrap_or(u32::MAX))
            })?;
        if buf.len() < total {
            return Ok(None);
        }

        let iv_at = if is_final { 8 } else { 4 };
        let mut iv = [0u8; IV_LEN];
        iv.copy_from_slice(&buf[iv_at..iv_at + IV_LEN]);
        if iv != frame_iv(seq) {
            return Err(DecryptError::BadIv { seq });
        }
        let (aad, aad_len) = frame_aad(&self.message_id, is_final, seq, content_len as u64);
        self.keys
            .derived
            .open_in_place(
                Nonce::assume_unique_for_key(iv),
                Aad::from(&aad[..aad_len]),
                &mut buf[prefix..total],
            )
            .map_err(|_| DecryptError::FrameAuth { seq })?;
        if !is_final {
            // A regular frame's seq is never FINAL_MARKER (u32::MAX).
            self.next_seq = seq + 1;
        }
        Ok(Some(Opened {
            prefix,
            content_len,
            total,
            is_final,
        }))
    }
}

fn to_usize(v: u32) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// Streaming encryptor for one message. Not `Clone`: it owns the per-message
/// key and the frame counter, which must never be reused.
pub struct Encryptor {
    frames: FrameCipher,
    pending: Vec<u8>,
}

impl Encryptor {
    /// Starts a message and returns its full authenticated header, enforcing
    /// the default [`DecodeLimits`] so that the crate's own reader accepts
    /// what is written.
    ///
    /// # Errors
    /// See [`Self::with_limits`].
    #[cfg(test)]
    pub(crate) fn new(
        dek: &DataKey,
        message_id: [u8; 32],
        context: EncryptionContext,
        edks: Vec<EncryptedDataKey>,
        frame_length: u32,
    ) -> Result<(Bytes, Self), FormatError> {
        Self::with_limits(
            dek,
            message_id,
            context,
            edks,
            frame_length,
            &DecodeLimits::default(),
        )
    }

    /// Starts a message and returns its authenticated header, enforcing the
    /// given `limits` (tests and fuzzing use small frames).
    ///
    /// # Errors
    /// [`FormatError::FrameLengthOutOfRange`] when `frame_length` is zero or
    /// outside the limits, [`FormatError::TooManyEdks`] above `max_edks`,
    /// [`FormatError::HeaderTooLong`] when the header would exceed
    /// `max_header_len`, and [`FormatError::Malformed`] when a field does not
    /// fit its length prefix or there is no EDK.
    pub(crate) fn with_limits(
        dek: &DataKey,
        message_id: [u8; 32],
        context: EncryptionContext,
        edks: Vec<EncryptedDataKey>,
        frame_length: u32,
        limits: &DecodeLimits,
    ) -> Result<(Bytes, Self), FormatError> {
        limits.check_frame_length(frame_length)?;
        if edks.len() > usize::from(limits.max_edks) {
            return Err(FormatError::TooManyEdks(
                u16::try_from(edks.len()).unwrap_or(u16::MAX),
            ));
        }
        let keys = derive(dek, &message_id);
        let header = Header {
            message_id,
            context,
            edks,
            frame_length,
            commitment: keys.commitment,
            auth_tag: [0; 16],
        };
        let mut bytes = HeaderCodec::serialize_unauthenticated(&header)?;
        if bytes.len().saturating_add(TAG_LEN) > limits.max_header_len {
            return Err(FormatError::HeaderTooLong);
        }
        let tag = header_tag(&keys, &bytes);
        bytes.extend_from_slice(&tag);
        debug_assert_eq!(bytes.len(), bytes.capacity());
        let frame_length = to_usize(frame_length);
        Ok((
            Bytes::from(bytes),
            Self {
                frames: FrameCipher::new(keys, message_id, frame_length),
                // Allocated on the first partial frame, see `update`.
                pending: Vec::new(),
            },
        ))
    }

    /// Upper bound on the sealed body of a whole message of `plain` bytes
    /// (all `update` output plus `finish`), for sizing a buffer that holds it
    /// all. It does not bound a single `update`, which also emits what earlier
    /// calls left buffered.
    pub(crate) const fn sealed_len_bound(&self, plain: usize) -> usize {
        plain + (plain / self.frames.frame_length + 2) * REGULAR_OVERHEAD
    }

    /// Exact number of bytes the next `update` of `plain` bytes emits: every
    /// frame it completes, and nothing for a partial one.
    pub(crate) const fn emitted_len(&self, plain: usize) -> usize {
        (self.pending.len() + plain) / self.frames.frame_length
            * (self.frames.frame_length + REGULAR_OVERHEAD)
    }

    /// Appends plaintext. Every full regular frame is emitted to `out`
    /// immediately.
    ///
    /// # Panics
    /// If the message would exceed 2^32 - 2 frames.
    pub fn update(&mut self, mut data: &[u8], out: &mut BytesMut) {
        let f = self.frames.frame_length;
        if !self.pending.is_empty() {
            let take = (f - self.pending.len()).min(data.len());
            self.pending.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.pending.len() < f {
                return;
            }
            self.frames.seal(false, &self.pending, out);
            self.pending.clear();
        }
        while data.len() >= f {
            self.frames.seal(false, &data[..f], out);
            data = &data[f..];
        }
        if self.pending.capacity() == 0 && !data.is_empty() {
            self.pending.reserve_exact(f.min(1 << 20));
        }
        self.pending.extend_from_slice(data);
    }

    /// Seals a whole message of `data` in one call: the same bytes as `update`
    /// of `data` followed by `finish`, without buffering the trailing partial
    /// frame. Call it on a fresh encryptor: bytes an earlier `update` left
    /// buffered are not sealed.
    ///
    /// # Panics
    /// If the message would exceed 2^32 - 2 frames.
    pub fn seal_whole(mut self, data: &[u8], out: &mut BytesMut) {
        debug_assert!(self.pending.is_empty(), "seal_whole after update");
        let mut frames = data.chunks_exact(self.frames.frame_length);
        for f in &mut frames {
            self.frames.seal(false, f, out);
        }
        self.frames.seal(true, frames.remainder(), out);
    }

    /// Emits the final frame, which may be empty.
    pub fn finish(mut self, out: &mut BytesMut) {
        self.frames.seal(true, &self.pending, out);
    }
}

/// Builds a message whose last full frame is marked final with
/// `content_len == frame_length` (the other valid ESDK encoding of an exact
/// multiple). `data.len()` must be a positive multiple of `frame_length`.
#[cfg(test)]
pub(super) fn encrypt_full_final(
    dek: &DataKey,
    message_id: [u8; 32],
    context: EncryptionContext,
    edks: Vec<EncryptedDataKey>,
    frame_length: u32,
    data: &[u8],
    limits: &DecodeLimits,
) -> (Bytes, Vec<u8>) {
    let f = to_usize(frame_length);
    assert!(!data.is_empty() && data.len().is_multiple_of(f));
    let (header, mut enc) =
        Encryptor::with_limits(dek, message_id, context, edks, frame_length, limits)
            .expect("valid message parameters");
    let mut out = BytesMut::from(&header[..]);
    let n = data.len() / f;
    for (i, chunk) in data.chunks(f).enumerate() {
        enc.frames.seal(i + 1 == n, chunk, &mut out);
    }
    (header, out.to_vec())
}

/// Result of [`Decryptor::feed`], [`Decryptor::unwrap_with`] and the
/// key-supplying calls. Verified plaintext is not carried here: take it with
/// [`Decryptor::pop_plaintext`].
#[derive(Debug)]
pub enum Progress {
    /// More input is needed.
    NeedMore,
    /// The header is parsed; supply the data key before feeding more.
    NeedKey,
}

enum State {
    /// `min_len` is the buffer length below which re-parsing the incomplete
    /// header cannot progress (avoids quadratic work on tiny chunks).
    Header {
        min_len: usize,
    },
    /// `header_len` is the length of the header (tag included) at the front of
    /// `buf`. The header stays in `buf` so it can be verified in place.
    AwaitKey {
        header_len: usize,
    },
    Frames(FrameCipher),
    Done,
    /// An earlier call returned an error; everything now fails.
    Failed,
}

/// Streaming decryptor: `Header -> (key) -> Frames -> Done`.
///
/// It never yields a byte that has not been authenticated. Buffering is
/// bounded: while the header is incomplete at most `max_header_len` plus the
/// last fed chunk is held; once the header is parsed the decryptor refuses
/// further non-empty input until the data key is supplied
/// ([`DecryptError::KeyRequired`]); afterwards it holds at most one frame
/// (header-declared length plus overhead) beyond the last fed chunk.
///
/// After any call returns an error the decryptor is failed: every later
/// `feed`, `set_data_key`, `unwrap_with` and `finish` returns an error, so a
/// misbehaving adapter cannot continue a poisoned stream. A wrong key is such
/// an error too; pass all candidate EDKs to one [`Self::unwrap_with`] call.
pub struct Decryptor {
    state: State,
    limits: DecodeLimits,
    expected_key: Option<String>,
    /// Caller context entries the header must carry (a subset match).
    required: CallerContext,
    buf: BytesMut,
    header: Option<Header>,
    /// Whole-object mode: each frame is verified as it arrives, but the
    /// plaintext stays in `buf` until [`Self::finish_whole`].
    whole: Option<Cursor>,
    /// Verified plaintext not yet taken, one element per non-empty frame.
    /// Cleared when a call fails, so nothing is released after an error.
    ready: VecDeque<Bytes>,
    #[cfg(test)]
    header_parses: usize,
}

impl Decryptor {
    /// A decryptor enforcing `limits`. With `expected_key`, the `osc:key`
    /// context entry must equal it.
    #[must_use]
    pub fn new(limits: DecodeLimits, expected_key: Option<String>) -> Self {
        Self {
            state: State::Header { min_len: 0 },
            limits,
            expected_key,
            required: CallerContext::new(),
            buf: BytesMut::new(),
            header: None,
            whole: None,
            ready: VecDeque::new(),
            #[cfg(test)]
            header_parses: 0,
        }
    }

    /// Requires every pair of `required` to be present, with an equal value,
    /// in the header's context; extra stored pairs are allowed. Checked
    /// together with `osc:key`, before any key is unwrapped, so a mismatch is
    /// [`DecryptError::ContextMismatch`] naming only the key. Callers that
    /// take a map from users validate it first (reserved keys).
    #[must_use]
    pub fn require_context(mut self, required: CallerContext) -> Self {
        self.required = required;
        self
    }

    /// Switches to whole-object mode: after the header and key are accepted,
    /// every frame is opened in place as soon as it is complete, so damage or
    /// extra bytes fail at once. The verified plaintext is compacted to the
    /// front of the buffer (memory is the object's size, plus at most one
    /// frame and the last fed chunk of unverified ciphertext) and released
    /// only by [`Self::finish_whole`], after the final frame.
    pub(crate) const fn whole_object(mut self) -> Self {
        self.whole = Some(Cursor { read: 0, write: 0 });
        self
    }

    /// Makes room for `additional` more buffered bytes.
    pub(crate) fn reserve(&mut self, additional: usize) {
        self.buf.reserve(additional);
    }

    /// Takes the next verified frame of plaintext, if any. Frames with empty
    /// content (such as an empty final frame) are never queued. A failed
    /// decryptor holds none.
    pub(crate) fn pop_plaintext(&mut self) -> Option<Bytes> {
        self.ready.pop_front()
    }

    /// The parsed header, once available.
    ///
    /// The header (context, `osc:key`, EDKs) is unauthenticated until a data
    /// key has been accepted by `set_data_key` or
    /// [`Self::unwrap_with`]: use it only to select a key, never as trusted
    /// data.
    #[must_use]
    pub const fn header(&self) -> Option<&Header> {
        self.header.as_ref()
    }

    /// Marks the decryptor failed when `r` is an error. It also drops any
    /// queued plaintext.
    fn poison<T>(&mut self, r: Result<T, DecryptError>) -> Result<T, DecryptError> {
        if r.is_err() {
            self.state = State::Failed;
            self.ready.clear();
        }
        r
    }

    /// The header length in the state that waits for a key, else an error.
    const fn expect_await_key(&self) -> Result<usize, DecryptError> {
        match self.state {
            State::AwaitKey { header_len } => Ok(header_len),
            State::Failed => Err(DecryptError::Failed),
            State::Header { .. } | State::Frames(_) | State::Done => {
                Err(DecryptError::InvalidState(
                    "a data key is only accepted once the header is parsed and before frames",
                ))
            }
        }
    }

    /// Supplies the data key: verifies the key commitment and the header tag,
    /// then decrypts any complete frames that were already buffered (so
    /// feed-all, key, finish works). That plaintext is queued for
    /// [`Self::pop_plaintext`].
    ///
    /// # Errors
    /// [`DecryptError::CommitmentMismatch`], [`DecryptError::HeaderAuth`],
    /// any frame error from the buffered input, or [`DecryptError::InvalidState`]
    /// when no key is awaited. The decryptor is failed afterwards.
    #[cfg(any(test, feature = "fuzzing"))]
    pub(crate) fn set_data_key(&mut self, dek: &DataKey) -> Result<Progress, DecryptError> {
        let r = self.set_data_key_inner(dek);
        self.poison(r)
    }

    fn set_data_key_inner(&mut self, dek: &DataKey) -> Result<Progress, DecryptError> {
        let header_len = self.expect_await_key()?;
        let header = self.header.as_ref().ok_or(DecryptError::InvalidState(
            "header missing while awaiting key",
        ))?;
        let keys = derive(dek, &header.message_id);
        let authenticated = self
            .buf
            .get(..header_len - TAG_LEN)
            .ok_or(DecryptError::InvalidState("header missing from buffer"))?;
        verify_header(&keys, authenticated, &header.auth_tag)?;
        let frames = FrameCipher::new(keys, header.message_id, to_usize(header.frame_length));
        self.buf.advance(header_len);
        self.state = State::Frames(frames);
        self.drain_frames()
    }

    /// Asks `provider` to unwrap the header's EDKs, then supplies the data key
    /// through `set_data_key`. The state is checked before the
    /// provider is called, so a misplaced call costs no provider round trip.
    ///
    /// # Errors
    /// [`DecryptError::Key`] when the provider cannot unwrap, otherwise the
    /// errors of `set_data_key`. The decryptor is failed afterwards.
    pub async fn unwrap_with(
        &mut self,
        provider: &dyn KeyProvider,
    ) -> Result<Progress, DecryptError> {
        let r = self.unwrap_inner(provider).await;
        self.poison(r)
    }

    async fn unwrap_inner(&mut self, provider: &dyn KeyProvider) -> Result<Progress, DecryptError> {
        self.expect_await_key()?;
        let header = self.header.as_ref().ok_or(DecryptError::InvalidState(
            "header missing while awaiting key",
        ))?;
        let dek = provider.unwrap(&header.edks, &header.context).await?;
        self.set_data_key_inner(&dek)
    }

    /// Feeds ciphertext. Verified plaintext is queued for
    /// [`Self::pop_plaintext`].
    ///
    /// # Errors
    /// Any [`DecryptError`]; the decryptor is then failed. Non-empty input
    /// while a data key is awaited is [`DecryptError::KeyRequired`].
    pub fn feed(&mut self, data: Bytes) -> Result<Progress, DecryptError> {
        let r = self.feed_inner(data);
        self.poison(r)
    }

    /// Buffers `data`, taking over its allocation when nothing is buffered
    /// and it is not shared (the common first chunk), else copying.
    fn append(&mut self, data: Bytes) {
        if self.buf.is_empty() {
            self.buf = data
                .try_into_mut()
                .unwrap_or_else(|shared| BytesMut::from(&shared[..]));
        } else {
            self.buf.extend_from_slice(&data);
        }
    }

    fn feed_inner(&mut self, data: Bytes) -> Result<Progress, DecryptError> {
        match self.state {
            State::Header { min_len } => {
                self.append(data);
                self.parse_header(min_len)
            }
            State::AwaitKey { .. } if data.is_empty() => Ok(Progress::NeedKey),
            State::AwaitKey { .. } => Err(DecryptError::KeyRequired),
            State::Frames(_) => {
                self.append(data);
                self.drain_frames()
            }
            State::Done if data.is_empty() => Ok(Progress::NeedMore),
            State::Done => Err(DecryptError::TrailingBytes),
            State::Failed => Err(DecryptError::Failed),
        }
    }

    /// Ends the stream.
    ///
    /// # Errors
    /// [`DecryptError::MissingFinalFrame`] if the final frame was not seen.
    /// End of input inside the header is a [`DecryptError::Format`] error:
    /// [`FormatError::NotOsc`] when fewer than 3 bytes were ever fed (an
    /// empty or tiny object is not encrypted), else [`FormatError::Truncated`].
    pub fn finish(self) -> Result<(), DecryptError> {
        match self.state {
            State::Done => Ok(()),
            State::Header { .. } if self.buf.len() < CLASSIFY_LEN => {
                Err(FormatError::NotOsc.into())
            }
            State::Header { .. } => Err(FormatError::Truncated.into()),
            State::AwaitKey { .. } | State::Frames(_) => Err(DecryptError::MissingFinalFrame),
            State::Failed => Err(DecryptError::Failed),
        }
    }

    fn parse_header(&mut self, min_len: usize) -> Result<Progress, DecryptError> {
        if self.buf.len() < min_len {
            return Ok(Progress::NeedMore);
        }
        #[cfg(test)]
        {
            self.header_parses += 1;
        }
        match HeaderCodec::parse(&self.buf, &self.limits)? {
            HeaderParse::NeedMore(min_len) => {
                self.state = State::Header { min_len };
                Ok(Progress::NeedMore)
            }
            HeaderParse::Done { header, header_len } => {
                if let Some(expected) = &self.expected_key {
                    let found = header.context.get(super::context::KEY_OBJECT);
                    if found != Some(expected.as_str()) {
                        return Err(DecryptError::BindingMismatch {
                            expected: expected.clone(),
                            found: found.unwrap_or_default().to_owned(),
                        });
                    }
                }
                for (key, value) in &self.required {
                    if header.context.get(key) != Some(value.as_str()) {
                        return Err(DecryptError::ContextMismatch { key: key.clone() });
                    }
                }
                self.header = Some(header);
                self.state = State::AwaitKey { header_len };
                Ok(Progress::NeedKey)
            }
        }
    }

    fn drain_frames(&mut self) -> Result<Progress, DecryptError> {
        if let Some(cursor) = self.whole {
            return self.drain_whole(cursor);
        }
        while let State::Frames(frames) = &mut self.state {
            let Some(o) = frames.open(&mut self.buf)? else {
                break;
            };
            let mut frame = self.buf.split_to(o.total);
            frame.advance(o.prefix);
            frame.truncate(o.content_len);
            if o.is_final {
                self.state = State::Done;
            }
            if !frame.is_empty() {
                self.ready.push_back(frame.freeze());
            }
        }
        if matches!(self.state, State::Done) && !self.buf.is_empty() {
            return Err(DecryptError::TrailingBytes);
        }
        Ok(Progress::NeedMore)
    }

    /// Whole-object counterpart of the streaming loop: opens every complete
    /// frame at `cursor.read`, moves its plaintext to `cursor.write` and
    /// yields nothing. `buf` is never shortened, so an empty `buf` means
    /// nothing was read or written yet and [`Self::append`] may adopt a chunk.
    fn drain_whole(&mut self, mut cursor: Cursor) -> Result<Progress, DecryptError> {
        while let State::Frames(frames) = &mut self.state {
            let Some(o) = frames.open(&mut self.buf[cursor.read..])? else {
                break;
            };
            let content = cursor.read + o.prefix..cursor.read + o.prefix + o.content_len;
            self.buf.copy_within(content, cursor.write);
            cursor.write += o.content_len;
            cursor.read += o.total;
            if o.is_final {
                self.state = State::Done;
            }
        }
        if matches!(self.state, State::Done) && cursor.read != self.buf.len() {
            return Err(DecryptError::TrailingBytes);
        }
        self.whole = Some(cursor);
        Ok(Progress::NeedMore)
    }

    /// Ends a [`Self::whole_object`] decryptor and returns the plaintext of
    /// the frames verified so far. Plaintext is released only once the final
    /// frame verified and nothing follows it.
    ///
    /// # Errors
    /// The errors of [`Self::finish`] for the same input.
    pub(crate) fn finish_whole(mut self) -> Result<Bytes, DecryptError> {
        match (&self.state, self.whole) {
            (State::Done, Some(cursor)) => {
                let mut buf = std::mem::take(&mut self.buf);
                buf.truncate(cursor.write);
                Ok(buf.freeze())
            }
            _ => Err(self.finish().err().unwrap_or(DecryptError::InvalidState(
                "a whole-object decryptor ended before its frames",
            ))),
        }
    }
}

/// Progress through the buffer of a whole-object decryptor.
#[derive(Clone, Copy)]
struct Cursor {
    /// Offset of the first unverified byte.
    read: usize,
    /// Length of the verified plaintext compacted at the front.
    write: usize,
}

/// A frame validated and opened in place by [`FrameCipher::open`].
struct Opened {
    /// Bytes before the content, within `total`.
    prefix: usize,
    content_len: usize,
    /// Prefix, content and tag.
    total: usize,
    is_final: bool,
}

/// Maps stored sizes to plaintext sizes for a message with a known header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLayout {
    /// Header length in bytes, including the auth tag.
    pub header_len: u64,
    /// Frame length from the header.
    pub frame_length: u32,
}

impl FrameLayout {
    /// Plaintext size implied by the stored object size. The value is
    /// unauthenticated until the final frame has been verified. `None` if the
    /// size is not a valid framed message.
    #[must_use]
    pub fn plaintext_size(&self, stored_size: u64) -> Option<u64> {
        let body = stored_size.checked_sub(self.header_len)?;
        let rest = body.checked_sub(FINAL_OVERHEAD)?;
        let f = u64::from(self.frame_length);
        let stride = f + REGULAR_OVERHEAD as u64;
        let (n, r) = (rest / stride, rest % stride);
        if r > f {
            return None;
        }
        Some(n * f + r)
    }
}

/// Feeds `msg` to `d` in `piece()`-sized pieces, calling `key` once the header
/// is parsed. Returns every plaintext byte released before the outcome, and
/// the outcome. Test and fuzz harnesses share this loop.
#[cfg(any(test, feature = "fuzzing"))]
pub fn drive(
    mut d: Decryptor,
    msg: &[u8],
    mut piece: impl FnMut() -> usize,
    mut key: impl FnMut(&mut Decryptor) -> Result<Progress, DecryptError>,
) -> (Vec<u8>, Result<(), DecryptError>) {
    let mut out = Vec::new();
    let mut rest = msg;
    while !rest.is_empty() {
        let (chunk, tail) = rest.split_at(piece().max(1).min(rest.len()));
        rest = tail;
        let step = match d.feed(Bytes::copy_from_slice(chunk)) {
            Ok(Progress::NeedKey) => key(&mut d),
            other => other,
        };
        if let Err(e) = step {
            return (out, Err(e));
        }
        while let Some(f) = d.pop_plaintext() {
            out.extend_from_slice(&f);
        }
    }
    (out, d.finish())
}

/// Like [`drive`] for a whole-object decryptor (`d` is switched to that mode):
/// feeds `msg` in `piece()`-sized pieces, calls `key` once the header is
/// parsed, and returns the plaintext [`Decryptor::finish_whole`] releases.
///
/// # Errors
/// The first error of a feed, of `key` or of `finish_whole`.
#[cfg(any(test, feature = "fuzzing"))]
pub fn drive_whole(
    d: Decryptor,
    msg: &[u8],
    mut piece: impl FnMut() -> usize,
    mut key: impl FnMut(&mut Decryptor) -> Result<Progress, DecryptError>,
) -> Result<Bytes, DecryptError> {
    let mut d = d.whole_object();
    let mut rest = msg;
    while !rest.is_empty() {
        let (chunk, tail) = rest.split_at(piece().max(1).min(rest.len()));
        rest = tail;
        if matches!(d.feed(Bytes::copy_from_slice(chunk))?, Progress::NeedKey) {
            // A whole-object decryptor yields no plaintext before the end.
            let _ = key(&mut d)?;
        }
    }
    d.finish_whole()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::context::CallerContext;
    use crate::encryption::fixtures::{ESDK, EsdkVector, dek, edk, encrypt, esdk_provider, plain};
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
        let (header, _) =
            Encryptor::new(&dek(0x42), [9; 32], ctx, vec![edk()], F).expect("encryptor");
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
            let (header, mut enc) =
                Encryptor::new(&dek, message_id, ctx, edks, f).expect("encryptor");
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
}
