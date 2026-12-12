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

    /// Takes the parsed header after its data key has been accepted.
    pub(crate) const fn take_authenticated_header(&mut self) -> Option<Header> {
        match self.state {
            State::Frames(_) | State::Done => self.header.take(),
            State::Header { .. } | State::AwaitKey { .. } | State::Failed => None,
        }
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

#[cfg(test)]
mod tests;
