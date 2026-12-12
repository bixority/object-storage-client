//! The encrypting and decrypting streams of the [`Envelope`] codec.

use std::sync::{Arc, OnceLock};

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use url::Url;

use super::{EncryptionConfig, Envelope, SLICE, caller_context, read_err};
use crate::codec::{CallerContext, InputStream, Location};
use crate::encryption::context::EncryptionContext;
use crate::encryption::frame::{Decryptor, Encryptor, Progress};
use crate::encryption::header::Header;
use crate::encryption::keys::KeyProvider;
use crate::encryption::suite::DecryptError;
use crate::error::{Error, Result};

/// State of an encrypting stream: header, frames, then done.
pub(super) enum EncodeState<'a> {
    Start {
        envelope: Envelope,
        context: EncryptionContext,
        plain: InputStream<'a>,
    },
    /// Like `Start`, but the caller context comes from `slot`, which the
    /// decrypting `plain` fills before it yields anything. The first item of
    /// `plain` is read before the header is written.
    Deferred {
        envelope: Envelope,
        loc: Location,
        slot: Arc<OnceLock<CallerContext>>,
        plain: InputStream<'a>,
    },
    Run {
        enc: Encryptor,
        plain: InputStream<'a>,
        cur: Bytes,
    },
    Done,
}

impl<'a> EncodeState<'a> {
    /// Begins the message with `context` and moves to `Run`, with `cur` as the
    /// first plaintext chunk. A failed context or begin ends the stream.
    async fn started(
        envelope: &Envelope,
        context: Result<EncryptionContext>,
        plain: InputStream<'a>,
        cur: Bytes,
    ) -> (Result<Bytes>, Self) {
        let begun = match context {
            Ok(context) => envelope.begin(context).await,
            Err(e) => Err(e),
        };
        match begun {
            Ok((header, enc)) => (Ok(header), Self::Run { enc, plain, cur }),
            Err(e) => (Err(e), Self::Done),
        }
    }

    pub(super) async fn step(self) -> Option<(Result<Bytes>, Self)> {
        match self {
            Self::Deferred {
                envelope,
                loc,
                slot,
                mut plain,
            } => {
                let first = match plain.next().await {
                    Some(Err(e)) => return Some((Err(e), Self::Done)),
                    Some(Ok(chunk)) => chunk,
                    None => {
                        // `Run` polls `plain` again, and a stream that ended
                        // must not be polled: give it an empty one.
                        plain = stream::empty().boxed();
                        Bytes::new()
                    }
                };
                // An empty plaintext ends the stream only after its header
                // verified, so an empty slot here is a bug, not an input.
                // The decoder dropped its handle with the header, so the map
                // moves out; a handle left over costs a clone.
                let caller = match Arc::try_unwrap(slot) {
                    Ok(cell) => cell.into_inner(),
                    Err(shared) => shared.get().cloned(),
                };
                let context = caller
                    .ok_or_else(|| Error::Generic("source header was not verified".to_owned()))
                    .and_then(|ctx| envelope.context(&loc, ctx));
                Some(Self::started(&envelope, context, plain, first).await)
            }
            Self::Start {
                envelope,
                context,
                plain,
            } => Some(Self::started(&envelope, Ok(context), plain, Bytes::new()).await),
            Self::Run {
                mut enc,
                mut plain,
                mut cur,
            } => loop {
                if cur.is_empty() {
                    match plain.next().await {
                        Some(Ok(chunk)) => cur = chunk,
                        Some(Err(e)) => return Some((Err(e), Self::Done)),
                        None => {
                            let mut out = BytesMut::new();
                            enc.finish(&mut out);
                            return Some((Ok(out.freeze()), Self::Done));
                        }
                    }
                    continue;
                }
                let slice = cur.split_to(cur.len().min(SLICE));
                // Allocate only when a frame completes, and exactly its size.
                let emitted = enc.emitted_len(slice.len());
                if emitted == 0 {
                    enc.update(&slice, &mut BytesMut::new());
                    continue;
                }
                let mut out = BytesMut::with_capacity(emitted);
                enc.update(&slice, &mut out);
                debug_assert_eq!(out.len(), emitted);
                return Some((Ok(out.freeze()), Self::Run { enc, plain, cur }));
            },
            Self::Done => None,
        }
    }
}

/// State of a decrypting stream. `dec` is `None` once it has failed or ended.
/// Verified plaintext waits inside `dec`, so a failure drops it unseen.
pub(super) struct DecodeState {
    pub(super) stored: BoxStream<'static, object_store::Result<Bytes>>,
    /// The rest of a stored chunk longer than `SLICE`, fed one slice at a time.
    pub(super) cur: Bytes,
    pub(super) dec: Option<Decryptor>,
    pub(super) cfg: Arc<EncryptionConfig>,
    pub(super) url: Url,
    /// What to do once with the authenticated header; `None` when there is
    /// nothing to do or it is done.
    pub(super) on_header: Option<OnHeader>,
}

/// What a decrypting stream checks or records once the header authenticated.
pub(super) enum OnHeader {
    /// The header must equal this one.
    Expect(Header),
    /// The authenticated header's caller context goes into this slot before
    /// any plaintext is yielded.
    Fill(Arc<OnceLock<CallerContext>>),
}

impl DecodeState {
    /// Handles the authenticated header once. Returns true when it differs
    /// from the expected one.
    fn header_changed(&mut self, dec: &mut Decryptor) -> bool {
        if dec.header().is_none() {
            return false;
        }
        match self.on_header.take() {
            Some(OnHeader::Expect(x)) => dec.header().is_some_and(|got| x != *got),
            Some(OnHeader::Fill(slot)) => {
                if let Some(got) = dec.take_authenticated_header() {
                    let _ = slot.set(caller_context(got));
                }
                false
            }
            None => false,
        }
    }

    pub(super) async fn step(mut self) -> Option<(Result<Bytes>, Self)> {
        loop {
            if let Some(frame) = self.dec.as_mut().and_then(Decryptor::pop_plaintext) {
                return Some((Ok(frame), self));
            }
            let mut dec = self.dec.take()?;
            let item = if self.cur.is_empty() {
                self.stored.next().await
            } else {
                Some(Ok(std::mem::take(&mut self.cur)))
            };
            match item {
                Some(Ok(mut chunk)) => {
                    // Bound the work between two await points whatever the
                    // store's chunking.
                    if chunk.len() > SLICE {
                        self.cur = chunk.split_off(SLICE);
                    }
                    // Dropping `dec` on an error drops its queued plaintext.
                    if let Err(e) = push(&mut dec, chunk, self.cfg.key_provider.as_ref()).await {
                        return Some((Err(read_err(&self.url, e)), self));
                    }
                    // `push` unwraps the key before returning, so the header
                    // is authenticated (tag and, with binding on, `osc:key`)
                    // as soon as it exists. Handle it once.
                    if self.header_changed(&mut dec) {
                        return Some((Err(Error::Changed), self));
                    }
                    self.dec = Some(dec);
                }
                Some(Err(e)) => return Some((Err(e.into()), self)),
                None => {
                    return dec
                        .finish()
                        .err()
                        .map(|e| (Err(read_err(&self.url, e)), self));
                }
            }
        }
    }
}

/// Feeds one stored chunk, unwrapping the data key as soon as it is needed.
/// The verified plaintext is queued in `dec`.
pub(super) async fn push(
    dec: &mut Decryptor,
    chunk: Bytes,
    provider: &dyn KeyProvider,
) -> std::result::Result<(), DecryptError> {
    if matches!(dec.feed(chunk)?, Progress::NeedKey) {
        dec.unwrap_with(provider).await?;
    }
    Ok(())
}
