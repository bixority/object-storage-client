//! The encrypting and decrypting streams of the [`Envelope`] codec.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use url::Url;

use super::{EncryptionConfig, Envelope, SLICE, read_err};
use crate::codec::{ByteStream, InputStream};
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
    Run {
        enc: Encryptor,
        plain: InputStream<'a>,
        cur: Bytes,
    },
    Done,
}

impl EncodeState<'_> {
    pub(super) async fn step(self) -> Option<(Result<Bytes>, Self)> {
        match self {
            Self::Start {
                envelope,
                context,
                plain,
            } => Some(match envelope.begin(context).await {
                Ok((header, enc)) => {
                    let cur = Bytes::new();
                    (Ok(header), Self::Run { enc, plain, cur })
                }
                Err(e) => (Err(e), Self::Done),
            }),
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
}

impl DecodeState {
    /// Feeds the next stored bytes, at most `SLICE` of them to bound the work
    /// between two await points whatever the store's chunking. `false` once
    /// the message ended cleanly.
    async fn advance(&mut self) -> Result<bool> {
        // Dropping `dec` on an error drops its queued plaintext.
        let Some(mut dec) = self.dec.take() else {
            return Ok(false);
        };
        let mut chunk = std::mem::take(&mut self.cur);
        if chunk.is_empty() {
            let Some(next) = self.stored.next().await else {
                let ended = dec.finish().map(|()| false);
                return ended.map_err(|e| read_err(&self.url, e));
            };
            chunk = next?;
        }
        if chunk.len() > SLICE {
            self.cur = chunk.split_off(SLICE);
        }
        push(&mut dec, chunk, self.cfg.key_provider.as_ref())
            .await
            .map_err(|e| read_err(&self.url, e))?;
        self.dec = Some(dec);
        Ok(true)
    }

    /// Reads until the header is authenticated (tag and, with binding on,
    /// `osc:key`) and moves it out. Plaintext read on the way stays queued.
    pub(super) async fn open(&mut self) -> Result<Header> {
        while self.advance().await? {
            let dec = self.dec.as_mut();
            if let Some(header) = dec.and_then(Decryptor::take_authenticated_header) {
                return Ok(header);
            }
        }
        // A message cannot end cleanly before its header verified.
        Err(Error::Generic("source header was not verified".to_owned()))
    }

    pub(super) async fn step(mut self) -> Option<(Result<Bytes>, Self)> {
        loop {
            if let Some(frame) = self.dec.as_mut().and_then(Decryptor::pop_plaintext) {
                return Some((Ok(frame), self));
            }
            match self.advance().await {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => return Some((Err(e), self)),
            }
        }
    }

    /// The plaintext, one verified frame per item.
    pub(super) fn into_stream(self) -> ByteStream {
        stream::unfold(self, Self::step).boxed()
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
