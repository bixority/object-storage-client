//! The [`Envelope`] codec: ESDK-compatible client-side encryption behind the
//! [`Codec`] seam.

use std::sync::{Arc, OnceLock};

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::{GetResult, ObjectStoreExt, UpdateVersion};
use url::Url;

mod probe;
mod reencrypt;
mod stream;

use super::context::{EncryptionContext, is_reserved};
use super::frame::{Decryptor, Encryptor, FrameLayout};
use super::header::{DecodeLimits, FormatError, Header};
use super::keys::{KeyError, KeyProvider, Keyring};
use super::suite::{DecryptError, fresh_message_material};
use crate::backend::{Backend, MAX_PREALLOC, body_stream, into_parts};
use crate::codec::{
    ByteStream, CallerContext, Codec, InputStream, Location, Resolved, Transfer,
    delete_unchanged_source, same_object, sealed,
};
use crate::error::{Error, Result};
use crate::types::{EncryptionInfo, ObjectMetadata};
use crate::upload::{UploadOptions, upload_stream};
use crate::url::redacted;

#[cfg(feature = "cli")]
pub(crate) use probe::inspect_encryption_raw;
use probe::read_header;
pub(crate) use probe::{StoredHeader, encryption_info, probe_header};
use stream::{DecodeState, EncodeState, OnHeader, push};

/// Default frame length of new messages.
const DEFAULT_FRAME_LENGTH: u32 = 65536;
/// Most plaintext handled between two await points: bounds memory and the
/// time between await points.
const SLICE: usize = 1 << 20;

/// Settings of the encrypted client.
#[derive(Clone, Debug)]
pub struct EncryptionConfig {
    /// Wraps and unwraps data keys.
    key_provider: Arc<dyn KeyProvider>,
    /// Bind each ciphertext to its object key (`osc:key`); on by default.
    bind_object_key: bool,
    /// Frame length of new messages.
    frame_length: u32,
    /// Limits applied to untrusted headers, and checked on write.
    limits: DecodeLimits,
}

impl EncryptionConfig {
    /// Defaults: object key bound, 64 KiB frames, default limits.
    #[must_use]
    pub fn new(keyring: Arc<Keyring>) -> Self {
        Self::with_provider(keyring)
    }

    /// [`Self::new`] over any key provider (internal test providers).
    pub(crate) fn with_provider(key_provider: Arc<dyn KeyProvider>) -> Self {
        Self {
            key_provider,
            bind_object_key: true,
            frame_length: DEFAULT_FRAME_LENGTH,
            limits: DecodeLimits::default(),
        }
    }

    /// Sets whether ciphertexts are bound to their object key.
    #[must_use]
    pub const fn bind_object_key(mut self, bind: bool) -> Self {
        self.bind_object_key = bind;
        self
    }

    /// Sets the frame length of new messages.
    ///
    /// # Errors
    /// [`Error::InvalidInput`] when it is outside the current [`DecodeLimits`]. Set
    /// [`Self::limits`] first when changing both.
    pub fn frame_length(mut self, frame_length: u32) -> Result<Self> {
        self.limits
            .check_frame_length(frame_length)
            .map_err(|e| write_err(&e))?;
        self.frame_length = frame_length;
        Ok(self)
    }

    /// Sets the header limits.
    #[must_use]
    pub const fn limits(mut self, limits: DecodeLimits) -> Self {
        self.limits = limits;
        self
    }
}

/// The encrypting codec. Obtain a client with it through
/// [`Client::with_encryption`](crate::Client::with_encryption) or
/// [`Client::new`](crate::Client::<Envelope>::new).
#[derive(Clone)]
pub struct Envelope {
    cfg: Arc<EncryptionConfig>,
}

impl Codec for Envelope {}

fn write_err(e: &FormatError) -> Error {
    Error::InvalidInput(e.to_string())
}

fn read_err(url: &Url, e: DecryptError) -> Error {
    match e {
        DecryptError::Format(FormatError::NotOsc) => {
            // Never carry URL credentials or tokens into an error message.
            Error::NotEncrypted { url: redacted(url) }
        }
        // The keyring's check value rules out a genuine ID or material
        // mismatch, so a failed unwrap means a tampered EDK or context.
        DecryptError::Key(k @ KeyError::UnwrapFailed { .. }) => {
            Error::Decryption(DecryptError::Key(k))
        }
        DecryptError::Key(k) => Error::Key(k),
        e => Error::Decryption(e),
    }
}

impl Envelope {
    pub(crate) fn new(cfg: EncryptionConfig) -> Self {
        Self { cfg: Arc::new(cfg) }
    }

    /// Reads and parses the header; see [`read_header`].
    pub(crate) async fn read_header(
        &self,
        backend: &dyn Backend,
        loc: &Location,
    ) -> Result<StoredHeader> {
        read_header(backend, loc, &self.cfg.limits).await
    }

    /// The header details of an object, without keys and without verifying
    /// the header tag.
    pub(crate) async fn inspect(
        &self,
        backend: &dyn Backend,
        loc: &Location,
    ) -> Result<EncryptionInfo> {
        Ok(encryption_info(
            self.read_header(backend, loc).await?.header,
            self.cfg.key_provider.namespace(),
        ))
    }

    /// Checks `required` like a write context (reserved keys are rejected
    /// with [`Error::InvalidInput`]), before any I/O.
    pub(crate) fn check_required(required: &CallerContext) -> Result<()> {
        EncryptionContext::validate(None, required).map_err(|e| write_err(&e))
    }

    /// Like [`CodecImpl::decode`](sealed::CodecImpl::decode), and the header must carry `required`.
    pub(crate) fn decode_requiring(
        &self,
        loc: Location,
        stored: BoxStream<'static, object_store::Result<Bytes>>,
        required: CallerContext,
    ) -> ByteStream {
        let Location { url, path } = loc;
        let bound = self.cfg.bind_object_key.then(|| String::from(path));
        let dec = self.decryptor(bound, required);
        self.decode_with(dec, url, stored, None)
    }

    /// Like [`CodecImpl::get_bytes`](sealed::CodecImpl::get_bytes), and the header must carry `required`.
    pub(crate) async fn get_bytes_requiring(
        &self,
        loc: &Location,
        result: GetResult,
        required: CallerContext,
    ) -> Result<Bytes> {
        let dec = self.decryptor(self.bound_key(loc), required);
        let size = usize::try_from(result.meta.size).unwrap_or(usize::MAX);
        let mut dec = dec.whole_object();
        let mut stored = body_stream(result);
        let mut reserved = false;
        // The header, key and every frame are checked as they arrive, so a
        // bad or over-long object fails before the rest is downloaded. A
        // chunk longer than SLICE is fed in slices, yielding between them, so
        // one poll never decrypts more than SLICE.
        while let Some(chunk) = stored.next().await {
            let mut chunk = chunk?;
            while !chunk.is_empty() {
                let slice = chunk.split_to(chunk.len().min(SLICE));
                push(&mut dec, slice, self.cfg.key_provider.as_ref())
                    .await
                    .map_err(|e| read_err(&loc.url, e))?;
                if !reserved && dec.header().is_some() {
                    dec.reserve(size.min(MAX_PREALLOC));
                    reserved = true;
                }
                if !chunk.is_empty() {
                    tokio::task::yield_now().await;
                }
            }
        }
        dec.finish_whole().map_err(|e| read_err(&loc.url, e))
    }

    /// A decryptor with this envelope's limits; the header must carry
    /// `expected_key` (if any) as its `osc:key` and all of `required`.
    fn decryptor(&self, expected_key: Option<String>, required: CallerContext) -> Decryptor {
        Decryptor::new(self.cfg.limits.clone(), expected_key).require_context(required)
    }

    /// The `osc:key` a header stored at `loc` must carry, if keys are bound.
    fn bound_key(&self, loc: &Location) -> Option<String> {
        self.cfg.bind_object_key.then(|| loc.bound_key().to_owned())
    }

    /// A decrypting stream of the plaintext; `on_header` says what it checks
    /// or records once the header authenticated. `expected_key` is the
    /// `osc:key` the header must carry, if any.
    fn decode_stream(
        &self,
        url: Url,
        stored: BoxStream<'static, object_store::Result<Bytes>>,
        expected_key: Option<String>,
        on_header: Option<OnHeader>,
    ) -> ByteStream {
        let dec = self.decryptor(expected_key, CallerContext::new());
        self.decode_with(dec, url, stored, on_header)
    }

    /// [`Self::decode_stream`] with the decryptor given.
    fn decode_with(
        &self,
        dec: Decryptor,
        url: Url,
        stored: BoxStream<'static, object_store::Result<Bytes>>,
        on_header: Option<OnHeader>,
    ) -> ByteStream {
        futures::stream::unfold(
            DecodeState {
                stored,
                cur: Bytes::new(),
                dec: Some(dec),
                cfg: Arc::clone(&self.cfg),
                url,
                on_header,
            },
            DecodeState::step,
        )
        .boxed()
    }

    /// Encrypting stream that writes a header with `context`.
    fn encode_with<'a>(
        &self,
        context: EncryptionContext,
        plain: InputStream<'a>,
    ) -> InputStream<'a> {
        futures::stream::unfold(
            EncodeState::Start {
                envelope: self.clone(),
                context,
                plain,
            },
            EncodeState::step,
        )
        .boxed()
    }

    /// Encrypting stream for `loc` whose caller context is taken from `slot`
    /// when `plain` first yields; see [`EncodeState::Deferred`].
    fn encode_deferred(
        &self,
        loc: Location,
        slot: Arc<OnceLock<CallerContext>>,
        plain: ByteStream,
    ) -> ByteStream {
        futures::stream::unfold(
            EncodeState::Deferred {
                envelope: self.clone(),
                loc,
                slot,
                plain,
            },
            EncodeState::step,
        )
        .boxed()
    }

    /// The context of a message written to `loc`. Fails on reserved caller
    /// keys, before any I/O.
    fn context<K, V>(
        &self,
        loc: &Location,
        ctx: impl IntoIterator<Item = (K, V)>,
    ) -> Result<EncryptionContext>
    where
        K: AsRef<str> + Into<String>,
        V: Into<String>,
    {
        self.context_bound(self.cfg.bind_object_key.then(|| loc.bound_key()), ctx)
    }

    /// Like [`Self::context`] with the `osc:key` binding given explicitly.
    fn context_bound<K, V>(
        &self,
        bound: Option<&str>,
        ctx: impl IntoIterator<Item = (K, V)>,
    ) -> Result<EncryptionContext>
    where
        K: AsRef<str> + Into<String>,
        V: Into<String>,
    {
        self.check_frame_length()?;
        EncryptionContext::new_reserved(bound)
            .with_caller(ctx)
            .map_err(|e| write_err(&e))
    }

    /// `limits()` set after `frame_length()` can leave the pair inconsistent;
    /// fail here, before any I/O.
    fn check_frame_length(&self) -> Result<()> {
        self.cfg
            .limits
            .check_frame_length(self.cfg.frame_length)
            .map_err(|e| write_err(&e))
    }

    /// Fresh DEK and message ID, wrapped key, and the encoded header.
    async fn begin(&self, context: EncryptionContext) -> Result<(Bytes, Encryptor)> {
        let (dek, message_id) = fresh_message_material()?;
        let edks = self.cfg.key_provider.wrap(&dek, &context).await?;
        Encryptor::with_limits(
            &dek,
            message_id,
            context,
            edks,
            self.cfg.frame_length,
            &self.cfg.limits,
        )
        .map_err(|e| write_err(&e))
    }
}

/// The caller-chosen context entries of a header: all but the reserved ones.
fn caller_pairs(header: &Header) -> impl Iterator<Item = (&str, &str)> {
    header.context.iter().filter(|(k, _)| !is_reserved(k))
}

/// [`caller_pairs`] as an owned map, moving the header's strings.
fn caller_context(header: Header) -> CallerContext {
    header
        .context
        .0
        .into_iter()
        .filter(|(k, _)| !is_reserved(k))
        .collect()
}

fn seal_all(header: &Bytes, enc: Encryptor, data: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(header.len() + enc.sealed_len_bound(data.len()));
    out.extend_from_slice(header);
    enc.seal_whole(data, &mut out);
    out.freeze()
}

impl sealed::CodecImpl for Envelope {
    async fn encode(&self, loc: &Location, ctx: &CallerContext, data: Bytes) -> Result<Bytes> {
        let context = self.context(loc, ctx)?;
        let (header, enc) = self.begin(context).await?;
        if data.len() <= SLICE {
            return Ok(seal_all(&header, enc, &data));
        }
        crate::error::blocking("encryption", move || seal_all(&header, enc, &data)).await
    }

    fn encode_stream<'a>(
        &self,
        loc: &Location,
        ctx: &CallerContext,
        plain: InputStream<'a>,
    ) -> Result<InputStream<'a>> {
        Ok(self.encode_with(self.context(loc, ctx)?, plain))
    }

    fn decode(
        &self,
        loc: Location,
        stored: BoxStream<'static, object_store::Result<Bytes>>,
    ) -> ByteStream {
        self.decode_requiring(loc, stored, CallerContext::new())
    }

    async fn get_bytes(&self, loc: &Location, result: GetResult) -> Result<Bytes> {
        self.get_bytes_requiring(loc, result, CallerContext::new())
            .await
    }

    async fn describe(&self, backend: &dyn Backend, loc: &Location) -> Result<ObjectMetadata> {
        let h = self.read_header(backend, loc).await?;
        let layout = FrameLayout {
            header_len: h.header_len as u64,
            frame_length: h.header.frame_length,
        };
        let size_bytes = layout.plaintext_size(h.meta.size).ok_or_else(|| {
            read_err(
                &loc.url,
                DecryptError::Format(FormatError::Malformed("stored length")),
            )
        })?;
        let encryption = encryption_info(h.header, self.cfg.key_provider.namespace());
        Ok(ObjectMetadata::from_head(
            h.meta,
            &h.attributes,
            size_bytes,
            Some(encryption),
        ))
    }

    /// Copies or moves an encrypted object by decrypting the source and
    /// re-encrypting it with a fresh data key and message ID, for every
    /// destination. The header is never re-wrapped or byte-copied: it binds the
    /// object name, and a second header tag under the same data key and message
    /// ID would reuse a GCM nonce. The new header's caller context comes from
    /// the source header once its tag and binding verified, and a bad source
    /// fails the stream before the upload commits. Onto itself, it does
    /// nothing.
    async fn copy(&self, src: &Resolved, dst: &Resolved, how: Transfer) -> Result<()> {
        let delete_source = matches!(how, Transfer::Move);
        let in_place = same_object(src, dst).await;
        // Copying an object onto itself does nothing, whatever its key.
        if in_place && (!self.cfg.bind_object_key || src.loc.path == dst.loc.path) {
            return Ok(());
        }
        self.check_frame_length()?;
        EncryptionContext::validate(
            self.cfg.bind_object_key.then(|| dst.loc.bound_key()),
            std::iter::empty::<(&str, &str)>(),
        )
        .map_err(|e| write_err(&e))?;
        let got = src.backend.store().get(&src.loc.path).await?;
        let (read, _, body) = into_parts(got);
        let slot = Arc::new(OnceLock::new());
        let plain = self.decode_stream(
            src.loc.url.clone(),
            body,
            self.bound_key(&src.loc),
            Some(OnHeader::Fill(Arc::clone(&slot))),
        );
        let upload = self.encode_deferred(dst.loc.clone(), slot, plain);
        let mut options =
            UploadOptions::copying_from(src.backend.as_ref(), &src.loc.path, read.size);
        options.move_source = delete_source;
        if in_place {
            // A re-bind through a `file://` alias (a symlinked directory)
            // rewrites the file it reads: commit only if it is still the
            // version that was read.
            options.if_unchanged = Some(UpdateVersion {
                e_tag: read.e_tag.clone(),
                version: read.version.clone(),
            });
        }
        upload_stream(dst.backend.as_ref(), &dst.loc.path, upload, &options).await?;

        // Only after the destination committed, and never the object just
        // written: through another name for the source, the write replaced it.
        if delete_source && !in_place {
            delete_unchanged_source(src, &read).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
