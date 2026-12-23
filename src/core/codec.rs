//! The [`Codec`] seam between [`Client`](crate::Client) and stored bytes.
//!
//! [`Plain`] is the identity codec. The trait is sealed: only this crate
//! provides implementations.

use crate::backend::{Backend, MAX_PREALLOC, body_stream, into_parts};
use crate::error::{Error, Result};
use crate::types::ObjectMetadata;
use crate::upload::{UploadOptions, upload_stream};
use crate::url::store_kind;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ObjectStore, ObjectStoreExt, path::Path as ObjectPath,
};
use std::collections::BTreeMap;
use url::Url;

mod plain_copy;
#[cfg(feature = "encryption")]
pub(crate) use plain_copy::read_start;
use plain_copy::{copied_attributes, refuse_special_source, refuse_to_unbind};
pub(crate) use plain_copy::{delete_unchanged_source, same_name, same_object, server_side_copy};

/// Caller-supplied key/value pairs a codec may bind to an object. The
/// encrypted client reserves keys starting with `osc:` or `aws-crypto-`.
pub type CallerContext = BTreeMap<String, String>;

/// A boxed input stream of byte chunks, valid for the duration of an upload.
pub type InputStream<'a> = BoxStream<'a, Result<Bytes>>;

/// A boxed, owned stream of byte chunks returned by a download.
pub type ByteStream = InputStream<'static>;

/// Collects a decoded stream for an API whose result is whole-object bytes.
/// Allocation starts with decoded input, so an unauthenticated length cannot
/// reserve memory before an encryption header is accepted.
pub(crate) async fn collect_bytes(mut stream: ByteStream, declared: u64) -> Result<Bytes> {
    let declared = usize::try_from(declared).unwrap_or(usize::MAX);
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if chunk.is_empty() {
            continue;
        }
        if out.capacity() - out.len() < chunk.len() {
            // Grow by at most the bytes already received after the bounded
            // initial reservation, rather than trusting an arbitrary length.
            let left = declared.saturating_sub(out.len());
            let more = if out.is_empty() {
                left.min(MAX_PREALLOC)
            } else if left > 0 {
                left.min(out.len())
            } else {
                out.len()
            };
            out.reserve_exact(more.max(chunk.len()));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(out))
}

/// A boxed stream of listing results; see
/// [`Client::list_stream`](crate::client::Client::list_stream).
pub(crate) type Listing<T> = BoxStream<'static, Result<T>>;

pub(crate) mod sealed {
    use super::{
        Backend, ByteStream, Bytes, CallerContext, GetResult, InputStream, ObjectMetadata,
        ObjectPath, Result, Url,
    };
    use futures::stream::BoxStream;
    use std::sync::Arc;

    /// How [`CodecImpl::copy`] transfers an object. A move never carries a
    /// size: it heads the source for its delete guard anyway.
    #[derive(Debug, Clone, Copy)]
    pub enum Transfer {
        /// Keeps the source. `size` is the source size when the caller knows it
        /// from a listing: the plain codec skips the `HEAD` that otherwise
        /// finds it, and a codec that streams every copy ignores it.
        Copy { size: Option<u64> },
        /// Deletes the source once it is copied, if it is unchanged.
        Move,
    }

    /// Where an object lives: its parsed URL and its path within the store.
    #[derive(Debug, Clone)]
    pub struct Location {
        pub url: Url,
        pub path: ObjectPath,
    }

    /// A [`Location`] together with the backend serving it.
    #[derive(Clone)]
    pub struct Resolved {
        pub backend: Arc<dyn Backend>,
        pub loc: Location,
        /// Identity of the registry (client) that resolved it.
        pub registry: usize,
    }

    /// The seam methods of a [`Codec`](super::Codec).
    pub trait CodecImpl {
        /// Encodes a whole object for storage.
        fn encode(
            &self,
            loc: &Location,
            ctx: &CallerContext,
            data: Bytes,
        ) -> impl Future<Output = Result<Bytes>> + Send;

        /// Encodes a stream of plaintext chunks into stored bytes. Rejects a
        /// write context the codec would refuse here, before any I/O.
        fn encode_stream<'a>(
            &self,
            loc: &Location,
            ctx: &CallerContext,
            plain: InputStream<'a>,
        ) -> Result<InputStream<'a>>;

        /// Decodes a stream of stored bytes into plaintext chunks.
        fn decode(
            &self,
            loc: Location,
            stored: BoxStream<'static, object_store::Result<Bytes>>,
        ) -> ByteStream;

        /// Reads and decodes a whole object.
        fn get_bytes(
            &self,
            loc: Location,
            result: GetResult,
        ) -> impl Future<Output = Result<Bytes>> + Send;

        /// Describes an object: a HEAD for [`Plain`](crate::Plain); for the
        /// encrypted codec, one ranged read of the header, with `size_bytes`
        /// and `encryption` taken from unauthenticated data.
        fn describe(
            &self,
            backend: &dyn Backend,
            loc: &Location,
        ) -> impl Future<Output = Result<ObjectMetadata>> + Send;

        /// Copies or moves an object between locations, as `how` says.
        fn copy(
            &self,
            src: &Resolved,
            dst: &Resolved,
            how: Transfer,
        ) -> impl Future<Output = Result<()>> + Send;
    }
}

pub(crate) use sealed::{Location, Resolved, Transfer};

impl Location {
    /// The `osc:key` an encrypted message written to this location carries
    /// when keys are bound: the object path, which for `file://` is the
    /// absolute path.
    pub(crate) fn bound_key(&self) -> &str {
        self.path.as_ref()
    }
}

/// The first bytes of every envelope message: version 2 and suite `0x0478`.
/// The header parser and the suite derive from it, so it is the one place the
/// bytes are written.
pub(crate) const OSC_PREFIX: [u8; 3] = [0x02, 0x04, 0x78];

/// Transforms object bytes on their way to and from a store. Sealed: only this
/// crate provides implementations, and the seam methods are private to it.
pub trait Codec: sealed::CodecImpl + Clone + Send + Sync + 'static {}

/// The identity codec: objects are stored as given.
#[derive(Clone, Copy, Debug, Default)]
pub struct Plain;

impl Codec for Plain {}

impl sealed::CodecImpl for Plain {
    fn encode(
        &self,
        _loc: &Location,
        _ctx: &CallerContext,
        data: Bytes,
    ) -> impl Future<Output = Result<Bytes>> + Send {
        std::future::ready(Ok(data))
    }

    fn encode_stream<'a>(
        &self,
        _loc: &Location,
        _ctx: &CallerContext,
        plain: InputStream<'a>,
    ) -> Result<InputStream<'a>> {
        Ok(plain)
    }

    fn decode(
        &self,
        _loc: Location,
        stored: BoxStream<'static, object_store::Result<Bytes>>,
    ) -> ByteStream {
        stored.map(|chunk| chunk.map_err(Error::from)).boxed()
    }

    async fn get_bytes(&self, _loc: Location, result: GetResult) -> Result<Bytes> {
        if matches!(result.payload, GetResultPayload::File(..)) {
            return Ok(result.bytes().await?);
        }
        let declared = result.range.end - result.range.start;
        let stream = body_stream(result)
            .map(|chunk| chunk.map_err(Error::from))
            .boxed();
        collect_bytes(stream, declared).await
    }

    async fn describe(&self, backend: &dyn Backend, loc: &Location) -> Result<ObjectMetadata> {
        let options = GetOptions {
            head: true,
            ..Default::default()
        };

        let result = backend.store().get_opts(&loc.path, options).await?;
        let size = result.meta.size;
        Ok(ObjectMetadata::from_head(
            result.meta,
            &result.attributes,
            size,
            None,
        ))
    }

    async fn copy(&self, src: &Resolved, dst: &Resolved, how: Transfer) -> Result<()> {
        let delete_source = matches!(how, Transfer::Move);
        // A copy or move onto itself is a no-op: a rename of an object onto
        // itself is copy-then-delete on cloud stores and would destroy it.
        if same_object(src, dst).await {
            return Ok(());
        }
        refuse_special_source(src).await?;
        refuse_to_unbind(src, dst).await?;
        if server_side_copy(src, dst, how).await? {
            return Ok(());
        }
        let from_store = src.backend.store();
        let got = from_store.get(&src.loc.path).await?;
        let mut options =
            UploadOptions::copying_from(src.backend.as_ref(), &src.loc.path, got.meta.size);
        options.move_source = delete_source;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Some(dest) = dst.backend.local_path(&dst.loc.path)?
            && let object_store::GetResultPayload::File(file, _) = &got.payload
            && crate::upload::copy_local_file(
                file,
                &dest,
                got.range.start,
                got.range.end - got.range.start,
                &options,
            )
            .await?
        {
            if delete_source {
                delete_unchanged_source(src, &got.meta).await?;
            }
            return Ok(());
        }
        let (read, got_attributes, body) = into_parts(got);
        let attributes = copied_attributes(
            &got_attributes,
            store_kind(&src.loc.url) == store_kind(&dst.loc.url),
        );
        let stored = body.map(|chunk| chunk.map_err(Error::from)).boxed();
        options.attributes = attributes;
        upload_stream(dst.backend.as_ref(), &dst.loc.path, stored, &options).await?;
        if delete_source {
            delete_unchanged_source(src, &read).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
