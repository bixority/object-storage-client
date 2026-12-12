use super::{Client, Result};
use crate::codec::{CallerContext, Codec, InputStream, Resolved};
#[cfg(feature = "encryption")]
use crate::encryption::Envelope;
use crate::upload::{UploadOptions, put_bytes, upload_stream};
use bytes::Bytes;
use futures::{Stream, StreamExt};

impl<C: Codec> Client<C> {
    /// Uploads an object's data to the given URL.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL is invalid.
    /// - The scheme is unsupported.
    /// - There is an error putting the object to the store.
    pub async fn put<D>(&self, url: &str, data: D) -> Result<()>
    where
        D: Into<Bytes>,
    {
        self.put_inner(url, data.into(), &CallerContext::new())
            .await
    }

    async fn put_inner(&self, url: &str, data: Bytes, ctx: &CallerContext) -> Result<()> {
        let r = self.resolve(url)?;
        let defaults = UploadOptions::default();
        // A large body takes the streaming path, so an encrypting codec seals
        // it in slices beside the upload and never holds the whole ciphertext.
        // `http(s)` buffers everything anyway, so it keeps the one-shot path.
        if data.len() >= defaults.part_size && r.backend.supports_multipart() {
            let opts = UploadOptions {
                size_hint: Some(data.len() as u64),
                ..defaults
            };
            let chunk: Result<Bytes> = Ok(data);
            return self
                .put_resolved(&r, futures::stream::iter([chunk]).boxed(), ctx, &opts)
                .await;
        }
        let stored = self.codec.encode(&r.loc, ctx, data).await?;
        put_bytes(r.backend.as_ref(), &r.loc.path, stored).await
    }

    /// Uploads a stream of chunks to the given URL.
    ///
    /// Input shorter than one part (8 MiB) is stored with a single `put`;
    /// longer input uses a multipart upload with bounded in-flight parts. As
    /// the size is unknown, parts are 8 MiB and providers allow 10,000 parts,
    /// so input beyond about 78 GiB fails the upload. The
    /// object is committed only when the input ends cleanly; on an input error,
    /// or if the returned future is dropped, the upload is aborted. The `http(s)`
    /// scheme has no multipart upload, so its input is buffered in memory.
    ///
    /// # Errors
    ///
    /// Returns an error if the URL is invalid, the input yields an error, or the
    /// store rejects the upload.
    pub async fn put_stream<S>(&self, url: &str, data: S) -> Result<()>
    where
        S: Stream<Item = Result<Bytes>> + Send,
    {
        self.put_stream_inner(
            url,
            data.boxed(),
            &CallerContext::new(),
            &UploadOptions::default(),
        )
        .await
    }

    pub(crate) async fn put_stream_inner(
        &self,
        url: &str,
        data: InputStream<'_>,
        ctx: &CallerContext,
        opts: &UploadOptions,
    ) -> Result<()> {
        let r = self.resolve(url)?;
        self.put_resolved(&r, data, ctx, opts).await
    }

    /// Uploads a stream to an already resolved location.
    async fn put_resolved(
        &self,
        r: &Resolved,
        data: InputStream<'_>,
        ctx: &CallerContext,
        opts: &UploadOptions,
    ) -> Result<()> {
        // A refused context fails here, before the upload creates directories
        // or staging files.
        let stored = self.codec.encode_stream(&r.loc, ctx, data)?;
        upload_stream(r.backend.as_ref(), &r.loc.path, stored, opts).await
    }
}

#[cfg(feature = "encryption")]
impl Client<Envelope> {
    /// Like [`Self::put`], binding `ctx` into the encryption context. Keys
    /// starting with `osc:` or `aws-crypto-` are rejected before any I/O.
    ///
    /// # Errors
    ///
    /// Returns an error if the context is rejected, the URL is invalid, key
    /// wrapping fails or the store rejects the upload.
    pub async fn put_with_context(
        &self,
        url: &str,
        data: impl Into<Bytes>,
        ctx: &CallerContext,
    ) -> Result<()> {
        self.put_inner(url, data.into(), ctx).await
    }

    /// Like [`Self::put_stream`], binding `ctx` into the encryption context.
    /// A rejected context fails before any request is made.
    ///
    /// # Errors
    ///
    /// Returns an error if the context is rejected, the URL is invalid, the
    /// input yields an error, key wrapping fails or the store rejects the upload.
    pub async fn put_stream_with_context<S>(
        &self,
        url: &str,
        data: S,
        ctx: CallerContext,
    ) -> Result<()>
    where
        S: Stream<Item = Result<Bytes>> + Send,
    {
        self.put_stream_inner(url, data.boxed(), &ctx, &UploadOptions::default())
            .await
    }
}
