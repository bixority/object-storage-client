//! Reading the body of a `GetResult`.

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use object_store::{Attributes, GetResult, GetResultPayload, ObjectMeta};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

/// Local file I/O unit: bytes read from a file per blocking task, the
/// batch size of writes to `file://` destinations and the write buffer of `osc`
/// file output. `object_store`'s
/// own stream reads 8 KiB, which makes local I/O dominated by task hops.
pub const FILE_BUF: usize = 512 * 1024;

/// [`FILE_BUF`] as a length.
const FILE_CHUNK: u64 = FILE_BUF as u64;

/// The most memory reserved up front for a body whose size the provider
/// declared. Buffers grow as data arrives, so a hostile length costs nothing.
pub const MAX_PREALLOC: usize = 16 << 20;

/// The body of `result` as a stream of chunks.
///
/// A local file is read in [`FILE_CHUNK`] pieces: one seek to the start of the
/// range, then exactly the bytes of the range. A file that ends early (it was
/// truncated after the open) is an error rather than a short body, which a
/// plain reader could not tell from a complete one. Any other payload is
/// `object_store`'s own stream.
pub fn body_stream(result: GetResult) -> BoxStream<'static, object_store::Result<Bytes>> {
    into_parts(result).2
}

/// Splits `result` into the metadata and attributes it carries and its body
/// (see [`body_stream`]), moving them out instead of cloning.
pub fn into_parts(
    result: GetResult,
) -> (
    ObjectMeta,
    Attributes,
    BoxStream<'static, object_store::Result<Bytes>>,
) {
    let GetResult {
        payload,
        meta,
        range,
        attributes,
        ..
    } = result;
    let body = match payload {
        GetResultPayload::File(file, path) => {
            file_stream(file, path, range.start, range.end - range.start)
        }
        GetResultPayload::Stream(stream) => stream,
    };
    (meta, attributes, body)
}

/// Collects at most `limit` bytes of `body` and drops the rest unread, so a
/// store that answers a range request with more than was asked for cannot
/// make a header probe buffer a whole object.
pub async fn read_prefix(
    mut body: BoxStream<'static, object_store::Result<Bytes>>,
    limit: u64,
) -> object_store::Result<Bytes> {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut buf = BytesMut::new();
    while buf.len() < limit
        && let Some(chunk) = body.next().await
    {
        let chunk = chunk?;
        let take = chunk.len().min(limit - buf.len());
        buf.extend_from_slice(&chunk[..take]);
    }
    Ok(buf.freeze())
}

fn read_error(source: std::io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: "LocalFileSystem",
        source: Box::new(source),
    }
}

struct Reader {
    file: File,
    path: PathBuf,
    /// Where the next read starts; `Some` until the first read has seeked.
    seek_to: Option<u64>,
    remaining: u64,
}

impl Reader {
    /// Reads the next chunk, or `None` at the end of the range.
    fn next_chunk(&mut self) -> object_store::Result<Option<Bytes>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let fail = |e: std::io::Error, path: &PathBuf, what: &str| {
            read_error(std::io::Error::new(
                e.kind(),
                format!("Unable to {what} {}: {e}", path.display()),
            ))
        };
        if let Some(start) = self.seek_to.take() {
            self.file
                .seek(SeekFrom::Start(start))
                .map_err(|e| fail(e, &self.path, "seek in"))?;
        }
        let want = self.remaining.min(FILE_CHUNK);
        let mut buf = Vec::with_capacity(usize::try_from(want).unwrap_or(usize::MAX));
        (&mut self.file)
            .take(want)
            .read_to_end(&mut buf)
            .map_err(|e| fail(e, &self.path, "read"))?;
        if (buf.len() as u64) < want {
            return Err(fail(
                std::io::ErrorKind::UnexpectedEof.into(),
                &self.path,
                "read the whole range of the shortened file",
            ));
        }
        self.remaining -= want;
        Ok(Some(buf.into()))
    }
}

fn file_stream(
    file: File,
    path: PathBuf,
    start: u64,
    len: u64,
) -> BoxStream<'static, object_store::Result<Bytes>> {
    let reader = Reader {
        file,
        path,
        seek_to: Some(start),
        remaining: len,
    };
    stream::try_unfold(reader, |mut reader| async move {
        let joined = tokio::task::spawn_blocking(move || {
            let chunk = reader.next_chunk();
            (reader, chunk)
        })
        .await;
        let (reader, chunk) = joined.map_err(|e| read_error(std::io::Error::other(e)))?;
        Ok(chunk?.map(|chunk| (chunk, reader)))
    })
    .boxed()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
