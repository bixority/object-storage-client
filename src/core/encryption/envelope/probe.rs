//! Reading and classifying the header at the start of a stored object.

use object_store::{Attributes, ObjectMeta};

use super::read_err;
use crate::backend::Backend;
use crate::codec::{Location, read_start};
use crate::encryption::header::{
    CLASSIFY_LEN, DecodeLimits, FormatError, Header, HeaderCodec, HeaderParse,
};
use crate::encryption::keys::raw_aes::key_name_in;
use crate::encryption::suite::DecryptError;
use crate::error::Result;
use crate::hex;
use crate::client::EncryptionInfo;

/// The `format` reported by [`EncryptionInfo`].
const FORMAT_NAME: &str = "osc-esdk2-0478-v1";

/// A header read from the start of a stored object, with the object's
/// metadata. Nothing in it is authenticated.
pub struct StoredHeader {
    pub header: Header,
    pub header_len: usize,
    pub meta: ObjectMeta,
    pub attributes: Attributes,
}

/// `namespace` is the provider ID whose EDKs name the keys listed.
pub fn encryption_info(h: Header, namespace: &str) -> EncryptionInfo {
    EncryptionInfo {
        format: FORMAT_NAME.to_owned(),
        message_id: hex::encode(&h.message_id),
        key_names: h
            .edks
            .iter()
            .filter_map(|e| key_name_in(e, namespace).map(str::to_owned))
            .collect(),
        frame_length: h.frame_length,
        context: h.context.0,
    }
}

/// Bytes of the first header read. A typical header is a few hundred bytes.
const FIRST_HEADER_READ: usize = 1024;

/// Reads and parses a message header with a ranged GET of the first 1 KiB.
/// A header that does not fit there is read again with one GET of up to
/// `max_header_len` bytes, which covers any header the limits accept. A store
/// that refuses the range, as some http(s) servers do, is read with a plain
/// GET instead (see `read_start`): the start is kept and the rest dropped.
/// Needs no keys.
pub(super) async fn read_header(
    backend: &dyn Backend,
    loc: &Location,
    limits: &DecodeLimits,
) -> Result<StoredHeader> {
    probe_header(backend, loc, limits)
        .await?
        .map_err(|e| read_err(&loc.url, DecryptError::Format(e)))
}

/// [`read_header`] without turning the classification into an error: the
/// outer result carries the storage errors, the inner one what the bytes
/// are (an object that is not a message, one that is cut short or damaged).
/// Nothing is allocated for the inner error.
pub async fn probe_header(
    backend: &dyn Backend,
    loc: &Location,
    limits: &DecodeLimits,
) -> Result<std::result::Result<StoredHeader, FormatError>> {
    let max = limits.max_header_len as u64;
    let mut end = max.min(FIRST_HEADER_READ as u64);
    loop {
        let (meta, attributes, buf) = read_start(backend, loc, end).await?;
        if buf.len() < CLASSIFY_LEN {
            return Ok(Err(FormatError::NotOsc));
        }
        match HeaderCodec::parse(&buf, limits) {
            Err(e) => return Ok(Err(e)),
            Ok(HeaderParse::Done {
                header, header_len, ..
            }) => {
                return Ok(Ok(StoredHeader {
                    header,
                    header_len,
                    meta,
                    attributes,
                }));
            }
            // The object may hold more than was read: ask for the rest once.
            Ok(HeaderParse::NeedMore(_)) if end < max && buf.len() as u64 == end => end = max,
            Ok(HeaderParse::NeedMore(_)) => return Ok(Err(FormatError::Truncated)),
        }
    }
}

/// The envelope details of an object read from its header, with default
/// limits and no keys. Unauthenticated, like
/// [`Client::inspect_encryption`](crate::Client::<Envelope>::inspect_encryption).
///
/// # Errors
/// [`Error::NotEncrypted`](crate::error::Error::NotEncrypted) for objects that are not envelope messages,
/// [`Error::Decryption`](crate::error::Error::Decryption) for malformed headers, and storage errors.
#[cfg(feature = "cli")]
pub async fn inspect_encryption_raw(
    client: &crate::ObjectStorageClient,
    url: &str,
) -> Result<EncryptionInfo> {
    use crate::encryption::keys::keyring::NAMESPACE;
    let r = client.resolve(url)?;
    let h = read_header(r.backend.as_ref(), &r.loc, &DecodeLimits::default()).await?;
    Ok(encryption_info(h.header, NAMESPACE))
}
