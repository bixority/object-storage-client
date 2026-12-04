//! The copy and move machinery of [`Plain`](super::Plain): server-side
//! copies, the refusals before a byte copy, and the guarded delete of a
//! moved source. The [`Envelope`](crate::encryption::Envelope) codec shares
//! [`delete_unchanged_source`], [`read_start`] and [`same_object`];
//! [`Client`](crate::Client) uses [`same_name`].

#[cfg(not(feature = "encryption"))]
use super::OSC_PREFIX;
use super::{Location, Resolved, Transfer};
use crate::backend::{Backend, into_parts, read_prefix};
use crate::error::{Error, Result};
use crate::url::{redacted, same_store};
use bytes::Bytes;
use object_store::{Attribute, GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt};
use std::sync::Arc;

/// Refuses a byte copy that would leave an encrypted object unreadable, with
/// a ranged GET of the source's first 1 KiB (more only for a larger header). The header binds the object key
/// (`osc:key`) in clear text, so no keys are needed. An object that is not an
/// envelope message passes; so does one with no binding or with the
/// destination's own key. A header that starts like ours but does not parse
/// is refused as well.
///
/// # Errors
/// [`Error::InvalidInput`] for an object bound to another name, and storage
/// errors of the probe.
#[cfg(feature = "encryption")]
pub(super) async fn refuse_to_unbind(src: &Resolved, dst: &Resolved) -> Result<()> {
    use crate::encryption::DecodeLimits;
    use crate::encryption::context::KEY_OBJECT;
    use crate::encryption::envelope::probe_header;
    use crate::encryption::header::FormatError;
    match probe_header(src.backend.as_ref(), &src.loc, &DecodeLimits::default()).await? {
        Ok(stored) => {
            if stored
                .header
                .context
                .get(KEY_OBJECT)
                .is_none_or(|bound| bound == dst.loc.bound_key())
            {
                Ok(())
            } else {
                Err(unbind_refusal(src, "is encrypted and bound to its name"))
            }
        }
        // Not a message of ours: plain bytes, ESDK v1 or a signed suite.
        Err(
            FormatError::NotOsc
            | FormatError::UnsupportedVersion
            | FormatError::UnsupportedSuite(_),
        ) => Ok(()),
        Err(_) => Err(unbind_refusal(
            src,
            "looks encrypted and may be bound to its name",
        )),
    }
}

/// Without the `encryption` feature the header cannot be read, so any object
/// that starts like a message is treated as bound to its own name.
#[cfg(not(feature = "encryption"))]
pub(super) async fn refuse_to_unbind(src: &Resolved, dst: &Resolved) -> Result<()> {
    let (_, _, head) = read_start(src.backend.as_ref(), &src.loc, OSC_PREFIX.len() as u64).await?;
    if !head.starts_with(&OSC_PREFIX) || src.loc.bound_key() == dst.loc.bound_key() {
        return Ok(());
    }
    Err(unbind_refusal(
        src,
        "looks encrypted and may be bound to its name",
    ))
}

/// The refusal of [`refuse_to_unbind`]: `what` says why.
fn unbind_refusal(src: &Resolved, what: &str) -> Error {
    Error::InvalidInput(format!(
        "{} {what}; copy it with the encrypted client, which re-encrypts",
        redacted(&src.loc.url)
    ))
}

/// Up to `len` bytes from the start of an object, with one ranged GET, and the
/// object's metadata and attributes. When the range is refused (an empty
/// object, which stores refuse to range over, or an http(s) server without
/// range support), the start of a plain GET is read instead and the rest of its
/// body is dropped.
pub async fn read_start(
    backend: &dyn Backend,
    loc: &Location,
    len: u64,
) -> Result<(ObjectMeta, object_store::Attributes, Bytes)> {
    let options = GetOptions {
        range: Some(object_store::GetRange::Bounded(0..len)),
        ..Default::default()
    };
    let store = backend.store();
    let result = match store.get_opts(&loc.path, options).await {
        Ok(r) => r,
        Err(e @ object_store::Error::NotFound { .. }) => return Err(e.into()),
        Err(e) => match store.get(&loc.path).await {
            Ok(r) => r,
            Err(_) => return Err(e.into()),
        },
    };
    // A store may answer with more than was asked for: keep only `len`.
    let (meta, attributes, body) = into_parts(result);
    Ok((meta, attributes, read_prefix(body, len).await?))
}

/// The attributes a streamed copy keeps: the content headers always, user
/// metadata only within one kind of store (`same_provider`), and never the
/// storage class, whose values are provider-specific.
pub(super) fn copied_attributes(
    attributes: &object_store::Attributes,
    same_provider: bool,
) -> object_store::Attributes {
    attributes
        .iter()
        .filter(|(name, _)| match name {
            Attribute::ContentType
            | Attribute::ContentEncoding
            | Attribute::ContentDisposition
            | Attribute::ContentLanguage
            | Attribute::CacheControl => true,
            Attribute::Metadata(_) => same_provider,
            _ => false,
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// Deletes the source of a streamed move, but only if it is still the object
/// that was read and copied: `read` is the metadata of the body GET.
///
/// Two names of one origin (an IP and a hostname, a CNAME) cannot be told
/// apart by comparing URLs, and then the copy overwrote the source itself.
/// A concurrent writer is caught the same way. A source that is gone is left
/// alone; one that differs in any metadata field the store provides is kept
/// and reported as [`Error::SourceChanged`].
///
/// On S3, Azure and GCS the delete itself is conditional on the e-tag (S3,
/// Azure) or generation (GCS) that was read ([`crate::backend::delete_if_unchanged`]),
/// so the gap between the HEAD and the delete is closed there when the store
/// reported one. Elsewhere, and on servers that answer `501` to the condition,
/// this is a best effort: a writer can still land between the HEAD and the
/// delete. A rewrite with identical bytes, in the same second, on a store that
/// reports neither e-tag nor version is indistinguishable from the original.
pub async fn delete_unchanged_source(src: &Resolved, read: &ObjectMeta) -> Result<()> {
    let store = src.backend.store();
    match store.head(&src.loc.path).await {
        Ok(now) if now == *read => {}
        Ok(_) => {
            return Err(Error::SourceChanged {
                url: redacted(&src.loc.url),
            });
        }
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(e) => return Err(e.into()),
    }
    crate::backend::delete_if_unchanged(src.backend.as_ref(), &src.loc.path, read)
        .await
        .map_err(|e| with_source_url(e, src))
}

/// Whether two existing paths are the same file, whatever route reaches it
/// (symlinked directories, a case-insensitive file system). A path that does
/// not exist is not the same file as anything.
fn same_file(a: &std::path::Path, b: &std::path::Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match (std::fs::metadata(a), std::fs::metadata(b)) {
            (Ok(ma), Ok(mb)) => ma.dev() == mb.dev() && ma.ino() == mb.ino(),
            _ => false,
        }
    }
    #[cfg(not(unix))]
    {
        match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
            (Ok(ca), Ok(cb)) => ca == cb,
            _ => false,
        }
    }
}

/// Whether two locations carry the same name in the same store, without
/// looking at the file system or the registry.
pub fn same_name(a: &Location, b: &Location) -> bool {
    same_store(&a.url, &b.url) && a.path == b.path
}

/// Whether two resolved locations name the same object: the same path in the
/// same store of one registry, or, for `file`, two paths that reach one
/// existing file. The file system is read on a blocking thread.
pub async fn same_object(a: &Resolved, b: &Resolved) -> bool {
    // Two registries (clients) may hold different credentials or reach
    // different stores under the same URL.
    if a.registry != b.registry || !same_store(&a.loc.url, &b.loc.url) {
        return false;
    }
    if a.loc.path == b.loc.path {
        return true;
    }
    if a.loc.url.scheme() != "file" {
        return false;
    }
    // A path with no file system mapping is never the same object.
    let (Ok(a), Ok(b)) = (
        crate::backend::fs_path(&a.loc.path),
        crate::backend::fs_path(&b.loc.path),
    ) else {
        return false;
    };
    tokio::task::spawn_blocking(move || same_file(&a, &b))
        .await
        .unwrap_or(false)
}

/// Refuses a `file` source that is a directory, FIFO, socket or device with
/// [`Error::InvalidInput`], before anything reads it. A symlink passes: a move
/// renames the link, a copy reads its target.
pub(super) async fn refuse_special_source(src: &Resolved) -> Result<()> {
    let Some(path) = src.backend.local_path(&src.loc.path)? else {
        return Ok(());
    };
    crate::error::blocking("Local stat", move || {
        match std::fs::symlink_metadata(&path) {
            // A source that cannot be examined is left to the read to report.
            Ok(m) if !(m.is_file() || m.is_symlink()) => Err(Error::InvalidInput(format!(
                "{} is not a regular file",
                path.display()
            ))),
            _ => Ok(()),
        }
    })
    .await?
}

/// Whether a `file` move may be a plain `rename(2)`: the source is a regular
/// file or a symlink (renamed as a link, as `mv(1)` does), and the
/// destination, if it exists, is a regular file or a symlink. Otherwise the
/// streamed path decides and refuses what cannot be replaced. A path that
/// cannot be examined is left to the rename to report.
fn plain_rename(from: &std::path::Path, to: &std::path::Path) -> bool {
    let movable = |m: &std::fs::Metadata| m.is_file() || m.is_symlink();
    std::fs::symlink_metadata(from).map_or_else(|_| true, |m| movable(&m))
        && std::fs::symlink_metadata(to).map_or_else(|_| true, |m| movable(&m))
}

/// The largest source a single S3 `CopyObject` accepts (5 GiB).
const S3_MAX_COPY_SOURCE: u64 = 5 << 30;

/// Copies or renames inside one store. Returns `false` when the caller must
/// stream instead: the locations are not served by the very same backend
/// (the same registry entry, not merely equal-looking names, which may differ
/// in bucket case or credentials) and the destination backend does not
/// accept the source's ([`Backend::copies_from`]) or cannot copy it
/// ([`Backend::copy_from`]), a `file` copy (`object_store` makes it a hard
/// link, so file copies always stream through the private-staging writer), a
/// `file` rename crossed devices, an S3 source is too large for one
/// `CopyObject`, or an http(s) destination already exists. A copy carries the source size
/// ([`Transfer::Copy`]) when the caller knows it; S3 looks it up otherwise.
///
/// A `file` move is an atomic rename when both ends are regular files or
/// symlinks (see [`plain_rename`]); the file keeps its inode and its mode. The
/// check and the rename are not atomic together. Every other move is a copy followed by
/// a delete that happens only if the source is still what was copied
/// ([`delete_unchanged_source`]), because `object_store`'s default rename
/// deletes unconditionally.
pub async fn server_side_copy(src: &Resolved, dst: &Resolved, how: Transfer) -> Result<bool> {
    let (delete_source, size) = match how {
        Transfer::Copy { size } => (false, size),
        Transfer::Move => (true, None),
    };
    // Two backends of one provider may still copy server-side across buckets.
    let same_backend = Arc::ptr_eq(&src.backend, &dst.backend);
    if !same_backend && !dst.backend.copies_from(src.backend.as_ref()) {
        return Ok(false);
    }
    let scheme = src.loc.url.scheme();
    if scheme == "file" {
        return if delete_source {
            rename_file(src, dst).await
        } else {
            Ok(false)
        };
    }
    // One HEAD serves the delete guard of a move and the S3 size check.
    let s3 = scheme == "s3";
    let head = if delete_source || (s3 && size.is_none()) {
        Some(src.backend.store().head(&src.loc.path).await?)
    } else {
        None
    };
    if s3
        && size
            .or_else(|| head.as_ref().map(|meta| meta.size))
            .is_some_and(|known| known > S3_MAX_COPY_SOURCE)
    {
        return Ok(false);
    }
    if !copy_inside(src, dst, same_backend, head.as_ref()).await? {
        return Ok(false);
    }
    dst.backend.finish_copy(&dst.loc.path).await?;
    if let Some(before) = head.filter(|_| delete_source) {
        if !same_backend {
            // A second guard before the source goes: the destination must
            // exist and be as large as the source that was read.
            let written = dst.backend.store().head(&dst.loc.path).await?;
            if written.size != before.size {
                return Err(Error::Generic(format!(
                    "The copy to {} has {} bytes, the source {}; the source was kept",
                    redacted(&dst.loc.url),
                    written.size,
                    before.size
                )));
            }
        }
        delete_unchanged_source(src, &before).await?;
    }
    Ok(true)
}

/// Renames a `file` source onto `dst`: the move of [`server_side_copy`]. Returns
/// `false` when the caller must stream instead (see [`plain_rename`]; a rename
/// across devices).
async fn rename_file(src: &Resolved, dst: &Resolved) -> Result<bool> {
    if let (Some(from), Some(to)) = (
        src.backend.local_path(&src.loc.path)?,
        dst.backend.local_path(&dst.loc.path)?,
    ) {
        let plain = crate::error::blocking("Local stat", move || plain_rename(&from, &to)).await?;
        if !plain {
            return Ok(false);
        }
    }
    match src
        .backend
        .store()
        .rename(&src.loc.path, &dst.loc.path)
        .await
    {
        Ok(()) => Ok(true),
        Err(e) if crosses_devices(&e) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// The copy of [`server_side_copy`] inside one store or between two backends
/// of one provider. `known` is the source's metadata when it was looked up.
/// Returns `false` when the caller must stream instead.
async fn copy_inside(
    src: &Resolved,
    dst: &Resolved,
    same_backend: bool,
    known: Option<&ObjectMeta>,
) -> Result<bool> {
    if !same_backend {
        return dst
            .backend
            .copy_from(src.backend.as_ref(), &src.loc.path, &dst.loc.path, known)
            .await
            .map_err(|e| with_source_url(e, src));
    }
    let store = src.backend.store();
    if matches!(src.loc.url.scheme(), "http" | "https") {
        // A WebDAV COPY without `Overwrite: F` replaces the destination,
        // and a collection there is deleted with all its members. Overwriting
        // an existing file is left to a streamed PUT, which a server refuses
        // on a collection.
        return match store.copy_if_not_exists(&src.loc.path, &dst.loc.path).await {
            Ok(()) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        };
    }
    store.copy(&src.loc.path, &dst.loc.path).await?;
    Ok(true)
}

/// `e`, with the source URL filled in when it is [`Error::SourceChanged`]: the
/// backends do not know the URL.
fn with_source_url(e: Error, src: &Resolved) -> Error {
    match e {
        Error::SourceChanged { .. } => Error::SourceChanged {
            url: redacted(&src.loc.url),
        },
        e => e,
    }
}

/// Whether an I/O error of kind `CrossesDevices` (EXDEV) is anywhere in the
/// error's source chain.
pub(super) fn crosses_devices(err: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(err), |e| e.source()).any(|e| {
        e.downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::CrossesDevices)
    })
}
