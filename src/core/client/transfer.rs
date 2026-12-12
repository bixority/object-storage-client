use super::{Client, Result, refuse_collection};
use crate::codec::{Codec, Resolved, Transfer, same_name};

impl<C: Codec> Client<C> {
    /// Copies an object from one URL to another.
    /// Supports cross-provider copies. Copying an object onto itself does
    /// nothing.
    ///
    /// The plain client first reads the start of the source with one extra
    /// ranged request. It refuses an encrypted object that is bound to its
    /// name when the destination name differs, with [`crate::Error::InvalidInput`](crate::Error::InvalidInput):
    /// copy it with the encrypted client. The encrypted client always decrypts
    /// and re-encrypts, never copying server-side, even inside one bucket.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Either URL is invalid.
    /// - Schemes are unsupported.
    /// - There is an error copying between stores.
    pub async fn copy(&self, from_url: &str, to_url: &str) -> Result<()> {
        let (src, dst) = self.resolve_pair(from_url, to_url)?;
        self.codec
            .copy(&src, &dst, Transfer::Copy { size: None })
            .await
    }

    /// Moves an object from one URL to another.
    /// Supports cross-provider moves. Moving an object onto itself does
    /// nothing. The checks and costs of [`copy`](Self::copy) apply.
    ///
    /// Every move, server-side or streamed, deletes the source only if it
    /// still matches what was copied: the object's metadata is compared before
    /// the delete. If it was gone, nothing is deleted; if it changed, for
    /// instance because a writer replaced it or the destination is another
    /// name for the source, the source is kept and [`crate::Error::SourceChanged`] is
    /// returned; the destination stays written. A rewrite with identical bytes
    /// in the same second, on a store reporting no e-tag or version, is
    /// indistinguishable. Only a move inside one `file://` file system is an
    /// atomic rename.
    ///
    /// On `http(s)://` a `PROPFIND` first checks the source: a `WebDAV`
    /// collection is refused with [`crate::Error::InvalidInput`].
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Either URL is invalid.
    /// - Schemes are unsupported.
    /// - There is an error moving between stores.
    /// - The source changed during the move ([`crate::Error::SourceChanged`]).
    pub async fn move_object(&self, from_url: &str, to_url: &str) -> Result<()> {
        let (src, dst) = self.resolve_pair(from_url, to_url)?;
        // A store's rename is copy then delete, which would delete the object.
        // Other aliases of one object (symlinks) are left to the codec: the
        // encrypted one must still re-bind the object to its new name.
        if same_name(&src.loc, &dst.loc) {
            return Ok(());
        }
        self.move_resolved(&src, &dst).await
    }

    /// Moves between resolved ends: refuses a `WebDAV` collection, which the
    /// delete would remove with everything in it, then copies and deletes.
    pub(super) async fn move_resolved(&self, src: &Resolved, dst: &Resolved) -> Result<()> {
        refuse_collection(
            src,
            "moving it would remove everything in it; move the objects in it one by one",
        )
        .await?;
        self.codec.copy(src, dst, Transfer::Move).await
    }
}
