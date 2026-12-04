//! The deletes of [`Client`](super::Client) that look at a whole prefix or at a
//! collection: the refusal for a `WebDAV` collection and the listed delete.

use super::relative_str;
use crate::codec::Resolved;
use crate::error::{Error, Result};
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, path::Path as ObjectPath};

/// Refuses an http(s) URL that names a `WebDAV` collection: a delete of it
/// removes the collection and all its members. `consequence` finishes the
/// sentence "... is a `WebDAV` collection; ".
pub(super) async fn refuse_collection(r: &Resolved, consequence: &str) -> Result<()> {
    if r.backend.is_collection(&r.loc.path).await? {
        return Err(Error::InvalidInput(format!(
            "{} is a WebDAV collection; {consequence}",
            crate::url::redacted(&r.loc.url)
        )));
    }
    Ok(())
}

/// Deletes the keys strictly below `prefix`. A key already gone counts as
/// deleted; any other error stops the run.
pub(super) async fn delete_listed(store: &dyn ObjectStore, prefix: ObjectPath) -> Result<()> {
    let paths = store
        .list(Some(&prefix))
        .try_filter(move |meta| std::future::ready(relative_str(&meta.location, &prefix).is_some()))
        .map_ok(|meta| meta.location);
    let mut deleted = store.delete_stream(paths.boxed());
    while let Some(result) = deleted.next().await {
        match result {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
