use super::super::connection::Provider;
use super::super::display;
use super::super::model::{Failure, Item, OP_CONCURRENCY, OnExisting, OpKind, Outcome, Plan};
use super::planning::LINK_SKIPPED;
use crate::codec::Transfer;
use crate::{Client, Codec};
use futures::{FutureExt as _, StreamExt as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio_util::task::AbortOnDropHandle;

/// A running job's counters, shared with the worker so it can report a
/// cancelled job. Start each job with a fresh one, seeded with the plan's
/// failures.
#[derive(Debug, Default)]
pub struct Progress {
    /// Items processed, failures included.
    pub done: AtomicUsize,
    /// Items that succeeded.
    pub succeeded: AtomicUsize,
    /// The plan's failures, then the items that failed so far.
    pub failures: Mutex<Vec<Failure>>,
}

impl Progress {
    /// Counters for a job whose plan already failed on `planned`.
    #[must_use]
    pub fn new(planned: Vec<Failure>) -> Self {
        Self {
            failures: Mutex::new(planned),
            ..Self::default()
        }
    }

    /// What the job got done so far; takes the failures.
    pub fn outcome(&self) -> Outcome {
        Outcome {
            done: self.succeeded.load(Ordering::SeqCst),
            cancelled: false,
            failures: std::mem::take(
                &mut *self.failures.lock().unwrap_or_else(PoisonError::into_inner),
            ),
        }
    }
}

/// Runs a plan, `OP_CONCURRENCY` (4) items at a time, continuing past failures.
/// Transfers read through `src` and write through `dst`, deletes go through
/// `src`.
///
/// Selected objects of a bucket store are deleted in batches instead: the
/// progress then advances in bursts, and a cancelled job can leave a batch
/// partly applied.
///
/// `notify(processed, total, current)` is called after each item, where
/// `current` is the item's name as listed, not yet escaped for display. The
/// returned `done` counts the items that succeeded; the failures are those
/// `progress` was seeded with (the plan's), then the run's.
pub async fn execute<C: Codec>(
    src: &Client<C>,
    dst: &Client<C>,
    plan: Plan,
    on_existing: OnExisting,
    progress: &Progress,
    notify: &(dyn Fn(usize, usize, &str) + Send + Sync),
) -> Outcome {
    let Plan {
        kind, mut items, ..
    } = plan;
    if on_existing == OnExisting::Skip {
        items.retain(|item| item.exists() != Some(true));
    }
    let total = items.len();
    // Selected objects on a bucket store go to the store's batched delete. They
    // are taken out of the plan in place, so no second copy of it is built.
    let (urls, rels): (Vec<String>, Vec<String>) = items
        .extract_if(
            ..,
            |item| matches!(item, Item::DeleteObject { url, .. } if bulk_deletable(url)),
        )
        .filter_map(Item::into_delete_object)
        .unzip();
    let src = Arc::new(Client::clone(src));
    let dst = Arc::new(Client::clone(dst));
    let each = futures::stream::iter(items)
        .map(|item| {
            let failed_rel = match &item {
                Item::Transfer { rel, .. }
                | Item::RenameLink { rel, .. }
                | Item::DeleteObject { rel, .. }
                | Item::DeletePrefix { rel, .. } => rel.clone(),
            };
            let (src, dst) = (Arc::clone(&src), Arc::clone(&dst));
            AbortOnDropHandle::new(tokio::spawn(
                async move { run((&src, &dst), kind, item).await },
            ))
            .map(move |joined| {
                joined.unwrap_or_else(|_| {
                    (
                        failed_rel,
                        Err(RunError::Failed(crate::Error::Generic(
                            "internal error: an object task failed".into(),
                        ))),
                    )
                })
            })
        })
        .buffer_unordered(OP_CONCURRENCY)
        .for_each(|(rel, result)| async move {
            record(progress, notify, total, &rel, result);
        });
    let batched = async {
        if !urls.is_empty() {
            src.delete_many(&urls, |index, result| {
                let result = result.map_err(RunError::Failed);
                record(progress, notify, total, &rels[index], result);
            })
            .await;
        }
    };
    batched.await;
    each.await;
    progress.outcome()
}

/// Counts one finished item and tells `notify`.
fn record(
    progress: &Progress,
    notify: &(dyn Fn(usize, usize, &str) + Send + Sync),
    total: usize,
    rel: &str,
    result: Result<(), RunError>,
) {
    match result {
        Ok(()) => {
            progress.succeeded.fetch_add(1, Ordering::SeqCst);
        }
        // A console folder marker: listed, but not a key.
        Err(RunError::Skipped) => {}
        Err(RunError::Failed(err)) => progress
            .failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Failure {
                name: display::text(rel),
                error: display::error(&err),
            }),
    }
    let processed = progress.done.fetch_add(1, Ordering::SeqCst) + 1;
    notify(processed, total, rel);
}

/// Whether a selected object is deleted with the store's batched delete. A
/// local file and an `http(s)://` URL (which needs a `WebDAV` check first) go
/// one by one. The URL comes from a [`Location`](super::super::location::Location), so its scheme is lowercase.
pub(super) fn bulk_deletable(url: &str) -> bool {
    url.split_once(':')
        .and_then(|(scheme, _)| Provider::of_scheme(scheme))
        != Some(Provider::Local)
}

/// How an item that did not succeed ended.
enum RunError {
    /// A zero-size listed entry that is not there: a console folder marker.
    Skipped,
    Failed(crate::Error),
}

/// Runs one item, returning its raw relative name and the result.
async fn run<C: Codec>(
    (src_client, dst_client): (&Client<C>, &Client<C>),
    kind: OpKind,
    item: Item,
) -> (String, Result<(), RunError>) {
    let (rel, result) = match item {
        Item::Transfer {
            src,
            dst,
            rel,
            size,
            ..
        } => {
            // A zero size may be a console folder marker: let the copy find out.
            let result = src_client
                .transfer(
                    dst_client,
                    &src,
                    &dst,
                    if kind == OpKind::Copy {
                        Transfer::Copy {
                            size: (size > 0).then_some(size),
                        }
                    } else {
                        Transfer::Move
                    },
                )
                .await;
            return (
                rel,
                result.map_err(|err| match err {
                    crate::Error::ObjectStore(object_store::Error::NotFound { .. })
                        if size == 0 =>
                    {
                        RunError::Skipped
                    }
                    err => RunError::Failed(err),
                }),
            );
        }
        Item::RenameLink { src, dst, rel, .. } => (rel, rename_link(&src, &dst).await),
        Item::DeleteObject { url, rel } => (rel, src_client.delete(&url).await),
        Item::DeletePrefix { url, rel } => (rel, src_client.delete_by_prefix(&url).await),
    };
    (rel, result.map_err(RunError::Failed))
}

/// Renames the symlink `src` to `dst` (both `file://` URLs) with `rename(2)`.
/// A different file system is a failure: the link is not copied.
async fn rename_link(src: &str, dst: &str) -> crate::Result<()> {
    let (src, dst) = (link_path(src)?, link_path(dst)?);
    tokio::fs::rename(&src, &dst).await.map_err(|err| {
        if err.kind() == std::io::ErrorKind::CrossesDevices {
            crate::Error::InvalidInput(format!("{LINK_SKIPPED} (other file system)"))
        } else {
            crate::Error::Io(err)
        }
    })
}

pub(super) fn link_path(url: &str) -> crate::Result<std::path::PathBuf> {
    let url = url::Url::parse(url)?;
    crate::backend::fs_path(&crate::url::object_path(&url)?)
}

/// Whether anything (a dangling link included) has the name `dst`. A
/// failed check counts as present, so the overwrite question is asked.
pub(super) async fn link_target_exists(dst: &str) -> bool {
    let Ok(path) = link_path(dst) else {
        return true;
    };
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => true,
        Err(e) => e.kind() != std::io::ErrorKind::NotFound,
    }
}
