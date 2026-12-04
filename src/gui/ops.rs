//! The worker's operations over the client: list a page, plan a batch and
//! execute the plan. Generic over the codec, so plain and encrypting clients
//! both work.

use super::connection::Provider;
use super::display;
use super::location::Location;
use super::model::{
    Batch, CHECK_CONCURRENCY, CHECK_LIMIT, Entry, Failure, Item, MAX_ENTRIES, OP_CONCURRENCY,
    OnExisting, OpKind, Outcome, Page, Plan, unavailable_reason,
};
use crate::codec::Transfer;
use crate::{Client, Codec};
use futures::stream::{FuturesOrdered, FuturesUnordered};
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

#[cfg(test)]
mod tests;

/// One page of the folder `dir`, `max` entries at most (the worker passes
/// `PAGE_SIZE`, 1,000).
///
/// # Errors
/// Returns display text when the listing fails.
pub async fn list_page<C: Codec>(
    client: &Client<C>,
    dir: &Location,
    token: Option<String>,
    max: usize,
) -> Result<Page, String> {
    let page = client
        .list_dir(dir.as_str(), token, max)
        .await
        .map_err(|err| display::text(&err.to_string()))?;
    let mut entries = page.entries;
    // A store without paged listing sends a whole directory as one page.
    // Sort and cap it here so the UI thread's reducer finds it ordered, and
    // keep one entry past the cap, which is how it sees the listing is cut.
    if page.next.is_none() && entries.len() > MAX_ENTRIES {
        cap_listing(&mut entries);
    }
    Ok(Page {
        entries,
        next: page.next,
    })
}

/// Keeps the first `MAX_ENTRIES + 1` entries of `entries` in listing order,
/// sorted, and gives the rest of the buffer back. Selecting them first avoids
/// sorting a directory of a million entries to keep fifty thousand. Names are
/// unique within a directory, so the result equals a full sort and cut.
/// `entries` must hold more than `MAX_ENTRIES` entries.
fn cap_listing(entries: &mut Vec<Entry>) {
    entries.select_nth_unstable_by(MAX_ENTRIES, Entry::listing_order);
    entries.truncate(MAX_ENTRIES + 1);
    entries.shrink_to_fit();
    entries.sort_unstable_by(Entry::listing_order);
}

/// Expands a batch into items: folders become their objects (or one prefix
/// delete), and transfer destinations are checked for existing objects when
/// there are at most `CHECK_LIMIT` (1,000) items.
///
/// A plan of more than `max_items` items fails as a whole; the worker passes
/// `MAX_PLAN_ITEMS` (1,000,000).
///
/// Source folders are listed through `src` and destinations checked through
/// `dst`; pass the same client twice when both folders are on one connection.
pub async fn plan<C: Codec>(
    src: &Client<C>,
    dst: &Client<C>,
    batch: Batch,
    max_items: usize,
) -> Plan {
    let Batch {
        kind,
        src_dir,
        entries,
        dst_dir,
        rename_to,
        ..
    } = batch;
    let mut items = Vec::new();
    let mut failures = Vec::new();
    // Folders are listed several at a time; the results come back in order.
    // One budget bounds what all the listings in flight hold together.
    let dirs = (&src_dir, &dst_dir);
    let rename_to = rename_to.as_deref();
    let budget = AtomicUsize::new(max_items);
    // At most `CHECK_CONCURRENCY` listings exist at a time: one is created as
    // another finishes, not one per selected entry up front. A closure over
    // the entries would make this future fail to prove `Send`, so the window
    // is kept by hand.
    let mut pending = FuturesOrdered::new();
    let mut rest = entries.iter();
    loop {
        while pending.len() < CHECK_CONCURRENCY
            && let Some(entry) = rest.next()
        {
            pending.push_back(
                entry_items(src, kind, dirs, entry, rename_to, &budget)
                    .map(move |result| (entry, result)),
            );
        }
        let Some((entry, (nested, result))) = pending.next().await else {
            break;
        };
        failures.extend(nested);
        let result = result.and_then(|planned| {
            if items.len() + planned.len() > max_items {
                Err(PlanError::TooMany)
            } else {
                Ok(planned)
            }
        });
        match result {
            Ok(planned) => items.extend(planned),
            Err(PlanError::Entry(error)) => failures.push(Failure {
                name: display::text(entry.name()),
                error,
            }),
            // Running part of a move would leave the source half moved. The
            // folders are listed at once from one budget, so which of them ran
            // out is not meaningful: the failure names the source folder.
            Err(PlanError::TooMany) => {
                return Plan {
                    kind,
                    items: Vec::new(),
                    checked: true,
                    failures: vec![Failure {
                        name: display::text(&src_dir.display()),
                        error: format!("more than {max_items} objects; select a deeper folder"),
                    }],
                };
            }
        }
    }
    let checked = kind == OpKind::Delete || items.len() <= CHECK_LIMIT;
    if kind != OpKind::Delete && checked {
        check_existing(dst, &mut items).await;
    }
    Plan {
        kind,
        items,
        checked,
        failures,
    }
}

/// The items of one selected `entry`, with the failures of objects below a
/// folder whose names are invalid. Each object listed below a folder takes
/// one from `budget`, shared by every listing of the plan.
async fn entry_items<C: Codec>(
    client: &Client<C>,
    kind: OpKind,
    (src_dir, dst_dir): (&Location, &Location),
    entry: &Entry,
    rename_to: Option<&str>,
    budget: &AtomicUsize,
) -> (Vec<Failure>, Result<Vec<Item>, PlanError>) {
    let name = entry.name();
    let target = rename_to.unwrap_or(name);
    let mut failures = Vec::new();
    let result = if kind == OpKind::Delete {
        delete_item(src_dir, entry)
            .map(|item| vec![item])
            .map_err(PlanError::Entry)
    } else if entry.is_folder() {
        let dirs = (src_dir, dst_dir);
        expand_folder(client, dirs, (name, target), budget, &mut failures).await
    } else if let Some(reason) = offline_reason(entry) {
        Err(PlanError::Entry(reason))
    } else if matches!(entry, Entry::Link { .. }) {
        link_items(kind, src_dir, dst_dir, (name, target)).map_err(PlanError::Entry)
    } else {
        src_dir
            .child_object(name)
            .zip(dst_dir.child_object(target))
            .map(|(src, dst)| {
                vec![Item::Transfer {
                    src,
                    dst,
                    rel: name.to_owned(),
                    size: entry_size(entry),
                    exists: None,
                }]
            })
            .ok_or_else(|| PlanError::Entry(INVALID_NAME.to_owned()))
    };
    (failures, result)
}

/// Why the selected object `entry` cannot be copied, moved or renamed: it is
/// archived or being restored. Objects found inside folders carry no state.
fn offline_reason(entry: &Entry) -> Option<String> {
    match entry {
        Entry::Object { state, class, .. } => unavailable_reason(*state, class.as_deref()),
        _ => None,
    }
}

/// The error of a symlink that is not copied or moved.
const LINK_SKIPPED: &str = "symbolic link skipped";

/// The items for the selected symlink `name` of `src_dir`, acted on as the
/// link itself. A rename moves the link in its folder. A move to another
/// `file://` folder renames the link. A copy, or a move to any other store,
/// is a failure: the link is never read through.
fn link_items(
    kind: OpKind,
    src_dir: &Location,
    dst_dir: &Location,
    (name, target): (&str, &str),
) -> Result<Vec<Item>, String> {
    let (Some(src), Some(dst)) = (src_dir.child_object(name), dst_dir.child_object(target)) else {
        return Err(INVALID_NAME.to_owned());
    };
    let rel = name.to_owned();
    match kind {
        // `rename(2)` on the link itself: never through the object
        // operations, which read what the link points at.
        OpKind::Rename | OpKind::Move if is_file_dir(src_dir) && is_file_dir(dst_dir) => {
            Ok(vec![Item::RenameLink {
                src,
                dst,
                rel,
                exists: None,
            }])
        }
        OpKind::Copy | OpKind::Move | OpKind::Rename | OpKind::Delete => {
            Err(LINK_SKIPPED.to_owned())
        }
    }
}

/// Creates the folder `url` (a `file://` URL) and its missing parents.
/// Returns `false` without touching anything when it already exists.
///
/// # Errors
/// Returns display text when the URL is not a local path or the I/O fails.
pub async fn make_folder(url: &str) -> Result<bool, String> {
    let path = link_path(url).map_err(|err| display::text(&err.to_string()))?;
    let io = |err: std::io::Error| display::text(&err.to_string());
    if tokio::fs::try_exists(&path).await.map_err(io)? {
        if tokio::fs::metadata(&path).await.map_err(io)?.is_dir() {
            return Ok(false);
        }
        return Err("a file with that name already exists".to_owned());
    }
    tokio::fs::create_dir_all(&path).await.map_err(io)?;
    Ok(true)
}

fn is_file_dir(dir: &Location) -> bool {
    dir.scheme() == "file"
}

/// The error of an entry whose name is empty, `.` or `..`, or has such a segment.
const INVALID_NAME: &str = "invalid name";

/// The delete item for `entry` in `dir`, or the error for an invalid name.
fn delete_item(dir: &Location, entry: &Entry) -> Result<Item, String> {
    let name = entry.name();
    let item = if entry.is_folder() {
        dir.child_dir(name).map(|url| Item::DeletePrefix {
            url: url.as_str().to_owned(),
            rel: name.to_owned(),
        })
    } else {
        dir.child_object(name).map(|url| Item::DeleteObject {
            url,
            rel: name.to_owned(),
        })
    };
    item.ok_or_else(|| INVALID_NAME.to_owned())
}

/// Why part of a plan failed.
enum PlanError {
    /// This entry fails; the rest of the plan goes on.
    Entry(String),
    /// The plan is over the item cap: it fails as a whole.
    TooMany,
}

/// The listed size of `entry`, 0 for anything but an object.
const fn entry_size(entry: &Entry) -> u64 {
    match entry {
        Entry::Object { size, .. } => *size,
        _ => 0,
    }
}

/// The transfers of every object below the folder `name` of `src_dir`, into
/// the folder `target` of `dst_dir`, each taking one from `budget`. Fails as
/// a whole on a listing error or an invalid folder name; an object with an
/// invalid name is added to `failures`. The listing is read as a stream and
/// stops when the budget runs out.
async fn expand_folder<C: Codec>(
    client: &Client<C>,
    (src_dir, dst_dir): (&Location, &Location),
    (name, target): (&str, &str),
    budget: &AtomicUsize,
    failures: &mut Vec<Failure>,
) -> Result<Vec<Item>, PlanError> {
    let (Some(src), Some(dst)) = (src_dir.child_dir(name), dst_dir.child_dir(target)) else {
        return Err(PlanError::Entry(INVALID_NAME.to_owned()));
    };
    let text = |err: crate::Error| PlanError::Entry(display::text(&err.to_string()));
    let mut listing = client.list_meta_stream(src.as_str()).map_err(text)?;
    let mut items = Vec::new();
    while let Some((rel, size)) = listing.try_next().await.map_err(text)? {
        if budget
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .is_err()
        {
            return Err(PlanError::TooMany);
        }
        let full = format!("{name}/{rel}");
        if Location::valid_rel(&rel) {
            items.push(Item::Transfer {
                src: src.child_object_unchecked(&rel),
                dst: dst.child_object_unchecked(&rel),
                rel: full,
                size,
                exists: None,
            });
        } else {
            failures.push(Failure {
                name: display::text(&full),
                error: INVALID_NAME.to_owned(),
            });
        }
    }
    Ok(items)
}

/// Sets `exists` on every transfer item. A failed check counts as existing,
/// so the overwrite question asks about it.
async fn check_existing<C: Codec>(client: &Client<C>, items: &mut [Item]) {
    // The destinations are borrowed, not copied: the checks end before `items`
    // changes. They run `CHECK_CONCURRENCY` at a time, kept by hand because a
    // closure over the items would make this future fail to prove `Send`.
    let mut found: Vec<(usize, bool)> = Vec::with_capacity(items.len().min(CHECK_LIMIT));
    {
        let mut pending = FuturesUnordered::new();
        for (index, item) in items.iter().enumerate() {
            let (dst, link) = match item {
                Item::Transfer { dst, .. } => (dst.as_str(), false),
                Item::RenameLink { dst, .. } => (dst.as_str(), true),
                Item::DeleteObject { .. } | Item::DeletePrefix { .. } => continue,
            };
            if pending.len() == CHECK_CONCURRENCY {
                found.extend(pending.next().await);
            }
            pending.push(destination_exists(client, index, dst, link));
        }
        while let Some(checked) = pending.next().await {
            found.push(checked);
        }
    }
    for (index, present) in found {
        if let Some(exists) = items.get_mut(index).and_then(Item::exists_mut) {
            *exists = Some(present);
        }
    }
}

/// Whether the destination `dst` exists, with the `index` of its item. A
/// failed check counts as existing.
async fn destination_exists<C: Codec>(
    client: &Client<C>,
    index: usize,
    dst: &str,
    link: bool,
) -> (usize, bool) {
    let present = if link {
        // `rename(2)` replaces whatever is there, a link included:
        // look at the name itself, not what a link there points at.
        link_target_exists(dst).await
    } else {
        client.exists(dst).await.unwrap_or(true)
    };
    (index, present)
}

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
    let each =
        futures::stream::iter(items).for_each_concurrent(OP_CONCURRENCY, |item| async move {
            let (rel, result) = run((src, dst), kind, item).await;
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
                error: display::text(&err.to_string()),
            }),
    }
    let processed = progress.done.fetch_add(1, Ordering::SeqCst) + 1;
    notify(processed, total, rel);
}

/// Whether a selected object is deleted with the store's batched delete. A
/// local file and an `http(s)://` URL (which needs a `WebDAV` check first) go
/// one by one. The URL comes from a [`Location`], so its scheme is lowercase.
fn bulk_deletable(url: &str) -> bool {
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

fn link_path(url: &str) -> crate::Result<std::path::PathBuf> {
    let url = url::Url::parse(url)?;
    crate::backend::fs_path(&crate::registry::object_path(&url)?)
}

/// Whether anything (a dangling link included) has the name `dst`. A
/// failed check counts as present, so the overwrite question is asked.
async fn link_target_exists(dst: &str) -> bool {
    let Ok(path) = link_path(dst) else {
        return true;
    };
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => true,
        Err(e) => e.kind() != std::io::ErrorKind::NotFound,
    }
}
