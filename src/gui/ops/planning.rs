use super::super::display;
use super::super::location::Location;
use super::super::model::{
    Batch, CHECK_CONCURRENCY, CHECK_LIMIT, Entry, Failure, Item, OpKind, Plan, unavailable_reason,
};
use super::execute::{link_path, link_target_exists};
use crate::{Client, Codec};
use futures::stream::{FuturesOrdered, FuturesUnordered};
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _};
use std::sync::atomic::{AtomicUsize, Ordering};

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
            // The first list is kept, not copied: often it is the whole plan.
            Ok(mut planned) if items.is_empty() => {
                planned.shrink_to_fit();
                items = planned;
            }
            Ok(planned) => items.extend(planned),
            Err(PlanError::Entry(error)) => failures.push(Failure {
                name: display::text(entry.name()),
                error,
            }),
            // Running part of a move would leave the source half moved. The
            // folders are listed at once from one budget, so which of them ran
            // out is not meaningful: the failure names the source folder.
            Err(PlanError::TooMany) => {
                return Plan::failed(
                    kind,
                    src_dir.display(),
                    format!("more than {max_items} objects; select a deeper folder"),
                );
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
pub(super) const LINK_SKIPPED: &str = "symbolic link skipped";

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
    let path = link_path(url).map_err(|err| display::error(&err))?;
    let io = |err: std::io::Error| display::error(&err);
    // One stat: a missing path (a dangling link included) is made.
    match tokio::fs::metadata(&path).await {
        Ok(meta) if meta.is_dir() => Ok(false),
        Ok(_) => Err("a file with that name already exists".to_owned()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            tokio::fs::create_dir_all(&path).await.map_err(io)?;
            Ok(true)
        }
        Err(err) => Err(io(err)),
    }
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
    let text = |err: crate::Error| PlanError::Entry(display::error(&err));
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
