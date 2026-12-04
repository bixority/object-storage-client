//! The browsing operations of the GUI: one directory page, batched deletes
//! and transfers between two clients.

use super::{Client, parse_checked, relative_str};
use crate::backend::{Backend, DirEntry};
use crate::codec::{Codec, Transfer, same_name};
use crate::error::{Error, Result};
use crate::url::Dots;
use futures::StreamExt;
use object_store::{ObjectStore, path::Path as ObjectPath};
use std::sync::Arc;

impl<C: Codec> Client<C> {
    /// Deletes the objects at `urls` through the store's batched
    /// `delete_stream` (1,000 keys per request on S3 and Azure), and calls
    /// `each(index, result)` once per URL as its outcome is known. A key that
    /// is already gone counts as deleted. A URL that does not resolve fails on
    /// its own. Unlike [`delete`](Self::delete) it does not look for a
    /// `WebDAV` collection, so callers keep `http(s)://` and `file://` URLs
    /// on `delete`.
    ///
    /// A failure the store does not tie to a key is given to the keys that
    /// got no result, in order, or to all of them when the counts differ.
    pub(crate) async fn delete_many(
        &self,
        urls: &[String],
        mut each: impl FnMut(usize, Result<()>),
    ) {
        type Group = (Arc<dyn Backend>, Vec<(usize, ObjectPath)>);
        let mut groups: Vec<Group> = Vec::new();
        for (index, url) in urls.iter().enumerate() {
            match self.resolve(url) {
                Err(e) => each(index, Err(e)),
                Ok(r) => match groups.iter_mut().find(|(b, _)| Arc::ptr_eq(b, &r.backend)) {
                    Some((_, targets)) => targets.push((index, r.loc.path)),
                    None => groups.push((r.backend, vec![(index, r.loc.path)])),
                },
            }
        }
        for (backend, targets) in groups {
            delete_batch(backend.store().as_ref(), targets, &mut each).await;
        }
    }

    /// One page of the immediate children of the directory `url`: folder names
    /// and objects, as single-segment names relative to it. `page_token` is a
    /// `next` from an earlier page; stores without paged listing return one
    /// complete page, and an empty one for a token. A missing directory is an
    /// empty page. The order is the store's. For `file://`, symlinks are not
    /// folders or objects: they are `Link` entries.
    ///
    /// A provider root (`s3://`, `gs://`, `az://` and the other bucket schemes
    /// with no bucket) lists the buckets or containers of the credentials as
    /// folders, sorted, in one page with no `next` (a token gives an empty
    /// page, and `max` is ignored). A folder name is the bucket name itself,
    /// not escaped: `<scheme>://<name>/` opens it. No other operation accepts
    /// a provider root.
    pub(crate) async fn list_dir(
        &self,
        url: &str,
        page_token: Option<String>,
        max: usize,
    ) -> Result<DirPage> {
        let loc = parse_checked(url, Dots::OffFile, false)?;
        if let Some(scheme) = crate::url::provider_root(&loc.url) {
            if page_token.is_some() {
                return Ok(DirPage::default());
            }
            let buckets = self.registry.list_buckets(scheme).await?;
            return Ok(DirPage {
                entries: buckets
                    .into_iter()
                    .map(|name| DirEntry::Folder { name })
                    .collect(),
                next: None,
            });
        }
        let r = self.resolve_url(loc)?;
        let path = r.loc.path;
        let listed = match r.backend.list_page(&path, max, page_token.clone()).await {
            Err(_) if self.registry.evict_for_learned_region(&r.loc.url) => {
                // S3 named the bucket's region: retry once with a backend that
                // signs for it. A second failure is reported as it is.
                let retry = self.registry.backend(&r.loc.url)?;
                retry.list_page(&path, max, page_token).await?
            }
            other => other?,
        };
        let mut entries =
            Vec::with_capacity(listed.prefixes.len() + listed.objects.len() + listed.links.len());
        entries.extend(
            listed
                .prefixes
                .iter()
                .filter_map(|p| relative_str(p, &path))
                .map(|name| DirEntry::Folder {
                    name: name.to_owned(),
                }),
        );
        entries.extend(listed.objects.into_iter().filter_map(|o| {
            relative_str(&o.location, &path).map(|name| DirEntry::Object {
                name: name.to_owned(),
                size: o.size,
                modified: o.modified,
                state: o.state,
                class: o.class,
            })
        }));
        entries.extend(listed.links.into_iter().map(|name| DirEntry::Link { name }));
        Ok(DirPage {
            entries,
            next: listed.next,
        })
    }

    /// Copies (or moves, as `how` says) `from_url` read through `self`
    /// to `to_url` written through `dst`. One registry behaves as
    /// [`copy`](Self::copy) / [`move_object`](Self::move_object);
    /// two registries never copy server-side, as their credentials differ.
    ///
    /// A move between two registries onto the same name is refused with
    /// [`Error::InvalidInput`] before any I/O, because both may reach one
    /// object and the source is kept. A copy onto the same name is allowed.
    pub(crate) async fn transfer(
        &self,
        dst: &Self,
        from_url: &str,
        to_url: &str,
        how: Transfer,
    ) -> Result<()> {
        let one = Arc::ptr_eq(&self.registry, &dst.registry);
        if one && matches!(how, Transfer::Move) {
            return self.move_object(from_url, to_url).await;
        }
        let (src, to) = if one {
            self.resolve_pair(from_url, to_url)?
        } else {
            (self.resolve(from_url)?, dst.resolve(to_url)?)
        };
        if matches!(how, Transfer::Copy { .. }) {
            return self.codec.copy(&src, &to, how).await;
        }
        if same_name(&src.loc, &to.loc) {
            return Err(Error::InvalidInput(
                "the two connections may reach the same object, so the move is refused \
                 and the source is kept"
                    .into(),
            ));
        }
        self.move_resolved(&src, &to).await
    }
}

/// One page of [`Client::list_dir`]: folders, then objects, then symlinks.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DirPage {
    pub(crate) entries: Vec<DirEntry>,
    /// The token for the next page; `None` on the last one.
    pub(crate) next: Option<String>,
}

/// An object row of a [`DirPage`], borrowed, for tests.
#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub struct ObjectRow<'a> {
    pub(crate) name: &'a str,
    pub(crate) size: u64,
    pub(crate) state: crate::backend::ObjectState,
    pub(crate) class: Option<&'a str>,
}

/// The rows of a page by kind, in page order, for tests.
#[cfg(test)]
impl DirPage {
    pub(crate) fn folders(&self) -> Vec<&str> {
        self.entries
            .iter()
            .filter_map(|e| match e {
                DirEntry::Folder { name } => Some(name.as_str()),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn objects(&self) -> Vec<ObjectRow<'_>> {
        self.entries
            .iter()
            .filter_map(|e| match e {
                DirEntry::Object {
                    name,
                    size,
                    state,
                    class,
                    ..
                } => Some(ObjectRow {
                    name,
                    size: *size,
                    state: *state,
                    class: class.as_deref(),
                }),
                _ => None,
            })
            .collect()
    }

    /// Only a Unix test makes links.
    #[cfg(unix)]
    pub(crate) fn links(&self) -> Vec<&str> {
        self.entries
            .iter()
            .filter_map(|e| match e {
                DirEntry::Link { name } => Some(name.as_str()),
                _ => None,
            })
            .collect()
    }
}

/// One `delete_stream` call for `targets` (URL index and key), reporting each
/// through `each`; see [`Client::delete_many`].
pub(super) async fn delete_batch(
    store: &dyn ObjectStore,
    targets: Vec<(usize, ObjectPath)>,
    each: &mut impl FnMut(usize, Result<()>),
) {
    // Each distinct key is cloned once into the request; `waiting` keeps the
    // position in the request and the URL indexes that named it.
    let mut request = Vec::new();
    let mut waiting: std::collections::HashMap<ObjectPath, (usize, Vec<usize>)> =
        std::collections::HashMap::new();
    for (index, path) in targets {
        match waiting.entry(path) {
            std::collections::hash_map::Entry::Occupied(mut e) => e.get_mut().1.push(index),
            std::collections::hash_map::Entry::Vacant(e) => {
                request.push(e.key().clone());
                e.insert((request.len() - 1, vec![index]));
            }
        }
    }
    let paths = futures::stream::iter(request.into_iter().map(Ok)).boxed();
    let mut stray = Vec::new();
    let mut deleted = store.delete_stream(paths);
    while let Some(result) = deleted.next().await {
        let path = match result {
            Ok(path) => path,
            // The error carries the raw key, which `parse` keeps as it is;
            // `from` would percent-encode `%`, `[`, `~` and the like.
            Err(object_store::Error::NotFound { path, source }) => match ObjectPath::parse(&path) {
                Ok(key) if waiting.contains_key(&key) => key,
                _ => {
                    stray.push(object_store::Error::NotFound { path, source });
                    continue;
                }
            },
            Err(e) => {
                stray.push(e);
                continue;
            }
        };
        for index in waiting.remove(&path).map_or_else(Vec::new, |(_, v)| v) {
            each(index, Ok(()));
        }
    }
    if waiting.is_empty() {
        return;
    }
    // The keys that got no result, in request order.
    let mut left: Vec<_> = waiting.into_values().collect();
    left.sort_unstable_by_key(|(position, _)| *position);
    let shared = stray.first().map_or_else(
        || "the store gave no result for the key".to_owned(),
        ToString::to_string,
    );
    let mut paired = (stray.len() == left.len()).then(|| stray.into_iter());
    for (_, indexes) in left {
        let mut own = paired.as_mut().and_then(Iterator::next);
        for index in indexes {
            let error = own.take().unwrap_or_else(|| object_store::Error::Generic {
                store: "delete_stream",
                source: shared.clone().into(),
            });
            each(index, Err(error.into()));
        }
    }
}
