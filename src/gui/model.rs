//! State shared by the GUI.

use super::location::Location;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::backend::ObjectState;
use crate::gui::connection::Connection;

/// How the opened client encrypts, and where its keys came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Encryption {
    Off,
    File,
    Command,
}

/// The most bytes of any one string the GUI shows.
pub(crate) const DISPLAY_MAX: usize = 4_096;

/// Entries requested per listing page.
pub(crate) const PAGE_SIZE: usize = 1_000;
/// The most entries a panel keeps; more are cut and flagged as truncated.
pub(crate) const MAX_ENTRIES: usize = 50_000;
/// The most entries a pre-flight check examines.
pub(crate) const CHECK_LIMIT: usize = 1_000;
/// The most items a plan holds across all selected folders; a larger plan fails
/// as a whole before anything runs.
pub(crate) const MAX_PLAN_ITEMS: usize = 1_000_000;
/// Concurrent pre-flight checks.
pub(crate) const CHECK_CONCURRENCY: usize = 32;
/// Concurrent transfer operations.
pub(crate) const OP_CONCURRENCY: usize = 4;
/// How long closing waits for running work to drain.
pub(crate) const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// One of the two panels.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Side {
    Left,
    Right,
}

impl Side {
    /// The opposite panel.
    pub(crate) const fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }

    /// The position in `AppState::panels`.
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }
}

/// What identifies a row of a listing: whether it is a folder, and its raw
/// name. A folder and an object may share a name.
pub(crate) type EntryKey = (bool, String);

/// A listed row. Names are raw: views format them with `display::text`. The
/// enum is the one the backend's listing builds.
pub use crate::backend::DirEntry as Entry;

/// Why an object in `state` cannot be copied yet, or `None` when it is
/// online. `class` is the S3 storage class or Azure access tier; the Azure
/// tier names tell the two apart.
#[must_use]
pub fn unavailable_reason(state: ObjectState, class: Option<&str>) -> Option<String> {
    if state == ObjectState::Online {
        return None;
    }
    let azure = class.is_some_and(|c| {
        ["Hot", "Cool", "Cold", "Smart", "Archive"]
            .iter()
            .any(|tier| tier.eq_ignore_ascii_case(c))
    });
    // Online objects are the common case: nothing is formatted for them.
    let (what, then) = match (state, azure) {
        (ObjectState::Online, _) => return None, // handled above
        (ObjectState::Archived, false) => ("Archived", "restore it before copying"),
        (ObjectState::Archived, true) => ("Archived", "rehydrate it before copying"),
        (ObjectState::Restoring, false) => {
            ("Restore in progress", "it can be copied once it finishes")
        }
        (ObjectState::Restoring, true) => (
            "Rehydration in progress",
            "it can be copied once it finishes",
        ),
    };
    let tier = if azure { " tier" } else { "" };
    Some(class.map_or_else(
        || format!("{what}: {then}"),
        |c| format!("{what} ({c}{tier}): {then}"),
    ))
}

impl Entry {
    /// The raw listed name.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Folder { name } | Self::Object { name, .. } | Self::Link { name } => name,
        }
    }

    /// Whether this is a folder.
    #[must_use]
    pub const fn is_folder(&self) -> bool {
        matches!(self, Self::Folder { .. })
    }

    /// The sort key of the listing order: folders first, then by name.
    pub(crate) fn order(&self) -> (bool, &str) {
        (!self.is_folder(), self.name())
    }

    /// Listing order: folders first, then by name.
    pub(crate) fn listing_order(a: &Self, b: &Self) -> std::cmp::Ordering {
        a.order().cmp(&b.order())
    }

    /// The index of the row `(folder, name)` in `entries`, which are in
    /// listing order.
    pub(crate) fn find(entries: &[Self], folder: bool, name: &str) -> Option<usize> {
        entries
            .binary_search_by(|entry| entry.order().cmp(&(!folder, name)))
            .ok()
    }

    /// The key that identifies this row in a selection.
    pub(crate) fn key(&self) -> EntryKey {
        (self.is_folder(), self.name().to_owned())
    }
}

/// One page of a listing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub next: Option<String>,
}

/// Everything one panel shows.
pub(crate) struct PanelState {
    /// The connection whose client lists and changes `location`.
    pub(crate) connection: Arc<Connection>,
    pub(crate) location: Location,
    pub(crate) address_text: String,
    pub(crate) address_error: Option<String>,
    pub(crate) entries: Vec<Entry>,
    pub(crate) next: Option<String>,
    pub(crate) truncated: bool,
    pub(crate) loading: bool,
    pub(crate) error: Option<String>,
    pub(crate) selection: BTreeSet<EntryKey>,
    /// The fixed end of a range selection.
    pub(crate) anchor: Option<EntryKey>,
    /// The row keyboard motion moves from and Enter opens.
    pub(crate) cursor: Option<EntryKey>,
    /// How often keyboard motion moved the cursor; the view scrolls to the
    /// cursor when this changes.
    pub(crate) cursor_moves: u64,
    pub(crate) seq: u64,
}

impl PanelState {
    /// A panel at `location` of `connection`, waiting for its first page
    /// (listing `seq` 1).
    pub(crate) fn new(connection: Arc<Connection>, location: Location) -> Self {
        Self {
            connection,
            address_text: location.display(),
            location,
            address_error: None,
            entries: Vec::new(),
            next: None,
            truncated: false,
            loading: true,
            error: None,
            selection: BTreeSet::new(),
            anchor: None,
            cursor: None,
            cursor_moves: 0,
            seq: 1,
        }
    }

    /// Whether the rows belong to the previous folder: the first page of a
    /// navigation is still loading. Such rows are inert, since a name would
    /// resolve against the new location. (`Load more` keeps `next`, so a
    /// loading panel without one is waiting for its first page.)
    pub(crate) const fn stale(&self) -> bool {
        self.loading && self.next.is_none()
    }

    /// The index of the row `key` identifies, if it is listed.
    pub(crate) fn find(&self, key: &EntryKey) -> Option<usize> {
        Entry::find(&self.entries, key.0, &key.1)
    }
}

/// Whether the window is open, draining work to close, or ready to close.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Closing {
    Open,
    Draining,
    Done,
}

/// Identifies one job, so late events from an older job are dropped.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct JobId(pub u64);

/// What a job does to its entries.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OpKind {
    Copy,
    Move,
    Rename,
    Delete,
}

impl OpKind {
    /// The verb, capitalised: "Copy".
    pub(crate) const fn verb(self) -> &'static str {
        match self {
            Self::Copy => "Copy",
            Self::Move => "Move",
            Self::Rename => "Rename",
            Self::Delete => "Delete",
        }
    }

    /// The present participle: "copying".
    pub(crate) const fn doing(self) -> &'static str {
        match self {
            Self::Copy => "copying",
            Self::Move => "moving",
            Self::Rename => "renaming",
            Self::Delete => "deleting",
        }
    }

    /// The present participle, capitalised: "Copying".
    pub(crate) const fn doing_title(self) -> &'static str {
        match self {
            Self::Copy => "Copying",
            Self::Move => "Moving",
            Self::Rename => "Renaming",
            Self::Delete => "Deleting",
        }
    }

    /// The past participle: "copied".
    pub(crate) const fn done(self) -> &'static str {
        match self {
            Self::Copy => "copied",
            Self::Move => "moved",
            Self::Rename => "renamed",
            Self::Delete => "deleted",
        }
    }
}

/// The entries one operation starts from, as the worker plans them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    pub kind: OpKind,
    pub src_dir: Location,
    /// The selected entries of the active panel, in display order.
    pub entries: Vec<Entry>,
    /// The destination folder; for `Delete`, equal to `src_dir`.
    pub dst_dir: Location,
    /// The new name of the single entry of a `Rename`.
    pub rename_to: Option<String>,
}

/// One unit of planned work. URLs are raw; `rel` is the raw relative name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    Transfer {
        src: String,
        dst: String,
        rel: String,
        /// The size the listing gave, 0 for a console folder marker.
        size: u64,
        /// Whether the destination exists; `None` when it was not checked.
        exists: Option<bool>,
    },
    /// Renames a symlink with `rename(2)`, without reading what it points to.
    RenameLink {
        src: String,
        dst: String,
        rel: String,
        /// Whether the destination exists; `None` when it was not checked.
        exists: Option<bool>,
    },
    DeleteObject {
        url: String,
        rel: String,
    },
    DeletePrefix {
        url: String,
        rel: String,
    },
}

impl Item {
    /// Whether the destination is known to exist, for the items that have one
    /// checked; `None` for a delete or an unchecked destination.
    #[must_use]
    pub(crate) const fn exists(&self) -> Option<bool> {
        match self {
            Self::Transfer { exists, .. } | Self::RenameLink { exists, .. } => *exists,
            Self::DeleteObject { .. } | Self::DeletePrefix { .. } => None,
        }
    }

    /// The check result slot of a transfer or a symlink rename.
    pub(crate) const fn exists_mut(&mut self) -> Option<&mut Option<bool>> {
        match self {
            Self::Transfer { exists, .. } | Self::RenameLink { exists, .. } => Some(exists),
            Self::DeleteObject { .. } | Self::DeletePrefix { .. } => None,
        }
    }

    /// The item's name as listed.
    pub(crate) const fn rel_mut(&mut self) -> &mut String {
        match self {
            Self::Transfer { rel, .. }
            | Self::RenameLink { rel, .. }
            | Self::DeleteObject { rel, .. }
            | Self::DeletePrefix { rel, .. } => rel,
        }
    }

    /// The URL and relative name of a selected object delete.
    #[must_use]
    pub(crate) fn into_delete_object(self) -> Option<(String, String)> {
        match self {
            Self::DeleteObject { url, rel } => Some((url, rel)),
            Self::Transfer { .. } | Self::RenameLink { .. } | Self::DeletePrefix { .. } => None,
        }
    }
}

/// One entry that failed. Both strings are already display text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub name: String,
    pub error: String,
}

impl Failure {
    /// A failure of the job as a whole, not of one entry.
    #[must_use]
    pub fn job(error: String) -> Self {
        Self {
            name: "(job)".to_owned(),
            error,
        }
    }
}

/// The worker's plan for a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    pub kind: OpKind,
    pub items: Vec<Item>,
    /// Whether every destination was checked for an existing object.
    pub checked: bool,
    pub failures: Vec<Failure>,
}

impl Plan {
    /// A plan that failed as a whole: no items, one failure. `name` and
    /// `error` are display text.
    #[must_use]
    pub fn failed(kind: OpKind, name: String, error: String) -> Self {
        Self {
            kind,
            items: Vec::new(),
            checked: true,
            failures: vec![Failure { name, error }],
        }
    }

    /// How many destinations are known to exist already.
    #[must_use]
    pub fn existing(&self) -> usize {
        self.items
            .iter()
            .filter(|item| item.exists() == Some(true))
            .count()
    }
}

/// What to do with a destination that exists already.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OnExisting {
    Overwrite,
    Skip,
}

/// How a job ended.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub done: usize,
    pub cancelled: bool,
    pub failures: Vec<Failure>,
}

/// Where a job is in its life.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JobPhase {
    Planning,
    Confirming(Plan),
    Running,
}

/// The one operation that may run at a time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Job {
    pub(crate) id: JobId,
    pub(crate) kind: OpKind,
    pub(crate) phase: JobPhase,
    pub(crate) done: usize,
    pub(crate) total: usize,
    /// Display text of the item last reported.
    pub(crate) current: String,
    pub(crate) src_conn: Arc<Connection>,
    /// The folder the batch's entries are in.
    pub(crate) src_dir: Location,
    pub(crate) dst_conn: Arc<Connection>,
    /// The batch's destination folder, for the confirmation dialogs.
    pub(crate) dst_dir: Location,
    /// Cancel was pressed; a plan that arrives later is dropped.
    pub(crate) cancelled: bool,
}

/// A modal question or report. Every string is display text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Dialog {
    /// `from` and `to` are raw names; the view escapes them. `folder` and
    /// `from` identify the entry renamed.
    Rename {
        side: Side,
        folder: bool,
        from: String,
        to: String,
        error: Option<&'static str>,
    },
    /// `name` is the raw path typed: it may hold separators, to create a
    /// nested folder in `side`'s panel.
    NewFolder {
        side: Side,
        name: String,
        error: Option<&'static str>,
    },
    Overwrite {
        kind: OpKind,
        existing: usize,
        total: usize,
        dst: String,
    },
    Unchecked {
        kind: OpKind,
        total: usize,
        dst: String,
    },
    ConfirmMove {
        total: usize,
        dst: String,
    },
    ConfirmDelete {
        count: usize,
        folders: usize,
    },
    Failures {
        kind: OpKind,
        outcome: Outcome,
    },
    /// An SSO login in progress for the connection `conn_id` (shown as
    /// `label`). `code` is the user code and the page to approve it on, once
    /// the worker has them.
    Login {
        conn_id: String,
        label: String,
        code: Option<(String, String)>,
        error: Option<String>,
    },
    Quit,
}

/// The whole GUI state.
pub(crate) struct AppState {
    pub(crate) panels: [PanelState; 2],
    /// The connections to choose from; the first is always Local.
    pub(crate) connections: Vec<Arc<Connection>>,
    /// What the last scan could not use.
    pub(crate) notes: Vec<String>,
    /// Whether a scan is still running.
    pub(crate) discovering: bool,
    pub(crate) active: Side,
    pub(crate) status: String,
    pub(crate) encryption: Encryption,
    pub(crate) closing: Closing,
    pub(crate) next_job: u64,
    pub(crate) worker_alive: bool,
    pub(crate) job: Option<Job>,
    pub(crate) dialog: Option<Dialog>,
    /// A report that arrived while `Dialog::Quit` was open, shown if the user
    /// keeps the window open.
    pub(crate) deferred: Option<Dialog>,
}

#[cfg(test)]
mod reason_tests {
    use super::*;

    #[test]
    fn unavailable_reason_names_the_class_and_the_provider_verb() {
        let reason = |state, class| unavailable_reason(state, Some(class));
        assert_eq!(reason(ObjectState::Online, "STANDARD"), None);
        assert_eq!(
            reason(ObjectState::Archived, "GLACIER").as_deref(),
            Some("Archived (GLACIER): restore it before copying")
        );
        assert_eq!(
            reason(ObjectState::Archived, "Archive").as_deref(),
            Some("Archived (Archive tier): rehydrate it before copying")
        );
        assert_eq!(
            reason(ObjectState::Restoring, "DEEP_ARCHIVE").as_deref(),
            Some("Restore in progress (DEEP_ARCHIVE): it can be copied once it finishes")
        );
        assert_eq!(
            reason(ObjectState::Restoring, "Archive").as_deref(),
            Some("Rehydration in progress (Archive tier): it can be copied once it finishes")
        );
        assert_eq!(
            unavailable_reason(ObjectState::Archived, None).as_deref(),
            Some("Archived: restore it before copying")
        );
    }
}

#[cfg(test)]
mod find_tests {
    use super::*;

    #[test]
    fn find_locates_rows_by_kind_and_name() {
        let object = |name: &str| Entry::Object {
            name: name.to_owned(),
            size: 0,
            modified: chrono::DateTime::UNIX_EPOCH,
            state: ObjectState::Online,
            class: None,
        };
        let folder = |name: &str| Entry::Folder {
            name: name.to_owned(),
        };
        let mut rows = vec![object("b"), folder("b"), object("a"), folder("c")];
        rows.sort_by(Entry::listing_order);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(Entry::find(&rows, row.is_folder(), row.name()), Some(i));
        }
        assert_eq!(Entry::find(&rows, false, "c"), None);
        assert_eq!(Entry::find(&rows, true, "a"), None);
        assert_eq!(Entry::find(&[], true, "a"), None);
    }
}
