//! Name-entry dialogs: rename and new folder.

use super::job::{WORKER_GONE, can_start, off_root, start};
use super::{Command, nav};
use crate::gui::location::Location;
use crate::gui::model::{AppState, Batch, Closing, Dialog, Entry, OpKind, Side};
use std::sync::Arc;

/// Opens the rename dialog for the single selected entry.
pub(super) fn start_rename(state: &mut AppState) -> Vec<Command> {
    if !can_start(state) {
        return Vec::new();
    }
    let side = state.active;
    // Whatever the selection, the status says why a provider root cannot rename.
    if !off_root(state, &[side]) {
        return Vec::new();
    }
    let panel = &state.panels[side.index()];
    // Exactly one selected key must be listed; the search stops at the second.
    let mut listed = panel
        .selection
        .iter()
        .filter(|key| panel.find(key).is_some());
    if let (Some((folder, from)), None) = (listed.next(), listed.next()) {
        let (folder, from) = (*folder, from.clone());
        state.dialog = Some(Dialog::Rename {
            side,
            folder,
            to: from.clone(),
            from,
            error: None,
        });
    }
    Vec::new()
}

/// Opens the new-folder dialog for the active panel.
pub(super) fn start_new_folder(state: &mut AppState) -> Vec<Command> {
    if !can_start(state) {
        return Vec::new();
    }
    let side = state.active;
    if off_root(state, &[side]) {
        state.dialog = Some(Dialog::NewFolder {
            side,
            name: String::new(),
            error: None,
        });
    }
    Vec::new()
}

/// Text typed into the open dialog.
pub(super) fn dialog_text(state: &mut AppState, text: String) -> Vec<Command> {
    if let Some(
        Dialog::Rename {
            to: field, error, ..
        }
        | Dialog::NewFolder {
            name: field, error, ..
        },
    ) = &mut state.dialog
    {
        *field = text;
        *error = None;
    }
    Vec::new()
}

/// Why `to` cannot replace `from`, if it cannot.
fn invalid_name(from: &str, to: &str) -> Option<&'static str> {
    if to.is_empty() {
        Some("Enter a name")
    } else if to == "." || to == ".." {
        Some("A name cannot be . or ..")
    } else if to.contains('/') || (cfg!(windows) && to.contains('\\')) {
        Some("A name cannot contain a path separator")
    } else if to == from {
        Some("Enter a different name")
    } else {
        None
    }
}

/// Shows `problem` in the open rename or new-folder dialog.
const fn dialog_error(state: &mut AppState, problem: &'static str) -> Vec<Command> {
    if let Some(Dialog::Rename { error, .. } | Dialog::NewFolder { error, .. }) = &mut state.dialog
    {
        *error = Some(problem);
    }
    Vec::new()
}

/// Whether the worker can take the work of the open dialog. Closes the dialog
/// and says so in the status when it is gone.
fn close_for_work(state: &mut AppState) -> bool {
    if !state.worker_alive {
        state.dialog = None;
        WORKER_GONE.clone_into(&mut state.status);
    }
    state.worker_alive
}

/// `Proceed` on the rename dialog: validates the name, then plans the rename.
pub(super) fn rename(state: &mut AppState) -> Vec<Command> {
    let Some(Dialog::Rename {
        side,
        folder,
        from,
        to,
        ..
    }) = &state.dialog
    else {
        return Vec::new();
    };
    let side = *side;
    let panel = &state.panels[side.index()];
    if let Some(problem) = invalid_name(from, to) {
        return dialog_error(state, problem);
    }
    let Some(at) = Entry::find(&panel.entries, *folder, from) else {
        return dialog_error(state, "The entry is no longer listed");
    };
    let entries = vec![panel.entries[at].clone()];
    let (conn, dir) = (Arc::clone(&panel.connection), panel.location.clone());
    if !close_for_work(state) {
        return Vec::new();
    }
    let Some(Dialog::Rename { to, .. }) = state.dialog.take() else {
        return Vec::new();
    };
    start(
        state,
        Arc::clone(&conn),
        conn,
        Batch {
            kind: OpKind::Rename,
            src_dir: dir.clone(),
            entries,
            dst_dir: dir,
            rename_to: Some(to),
        },
    )
}

/// The segments of a new-folder path: `/` separates them, and `\\` too on
/// Windows.
fn folder_segments(name: &str) -> Vec<&str> {
    if cfg!(windows) {
        name.split(['/', '\\']).collect()
    } else {
        name.split('/').collect()
    }
}

/// Why `name` cannot be created as a folder among `entries`, if it cannot.
fn invalid_folder(name: &str, entries: &[Entry]) -> Option<&'static str> {
    if name.is_empty() {
        return Some("Enter a name");
    }
    let segments = folder_segments(name);
    if segments.iter().any(|segment| segment.is_empty()) {
        return Some("A folder name cannot be empty");
    }
    if segments
        .iter()
        .any(|segment| matches!(*segment, "." | ".."))
    {
        return Some("A name cannot be . or ..");
    }
    let first = segments[0];
    // A folder sorts before a file of the same name: it is the one reported.
    if Entry::find(entries, true, first).is_some() {
        return (segments.len() == 1).then_some("A folder with that name already exists");
    }
    Entry::find(entries, false, first).map(|_| "A file with that name already exists")
}

/// `Proceed` on the new-folder dialog: validates the path, then creates the
/// folder. A local folder is made by the worker; an object store has no
/// folders, so the panel opens the virtual one.
pub(super) fn new_folder(state: &mut AppState) -> Vec<Command> {
    let Some(Dialog::NewFolder { side, name, .. }) = &state.dialog else {
        return Vec::new();
    };
    let side = *side;
    let panel = &state.panels[side.index()];
    if panel.stale() {
        // The rows still belong to the previous folder: no name can be checked.
        return dialog_error(state, "Wait for the folder to load");
    }
    if let Some(problem) = invalid_folder(name, &panel.entries) {
        return dialog_error(state, problem);
    }
    // Segments were checked: only a malformed bucket name fails.
    let Some(target) = folder_segments(name)
        .into_iter()
        .try_fold(panel.location.clone(), |dir, segment| {
            dir.child_dir(segment)
        })
    else {
        return Vec::new();
    };
    if !close_for_work(state) {
        return Vec::new();
    }
    state.dialog = None;
    if target.scheme() == "file" {
        "Creating folder…".clone_into(&mut state.status);
        return vec![Command::MakeFolder { side, dir: target }];
    }
    "Empty folder: it exists once something is copied into it".clone_into(&mut state.status);
    nav::go(state, side, target)
}

/// The worker made (or found) the local folder `dir`: open it.
pub(super) fn folder_made(
    state: &mut AppState,
    side: Side,
    dir: Location,
    result: Result<bool, String>,
) -> Vec<Command> {
    // Closing: the drain owns the status.
    if state.closing != Closing::Open {
        return Vec::new();
    }
    match result {
        Ok(true) => {
            "Folder created".clone_into(&mut state.status);
            let panel = &state.panels[side.index()];
            // The user may have moved or switched connection meanwhile.
            if panel.connection.provider.serves(dir.scheme()) && panel.location.contains(&dir) {
                return nav::go(state, side, dir);
            }
        }
        Ok(false) => "That folder already exists".clone_into(&mut state.status),
        Err(err) => state.status = format!("Cannot create folder: {err}"),
    }
    Vec::new()
}
