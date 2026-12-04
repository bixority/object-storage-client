//! Job and dialog rules: starting operations, planning, confirming, progress.

use super::{Answer, Command, nav};
use crate::gui::connection::Connection;
use crate::gui::location::Location;
use crate::gui::model::{
    AppState, Batch, Closing, Dialog, Entry, Item, Job, JobId, JobPhase, OnExisting, OpKind,
    Outcome, Plan, Side,
};
use std::mem;
use std::sync::Arc;

/// The status shown once the worker has stopped.
pub(super) const WORKER_GONE: &str = "The background worker stopped; restart to continue";

/// The selected entries of `side`, in display order.
fn selected(state: &AppState, side: Side) -> Vec<Entry> {
    let panel = &state.panels[side.index()];
    // Looks up each selected key, rather than keying every listed row.
    let mut at: Vec<usize> = panel
        .selection
        .iter()
        .filter_map(|key| panel.find(key))
        .collect();
    at.sort_unstable();
    at.iter().map(|&i| panel.entries[i].clone()).collect()
}

/// Whether a new operation may start. Says so in the status when the worker is gone.
fn can_start(state: &mut AppState) -> bool {
    if !state.worker_alive {
        WORKER_GONE.clone_into(&mut state.status);
        return false;
    }
    state.closing == Closing::Open && state.job.is_none() && state.dialog.is_none()
}

/// Whether `sides` are all inside a bucket or a local folder. A provider root
/// lists buckets, which cannot be copied, moved, renamed or deleted: the
/// status says so otherwise.
fn off_root(state: &mut AppState, sides: &[Side]) -> bool {
    let at_root = sides
        .iter()
        .any(|side| state.panels[side.index()].location.is_provider_root());
    if at_root {
        "Open a bucket or container first".clone_into(&mut state.status);
    }
    !at_root
}

/// Allocates a job in `Planning` and asks the worker for its plan.
fn start(
    state: &mut AppState,
    src_conn: Arc<Connection>,
    dst_conn: Arc<Connection>,
    batch: Batch,
) -> Vec<Command> {
    let id = JobId(state.next_job);
    state.next_job += 1;
    state.job = Some(Job {
        id,
        kind: batch.kind,
        phase: JobPhase::Planning,
        done: 0,
        total: 0,
        current: String::new(),
        src_conn: Arc::clone(&src_conn),
        src_dir: batch.src_dir.clone(),
        dst_conn: Arc::clone(&dst_conn),
        dst_dir: batch.dst_dir.clone(),
        cancelled: false,
    });
    vec![Command::Plan {
        job: id,
        batch,
        src_conn,
        dst_conn,
    }]
}

/// `Copy` or `Move` of the active panel's selection into the other panel.
pub(super) fn transfer(state: &mut AppState, kind: OpKind) -> Vec<Command> {
    if !can_start(state) {
        return Vec::new();
    }
    let side = state.active;
    let entries = selected(state, side);
    if entries.is_empty() || !off_root(state, &[side, side.other()]) {
        return Vec::new();
    }
    let (src, dst) = (
        &state.panels[side.index()],
        &state.panels[side.other().index()],
    );
    let (src_conn, src_dir) = (Arc::clone(&src.connection), src.location.clone());
    let (dst_conn, dst_dir) = (Arc::clone(&dst.connection), dst.location.clone());
    let same_conn = src_conn.id == dst_conn.id;
    if same_conn && dst_dir.same_folder(&src_dir) {
        "Source and destination are the same folder".clone_into(&mut state.status);
        return Vec::new();
    }
    let into_itself = entries
        .iter()
        .filter(|entry| entry.is_folder())
        .filter_map(|entry| src_dir.child_dir(entry.name()))
        .any(|child| same_conn && child.contains(&dst_dir));
    if into_itself {
        let verb = if kind == OpKind::Move { "move" } else { "copy" };
        state.status = format!("Cannot {verb} a folder into itself");
        return Vec::new();
    }
    start(
        state,
        src_conn,
        dst_conn,
        Batch {
            kind,
            src_dir,
            entries,
            dst_dir,
            rename_to: None,
        },
    )
}

/// `Delete` of the active panel's selection.
pub(super) fn delete(state: &mut AppState) -> Vec<Command> {
    if !can_start(state) {
        return Vec::new();
    }
    let side = state.active;
    let entries = selected(state, side);
    if entries.is_empty() || !off_root(state, &[side]) {
        return Vec::new();
    }
    let panel = &state.panels[side.index()];
    let (conn, dir) = (Arc::clone(&panel.connection), panel.location.clone());
    start(
        state,
        Arc::clone(&conn),
        conn,
        Batch {
            kind: OpKind::Delete,
            src_dir: dir.clone(),
            entries,
            dst_dir: dir,
            rename_to: None,
        },
    )
}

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
fn rename(state: &mut AppState) -> Vec<Command> {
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
fn new_folder(state: &mut AppState) -> Vec<Command> {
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
        return vec![Command::MakeFolder {
            side,
            url: target.as_str().to_owned(),
        }];
    }
    "Empty folder: it exists once something is copied into it".clone_into(&mut state.status);
    nav::go(state, side, target)
}

/// The worker made (or found) the local folder `url`: open it.
pub(super) fn folder_made(
    state: &mut AppState,
    side: Side,
    url: &str,
    result: Result<bool, String>,
) -> Vec<Command> {
    // Closing: the drain owns the status.
    if state.closing != Closing::Open {
        return Vec::new();
    }
    match result {
        Ok(true) => match Location::parse(url) {
            Ok(target) => {
                "Folder created".clone_into(&mut state.status);
                let panel = &state.panels[side.index()];
                // The user may have moved or switched connection meanwhile.
                if panel.connection.provider.serves(target.scheme())
                    && target.as_str().starts_with(panel.location.as_str())
                {
                    return nav::go(state, side, target);
                }
            }
            Err(err) => state.status = err,
        },
        Ok(false) => "That folder already exists".clone_into(&mut state.status),
        Err(err) => state.status = format!("Cannot create folder: {err}"),
    }
    Vec::new()
}

/// Moves a `Confirming` job to `Running` and hands its plan to the worker.
fn execute(state: &mut AppState, on_existing: OnExisting) -> Vec<Command> {
    let Some(job) = state.job.as_mut() else {
        return Vec::new();
    };
    let plan = match mem::replace(&mut job.phase, JobPhase::Running) {
        JobPhase::Confirming(plan) => plan,
        other => {
            job.phase = other;
            return Vec::new();
        }
    };
    job.done = 0;
    job.total = plan.items.len();
    job.current.clear();
    vec![Command::Execute {
        job: job.id,
        src_conn: Arc::clone(&job.src_conn),
        dst_conn: Arc::clone(&job.dst_conn),
        plan,
        on_existing,
    }]
}

/// An answer to any dialog but `Quit`.
pub(super) fn answer(state: &mut AppState, answer: Answer) -> Vec<Command> {
    let Some(dialog) = &state.dialog else {
        return Vec::new();
    };
    let on_existing = match (dialog, answer) {
        (_, Answer::Cancel) => {
            state.dialog = None;
            if matches!(
                state.job,
                Some(Job {
                    phase: JobPhase::Confirming(_),
                    ..
                })
            ) {
                state.job = None;
            }
            return Vec::new();
        }
        (Dialog::Rename { .. }, Answer::Proceed) => return rename(state),
        (Dialog::NewFolder { .. }, Answer::Proceed) => return new_folder(state),
        (Dialog::Failures { .. }, Answer::Proceed) => {
            state.dialog = None;
            return Vec::new();
        }
        (Dialog::Overwrite { .. }, Answer::Overwrite)
        | (
            Dialog::Unchecked { .. } | Dialog::ConfirmMove { .. } | Dialog::ConfirmDelete { .. },
            Answer::Proceed,
        ) => OnExisting::Overwrite,
        (Dialog::Overwrite { .. }, Answer::Skip) => OnExisting::Skip,
        _ => return Vec::new(),
    };
    state.dialog = None;
    execute(state, on_existing)
}

/// The job whose id is `id`, if it is the current one.
fn current(state: &mut AppState, id: JobId) -> Option<&mut Job> {
    state.job.as_mut().filter(|job| job.id == id)
}

/// The worker's plan: confirm it, or run it at once.
pub(super) fn planned(state: &mut AppState, id: JobId, plan: Plan) -> Vec<Command> {
    let closing = state.closing != Closing::Open;
    let Some(job) = current(state, id) else {
        return Vec::new();
    };
    if job.phase != JobPhase::Planning {
        return Vec::new();
    }
    // Closing or cancelled while planning: the plan is not wanted.
    if job.cancelled || closing {
        let cancelled = job.cancelled;
        state.job = None;
        // Closing: the drain owns the status.
        if cancelled && !closing {
            "Cancelled".clone_into(&mut state.status);
        }
        return Vec::new();
    }
    let kind = job.kind;
    if plan.items.is_empty() && !plan.failures.is_empty() {
        state.job = None;
        let report = Dialog::Failures {
            kind,
            outcome: Outcome {
                done: 0,
                cancelled: false,
                failures: plan.failures,
            },
        };
        // An open `Quit` question stays: the report waits until it is answered.
        match state.dialog {
            Some(Dialog::Quit) => state.deferred = Some(report),
            _ => state.dialog = Some(report),
        }
        return Vec::new();
    }
    job.phase = JobPhase::Confirming(plan);
    // An open close question stays; the plan's own question follows if the
    // user keeps the window open (`close::quit_answer`).
    if matches!(state.dialog, Some(Dialog::Quit)) {
        return Vec::new();
    }
    resume(state)
}

/// Asks the confirming job's question, or runs it when it needs none.
pub(super) fn resume(state: &mut AppState) -> Vec<Command> {
    let Some(Job {
        kind,
        phase: JobPhase::Confirming(plan),
        dst_dir,
        ..
    }) = &state.job
    else {
        return Vec::new();
    };
    match confirmation(*kind, plan, dst_dir) {
        Some(dialog) => {
            state.dialog = Some(dialog);
            Vec::new()
        }
        None => execute(state, OnExisting::Overwrite),
    }
}

/// The question `plan` needs answered first, or `None` to run it at once.
fn confirmation(kind: OpKind, plan: &Plan, dst_dir: &Location) -> Option<Dialog> {
    let total = plan.items.len();
    let existing = plan.existing();
    if existing > 0 {
        return Some(Dialog::Overwrite {
            kind,
            existing,
            total,
            dst: dst_dir.display(),
        });
    }
    match kind {
        OpKind::Copy | OpKind::Move | OpKind::Rename if !plan.checked => Some(Dialog::Unchecked {
            kind,
            total,
            dst: dst_dir.display(),
        }),
        OpKind::Move => Some(Dialog::ConfirmMove {
            total,
            dst: dst_dir.display(),
        }),
        OpKind::Delete => {
            let folders = plan
                .items
                .iter()
                .filter(|item| matches!(item, Item::DeletePrefix { .. }))
                .count();
            Some(Dialog::ConfirmDelete {
                count: total,
                folders,
            })
        }
        OpKind::Copy | OpKind::Rename => None,
    }
}

/// The worker's progress on the running job.
pub(super) fn progress(
    state: &mut AppState,
    id: JobId,
    done: usize,
    total: usize,
    current_item: String,
) -> Vec<Command> {
    if let Some(job) = current(state, id) {
        job.done = done;
        job.total = total;
        job.current = current_item;
    }
    Vec::new()
}

/// The job ended: report it and refresh the panels it can have changed.
pub(super) fn finished(state: &mut AppState, id: JobId, outcome: Outcome) -> Vec<Command> {
    let Some(job) = state.job.take_if(|job| job.id == id) else {
        return Vec::new();
    };
    let (kind, total) = (job.kind, job.total);
    let src = (job.src_conn.id.as_str(), &job.src_dir);
    let dst = (job.dst_conn.id.as_str(), &job.dst_dir);
    // Closing: the drain owns the status, and nothing is left to report to.
    if state.closing != Closing::Open {
        return Vec::new();
    }
    let mut status = if outcome.cancelled {
        format!("Cancelled after {} of {total}", outcome.done)
    } else {
        let verb = match kind {
            OpKind::Copy => "copied",
            OpKind::Move => "moved",
            OpKind::Rename => "renamed",
            OpKind::Delete => "deleted",
        };
        format!("{} {verb}", outcome.done)
    };
    if !outcome.failures.is_empty() {
        status = format!("{status}; {} failed", outcome.failures.len());
        let report = Dialog::Failures { kind, outcome };
        // An open `Quit` question stays: the report waits until it is answered.
        match state.dialog {
            None => state.dialog = Some(report),
            Some(Dialog::Quit) => state.deferred = Some(report),
            Some(_) => {}
        }
    }
    state.status = status;
    // A copy changes only its destination; a move, rename or delete changes
    // its source, and a move its destination too. A panel above or below such
    // a folder shows the change, one elsewhere keeps its pages and selection.
    let touched: &[&(&str, &Location)] = match kind {
        OpKind::Copy => &[&dst],
        OpKind::Move => &[&src, &dst],
        OpKind::Rename | OpKind::Delete => &[&src],
    };
    let mut commands = Vec::new();
    for side in [Side::Left, Side::Right] {
        let panel = &state.panels[side.index()];
        let shown = &panel.location;
        if touched.iter().any(|(conn, dir)| {
            *conn == panel.connection.id && (dir.contains(shown) || shown.contains(dir))
        }) {
            commands.extend(nav::reload(state, side));
        }
    }
    commands
}

/// Asks the worker to stop the planning or running job.
pub(super) fn cancel(state: &mut AppState) -> Vec<Command> {
    match &mut state.job {
        Some(job) if matches!(job.phase, JobPhase::Planning | JobPhase::Running) => {
            // A plan already on its way is dropped when it arrives.
            job.cancelled = true;
            vec![Command::Abort(job.id)]
        }
        _ => Vec::new(),
    }
}
