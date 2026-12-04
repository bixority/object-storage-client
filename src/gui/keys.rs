//! Keyboard shortcuts.

use super::action::{Action, Motion, SelectOp};
use super::model::AppState;
use eframe::egui::{Key, Modifiers};

/// The action for `key` with `mods`, if it is a shortcut.
///
/// Nothing is a shortcut while a text field has focus or a popup is open
/// (`input_busy`) or a dialog is open: dialogs handle Enter and Esc themselves. `page_rows` is
/// how many rows Page Up and Page Down move.
pub(super) fn map_key(
    key: Key,
    mods: Modifiers,
    state: &AppState,
    input_busy: bool,
    page_rows: usize,
) -> Option<Action> {
    if input_busy || state.dialog.is_some() {
        return None;
    }
    let side = state.active;
    let panel = &state.panels[side.index()];
    let ctrl = (mods.ctrl || mods.command) && !mods.alt && !mods.shift;
    let plain = mods.is_none();
    // Motion keys: Shift extends; any other modifier is not ours. The rows of
    // a panel still loading its first page are inert.
    let moves = !mods.ctrl && !mods.alt && !mods.command && !panel.stale();
    let page = page_rows.max(1);
    let motion = |motion| {
        Some(Action::Select(
            side,
            SelectOp::Move {
                motion,
                extend: mods.shift,
            },
        ))
    };
    match key {
        Key::ArrowUp if moves => motion(Motion::Up),
        Key::ArrowDown if moves => motion(Motion::Down),
        Key::PageUp if moves => motion(Motion::PageUp(page)),
        Key::PageDown if moves => motion(Motion::PageDown(page)),
        Key::Home if moves => motion(Motion::Home),
        Key::End if moves => motion(Motion::End),
        Key::F5 if plain => Some(Action::Copy),
        Key::F6 if plain => Some(Action::Move),
        Key::F2 if plain => Some(Action::StartRename),
        Key::F7 if plain => Some(Action::StartNewFolder),
        Key::Delete if plain => Some(Action::Delete),
        Key::Backspace if plain => Some(Action::Up(side)),
        Key::Tab if plain => Some(Action::SwitchPanel),
        Key::Escape if plain => Some(Action::Select(side, SelectOp::Clear)),
        Key::R if ctrl => Some(Action::Refresh(side)),
        Key::L if ctrl => Some(Action::FocusAddress(side)),
        // The rows of a panel still loading its first page are inert.
        Key::A if ctrl && !panel.stale() => Some(Action::Select(side, SelectOp::All)),
        // Enter opens the folder under the cursor; a click moves the cursor.
        // The reducer checks that the folder is listed.
        Key::Enter if plain && !panel.stale() => panel
            .cursor
            .as_ref()
            .filter(|(folder, _)| *folder)
            .map(|(_, name)| Action::Open(side, name.clone())),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
