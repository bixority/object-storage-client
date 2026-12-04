use super::*;
use crate::backend::ObjectState;
use crate::gui::action::{Event, Motion, Msg, update};
use crate::gui::location::Location;
use crate::gui::model::{Dialog, Encryption, Entry, Page, Side};

fn state() -> AppState {
    let loc = |url: &str| Location::parse(url).expect("test url parses");
    AppState::at(loc("file:///l/"), loc("file:///r/"), Encryption::Off)
}

fn loaded(entries: Vec<Entry>) -> AppState {
    let mut s = state();
    update(
        &mut s,
        Msg::Event(Event::Page {
            side: Side::Left,
            seq: 1,
            first: true,
            result: Ok(Page {
                entries,
                next: None,
            }),
        }),
    );
    s
}

const PAGE: usize = 7;

fn key(state: &AppState, key: Key, mods: Modifiers) -> Option<Action> {
    map_key(key, mods, state, false, PAGE)
}

#[test]
fn keys_map_shortcuts() {
    let mut s = state();
    assert_eq!(key(&s, Key::F5, Modifiers::NONE), Some(Action::Copy));
    assert_eq!(key(&s, Key::F6, Modifiers::NONE), Some(Action::Move));
    assert_eq!(key(&s, Key::F2, Modifiers::NONE), Some(Action::StartRename));
    assert_eq!(
        key(&s, Key::F7, Modifiers::NONE),
        Some(Action::StartNewFolder)
    );
    assert_eq!(key(&s, Key::F7, Modifiers::SHIFT), None);
    assert_eq!(key(&s, Key::Delete, Modifiers::NONE), Some(Action::Delete));
    assert_eq!(
        key(&s, Key::Tab, Modifiers::NONE),
        Some(Action::SwitchPanel)
    );
    s.active = Side::Right;
    assert_eq!(
        key(&s, Key::R, Modifiers::CTRL),
        Some(Action::Refresh(Side::Right))
    );
    assert_eq!(
        key(&s, Key::R, Modifiers::COMMAND),
        Some(Action::Refresh(Side::Right))
    );
    assert_eq!(
        key(&s, Key::Backspace, Modifiers::NONE),
        Some(Action::Up(Side::Right))
    );
    assert_eq!(
        key(&s, Key::L, Modifiers::CTRL),
        Some(Action::FocusAddress(Side::Right))
    );
    assert_eq!(key(&s, Key::R, Modifiers::NONE), None);
    assert_eq!(key(&s, Key::F5, Modifiers::SHIFT), None);
}

#[test]
fn keys_suppressed_in_text_and_dialogs() {
    let mut s = state();
    assert_eq!(map_key(Key::F5, Modifiers::NONE, &s, true, PAGE), None);
    assert_eq!(map_key(Key::Tab, Modifiers::NONE, &s, true, PAGE), None);
    assert_eq!(map_key(Key::F7, Modifiers::NONE, &s, true, PAGE), None);
    s.dialog = Some(Dialog::ConfirmDelete {
        count: 1,
        folders: 0,
    });
    assert_eq!(map_key(Key::F5, Modifiers::NONE, &s, false, PAGE), None);
    assert_eq!(map_key(Key::F7, Modifiers::NONE, &s, false, PAGE), None);
    assert_eq!(map_key(Key::Enter, Modifiers::NONE, &s, false, PAGE), None);
    assert_eq!(map_key(Key::Escape, Modifiers::NONE, &s, false, PAGE), None);
}

#[test]
fn select_all_and_enter_need_current_rows() {
    let folder = Entry::Folder {
        name: "d".to_owned(),
    };
    let mut s = loaded(vec![folder]);
    assert_eq!(
        key(&s, Key::A, Modifiers::CTRL),
        Some(Action::Select(Side::Left, SelectOp::All))
    );
    assert_eq!(key(&s, Key::Enter, Modifiers::NONE), None, "no selection");
    update(
        &mut s,
        Msg::Action(Action::Select(
            Side::Left,
            SelectOp::Only((true, "d".to_owned())),
        )),
    );
    assert_eq!(
        key(&s, Key::Enter, Modifiers::NONE),
        Some(Action::Open(Side::Left, "d".to_owned()))
    );
    // Navigating away leaves the old rows on screen, inert.
    update(&mut s, Msg::Action(Action::Refresh(Side::Left)));
    assert!(s.panels[0].stale());
    assert_eq!(key(&s, Key::A, Modifiers::CTRL), None);
    assert_eq!(key(&s, Key::Enter, Modifiers::NONE), None);
}

#[test]
fn enter_ignores_an_object_named_like_a_folder() {
    let object = Entry::Object {
        name: "x".to_owned(),
        size: 1,
        modified: chrono::DateTime::UNIX_EPOCH,
        state: ObjectState::Online,
        class: None,
    };
    let folder = Entry::Folder {
        name: "x".to_owned(),
    };
    let mut s = loaded(vec![folder.clone(), object.clone()]);
    update(
        &mut s,
        Msg::Action(Action::Select(Side::Left, SelectOp::Only(object.key()))),
    );
    assert_eq!(key(&s, Key::Enter, Modifiers::NONE), None);
    update(
        &mut s,
        Msg::Action(Action::Select(Side::Left, SelectOp::Only(folder.key()))),
    );
    assert_eq!(
        key(&s, Key::Enter, Modifiers::NONE),
        Some(Action::Open(Side::Left, "x".to_owned()))
    );
}

fn motion(motion: Motion, extend: bool) -> Action {
    Action::Select(Side::Left, SelectOp::Move { motion, extend })
}

#[test]
fn arrows_and_paging_move_the_cursor() {
    let s = loaded(vec![Entry::Folder {
        name: "d".to_owned(),
    }]);
    let shift = Modifiers::SHIFT;
    assert_eq!(
        key(&s, Key::ArrowDown, Modifiers::NONE),
        Some(motion(Motion::Down, false))
    );
    assert_eq!(
        key(&s, Key::ArrowDown, shift),
        Some(motion(Motion::Down, true))
    );
    assert_eq!(
        key(&s, Key::ArrowUp, Modifiers::NONE),
        Some(motion(Motion::Up, false))
    );
    assert_eq!(key(&s, Key::ArrowUp, shift), Some(motion(Motion::Up, true)));
    assert_eq!(
        key(&s, Key::PageDown, Modifiers::NONE),
        Some(motion(Motion::PageDown(PAGE), false))
    );
    assert_eq!(
        key(&s, Key::PageUp, shift),
        Some(motion(Motion::PageUp(PAGE), true))
    );
    assert_eq!(
        key(&s, Key::Home, Modifiers::NONE),
        Some(motion(Motion::Home, false))
    );
    assert_eq!(key(&s, Key::End, shift), Some(motion(Motion::End, true)));
    // A page is at least one row.
    assert_eq!(
        map_key(Key::PageDown, Modifiers::NONE, &s, false, 0),
        Some(motion(Motion::PageDown(1), false))
    );
    for mods in [
        Modifiers::CTRL,
        Modifiers::ALT,
        Modifiers::COMMAND,
        Modifiers::CTRL | Modifiers::SHIFT,
    ] {
        assert_eq!(key(&s, Key::ArrowDown, mods), None, "{mods:?}");
        assert_eq!(key(&s, Key::End, mods), None, "{mods:?}");
    }
}

#[test]
fn motion_suppressed_in_text_dialogs_and_stale_panels() {
    let mut s = loaded(vec![Entry::Folder {
        name: "d".to_owned(),
    }]);
    assert_eq!(
        map_key(Key::ArrowDown, Modifiers::NONE, &s, true, PAGE),
        None
    );
    assert_eq!(map_key(Key::Home, Modifiers::NONE, &s, true, PAGE), None);
    s.dialog = Some(Dialog::ConfirmDelete {
        count: 1,
        folders: 0,
    });
    assert_eq!(key(&s, Key::ArrowDown, Modifiers::NONE), None);
    assert_eq!(key(&s, Key::PageDown, Modifiers::NONE), None);
    s.dialog = None;
    update(&mut s, Msg::Action(Action::Refresh(Side::Left)));
    assert!(s.panels[0].stale());
    assert_eq!(key(&s, Key::ArrowDown, Modifiers::NONE), None);
    assert_eq!(key(&s, Key::End, Modifiers::SHIFT), None);
}

#[test]
fn enter_opens_the_cursor_folder() {
    let folder = Entry::Folder {
        name: "d".to_owned(),
    };
    let object = Entry::Object {
        name: "o".to_owned(),
        size: 1,
        modified: chrono::DateTime::UNIX_EPOCH,
        state: ObjectState::Online,
        class: None,
    };
    let mut s = loaded(vec![folder, object]);
    let down = Action::Select(
        Side::Left,
        SelectOp::Move {
            motion: Motion::Down,
            extend: false,
        },
    );
    update(&mut s, Msg::Action(down.clone()));
    assert_eq!(
        key(&s, Key::Enter, Modifiers::NONE),
        Some(Action::Open(Side::Left, "d".to_owned()))
    );
    // The selection does not matter: only the cursor.
    update(
        &mut s,
        Msg::Action(Action::Select(Side::Left, SelectOp::Clear)),
    );
    assert_eq!(
        key(&s, Key::Enter, Modifiers::NONE),
        Some(Action::Open(Side::Left, "d".to_owned()))
    );
    update(&mut s, Msg::Action(down));
    assert_eq!(key(&s, Key::Enter, Modifiers::NONE), None, "object cursor");
}
