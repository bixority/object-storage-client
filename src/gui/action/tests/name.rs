//! Name-entry dialogs: rename and new folder.

use super::jobs::{answer, one_selected, phase, transfer, with_selection};
use super::{act, dir, loc, local, obj, page, plan, planned, s3_state, state};
use crate::gui::action::{Action, Answer, Command, Event, Msg, SelectOp, update};
use crate::gui::model::{AppState, Batch, Dialog, JobId, JobPhase, OnExisting, OpKind, Side};

#[test]
fn rename_needs_exactly_one_entry() {
    let mut s = with_selection(
        "file:///l/",
        "file:///r/",
        vec![obj("a"), obj("b")],
        &["a", "b"],
    );
    assert_eq!(act(&mut s, Action::StartRename), vec![]);
    assert_eq!(s.dialog, None);
}

#[test]
fn rename_validation() {
    let mut s = one_selected();
    act(&mut s, Action::StartRename);
    assert_eq!(
        s.dialog,
        Some(Dialog::Rename {
            side: Side::Left,
            folder: false,
            from: "a".to_owned(),
            to: "a".to_owned(),
            error: None,
        })
    );
    for bad in ["", ".", "..", "a/b", "a"] {
        act(&mut s, Action::DialogText(bad.to_owned()));
        assert_eq!(answer(&mut s, Answer::Proceed), vec![], "{bad:?}");
        let Some(Dialog::Rename { error, .. }) = &s.dialog else {
            panic!("rename dialog closed on {bad:?}");
        };
        assert!(error.is_some(), "{bad:?}");
        assert_eq!(s.job, None);
    }
    act(&mut s, Action::DialogText("new".to_owned()));
    let commands = answer(&mut s, Answer::Proceed);
    assert_eq!(
        commands,
        vec![Command::Plan {
            job: JobId(1),
            batch: Batch {
                kind: OpKind::Rename,
                src_dir: loc("file:///l/"),
                entries: vec![obj("a")],
                dst_dir: loc("file:///l/"),
                rename_to: Some("new".to_owned()),
            },
            src_conn: local(),
            dst_conn: local(),
        }]
    );
    assert_eq!(s.dialog, None);
    assert_eq!(phase(&s), Some(&JobPhase::Planning));
}

#[test]
fn rename_cancel_closes_dialog() {
    let mut s = one_selected();
    act(&mut s, Action::StartRename);
    assert_eq!(answer(&mut s, Answer::Cancel), vec![]);
    assert_eq!(s.dialog, None);
    assert_eq!(s.job, None);
}

#[test]
fn rename_onto_existing_asks() {
    let mut s = one_selected();
    act(&mut s, Action::StartRename);
    act(&mut s, Action::DialogText("b".to_owned()));
    answer(&mut s, Answer::Proceed);
    let p = plan(
        OpKind::Rename,
        vec![transfer("file:///l/a", "file:///l/b", Some(true))],
        true,
    );
    assert_eq!(planned(&mut s, 1, p.clone()), vec![]);
    assert_eq!(
        s.dialog,
        Some(Dialog::Overwrite {
            kind: OpKind::Rename,
            existing: 1,
            total: 1,
            dst: "file:///l/".to_owned(),
        })
    );
    assert_eq!(phase(&s), Some(&JobPhase::Confirming(p.clone())));
    assert_eq!(
        answer(&mut s, Answer::Overwrite),
        vec![Command::Execute {
            src_conn: local(),
            dst_conn: local(),
            job: JobId(1),
            plan: p,
            on_existing: OnExisting::Overwrite,
        }]
    );
    assert_eq!(phase(&s), Some(&JobPhase::Running));
    assert_eq!(s.dialog, None);
}

#[test]
fn rename_keeps_a_same_named_entry_of_the_other_kind() {
    let mut s = with_selection("file:///l/", "file:///r/", vec![dir("x"), obj("x")], &[]);
    act(
        &mut s,
        Action::Select(Side::Left, SelectOp::Only(obj("x").key())),
    );
    act(&mut s, Action::StartRename);
    act(&mut s, Action::DialogText("y".to_owned()));
    let commands = answer(&mut s, Answer::Proceed);
    let [Command::Plan { batch, .. }] = commands.as_slice() else {
        panic!("expected one plan: {commands:?}");
    };
    assert_eq!(batch.entries, vec![obj("x")]);
}

/// Opens the new-folder dialog on the left panel of `s`, types `name`, and
/// presses Create.
fn create_folder(s: &mut AppState, name: &str) -> Vec<Command> {
    act(s, Action::StartNewFolder);
    act(s, Action::DialogText(name.to_owned()));
    answer(s, Answer::Proceed)
}

/// The error shown in the open new-folder dialog.
fn folder_error(s: &AppState) -> Option<&str> {
    let Some(Dialog::NewFolder { error, .. }) = &s.dialog else {
        panic!("the new-folder dialog is closed");
    };
    error.as_deref()
}

#[test]
fn new_folder_opens_without_a_selection_and_is_inert_when_busy() {
    let mut s = state();
    assert_eq!(act(&mut s, Action::StartNewFolder), vec![]);
    assert_eq!(
        s.dialog,
        Some(Dialog::NewFolder {
            side: Side::Left,
            name: String::new(),
            error: None,
        })
    );
    // A dialog is open: nothing else starts.
    assert_eq!(act(&mut s, Action::Copy), vec![]);
    assert_eq!(act(&mut s, Action::StartRename), vec![]);
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    s.dialog = None;
    assert_eq!(act(&mut s, Action::StartNewFolder), vec![]);
    assert_eq!(s.dialog, None, "a job is running");
}

#[test]
fn new_folder_at_a_provider_root_says_to_open_a_bucket() {
    let mut s = s3_state();
    s.panels[0].location = loc("s3://");
    assert_eq!(act(&mut s, Action::StartNewFolder), vec![]);
    assert_eq!(s.dialog, None);
    assert_eq!(s.status, "Open a bucket or container first");
}

#[test]
fn new_folder_name_rules() {
    let mut s = with_selection(
        "file:///l/",
        "file:///r/",
        vec![obj("file"), dir("dir")],
        &[],
    );
    let cases = [
        ("", "Enter a name"),
        ("/", "A folder name cannot be empty"),
        ("/a", "A folder name cannot be empty"),
        ("a/", "A folder name cannot be empty"),
        ("a//b", "A folder name cannot be empty"),
        (".", "A name cannot be . or .."),
        ("..", "A name cannot be . or .."),
        ("a/./b", "A name cannot be . or .."),
        ("a/..", "A name cannot be . or .."),
        ("file", "A file with that name already exists"),
        ("file/sub", "A file with that name already exists"),
        ("dir", "A folder with that name already exists"),
    ];
    act(&mut s, Action::StartNewFolder);
    for (name, problem) in cases {
        act(&mut s, Action::DialogText(name.to_owned()));
        assert_eq!(answer(&mut s, Answer::Proceed), vec![], "{name:?}");
        assert_eq!(folder_error(&s), Some(problem), "{name:?}");
    }
    // Typing clears the error.
    act(&mut s, Action::DialogText("x".to_owned()));
    assert_eq!(folder_error(&s), None);
}

#[test]
fn new_folder_allows_nested_new_and_existing_parents() {
    for name in ["new", "a/b/c", "dir/new", "dir/a/b"] {
        let mut s = with_selection(
            "file:///l/",
            "file:///r/",
            vec![obj("file"), dir("dir")],
            &[],
        );
        let commands = create_folder(&mut s, name);
        assert_eq!(
            commands,
            vec![Command::MakeFolder {
                side: Side::Left,
                dir: loc(&format!("file:///l/{name}/")),
            }],
            "{name:?}"
        );
        assert_eq!(s.dialog, None, "{name:?}");
    }
}

#[test]
fn local_new_folder_opens_the_deepest_folder_when_made() {
    let mut s = state();
    let url = "file:///l/a/b/c/";
    let made = |result| {
        Msg::Event(Event::FolderMade {
            side: Side::Left,
            dir: loc(url),
            result,
        })
    };
    let commands = update(&mut s, made(Ok(true)));
    assert!(matches!(
        commands.as_slice(),
        [Command::List { side: Side::Left, dir: listed, .. }] if *listed == loc(url)
    ));
    assert_eq!(s.panels[0].location, loc(url));
    // Already there: reported, the panel stays.
    let mut s = state();
    assert_eq!(update(&mut s, made(Ok(false))), vec![]);
    assert_eq!(s.panels[0].location, loc("file:///l/"));
    assert!(s.status.contains("already exists"), "{}", s.status);
    // An I/O error is reported.
    assert_eq!(
        update(&mut s, made(Err("Permission denied".to_owned()))),
        vec![]
    );
    assert!(s.status.contains("Permission denied"), "{}", s.status);
    assert_eq!(s.panels[0].location, loc("file:///l/"));
}

#[test]
fn late_folder_made_does_not_move_a_panel_that_left() {
    let made = |url: &str| {
        Msg::Event(Event::FolderMade {
            side: Side::Left,
            dir: loc(url),
            result: Ok(true),
        })
    };
    // Moved to another folder.
    let mut s = state();
    s.panels[0].location = loc("file:///elsewhere/");
    assert_eq!(update(&mut s, made("file:///l/a/")), vec![]);
    assert_eq!(s.panels[0].location, loc("file:///elsewhere/"));
    // Switched to an object store.
    let mut s = s3_state();
    assert_eq!(update(&mut s, made("file:///l/a/")), vec![]);
    assert_eq!(s.panels[0].location, loc("file:///l/"));
}

#[test]
fn new_folder_waits_while_the_panel_is_loading() {
    let mut s = with_selection("file:///l/", "file:///r/", vec![dir("docs")], &[]);
    act(&mut s, Action::StartNewFolder);
    act(&mut s, Action::DialogText("docs".to_owned()));
    s.panels[0].loading = true;
    s.panels[0].next = None;
    assert_eq!(answer(&mut s, Answer::Proceed), vec![]);
    assert_eq!(folder_error(&s), Some("Wait for the folder to load"));
}

#[test]
fn object_store_new_folder_opens_a_virtual_folder_and_writes_nothing() {
    let mut s = s3_state();
    s.panels[0].location = loc("s3://b/p/");
    s.panels[0].loading = false;
    let commands = create_folder(&mut s, "x/y");
    assert!(
        matches!(
            commands.as_slice(),
            [Command::List { side: Side::Left, dir, .. }] if *dir == loc("s3://b/p/x/y/")
        ),
        "{commands:?}"
    );
    assert!(!commands.iter().any(|c| matches!(
        c,
        Command::MakeFolder { .. } | Command::Plan { .. } | Command::Execute { .. }
    )));
    assert_eq!(s.panels[0].location, loc("s3://b/p/x/y/"));
    assert_eq!(
        s.status,
        "Empty folder: it exists once something is copied into it"
    );
    assert_eq!(s.dialog, None);
    assert_eq!(s.job, None);
}

#[test]
fn new_folder_cancel_closes_the_dialog() {
    let mut s = state();
    act(&mut s, Action::StartNewFolder);
    assert_eq!(answer(&mut s, Answer::Cancel), vec![]);
    assert_eq!(s.dialog, None);
}

#[test]
fn rename_opens_only_for_exactly_one_listed_selected_entry() {
    let mut s = state();
    update(
        &mut s,
        page(Side::Left, 1, true, vec![obj("a"), obj("b")], None),
    );
    act(&mut s, Action::Select(Side::Left, SelectOp::All));
    assert_eq!(act(&mut s, Action::StartRename), vec![]);
    assert_eq!(s.dialog, None);
    // A selected key that is no longer listed does not count.
    s.panels[0].selection.clear();
    s.panels[0].selection.insert((false, "a".to_owned()));
    s.panels[0].selection.insert((false, "gone".to_owned()));
    act(&mut s, Action::StartRename);
    assert!(matches!(
        &s.dialog,
        Some(Dialog::Rename { from, folder: false, .. }) if from == "a"
    ));
}

#[test]
fn proceed_after_the_worker_is_gone_closes_rename_and_new_folder() {
    let mut s = one_selected();
    act(&mut s, Action::StartRename);
    act(&mut s, Action::DialogText("renamed".to_owned()));
    update(&mut s, Msg::Event(Event::WorkerGone));
    assert!(matches!(s.dialog, Some(Dialog::Rename { .. })));
    assert_eq!(answer(&mut s, Answer::Proceed), vec![]);
    assert_eq!(s.dialog, None);
    assert_eq!(s.status, super::super::job::WORKER_GONE);

    let mut s = one_selected();
    act(&mut s, Action::StartNewFolder);
    act(&mut s, Action::DialogText("fresh".to_owned()));
    update(&mut s, Msg::Event(Event::WorkerGone));
    assert!(matches!(s.dialog, Some(Dialog::NewFolder { .. })));
    assert_eq!(answer(&mut s, Answer::Proceed), vec![]);
    assert_eq!(s.dialog, None);
    assert_eq!(s.status, super::super::job::WORKER_GONE);
}
