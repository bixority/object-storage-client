//! Job and dialog rules.

use super::{act, dir, loc, local, obj, page, plan, planned, s3_state, state};
use crate::gui::action::{Action, Answer, Command, Event, Msg, SelectOp, update};
use crate::gui::model::{
    AppState, Batch, Dialog, Encryption, Entry, Failure, Item, JobId, JobPhase, OnExisting, OpKind,
    Outcome, Plan, Side,
};

/// A state whose left panel lists `entries` with `selected` chosen.
fn with_selection(left: &str, right: &str, entries: Vec<Entry>, selected: &[&str]) -> AppState {
    let mut s = AppState::at(loc(left), loc(right), Encryption::Off);
    update(&mut s, page(Side::Left, 1, true, entries, None));
    for name in selected {
        let key = s.panels[0]
            .entries
            .iter()
            .find(|entry| entry.name() == *name)
            .map(Entry::key)
            .expect("selected name is listed");
        act(&mut s, Action::Select(Side::Left, SelectOp::Toggle(key)));
    }
    s
}

fn transfer(src: &str, dst: &str, exists: Option<bool>) -> Item {
    Item::Transfer {
        src: src.to_owned(),
        dst: dst.to_owned(),
        rel: "a".to_owned(),
        size: 1,
        exists,
    }
}

fn answer(s: &mut AppState, answer: Answer) -> Vec<Command> {
    act(s, Action::DialogAnswer(answer))
}

fn finished(s: &mut AppState, job: u64, outcome: Outcome) -> Vec<Command> {
    update(
        s,
        Msg::Event(Event::Finished {
            job: JobId(job),
            outcome,
        }),
    )
}

/// The default state with object `a` selected on the left.
fn one_selected() -> AppState {
    with_selection("file:///l/", "file:///r/", vec![obj("a")], &["a"])
}

fn copy_plan() -> Plan {
    plan(
        OpKind::Copy,
        vec![transfer("file:///l/a", "file:///r/a", Some(false))],
        true,
    )
}

fn phase(s: &AppState) -> Option<&JobPhase> {
    s.job.as_ref().map(|job| &job.phase)
}

#[test]
fn copy_sends_plan_for_selection() {
    let mut s = with_selection(
        "file:///l/",
        "file:///r/",
        vec![obj("c"), dir("a"), obj("b")],
        &["c", "a"],
    );
    let commands = act(&mut s, Action::Copy);
    assert_eq!(
        commands,
        vec![Command::Plan {
            job: JobId(1),
            batch: Batch {
                kind: OpKind::Copy,
                src_dir: loc("file:///l/"),
                entries: vec![dir("a"), obj("c")],
                dst_dir: loc("file:///r/"),
                rename_to: None,
            },
            src_conn: local(),
            dst_conn: local(),
        }]
    );
    assert_eq!(phase(&s), Some(&JobPhase::Planning));
    assert_eq!(s.next_job, 2);
}

#[test]
fn copy_with_empty_selection_does_nothing() {
    let mut s = state();
    assert_eq!(act(&mut s, Action::Copy), vec![]);
    assert_eq!(act(&mut s, Action::Delete), vec![]);
    assert_eq!(s.job, None);
}

#[test]
fn copy_into_same_folder_is_refused() {
    let mut s = with_selection("file:///x/", "file:///x/", vec![obj("a")], &["a"]);
    assert_eq!(act(&mut s, Action::Copy), vec![]);
    assert!(s.status.contains("same folder"), "{}", s.status);
    assert_eq!(s.job, None);
    assert_eq!(act(&mut s, Action::Move), vec![]);
    assert_eq!(s.job, None);
}

#[test]
fn encoded_alike_folders_are_the_same_folder() {
    let mut s = with_selection(
        "file:///x/(a)/",
        "file:///x/%28a%29/",
        vec![obj("f")],
        &["f"],
    );
    assert_eq!(act(&mut s, Action::Copy), vec![]);
    assert!(s.status.contains("same folder"), "{}", s.status);
}

#[test]
fn folder_into_itself_is_refused_whatever_the_encoding() {
    for name in ["a (1)", "a+b"] {
        let dst = format!("file:///x/{name}/b/");
        let mut s = with_selection("file:///x/", &dst, vec![dir(name)], &[name]);
        assert_eq!(act(&mut s, Action::Copy), vec![], "{name}");
        assert_eq!(s.status, "Cannot copy a folder into itself", "{name}");
    }
}

#[test]
fn copy_folder_into_itself_is_refused() {
    let mut s = with_selection("file:///x/", "file:///x/a/b/", vec![dir("a")], &["a"]);
    assert_eq!(act(&mut s, Action::Copy), vec![]);
    assert_eq!(s.status, "Cannot copy a folder into itself");
    assert_eq!(act(&mut s, Action::Move), vec![]);
    assert!(s.status.contains("into itself"), "{}", s.status);
    assert_eq!(s.job, None);
    // A sibling whose name merely starts the same is fine.
    let mut s = with_selection("file:///x/", "file:///x/ab/", vec![dir("a")], &["a"]);
    assert_eq!(act(&mut s, Action::Copy).len(), 1);
}

#[test]
fn operations_ignored_while_job_runs() {
    let mut s = one_selected();
    assert_eq!(act(&mut s, Action::Copy).len(), 1);
    for action in [
        Action::Copy,
        Action::Move,
        Action::StartRename,
        Action::Delete,
    ] {
        assert_eq!(act(&mut s, action), vec![]);
    }
    assert_eq!(s.dialog, None);
    assert_eq!(s.next_job, 2);
}

#[test]
fn operations_ignored_while_dialog_open() {
    let mut s = one_selected();
    act(&mut s, Action::StartRename);
    assert!(matches!(s.dialog, Some(Dialog::Rename { .. })));
    assert_eq!(act(&mut s, Action::Copy), vec![]);
    assert_eq!(act(&mut s, Action::Delete), vec![]);
    assert_eq!(s.job, None);
}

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
fn unchecked_plan_warns() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    let p = plan(
        OpKind::Copy,
        vec![transfer("file:///l/a", "file:///r/a", None)],
        false,
    );
    assert_eq!(planned(&mut s, 1, p.clone()), vec![]);
    assert_eq!(
        s.dialog,
        Some(Dialog::Unchecked {
            kind: OpKind::Copy,
            total: 1,
            dst: "file:///r/".to_owned(),
        })
    );
    assert_eq!(
        answer(&mut s, Answer::Proceed),
        vec![Command::Execute {
            src_conn: local(),
            dst_conn: local(),
            job: JobId(1),
            plan: p,
            on_existing: OnExisting::Overwrite,
        }]
    );
}

#[test]
fn skip_answer_executes_skip() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    let p = plan(
        OpKind::Copy,
        vec![
            transfer("file:///l/a", "file:///r/a", Some(true)),
            transfer("file:///l/b", "file:///r/b", Some(false)),
        ],
        true,
    );
    planned(&mut s, 1, p.clone());
    assert!(matches!(
        s.dialog,
        Some(Dialog::Overwrite {
            existing: 1,
            total: 2,
            ..
        })
    ));
    assert_eq!(
        answer(&mut s, Answer::Skip),
        vec![Command::Execute {
            src_conn: local(),
            dst_conn: local(),
            job: JobId(1),
            plan: p,
            on_existing: OnExisting::Skip,
        }]
    );
}

#[test]
fn cancel_answer_drops_the_job() {
    let mut s = one_selected();
    act(&mut s, Action::Move);
    planned(&mut s, 1, plan(OpKind::Move, vec![], true));
    assert!(s.dialog.is_some());
    assert_eq!(answer(&mut s, Answer::Cancel), vec![]);
    assert_eq!(s.dialog, None);
    assert_eq!(s.job, None);
    // A new operation may start again.
    assert_eq!(act(&mut s, Action::Copy).len(), 1);
    assert_eq!(s.job.as_ref().map(|job| job.id), Some(JobId(2)));
}

#[test]
fn copy_without_existing_runs_at_once() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    assert_eq!(
        planned(&mut s, 1, copy_plan()),
        vec![Command::Execute {
            src_conn: local(),
            dst_conn: local(),
            job: JobId(1),
            plan: copy_plan(),
            on_existing: OnExisting::Overwrite,
        }]
    );
    assert_eq!(s.dialog, None);
    let job = s.job.as_ref().expect("job runs");
    assert_eq!(job.phase, JobPhase::Running);
    assert_eq!(job.total, 1);
}

#[test]
fn stale_events_are_dropped() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    assert_eq!(planned(&mut s, 7, copy_plan()), vec![]);
    assert_eq!(phase(&s), Some(&JobPhase::Planning));
    assert_eq!(finished(&mut s, 7, Outcome::default()), vec![]);
    assert!(s.job.is_some());
}

#[test]
fn move_always_confirms() {
    let mut s = one_selected();
    act(&mut s, Action::Move);
    let p = plan(
        OpKind::Move,
        vec![transfer("file:///l/a", "file:///r/a", Some(false))],
        true,
    );
    assert_eq!(planned(&mut s, 1, p.clone()), vec![]);
    assert_eq!(
        s.dialog,
        Some(Dialog::ConfirmMove {
            total: 1,
            dst: "file:///r/".to_owned(),
        })
    );
    assert_eq!(
        answer(&mut s, Answer::Proceed),
        vec![Command::Execute {
            src_conn: local(),
            dst_conn: local(),
            job: JobId(1),
            plan: p,
            on_existing: OnExisting::Overwrite,
        }]
    );
}

fn delete_plan() -> Plan {
    plan(
        OpKind::Delete,
        vec![
            Item::DeletePrefix {
                url: "s3://media/d/".to_owned(),
                rel: "d".to_owned(),
            },
            Item::DeleteObject {
                url: "s3://media/a".to_owned(),
                rel: "a".to_owned(),
            },
        ],
        true,
    )
}

#[test]
fn bucket_root_delete_is_a_plain_confirm() {
    let mut s = with_selection(
        "s3://media/",
        "file:///r/",
        vec![dir("d"), obj("a")],
        &["d", "a"],
    );
    let commands = act(&mut s, Action::Delete);
    let [Command::Plan { batch, .. }] = commands.as_slice() else {
        panic!("expected one plan, got {commands:?}");
    };
    assert_eq!(batch.dst_dir, batch.src_dir);
    planned(&mut s, 1, delete_plan());
    assert_eq!(
        s.dialog,
        Some(Dialog::ConfirmDelete {
            count: 2,
            folders: 1,
        })
    );
    assert_eq!(
        answer(&mut s, Answer::Proceed),
        vec![Command::Execute {
            src_conn: local(),
            dst_conn: local(),
            job: JobId(1),
            plan: delete_plan(),
            on_existing: OnExisting::Overwrite,
        }]
    );
    assert_eq!(s.dialog, None);
}

#[test]
fn delete_below_root_plain_confirm() {
    let mut s = with_selection("s3://media/p/", "file:///r/", vec![obj("a")], &["a"]);
    act(&mut s, Action::Delete);
    planned(&mut s, 1, delete_plan());
    assert_eq!(
        s.dialog,
        Some(Dialog::ConfirmDelete {
            count: 2,
            folders: 1,
        })
    );
    assert_eq!(answer(&mut s, Answer::Proceed).len(), 1);
    assert_eq!(phase(&s), Some(&JobPhase::Running));
}

#[test]
fn plan_with_only_failures_reports_them() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    let failure = Failure {
        name: "a".to_owned(),
        error: "denied".to_owned(),
    };
    let mut p = plan(OpKind::Copy, vec![], true);
    p.failures.push(failure.clone());
    assert_eq!(planned(&mut s, 1, p), vec![]);
    assert_eq!(s.job, None);
    assert_eq!(
        s.dialog,
        Some(Dialog::Failures {
            kind: OpKind::Copy,
            outcome: Outcome {
                done: 0,
                cancelled: false,
                failures: vec![failure],
            },
        })
    );
    assert_eq!(answer(&mut s, Answer::Proceed), vec![]);
    assert_eq!(s.dialog, None);
}

#[test]
fn progress_updates_the_job() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    planned(&mut s, 1, copy_plan());
    update(
        &mut s,
        Msg::Event(Event::Progress {
            job: JobId(1),
            done: 3,
            total: 9,
            current: "x".to_owned(),
        }),
    );
    let job = s.job.as_ref().expect("job runs");
    assert_eq!((job.done, job.total, job.current.as_str()), (3, 9, "x"));
}

#[test]
fn finished_refreshes_and_reports_failures() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    planned(&mut s, 1, copy_plan());
    let outcome = Outcome {
        done: 1,
        cancelled: false,
        failures: vec![Failure {
            name: "a".to_owned(),
            error: "denied".to_owned(),
        }],
    };
    let commands = finished(&mut s, 1, outcome.clone());
    assert_eq!(
        commands,
        // A copy changes only its destination.
        vec![Command::List {
            conn: local(),
            side: Side::Right,
            seq: 2,
            url: "file:///r/".to_owned(),
            token: None,
        }]
    );
    assert_eq!(s.job, None);
    assert_eq!(
        s.dialog,
        Some(Dialog::Failures {
            kind: OpKind::Copy,
            outcome,
        })
    );
    assert_eq!(s.status, "1 copied; 1 failed");
}

#[test]
fn finished_status_texts() {
    let cases = [
        (Action::Copy, OpKind::Copy, false, "4 copied", 1),
        (Action::Move, OpKind::Move, false, "4 moved", 2),
        (Action::Delete, OpKind::Delete, false, "4 deleted", 1),
        (
            Action::Copy,
            OpKind::Copy,
            true,
            "Cancelled after 4 of 9",
            1,
        ),
    ];
    for (action, kind, cancelled, want, refreshed) in cases {
        let mut s = one_selected();
        act(&mut s, action);
        planned(&mut s, 1, plan(kind, vec![], true));
        if s.dialog.is_some() {
            answer(&mut s, Answer::Proceed);
        }
        update(
            &mut s,
            Msg::Event(Event::Progress {
                job: JobId(1),
                done: 4,
                total: 9,
                current: String::new(),
            }),
        );
        let outcome = Outcome {
            done: 4,
            cancelled,
            failures: Vec::new(),
        };
        assert_eq!(finished(&mut s, 1, outcome).len(), refreshed);
        assert_eq!(s.status, want);
        assert_eq!(s.dialog, None);
    }
}

#[test]
fn cancel_job_sends_abort() {
    let mut s = one_selected();
    assert_eq!(act(&mut s, Action::CancelJob), vec![]);
    act(&mut s, Action::Copy);
    assert_eq!(
        act(&mut s, Action::CancelJob),
        vec![Command::Abort(JobId(1))]
    );
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    planned(&mut s, 1, copy_plan());
    assert_eq!(phase(&s), Some(&JobPhase::Running));
    assert_eq!(
        act(&mut s, Action::CancelJob),
        vec![Command::Abort(JobId(1))]
    );
}

#[test]
fn worker_gone_blocks_operations() {
    let mut s = one_selected();
    update(&mut s, Msg::Event(Event::WorkerGone));
    assert!(!s.worker_alive);
    s.status.clear();
    for action in [
        Action::Copy,
        Action::Move,
        Action::StartRename,
        Action::Delete,
    ] {
        assert_eq!(act(&mut s, action.clone()), vec![], "{action:?}");
        assert!(!s.status.is_empty(), "{action:?}");
        s.status.clear();
    }
    assert_eq!(s.job, None);
    assert_eq!(s.dialog, None);
}

#[test]
fn selecting_an_object_leaves_a_same_named_folder_alone() {
    let mut s = state();
    update(
        &mut s,
        page(Side::Left, 1, true, vec![dir("x"), obj("x")], None),
    );
    act(
        &mut s,
        Action::Select(Side::Left, SelectOp::Only(obj("x").key())),
    );
    let commands = act(&mut s, Action::Delete);
    let [Command::Plan { batch, .. }] = commands.as_slice() else {
        panic!("expected one plan: {commands:?}");
    };
    assert_eq!(batch.entries, vec![obj("x")]);
}

#[test]
fn move_onto_existing_names_the_move() {
    let mut s = one_selected();
    act(&mut s, Action::Move);
    let p = plan(
        OpKind::Move,
        vec![transfer("file:///l/a", "file:///r/a", Some(true))],
        true,
    );
    assert_eq!(planned(&mut s, 1, p), vec![]);
    assert_eq!(
        s.dialog,
        Some(Dialog::Overwrite {
            kind: OpKind::Move,
            existing: 1,
            total: 1,
            dst: "file:///r/".to_owned(),
        })
    );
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

#[test]
fn typed_address_survives_the_refresh_after_a_job() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    planned(&mut s, 1, copy_plan());
    act(
        &mut s,
        Action::AddressEdited(Side::Right, "s3://other/".into()),
    );
    s.panels[1].address_error = Some("bad".to_owned());
    let outcome = Outcome {
        done: 1,
        cancelled: false,
        failures: Vec::new(),
    };
    assert_eq!(finished(&mut s, 1, outcome).len(), 1);
    assert_eq!(s.panels[1].address_text, "s3://other/");
    assert_eq!(s.panels[1].address_error.as_deref(), Some("bad"));
    assert!(s.panels[1].loading);
}

#[test]
fn finished_refreshes_a_panel_above_or_below_the_changed_folder() {
    // The copy lands in `file:///r/x/`; the right panel shows its parent, the
    // left one an unrelated folder, so only the right one is listed again.
    let mut s = one_selected();
    s.panels[1].location = loc("file:///r/x/y/");
    act(&mut s, Action::Copy);
    planned(&mut s, 1, copy_plan());
    s.job.as_mut().expect("job").dst_dir = loc("file:///r/x/");
    let outcome = Outcome {
        done: 1,
        cancelled: false,
        failures: Vec::new(),
    };
    let commands = finished(&mut s, 1, outcome);
    assert!(matches!(
        commands.as_slice(),
        [Command::List {
            side: Side::Right,
            ..
        }]
    ));
}

#[test]
fn a_panel_the_job_did_not_touch_keeps_its_pages() {
    let mut s = one_selected();
    s.panels[1].next = Some("more".to_owned());
    act(&mut s, Action::Delete);
    planned(&mut s, 1, plan(OpKind::Delete, vec![], true));
    if s.dialog.is_some() {
        answer(&mut s, Answer::Proceed);
    }
    let outcome = Outcome {
        done: 1,
        cancelled: false,
        failures: Vec::new(),
    };
    let commands = finished(&mut s, 1, outcome);
    assert!(matches!(
        commands.as_slice(),
        [Command::List {
            side: Side::Left,
            ..
        }]
    ));
    assert_eq!(s.panels[1].next.as_deref(), Some("more"));
}

#[test]
fn cancel_during_planning_drops_the_plan() {
    let mut s = one_selected();
    act(&mut s, Action::Copy);
    assert_eq!(
        act(&mut s, Action::CancelJob),
        vec![Command::Abort(JobId(1))]
    );
    assert_eq!(planned(&mut s, 1, copy_plan()), vec![]);
    assert_eq!(s.job, None);
    assert_eq!(s.dialog, None);
    assert_eq!(s.status, "Cancelled");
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
                url: format!("file:///l/{name}/"),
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
            url: url.to_owned(),
            result,
        })
    };
    let commands = update(&mut s, made(Ok(true)));
    assert!(matches!(
        commands.as_slice(),
        [Command::List { side: Side::Left, url: listed, .. }] if listed == url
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
            url: url.to_owned(),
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
            [Command::List { side: Side::Left, url, .. }] if url == "s3://b/p/x/y/"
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
