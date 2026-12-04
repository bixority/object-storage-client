use super::*;

#[test]
fn the_guard_removes_its_file_unless_disarmed() {
    let dir = tempfile::tempdir().expect("dir");
    let (gone, kept) = (dir.path().join("gone"), dir.path().join("kept"));
    std::fs::write(&gone, b"x").expect("write");
    std::fs::write(&kept, b"x").expect("write");
    drop(RemoveOnDrop::new(gone.clone()));
    let mut guard = RemoveOnDrop::new(kept.clone());
    assert_eq!(guard.path(), kept);
    guard.disarm();
    drop(guard);
    assert!(!gone.exists() && kept.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_bare_name_syncs_the_current_directory() {
    sync_parent(PathBuf::from("a")).await.expect("sync");
}

#[test]
fn new_file_gets_default_less_umask_after_private_staging() {
    assert_eq!(
        modes(None, 1000, None, false, || Some(0o022)),
        (Some(0o600), Some(0o644))
    );
    assert_eq!(
        modes(None, 1000, None, false, || Some(0o077)),
        (Some(0o600), Some(0o600))
    );
}

/// The default creation mode of a new file in `dir`, learned without the
/// crate's probe.
#[cfg(unix)]
fn default_mode_in(dir: &std::path::Path) -> u32 {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let path = dir.join("independent-probe");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o666)
        .open(&path)
        .expect("probe");
    let mode = file.metadata().expect("meta").permissions().mode() & 0o777;
    std::fs::remove_file(path).expect("remove");
    mode
}

#[cfg(unix)]
#[test]
fn the_probe_learns_the_umask_and_leaves_no_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    // The parent directory does not exist yet: the probe uses the nearest
    // one that does.
    let path = dir.path().join("missing/new");
    PROBE_ONLY.lock().expect("lock").push(path.clone());
    let umask = umask_near(&path);
    PROBE_ONLY.lock().expect("lock").retain(|p| *p != path);

    assert_eq!(umask, Some(!default_mode_in(dir.path()) & 0o777));
    assert_eq!(std::fs::read_dir(dir.path()).expect("dir").count(), 0);
}

#[test]
fn a_move_takes_the_source_bits_over_an_owned_destination() {
    // A cross-device move gives what a rename gives: the source's bits,
    // without setuid, setgid and sticky, whatever it replaces.
    assert_eq!(
        modes(Some((0o100_644, 1000)), 1000, Some(0o104_600), true, || {
            Some(0o022)
        }),
        (Some(0o600), Some(0o600))
    );
    assert_eq!(
        modes(None, 1000, Some(0o100_666), true, || Some(0o077)),
        (Some(0o600), Some(0o666))
    );
    // The same copy keeps the destination's bits.
    assert_eq!(
        modes(Some((0o100_644, 1000)), 1000, Some(0o600), false, || Some(
            0o022
        )),
        (Some(0o600), Some(0o644))
    );
    // Without a known source a move is not special.
    assert_eq!(
        modes(Some((0o100_644, 1000)), 1000, None, true, || Some(0o022)),
        (Some(0o600), Some(0o644))
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_default_acl_makes_the_probe_decide_the_umask() {
    let dir = tempfile::tempdir().expect("tempdir");
    let set = std::process::Command::new("setfacl")
        .args(["-d", "-m", "o::---"])
        .arg(dir.path())
        .output();
    if !set.is_ok_and(|o| o.status.success()) {
        eprintln!("skipped: setfacl or ACL support is missing");
        return;
    }
    let path = dir.path().join("new");
    assert!(has_default_acl(&path));
    let umask = umask_near(&path).expect("umask");
    assert_eq!(umask, !default_mode_in(dir.path()) & 0o777);
    assert_eq!(umask & 0o007, 0o007, "others stay locked out");
    assert!(!has_default_acl(&std::env::temp_dir().join("x")) || umask != 0);
}

#[cfg(unix)]
#[test]
fn a_failed_probe_falls_back_to_the_core_umask_rule() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("new");
    PROBE_ONLY.lock().expect("lock").push(path.clone());
    PROBE_FAULTS.lock().expect("lock").push(path.clone());
    let umask = umask_near(&path);
    PROBE_ONLY.lock().expect("lock").retain(|p| *p != path);
    PROBE_FAULTS.lock().expect("lock").retain(|p| *p != path);

    assert_eq!(umask, None);
    assert_eq!(
        modes(None, 1000, Some(0o600), false, || umask),
        (Some(0o600), None)
    );
    assert_eq!(std::fs::read_dir(dir.path()).expect("dir").count(), 0);
}

#[test]
fn an_unknown_umask_creates_with_the_source_bits() {
    assert_eq!(
        modes(None, 1000, Some(0o600), false, || None),
        (Some(0o600), None)
    );
    assert_eq!(
        modes(None, 1000, Some(0o104_755), false, || None),
        (Some(0o755), None)
    );
    assert_eq!(modes(None, 1000, None, false, || None), (None, None));
}

#[test]
fn own_destination_keeps_its_mode_without_special_bits() {
    assert_eq!(
        modes(Some((0o104_600, 1000)), 1000, None, false, || None),
        (Some(0o600), Some(0o600))
    );
    assert_eq!(
        modes(Some((0o100_640, 1000)), 1000, Some(0o600), false, || Some(
            0o022
        )),
        (Some(0o600), Some(0o640))
    );
}

#[test]
fn foreign_destination_is_treated_as_new() {
    assert_eq!(
        modes(Some((0o100_666, 0)), 1000, None, false, || Some(0o022)),
        (Some(0o600), Some(0o644))
    );
}

#[test]
fn copy_takes_source_mode_less_umask() {
    assert_eq!(
        modes(None, 1000, Some(0o104_755), false, || Some(0o022)),
        (Some(0o600), Some(0o755))
    );
    assert_eq!(
        modes(None, 1000, Some(0o600), false, || Some(0o022)),
        (Some(0o600), Some(0o600))
    );
}

#[test]
fn the_umask_is_learned_only_when_the_result_depends_on_it() {
    let never = || -> Option<u32> { panic!("the umask is not needed") };
    // A move with a known source, and a file we own, ignore the umask.
    assert_eq!(
        modes(None, 1000, Some(0o640), true, never),
        (Some(0o600), Some(0o640))
    );
    assert_eq!(
        modes(Some((0o100_644, 1000)), 1000, None, false, never),
        (Some(0o600), Some(0o644))
    );
    // A new file needs it, once.
    let mut calls = 0;
    let _ = modes(None, 1000, None, false, || {
        calls += 1;
        Some(0o022)
    });
    assert_eq!(calls, 1);
}
