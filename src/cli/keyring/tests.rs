use super::*;

fn sources(file: Option<&str>, command: Option<&str>) -> KeySources {
    KeySources {
        file: file.map(PathBuf::from),
        command: command.map(OsString::from),
    }
}

#[test]
fn status_reads_standard_input_unless_configured_and_refuses_a_terminal() {
    assert_eq!(
        status_input(false, false).expect("stdin"),
        StatusInput::Stdin
    );
    assert_eq!(
        status_input(true, false).expect("configured"),
        StatusInput::Configured
    );
    // `--configured` does not read standard input, so a terminal is fine.
    assert_eq!(
        status_input(true, true).expect("configured"),
        StatusInput::Configured
    );
    assert!(matches!(
        status_input(false, true),
        Err(CliError::KeyringStatusTerminal)
    ));
}

#[test]
fn a_terminal_stdin_is_refused() {
    assert!(matches!(
        require_piped_stdin(true),
        Err(CliError::KeyringStdinTerminal)
    ));
    assert!(require_piped_stdin(false).is_ok());
}

#[test]
fn no_source_is_plain_operation() {
    assert_eq!(source(sources(None, None)).expect("source"), None);
}

#[test]
fn a_file_is_a_file_source() {
    assert_eq!(
        source(sources(Some("ring"), None)).expect("source"),
        Some(Source::File("ring".into()))
    );
}

#[test]
fn a_command_is_a_command_source() {
    assert_eq!(
        source(sources(None, Some("cat ring"))).expect("source"),
        Some(Source::Command("cat ring".into()))
    );
}

#[test]
fn an_empty_command_counts_as_unset() {
    assert_eq!(source(sources(None, Some(""))).expect("source"), None);
    // It does not conflict with a file either.
    assert_eq!(
        source(sources(Some("ring"), Some(""))).expect("source"),
        Some(Source::File("ring".into()))
    );
}

#[test]
fn both_sources_conflict() {
    assert!(matches!(
        source(sources(Some("ring"), Some("cat ring"))),
        Err(CliError::KeyringSourcesConflict)
    ));
}

#[tokio::test]
async fn config_is_plain_only_when_encryption_is_not_required() {
    assert!(matches!(config(None, false).await, Ok(None)));
    assert!(matches!(
        config(None, true).await,
        Err(CliError::EncryptionRequired)
    ));
}

#[cfg(unix)]
mod command {
    use super::*;
    use std::ffi::OsStr;
    use std::time::Instant;
    use tempfile::tempdir;

    const LONG: Duration = Duration::from_secs(30);

    async fn run(command: &str, timeout: Duration) -> Result<crate::encryption::Keyring, CliError> {
        run_command(OsStr::new(command), timeout).await
    }

    #[tokio::test]
    async fn a_command_that_prints_a_keyring_is_parsed() {
        let text =
            crate::encryption::new_keyring("kek", chrono::NaiveDate::default()).expect("keyring");
        let dir = tempdir().expect("dir");
        let file = dir.path().join("ring");
        std::fs::write(&file, text.as_bytes()).expect("write");
        let ring = run(&format!("cat '{}'", file.display()), LONG)
            .await
            .expect("run");
        assert_eq!(ring.status().keys.len(), 1);
    }

    #[tokio::test]
    async fn a_command_that_outlives_the_timeout_is_killed() {
        let start = Instant::now();
        let err = run("sleep 20", Duration::from_millis(200))
            .await
            .expect_err("timeout");
        assert!(matches!(err, CliError::KeyringCommandTimeout(_)), "{err:?}");
        assert!(start.elapsed() < Duration::from_secs(10));

        // One that prints and then keeps running is also cut off.
        let err = run("echo osc-keyring-v1; sleep 20", Duration::from_millis(200))
            .await
            .expect_err("timeout");
        assert!(matches!(err, CliError::KeyringCommandTimeout(_)), "{err:?}");
    }

    #[tokio::test]
    async fn a_failing_command_reports_its_status_not_its_output() {
        let err = run("echo hush; exit 7", LONG).await.expect_err("failed");
        let CliError::KeyringCommandStatus(status) = &err else {
            panic!("{err:?}");
        };
        assert!(status.contains('7'), "{status}");
        assert!(!err.to_string().contains("hush"));
    }

    #[tokio::test]
    async fn too_much_output_and_bad_text_are_errors() {
        let err = run("head -c 65537 /dev/zero", LONG).await.expect_err("big");
        assert!(matches!(err, CliError::KeyringCommandTooLarge), "{err:?}");
        // Exactly the cap is read in full (and then fails to parse).
        let err = run("head -c 65536 /dev/zero | tr '\\0' ' '", LONG)
            .await
            .expect_err("blank");
        assert!(matches!(err, CliError::Key(_)), "{err:?}");
        let err = run("printf '\\377'", LONG).await.expect_err("bytes");
        assert!(matches!(err, CliError::KeyringCommandNotUtf8), "{err:?}");
    }

    #[tokio::test]
    async fn a_missing_command_is_a_status_error() {
        let err = run("exit 127", LONG).await.expect_err("missing");
        assert!(matches!(err, CliError::KeyringCommandStatus(_)), "{err:?}");
    }

    #[tokio::test]
    async fn dropping_the_future_kills_the_command() {
        let dir = tempdir().expect("dir");
        let pid_file = dir.path().join("pid");
        // `exec`, so that the shell's pid is the sleeper's.
        let command = format!("echo $$ > '{}'; exec sleep 20", pid_file.display());
        let pending = run(&command, LONG);
        let pid = tokio::time::timeout(Duration::from_secs(10), async {
            let mut pending = std::pin::pin!(pending);
            loop {
                tokio::select! {
                    _ = &mut pending => panic!("the command ended"),
                    () = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
                if let Ok(text) = std::fs::read_to_string(&pid_file)
                    && let Ok(pid) = text.trim().parse::<u32>()
                {
                    break pid;
                }
            }
        })
        .await
        .expect("the command started");
        // The future is dropped when the block above ends.
        let stat = format!("/proc/{pid}/stat");
        let gone = || {
            std::fs::read_to_string(&stat).map_or(true, |s| {
                s.rsplit_once(')')
                    .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z'))
            })
        };
        let waited = Instant::now();
        while !gone() {
            assert!(waited.elapsed() < Duration::from_secs(10), "still running");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
