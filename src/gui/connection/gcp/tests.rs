use super::super::tests::{host, write};
use super::*;

const ADC: &str = r#"{"type":"authorized_user","client_secret":"hunter2","refresh_token":"r"}"#;

fn scan(host: &Host) -> Discovery {
    let mut out = Discovery::default();
    configurations(host, &mut out);
    out
}

#[test]
fn the_ini_reader_handles_sections_comments_and_spacing() {
    let text = "# c\n; c\n[core]\nproject=p1\naccount = a\n\n[auth]\n  project = no\n\
                    credential_file_override =  /k.json \n[core]\nproject = later\n";
    assert_eq!(ini_get(text, "core", "project"), Some("p1"));
    assert_eq!(
        ini_get(text, "auth", "credential_file_override"),
        Some("/k.json")
    );
    assert_eq!(ini_get(text, "auth", "project"), Some("no"));
    assert_eq!(ini_get(text, "core", "missing"), None);
    assert_eq!(ini_get(text, "other", "project"), None);
}

#[test]
fn configurations_share_the_adc_file_and_may_override_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gcloud = dir.path().join(".config/gcloud");
    write(&gcloud.join("application_default_credentials.json"), ADC);
    write(
        &gcloud.join("configurations/config_work"),
        "[core]\nproject = work-1\n",
    );
    let key = dir.path().join("sa.json");
    write(&key, r#"{"type":"service_account","private_key":"x"}"#);
    write(
        &gcloud.join("configurations/config_alpha"),
        &format!(
            "[core]\nproject = a-1\n[auth]\ncredential_file_override = {}\n",
            key.display()
        ),
    );
    write(&gcloud.join("configurations/config_noproject"), "[core]\n");
    write(&gcloud.join("configurations/ignored"), "[core]\n");
    let found = scan(&host(dir.path(), &[]));
    assert!(found.notes.is_empty(), "{:?}", found.notes);
    let got: Vec<_> = found
        .connections
        .iter()
        .map(|c| (c.id.as_str(), c.label.as_str(), &c.source))
        .collect();
    let adc = gcloud.join("application_default_credentials.json");
    let source = |credentials: &PathBuf, project: Option<&str>| Source::Gcs {
        credentials: credentials.clone(),
        project: project.map(str::to_owned),
    };
    assert_eq!(
        got,
        [
            (
                "gcs-gcloud:alpha",
                "GCS · alpha (a-1)",
                &source(&key, Some("a-1"))
            ),
            (
                "gcs-gcloud:noproject",
                "GCS · noproject",
                &source(&adc, None)
            ),
            (
                "gcs-gcloud:work",
                "GCS · work (work-1)",
                &source(&adc, Some("work-1"))
            ),
        ]
    );
    assert_eq!(found.connections[0].login, Some(Login::Command(LOGIN)));
    assert!(!format!("{found:?}").contains("hunter2"));
}

#[test]
fn cloudsdk_config_moves_the_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let custom = dir.path().join("custom");
    write(&custom.join("application_default_credentials.json"), ADC);
    write(
        &custom.join("configurations/config_default"),
        "[core]\nproject = p\n",
    );
    let found = scan(&host(
        dir.path(),
        &[("CLOUDSDK_CONFIG", custom.to_str().expect("utf8"))],
    ));
    assert_eq!(found.connections.len(), 1);
}

#[test]
fn an_unsupported_credentials_type_is_a_note() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gcloud = dir.path().join(".config/gcloud");
    write(
        &gcloud.join("application_default_credentials.json"),
        r#"{"type":"external_account"}"#,
    );
    write(&gcloud.join("configurations/config_default"), "[core]\n");
    let found = scan(&host(dir.path(), &[]));
    assert_eq!(found.connections, Vec::new());
    assert_eq!(found.notes.len(), 1);
    assert!(
        found.notes[0].contains("external_account"),
        "{:?}",
        found.notes
    );
}

#[test]
fn oversized_configuration_and_credentials_are_ignored() {
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials = dir.path().join("credentials.json");
    write(
        &credentials,
        &format!(
            "{{\"type\":\"authorized_user\",\"padding\":\"{}\"}}",
            "x".repeat(1024 * 1024)
        ),
    );
    assert_eq!(credential_type(&credentials), None);

    let gcloud = dir.path().join(".config/gcloud");
    write(&gcloud.join("application_default_credentials.json"), ADC);
    write(
        &gcloud.join("configurations/config_default"),
        &format!("[core]\nproject = p\n# {}", "x".repeat(1024 * 1024)),
    );
    assert_eq!(scan(&host(dir.path(), &[])).connections, Vec::new());
}

#[test]
fn no_credentials_is_a_note_with_the_login_command() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gcloud = dir.path().join(".config/gcloud");
    write(
        &gcloud.join("configurations/config_default"),
        "[core]\nproject = p\n",
    );
    let found = scan(&host(dir.path(), &[]));
    assert_eq!(found.connections, Vec::new());
    assert_eq!(
        found.notes,
        [
            "GCS: no credentials for gcloud configuration default; run `gcloud auth application-default login`"
        ]
    );
}

#[test]
fn the_environment_connection_needs_a_gcs_variable() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(env(&host(dir.path(), &[("GOOGLE_CLOUD_PROJECT", "p")])).is_none());
    for key in [
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_SERVICE_ACCOUNT",
        "GOOGLE_SERVICE_ACCOUNT_PATH",
        "GOOGLE_SERVICE_ACCOUNT_KEY",
        "GOOGLE_BEARER_TOKEN",
        "GOOGLE_BASE_URL",
        "GCS_BASE_URL",
    ] {
        let found = env(&host(dir.path(), &[(key, "v")])).expect(key);
        assert_eq!(
            (found.id.as_str(), found.provider),
            ("gcs-env", Provider::Gcs)
        );
    }
}
