use super::*;
use crate::gui::connection::Source;
use std::path::PathBuf;

fn connection(provider: Provider, source: Source) -> Connection {
    Connection {
        id: "t".into(),
        label: "t".into(),
        provider,
        source,
        login: None,
    }
}

/// The state of an S3 store configured by exactly `pairs`.
fn s3(pairs: &[(&str, &str)]) -> TlsState {
    let vars = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    state_of("s3", &Vars::map(vars))
}

#[test]
fn tls_state_is_computed_once_per_connection() {
    let ctx = egui::Context::default();
    let conn = Arc::new(Connection::local());
    let calls = std::cell::Cell::new(0);
    let draw = |c: &Arc<Connection>| {
        cached_tls_state(&ctx, Side::Left, c, |c| {
            calls.set(calls.get() + 1);
            tls_state(c)
        })
    };
    assert_eq!(draw(&conn), TlsState::Plain);
    assert_eq!(draw(&conn), TlsState::Plain);
    assert_eq!(calls.get(), 1);
    // A new definition (a new Arc) is computed again.
    assert_eq!(draw(&Arc::new(Connection::local())), TlsState::Plain);
    assert_eq!(calls.get(), 2);
}

#[test]
fn local_is_plain() {
    let c = Connection::local();
    assert_eq!(tls_state(&c), TlsState::Plain);
}

#[test]
fn default_s3_is_verified() {
    assert_eq!(s3(&[]), TlsState::Verified);
}

#[test]
fn s3_with_an_http_endpoint_is_plain() {
    assert_eq!(
        s3(&[("S3_ENDPOINT", "http://127.0.0.1:9000")]),
        TlsState::Plain
    );
    // Allowing invalid certificates changes nothing without TLS.
    assert_eq!(
        s3(&[
            ("S3_ENDPOINT", "http://127.0.0.1:9000"),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ]),
        TlsState::Plain
    );
}

#[test]
fn s3_with_an_https_endpoint_is_verified() {
    assert_eq!(
        s3(&[("S3_ENDPOINT", "https://minio.example")]),
        TlsState::Verified
    );
}

#[test]
fn s3_with_invalid_certificates_allowed_is_unverified() {
    assert_eq!(
        s3(&[
            ("S3_ENDPOINT", "https://minio.example"),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ]),
        TlsState::Unverified
    );
    assert_eq!(
        s3(&[("AWS_ALLOW_INVALID_CERTIFICATES", "true")]),
        TlsState::Unverified
    );
}

/// An AWS profile connection whose config file names `endpoint`.
fn profile_with_endpoint(endpoint: Option<&str>) -> Connection {
    connection(
        Provider::S3,
        Source::AwsProfile {
            name: "dev".into(),
            config: None,
            credentials: None,
            process_endpoint: false,
            regions: Vec::new(),
            endpoint: endpoint.map(str::to_owned),
        },
    )
}

#[test]
fn profile_endpoint_decides_the_tls_state() {
    assert_eq!(
        tls_state(&profile_with_endpoint(Some("http://minio.local:9000"))),
        TlsState::Plain
    );
    assert_eq!(
        tls_state(&profile_with_endpoint(Some("https://minio.example"))),
        TlsState::Verified
    );
    // No endpoint in the profile: the default AWS https endpoint.
    assert_eq!(tls_state(&profile_with_endpoint(None)), TlsState::Verified);
}

#[test]
fn azure_cli_is_verified() {
    let c = connection(
        Provider::Azure,
        Source::AzureCli {
            account: "acct".into(),
            endpoint: "https://acct.blob.core.windows.net".into(),
        },
    );
    assert_eq!(tls_state(&c), TlsState::Verified);
}

#[test]
fn azure_cli_with_an_http_endpoint_is_plain() {
    let c = connection(
        Provider::Azure,
        Source::AzureCli {
            account: "acct".into(),
            endpoint: "http://127.0.0.1:10000/acct".into(),
        },
    );
    assert_eq!(tls_state(&c), TlsState::Plain);
}

#[test]
fn gcs_defaults_to_verified() {
    let c = connection(
        Provider::Gcs,
        Source::Gcs {
            credentials: PathBuf::from("/nonexistent/creds.json"),
            project: None,
        },
    );
    assert_eq!(tls_state(&c), TlsState::Verified);
}

#[test]
fn tls_text_names_each_state() {
    assert_eq!(tls_icon(TlsState::Verified), "🛡️");
    assert_eq!(tls_hover(TlsState::Verified), "TLS: certificate verified");
    assert_eq!(tls_icon(TlsState::Unverified), "⚠️");
    assert_eq!(
        tls_hover(TlsState::Unverified),
        "TLS: certificate not verified"
    );
    assert_eq!(tls_icon(TlsState::Plain), "◌");
    assert_eq!(tls_hover(TlsState::Plain), "No TLS: plain connection");
}

#[test]
fn encryption_text_and_glyph() {
    assert_eq!(encryption_icon(Encryption::Off), "⊘");
    assert_eq!(
        encryption_hover(Encryption::Off),
        "Client-side encryption off"
    );
    assert_eq!(encryption_icon(Encryption::File), "🔑");
    assert_eq!(
        encryption_hover(Encryption::File),
        "Client-side encryption on · keyring file"
    );
    assert_eq!(encryption_icon(Encryption::Command), "🔑");
    assert_eq!(
        encryption_hover(Encryption::Command),
        "Client-side encryption on · keyring command"
    );
}
