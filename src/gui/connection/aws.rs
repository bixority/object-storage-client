//! AWS connections: the environment and the profiles in `~/.aws`.

use super::{Connection, Discovery, Host, Login, Provider, Source, SsoLogin};
use crate::backend::{profile_chain, profile_files_at, profile_settings_of};
use aws_config::profile::{Profile, ProfileSet};
use aws_types::os_shim_internal::Fs;
use futures::FutureExt;
use std::path::PathBuf;

/// The scope the AWS CLI registers a session with when it names none.
const DEFAULT_SCOPE: &str = "sso:account:access";

/// The keys that give a profile a credential source in the AWS SDK; a profile
/// with none of them fails with "no credentials found", as with the AWS CLI.
const CREDENTIAL_KEYS: [&str; 13] = [
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "credential_process",
    "credential_source",
    "login_session",
    "role_arn",
    "web_identity_token_file",
    "sso_session",
    "sso_start_url",
    "sso_account_id",
    "sso_role_name",
    "sso_region",
];

/// The first key a profile sets decides its label hint.
const HINTS: [(&str, &str); 5] = [
    ("sso_session", " · SSO"),
    ("sso_start_url", " · SSO"),
    ("role_arn", " · role"),
    ("credential_process", " · process"),
    ("aws_access_key_id", " · keys"),
];

/// The region variables the S3 backend reads, which a profile connection
/// takes from the process environment as the AWS CLI does.
const REGION_VARS: [&str; 3] = ["S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"];

/// The environment connection, when the variables hold credentials or an
/// endpoint.
pub(super) fn env(host: &Host) -> Option<Connection> {
    host.any(&[
        "AWS_ACCESS_KEY_ID",
        "S3_ACCESS_KEY_ID",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "S3_ENDPOINT",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ])
    .then(|| Connection::env("aws-env", "AWS · environment", Provider::S3))
}

/// One connection per profile of the config and credentials files, sorted by
/// name. The files are those the AWS CLI reads (`AWS_CONFIG_FILE` and
/// `AWS_SHARED_CREDENTIALS_FILE` honoured). A profile without credentials
/// (only settings such as `region`) is left out and named in a note.
pub(super) fn profiles(host: &Host, out: &mut Discovery) {
    let file = |var: &str, default: &str| -> Option<PathBuf> {
        let path = host.var(var).map_or_else(
            || host.home().map(|home| home.join(".aws").join(default)),
            |v| Some(host.path(&v)),
        )?;
        path.is_file().then_some(path)
    };
    let config = file("AWS_CONFIG_FILE", "config");
    let credentials = file("AWS_SHARED_CREDENTIALS_FILE", "credentials");
    // The files every connection's client reads, loaded once: the profiles and
    // their endpoints all come from this one set.
    let files = profile_files_at(config.as_deref(), credentials.as_deref());
    // The loader only does blocking file reads, so one poll completes it.
    let loaded = aws_config::profile::load(&Fs::real(), &host.env, &files, None).now_or_never();
    let set = match loaded
        .ok_or_else(|| "the loader did not finish".to_owned())
        .and_then(|result| result.map_err(|e| e.to_string()))
    {
        Ok(set) => set,
        Err(why) => {
            out.notes
                .push(format!("AWS profiles could not be read: {why}"));
            return;
        }
    };

    let mut listed: Vec<&Profile> = set.profiles().filter_map(|n| set.get_profile(n)).collect();
    listed.sort_unstable_by_key(|profile| profile.name());
    // The same for every profile.
    let process_endpoint = host.any(&["AWS_ENDPOINT_URL"]);
    let regions: Vec<(&'static str, String)> = REGION_VARS
        .iter()
        .filter_map(|key| Some((*key, host.var(key)?)))
        .collect();
    let mut without = Vec::new();
    for profile in listed {
        let name = profile.name();
        if !CREDENTIAL_KEYS.iter().any(|key| profile.get(key).is_some()) {
            without.push(name);
            continue;
        }
        out.notes.extend(misplaced_sso_keys(name, profile));
        let hint = HINTS
            .iter()
            .find(|(key, _)| profile.get(key).is_some())
            .map_or("", |(_, hint)| hint);
        out.connections.push(Connection {
            id: format!("aws-profile:{name}"),
            label: format!("AWS · {name}{hint}"),
            provider: Provider::S3,
            source: Source::AwsProfile {
                name: name.to_owned(),
                config: config.clone(),
                credentials: credentials.clone(),
                process_endpoint,
                regions: regions.clone(),
                // Read now, so the TLS indicator never reads files while drawing.
                endpoint: profile_settings_of(&set, name, false).s3_endpoint,
            },
            login: sso_login(&set, name).map(Login::AwsSso),
        });
    }
    if !without.is_empty() {
        out.notes.push(format!(
            "AWS profiles without credentials: {}; add keys or SSO settings to use them",
            without.join(", ")
        ));
    }
}

/// The note for a profile that sets `sso_start_url` or `sso_region` next to
/// `sso_session`; they belong in the session section.
fn misplaced_sso_keys(name: &str, profile: &Profile) -> Option<String> {
    let session = profile.get("sso_session")?;
    let keys: Vec<&str> = ["sso_start_url", "sso_region"]
        .into_iter()
        .filter(|key| profile.get(key).is_some())
        .collect();
    (!keys.is_empty()).then(|| {
        format!(
            "AWS profile {name} sets {} next to sso_session {session}; \
             remove them from the profile, they belong in [sso-session {session}]",
            keys.join(" and ")
        )
    })
}

/// Whether `profile` names SSO settings itself.
fn is_sso(profile: &Profile) -> bool {
    profile.get("sso_session").is_some() || profile.get("sso_start_url").is_some()
}

/// The device-login settings of an SSO profile, or of the SSO profile a role
/// profile takes its credentials from (`source_profile`, a few hops at most):
/// from its `sso-session` section when it names one, else (legacy) from the
/// profile itself.
fn sso_login(set: &ProfileSet, name: &str) -> Option<SsoLogin> {
    let profile = profile_chain(set, name).take(5).find(|p| is_sso(p))?;
    if let Some(session_name) = profile.get("sso_session") {
        let session = set.sso_session(session_name)?;
        let scopes: Vec<String> = session
            .get("sso_registration_scopes")
            .map(|s| {
                s.split(|c: char| c == ',' || c.is_whitespace())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .filter(|s: &Vec<String>| !s.is_empty())
            .unwrap_or_else(|| vec![DEFAULT_SCOPE.to_owned()]);
        return Some(SsoLogin {
            identifier: session_name.to_owned(),
            start_url: session.get("sso_start_url")?.to_owned(),
            region: session.get("sso_region")?.to_owned(),
            scopes,
        });
    }
    let start_url = profile.get("sso_start_url")?;
    Some(SsoLogin {
        identifier: start_url.to_owned(),
        start_url: start_url.to_owned(),
        region: profile.get("sso_region")?.to_owned(),
        scopes: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::super::tests::{host, write};
    use super::*;
    use std::fmt::Write as _;

    const CONFIG: &str = "\
[default]
region = us-east-1
aws_access_key_id = AKIDDEFAULT
aws_secret_access_key = topsecret

[profile sso]
sso_session = corp
sso_account_id = 123456789012
sso_role_name = Admin

[sso-session corp]
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1
sso_registration_scopes = sso:account:access, extra:scope

[profile bare-session]
sso_session = bare

[sso-session bare]
sso_start_url = https://bare.awsapps.com/start
sso_region = us-west-2

[profile legacy]
sso_start_url = https://old.awsapps.com/start
sso_region = us-east-2
sso_account_id = 123456789012
sso_role_name = Admin

[profile role]
role_arn = arn:aws:iam::123456789012:role/x
source_profile = default

[profile role-on-sso]
role_arn = arn:aws:iam::123456789012:role/y
source_profile = sso

[profile proc]
credential_process = /bin/true

[profile minio]
endpoint_url = http://minio.local:9000
aws_access_key_id = minio
aws_secret_access_key = minio123
";

    fn scan(host: &Host) -> Discovery {
        let mut out = Discovery::default();
        profiles(host, &mut out);
        out
    }

    fn find<'a>(found: &'a Discovery, name: &str) -> &'a Connection {
        found
            .connections
            .iter()
            .find(|c| c.id == format!("aws-profile:{name}"))
            .expect(name)
    }

    #[test]
    fn every_profile_kind_is_listed_sorted_with_a_hint() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join(".aws/config"), CONFIG);
        write(
            &dir.path().join(".aws/credentials"),
            "[extra]\naws_access_key_id = AKIDEXTRA\naws_secret_access_key = s\n",
        );
        let found = scan(&host(dir.path(), &[]));
        let labels: Vec<_> = found.connections.iter().map(|c| c.label.as_str()).collect();
        assert_eq!(
            labels,
            [
                "AWS · bare-session · SSO",
                "AWS · default · keys",
                "AWS · extra · keys",
                "AWS · legacy · SSO",
                "AWS · minio · keys",
                "AWS · proc · process",
                "AWS · role · role",
                "AWS · role-on-sso · role",
                "AWS · sso · SSO",
            ]
        );
        assert_eq!(found.notes, Vec::<String>::new());
        let Source::AwsProfile {
            config,
            credentials,
            ..
        } = &find(&found, "extra").source
        else {
            panic!("not a profile");
        };
        assert_eq!(
            config.as_deref(),
            Some(dir.path().join(".aws/config").as_path())
        );
        assert_eq!(
            credentials.as_deref(),
            Some(dir.path().join(".aws/credentials").as_path())
        );
        let shown = format!("{found:?}");
        assert!(!shown.contains("topsecret") && !shown.contains("minio123"));
    }

    #[test]
    fn sso_profiles_carry_their_login_settings() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join(".aws/config"), CONFIG);
        let found = scan(&host(dir.path(), &[]));
        assert_eq!(
            find(&found, "sso").login,
            Some(Login::AwsSso(SsoLogin {
                identifier: "corp".into(),
                start_url: "https://corp.awsapps.com/start".into(),
                region: "eu-west-1".into(),
                scopes: vec!["sso:account:access".into(), "extra:scope".into()],
            }))
        );
        assert_eq!(
            find(&found, "bare-session").login,
            Some(Login::AwsSso(SsoLogin {
                identifier: "bare".into(),
                start_url: "https://bare.awsapps.com/start".into(),
                region: "us-west-2".into(),
                scopes: vec![DEFAULT_SCOPE.into()],
            }))
        );
        assert_eq!(
            find(&found, "legacy").login,
            Some(Login::AwsSso(SsoLogin {
                identifier: "https://old.awsapps.com/start".into(),
                start_url: "https://old.awsapps.com/start".into(),
                region: "us-east-2".into(),
                scopes: Vec::new(),
            }))
        );
        for plain in ["default", "role", "proc", "minio"] {
            assert_eq!(find(&found, plain).login, None, "{plain}");
        }
        assert_eq!(find(&found, "role-on-sso").login, find(&found, "sso").login);
    }

    #[test]
    fn the_file_overrides_are_honoured() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(
            &dir.path().join(".aws/config"),
            "[profile home]\nrole_arn = r\n",
        );
        let custom = dir.path().join("elsewhere/cfg");
        write(&custom, "[profile custom]\nrole_arn = r\n");
        let creds = dir.path().join("elsewhere/creds");
        write(
            &creds,
            "[viacreds]\naws_access_key_id = k\naws_secret_access_key = s\n",
        );
        let host = host(
            dir.path(),
            &[
                ("AWS_CONFIG_FILE", custom.to_str().expect("utf8")),
                ("AWS_SHARED_CREDENTIALS_FILE", "~/elsewhere/creds"),
            ],
        );
        let found = scan(&host);
        let ids: Vec<_> = found.connections.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["aws-profile:custom", "aws-profile:viacreds"]);
        let Source::AwsProfile {
            config,
            credentials,
            ..
        } = &found.connections[0].source
        else {
            panic!("not a profile");
        };
        assert_eq!(config.as_deref(), Some(custom.as_path()));
        assert_eq!(credentials.as_deref(), Some(creds.as_path()));
    }

    #[test]
    fn the_environment_connection_needs_a_credential_or_endpoint_variable() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(
            env(&host(
                dir.path(),
                &[("AWS_PROFILE", "x"), ("AWS_REGION", "r")]
            ))
            .is_none()
        );
        assert!(env(&host(dir.path(), &[("S3_ENDPOINT", "")])).is_none());
        for key in [
            "AWS_ACCESS_KEY_ID",
            "S3_ACCESS_KEY_ID",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "S3_ENDPOINT",
            "AWS_ENDPOINT_URL",
            "AWS_ENDPOINT_URL_S3",
        ] {
            let found = env(&host(dir.path(), &[(key, "v")])).expect(key);
            assert_eq!(
                (found.id.as_str(), found.provider),
                ("aws-env", Provider::S3)
            );
        }
    }

    #[test]
    fn a_process_endpoint_is_recorded_on_each_profile() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(
            &dir.path().join(".aws/config"),
            "[profile dev]\nregion = us-east-1\naws_access_key_id = AKID\naws_secret_access_key = s\n",
        );
        let recorded = |extra: &[(&str, &str)]| {
            let found = scan(&host(dir.path(), extra));
            let Source::AwsProfile {
                process_endpoint, ..
            } = &find(&found, "dev").source
            else {
                panic!("not a profile");
            };
            *process_endpoint
        };
        assert!(!recorded(&[]));
        assert!(recorded(&[("AWS_ENDPOINT_URL", "http://127.0.0.1:3900")]));
        assert!(!recorded(&[("AWS_ENDPOINT_URL", "")]));
    }

    #[test]
    fn an_unreadable_config_is_a_note() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join(".aws/config"), "[profile x\nfoo");
        let found = scan(&host(dir.path(), &[]));
        assert_eq!(found.connections.len(), 0);
        assert_eq!(found.notes.len(), 1);
        assert!(found.notes[0].starts_with("AWS profiles could not be read"));
    }

    /// Several profiles on one start URL, the common multi-account setup: each
    /// is its own connection, and those that share a login share one token
    /// cache entry (the identifier names the file, as with the AWS CLI).
    #[test]
    fn a_profile_endpoint_is_read_once_at_discovery() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join(".aws/config"), CONFIG);
        write(
            &dir.path().join(".aws/credentials"),
            "[extra]\naws_access_key_id = AKIDEXTRA\naws_secret_access_key = s\n",
        );
        let found = scan(&host(dir.path(), &[]));
        let endpoint = |name: &str| match &find(&found, name).source {
            Source::AwsProfile { endpoint, .. } => endpoint.clone(),
            other => panic!("not a profile: {other:?}"),
        };
        assert_eq!(
            endpoint("minio").as_deref(),
            Some("http://minio.local:9000")
        );
        assert_eq!(endpoint("extra"), None);
    }

    #[test]
    fn profiles_sharing_a_start_url_each_get_a_connection_and_share_the_login() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(
            &dir.path().join(".aws/config"),
            "\
[sso-session corp]
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1

[sso-session corp-again]
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1

[profile dev]
sso_session = corp
sso_account_id = 111111111111
sso_role_name = Admin

[profile core-infra]
sso_session = corp
sso_account_id = 222222222222
sso_role_name = Admin

[profile legacy-dev]
sso_session = corp-again
sso_account_id = 333333333333
sso_role_name = Admin

[profile old-a]
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1
sso_account_id = 111111111111
sso_role_name = Admin

[profile old-b]
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1
sso_account_id = 222222222222
sso_role_name = ReadOnly
",
        );
        let found = scan(&host(dir.path(), &[]));
        let ids: Vec<_> = found.connections.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "aws-profile:core-infra",
                "aws-profile:dev",
                "aws-profile:legacy-dev",
                "aws-profile:old-a",
                "aws-profile:old-b",
            ]
        );
        assert_eq!(found.notes, Vec::<String>::new());
        let login = |name| match &find(&found, name).login {
            Some(Login::AwsSso(login)) => login.clone(),
            other => panic!("{name}: {other:?}"),
        };
        // One sso-session: one login and one token for both accounts.
        assert_eq!(login("dev"), login("core-infra"));
        assert_eq!(login("dev").identifier, "corp");
        // Another session name on the same URL is a separate token, as the
        // AWS CLI keeps it.
        assert_eq!(login("legacy-dev").identifier, "corp-again");
        assert_eq!(login("legacy-dev").start_url, login("dev").start_url);
        // Legacy profiles share the token of their start URL.
        assert_eq!(login("old-a"), login("old-b"));
        assert_eq!(login("old-a").identifier, "https://corp.awsapps.com/start");
    }

    #[test]
    fn a_login_is_found_through_four_source_profile_hops_and_not_through_a_cycle() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = String::from(
            "[sso-session corp]\nsso_start_url = https://corp.awsapps.com/start\n\
             sso_region = eu-west-1\n[profile p4]\nsso_session = corp\n\
             [profile p5]\nsso_session = corp\n",
        );
        for (from, to) in [("p0", "p1"), ("p1", "p2"), ("p2", "p3"), ("p3", "p4")] {
            let _ = writeln!(
                config,
                "[profile {from}]\nrole_arn = r\nsource_profile = {to}"
            );
        }
        config.push_str("[profile far]\nrole_arn = r\nsource_profile = p0\n");
        config.push_str("[profile ca]\nrole_arn = r\nsource_profile = cb\n");
        config.push_str("[profile cb]\nrole_arn = r\nsource_profile = ca\n");
        write(&dir.path().join(".aws/config"), &config);
        let found = scan(&host(dir.path(), &[]));
        let reaches = |name| find(&found, name).login.is_some();
        assert!(reaches("p0"), "p4 is four hops away");
        assert!(!reaches("far"), "p4 is five hops away");
        assert!(!reaches("ca") && !reaches("cb"));
    }

    #[test]
    fn each_profile_reads_the_endpoint_of_its_own_section() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(
            &dir.path().join(".aws/config"),
            "[profile a]\nservices = local\nendpoint_url = http://global\n\
             aws_access_key_id = k\naws_secret_access_key = s\n\
             [profile b]\nendpoint_url = http://b\naws_access_key_id = k\n\
             aws_secret_access_key = s\n\
             [profile c]\nignore_configured_endpoint_urls = true\nendpoint_url = http://c\n\
             aws_access_key_id = k\naws_secret_access_key = s\n\
             [services local]\ns3 =\n  endpoint_url = http://a\n",
        );
        let found = scan(&host(dir.path(), &[]));
        let endpoint = |name: &str| match &find(&found, name).source {
            Source::AwsProfile { endpoint, .. } => endpoint.clone(),
            other => panic!("not a profile: {other:?}"),
        };
        assert_eq!(endpoint("a").as_deref(), Some("http://a"));
        assert_eq!(endpoint("b").as_deref(), Some("http://b"));
        assert_eq!(endpoint("c"), None);
    }

    #[test]
    fn the_region_variables_are_recorded_on_each_profile() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(
            &dir.path().join(".aws/config"),
            "[profile dev]\nregion = us-east-1\naws_access_key_id = AKID\naws_secret_access_key = s\n",
        );
        let recorded = |extra: &[(&str, &str)]| {
            let found = scan(&host(dir.path(), extra));
            let Source::AwsProfile { regions, .. } = &find(&found, "dev").source else {
                panic!("not a profile");
            };
            regions.clone()
        };
        assert_eq!(recorded(&[]), Vec::new());
        assert_eq!(
            recorded(&[("AWS_REGION", ""), ("S3_REGION", "")]),
            Vec::new()
        );
        assert_eq!(
            recorded(&[
                ("AWS_DEFAULT_REGION", "eu-west-2"),
                ("AWS_REGION", "eu-north-1"),
                ("S3_REGION", ""),
            ]),
            [
                ("AWS_REGION", "eu-north-1".to_owned()),
                ("AWS_DEFAULT_REGION", "eu-west-2".to_owned()),
            ]
        );
    }

    #[test]
    fn sso_keys_next_to_sso_session_are_a_note_and_the_profile_stays() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(
            &dir.path().join(".aws/config"),
            "\
[sso-session corp]
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1

[profile dup]
sso_session = corp
sso_start_url = https://corp.awsapps.com/start
sso_region = eu-west-1
sso_account_id = 1
sso_role_name = Admin

[profile clean]
sso_session = corp
sso_account_id = 1
sso_role_name = Admin
",
        );
        let found = scan(&host(dir.path(), &[]));
        assert_eq!(found.connections.len(), 2);
        assert_eq!(
            found.notes,
            [
                "AWS profile dup sets sso_start_url and sso_region next to sso_session corp; \
                 remove them from the profile, they belong in [sso-session corp]"
            ]
        );
    }
}
