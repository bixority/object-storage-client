use super::*;

pub(super) fn host(home: &std::path::Path, extra: &[(&str, &str)]) -> Host {
    let mut env = pairs(extra);
    env.insert("HOME".to_owned(), home.display().to_string());
    Host::from_vars(env)
}

fn pairs(items: &[(&str, &str)]) -> HashMap<String, String> {
    items
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn each_provider_serves_exactly_its_schemes() {
    let table = [
        (Provider::Local, &["file", "http", "https"][..]),
        (Provider::S3, &["s3"]),
        (Provider::Gcs, &["gs", "gcs"]),
        (Provider::Azure, &["az", "wasb", "wasbs", "abfs", "abfss"]),
    ];
    let all: Vec<&str> = table
        .iter()
        .flat_map(|(_, schemes)| *schemes)
        .copied()
        .collect();
    for (provider, schemes) in table {
        for scheme in &all {
            assert_eq!(
                provider.serves(scheme),
                schemes.contains(scheme),
                "{provider:?} {scheme}"
            );
        }
        if provider != Provider::Local {
            let root = provider.root().trim_end_matches("://");
            assert!(provider.serves(root), "{provider:?} root {root}");
        }
    }
}

pub(super) fn write(path: &std::path::Path, text: &str) {
    std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
    std::fs::write(path, text).expect("write");
}

#[test]
fn discovery_lists_local_then_env_then_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    let home = dir.path();
    write(
        &home.join(".aws/config"),
        "[profile b]\nrole_arn = r\n[profile a]\nrole_arn = r\n",
    );
    write(
        &home.join(".config/gcloud/configurations/config_default"),
        "[core]\nproject = p\n",
    );
    write(
        &home.join(".azure/azureProfile.json"),
        r#"{"subscriptions":[{"id":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","name":"P","state":"Enabled","tenantId":"t","isDefault":true}]}"#,
    );
    write(
        &home.join(".config/gcloud/application_default_credentials.json"),
        r#"{"type":"authorized_user"}"#,
    );
    let host = host(
        home,
        &[
            ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
            ("AWS_ACCESS_KEY_ID", "k"),
            ("GOOGLE_BEARER_TOKEN", "t"),
        ],
    );
    let (found, subscriptions) = discover(&host);
    let ids: Vec<_> = found.connections.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            "local",
            "aws-env",
            "gcs-env",
            "azure-env",
            "aws-profile:a",
            "aws-profile:b",
            "gcs-gcloud:default"
        ]
    );
    assert_eq!(subscriptions.len(), 1);
    assert!(found.notes.is_empty(), "{:?}", found.notes);
}

#[test]
fn nothing_is_found_in_an_empty_home() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (found, subscriptions) = discover(&host(dir.path(), &[]));
    assert_eq!(found.connections, [Connection::local()]);
    assert!(found.notes.is_empty() && subscriptions.is_empty());
}

fn profile(config: Option<&str>) -> Connection {
    Connection {
        id: "aws-profile:dev".into(),
        label: "AWS · dev".into(),
        provider: Provider::S3,
        source: Source::AwsProfile {
            name: "dev".into(),
            config: config.map(PathBuf::from),
            credentials: None,
            process_endpoint: false,
            regions: Vec::new(),
            endpoint: None,
        },
        login: None,
    }
}

#[test]
fn isolated_settings_name_only_what_the_connection_has() {
    let vars = |source| {
        Connection {
            source,
            ..profile(None)
        }
        .vars()
    };
    let gcs = |project| Source::Gcs {
        credentials: "/k.json".into(),
        project,
    };
    assert!(Connection::local().vars().is_none());
    assert_eq!(
        profile(Some("/c")).vars(),
        Some(pairs(&[("AWS_CONFIG_FILE", "/c")]))
    );
    assert_eq!(profile(None).vars(), Some(HashMap::new()));
    assert_eq!(
        vars(gcs(Some("proj".into()))),
        Some(pairs(&[
            ("GOOGLE_APPLICATION_CREDENTIALS", "/k.json"),
            ("GOOGLE_CLOUD_PROJECT", "proj"),
        ]))
    );
    let azure = Source::AzureCli {
        account: "acct".into(),
        endpoint: "https://acct.blob.core.windows.net/".into(),
    };
    assert_eq!(
        vars(azure),
        Some(pairs(&[
            ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
            (
                "AZURE_STORAGE_ENDPOINT",
                "https://acct.blob.core.windows.net/"
            ),
            ("AZURE_USE_AZURE_CLI", "true"),
        ]))
    );
    assert_eq!(
        vars(gcs(None)),
        Some(pairs(&[("GOOGLE_APPLICATION_CREDENTIALS", "/k.json")]))
    );
}

#[test]
fn a_profile_takes_the_recorded_region_variables() {
    let mut connection = profile(Some("/c"));
    let Source::AwsProfile { regions, .. } = &mut connection.source else {
        panic!("not a profile");
    };
    *regions = vec![("AWS_REGION", "eu-north-1".into())];
    assert_eq!(
        connection.vars(),
        Some(pairs(&[
            ("AWS_CONFIG_FILE", "/c"),
            ("AWS_REGION", "eu-north-1")
        ]))
    );
    assert!(format!("{connection:?}").contains("eu-north-1"));
}

#[test]
fn a_profile_connection_applies_the_profile() {
    let mut connection = profile(None);
    let Source::AwsProfile { name, .. } = &mut connection.source else {
        panic!("not a profile");
    };
    *name = " ".into();
    assert!(matches!(
        connection.client(),
        Err(crate::Error::InvalidInput(_))
    ));
}

#[test]
fn a_profile_is_refused_while_the_process_sets_an_endpoint() {
    let mut connection = profile(None);
    let Source::AwsProfile {
        process_endpoint, ..
    } = &mut connection.source
    else {
        panic!("not a profile");
    };
    *process_endpoint = true;
    let err = connection.client().err();
    assert!(
        matches!(&err, Some(crate::Error::InvalidInput(m)) if m == PROFILE_ENDPOINT_REFUSED),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_profile_client_takes_its_endpoint_from_the_profile() {
    use crate::backend::stub::{Reply, serve};
    let body = "<ListAllMyBucketsResult><Buckets><Bucket><Name>a</Name></Bucket>\
                    </Buckets></ListAllMyBucketsResult>";
    let stub = serve(vec![Reply::new(200, body)]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = dir.path().join("config");
    write(
        &config,
        &format!(
            "[profile dev]\nregion = eu-west-3\nendpoint_url = {}\n\
                 aws_access_key_id = AKID\naws_secret_access_key = secret\n",
            stub.base
        ),
    );
    let host = host(
        dir.path(),
        &[("AWS_CONFIG_FILE", config.to_str().expect("utf8"))],
    );
    let mut found = Discovery::default();
    aws::profiles(&host, &mut found);
    let client = found.connections[0].client().expect("client");
    assert_eq!(
        client
            .list_dir("s3:///", None, 10)
            .await
            .expect("list")
            .folders(),
        ["a"]
    );
}

/// A profile with only settings in `~/.aws/config` is a note; once keys
/// are added to either file, the next scan lists it and its client signs
/// with them, in the profile's region.
#[tokio::test]
async fn a_profile_is_listed_and_works_once_it_has_keys() {
    use crate::backend::stub::{Reply, serve};
    let body = "<ListAllMyBucketsResult><Buckets><Bucket><Name>a</Name></Bucket>\
                    </Buckets></ListAllMyBucketsResult>";
    for keys_in in ["credentials", "config"] {
        let stub = serve(vec![Reply::new(200, body)]).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let config = dir.path().join(".aws/config");
        let settings = format!(
            "[profile clbx]\nregion = eu-north-1\nendpoint_url = {}\n",
            stub.base
        );
        write(&config, &settings);
        let host = host(dir.path(), &[]);
        let scan = || {
            let mut found = Discovery::default();
            aws::profiles(&host, &mut found);
            found
        };
        let before = scan();
        assert_eq!(before.connections, Vec::new(), "{keys_in}");
        assert_eq!(
            before.notes,
            ["AWS profiles without credentials: clbx; add keys or SSO settings to use them"]
        );

        let keys = "aws_access_key_id = AKIDCLBX\naws_secret_access_key = secret\n";
        if keys_in == "credentials" {
            write(
                &dir.path().join(".aws/credentials"),
                &format!("[clbx]\n{keys}"),
            );
        } else {
            write(&config, &format!("{settings}{keys}"));
        }
        let after = scan();
        assert_eq!(after.notes, Vec::<String>::new(), "{keys_in}");
        assert_eq!(after.connections.len(), 1, "{keys_in}");
        assert_eq!(after.connections[0].label, "AWS · clbx · keys");
        let client = after.connections[0].client().expect("client");
        let listed = client.list_dir("s3:///", None, 10).await;
        assert_eq!(listed.expect(keys_in).folders(), ["a"]);
        let headers = stub.requests()[0].headers.to_ascii_lowercase();
        assert!(
            headers.contains("credential=akidclbx/") && headers.contains("/eu-north-1/s3/"),
            "{keys_in}: {headers}"
        );
    }
}
