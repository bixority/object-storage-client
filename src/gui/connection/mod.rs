//! The object-storage connections a user already has: AWS profiles, provider
//! environment variables, gcloud configurations and Azure CLI accounts.
//!
//! Discovery reads local files and variables (names and metadata), contacts no
//! provider except the Azure Resource Manager lookup of
//! [`azure::discover_azure`], and never triggers a login. Credential JSON is
//! parsed for its type without retaining its secret fields.

mod aws;
pub mod azure;
mod gcp;
pub mod sso;

use crate::Result;
use crate::backend::{Family, PROFILE_ENDPOINT_REFUSED};
use crate::client::{Client, ObjectStorageClient};
use aws_runtime::fs_util::Os;
use aws_types::os_shim_internal::Env;
use std::collections::HashMap;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use azure::Subscription;
use sso::SsoLogin;

const MAX_DISCOVERY_FILE: usize = 1024 * 1024;

/// Reads a regular discovery file without blocking on a FIFO and without
/// trusting its length. The same cap covers cloud profiles and credential JSON.
fn read_discovery_file(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits().cast_signed());
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    let cap = MAX_DISCOVERY_FILE as u64;
    if meta.len() > cap {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "discovery file is too large",
        ));
    }
    let initial = usize::try_from(meta.len()).unwrap_or(MAX_DISCOVERY_FILE);
    let mut bytes = Vec::with_capacity(initial.min(MAX_DISCOVERY_FILE));
    file.take(cap + 1).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_DISCOVERY_FILE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "discovery file is too large",
        ));
    }
    Ok(bytes)
}

/// Which URL schemes a connection serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provider {
    /// `file://` and `http(s)://`.
    Local,
    S3,
    Gcs,
    Azure,
}

impl Provider {
    /// The provider that serves URLs of `scheme`, if any.
    pub const fn of_scheme(scheme: &str) -> Option<Self> {
        match Family::of(scheme) {
            Some(Family::File | Family::Http) => Some(Self::Local),
            Some(Family::S3) => Some(Self::S3),
            Some(Family::Gcs) => Some(Self::Gcs),
            Some(Family::Azure) => Some(Self::Azure),
            None => None,
        }
    }

    /// Whether this provider serves URLs of `scheme`.
    pub const fn serves(self, scheme: &str) -> bool {
        matches!(
            (Self::of_scheme(scheme), self),
            (Some(Self::Local), Self::Local)
                | (Some(Self::S3), Self::S3)
                | (Some(Self::Gcs), Self::Gcs)
                | (Some(Self::Azure), Self::Azure)
        )
    }

    /// The location a connection starts at, as address text: the current
    /// directory, or the provider root that lists the buckets.
    pub const fn root(self) -> &'static str {
        match self {
            Self::Local => ".",
            Self::S3 => "s3://",
            Self::Gcs => "gs://",
            Self::Azure => "az://",
        }
    }
}

/// Where a connection's settings come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// The process environment, as [`ObjectStorageClient::new`] reads it.
    Env,
    /// An AWS profile in the given (existing) config and credentials files.
    AwsProfile {
        name: String,
        config: Option<PathBuf>,
        credentials: Option<PathBuf>,
        /// `AWS_ENDPOINT_URL` was set in the process environment when the
        /// connection was discovered. The SDK's SSO and STS clients read it
        /// there, so the profile is refused, as `osc --profile` refuses it.
        process_endpoint: bool,
        /// The non-empty region variables (`S3_REGION`, `AWS_REGION`,
        /// `AWS_DEFAULT_REGION`) of the process environment at discovery, as
        /// (name, value). They take precedence over the profile's region.
        regions: Vec<(&'static str, String)>,
        /// The profile's S3 `endpoint_url`, read once at discovery from the
        /// same files the client reads. The environment's endpoint still wins.
        endpoint: Option<String>,
    },
    Gcs {
        credentials: PathBuf,
        project: Option<String>,
    },
    AzureCli {
        account: String,
        endpoint: String,
    },
}

/// How to repair a connection that cannot authenticate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Login {
    AwsSso(SsoLogin),
    /// A command the user runs in a terminal.
    Command(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub id: String,
    pub label: String,
    pub provider: Provider,
    pub source: Source,
    pub login: Option<Login>,
}

/// What a scan found: connections, and notes for what could not be used.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Discovery {
    pub connections: Vec<Connection>,
    pub notes: Vec<String>,
}

impl Connection {
    /// The always-present local file system and HTTP connection.
    #[must_use]
    pub fn local() -> Self {
        Self::env("local", "Local", Provider::Local)
    }

    fn env(id: &str, label: &str, provider: Provider) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            provider,
            source: Source::Env,
            login: None,
        }
    }

    /// The settings of an isolated client: only what the connection names, so
    /// the process environment (`S3_ENDPOINT`, `AWS_PROFILE`, ...) cannot leak
    /// in. `None` for [`Source::Env`], which is the process environment.
    pub(crate) fn vars(&self) -> Option<HashMap<String, String>> {
        let mut vars = HashMap::new();
        let mut set = |key: &str, value: String| vars.insert(key.to_owned(), value);
        match &self.source {
            Source::Env => return None,
            Source::AwsProfile {
                config,
                credentials,
                regions,
                ..
            } => {
                for (key, value) in regions {
                    set(key, value.clone());
                }
                for (key, path) in [
                    ("AWS_CONFIG_FILE", config),
                    ("AWS_SHARED_CREDENTIALS_FILE", credentials),
                ] {
                    if let Some(path) = path {
                        set(key, path.display().to_string());
                    }
                }
            }
            Source::Gcs {
                credentials,
                project,
            } => {
                set(
                    "GOOGLE_APPLICATION_CREDENTIALS",
                    credentials.display().to_string(),
                );
                if let Some(project) = project {
                    set("GOOGLE_CLOUD_PROJECT", project.clone());
                }
            }
            Source::AzureCli { account, endpoint } => {
                set("AZURE_STORAGE_ACCOUNT_NAME", account.clone());
                set("AZURE_STORAGE_ENDPOINT", endpoint.clone());
                set("AZURE_USE_AZURE_CLI", "true".into());
            }
        }
        Some(vars)
    }

    /// A client for this connection. Building it does no I/O and no login.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`](crate::Error::InvalidInput) for an AWS
    /// profile with an empty name, and for an AWS profile while the process
    /// sets `AWS_ENDPOINT_URL`.
    pub fn client(&self) -> Result<ObjectStorageClient> {
        if let Source::AwsProfile {
            process_endpoint: true,
            ..
        } = self.source
        {
            return Err(crate::Error::InvalidInput(PROFILE_ENDPOINT_REFUSED.into()));
        }
        let Some(vars) = self.vars() else {
            return Ok(ObjectStorageClient::new());
        };
        let client = Client::isolated(vars);
        match &self.source {
            Source::AwsProfile { name, .. } => client.with_s3_profile(name),
            _ => Ok(client),
        }
    }
}

/// The variables and home directory discovery looks at.
pub struct Host {
    env: Env,
}

impl Host {
    /// The process environment, read variable by variable.
    pub fn real() -> Self {
        Self { env: Env::real() }
    }

    /// A host whose variables are exactly `vars`, so tests never read the
    /// real environment or home directory.
    #[cfg(test)]
    pub(crate) fn from_vars(vars: HashMap<String, String>) -> Self {
        Self {
            env: Env::from(vars),
        }
    }

    /// The value of `key`, if set and not empty.
    fn var(&self, key: &str) -> Option<String> {
        self.env.get(key).ok().filter(|v| !v.is_empty())
    }

    fn any(&self, keys: &[&str]) -> bool {
        keys.iter().any(|k| self.var(k).is_some())
    }

    /// The home directory by the AWS SDK's rule, which its profile loader uses.
    fn home(&self) -> Option<PathBuf> {
        aws_runtime::fs_util::home_dir(&self.env, Os::real()).map(PathBuf::from)
    }

    /// `value` as a path, with a leading `~/` expanded to the home directory.
    fn path(&self, value: &str) -> PathBuf {
        match (value.strip_prefix("~/"), self.home()) {
            (Some(rest), Some(home)) => home.join(rest),
            _ => PathBuf::from(value),
        }
    }
}

/// Everything found without the network: Local, the environment connections
/// (AWS, GCS, Azure), AWS profiles, gcloud configurations and Azure
/// subscriptions to look up with [`azure::discover_azure`].
pub fn discover(host: &Host) -> (Discovery, Vec<Subscription>) {
    let mut found = Discovery {
        connections: vec![Connection::local()],
        notes: Vec::new(),
    };
    found.connections.extend(
        [aws::env(host), gcp::env(host), azure::env(host)]
            .into_iter()
            .flatten(),
    );
    aws::profiles(host, &mut found);
    gcp::configurations(host, &mut found);
    let subscriptions = azure::subscriptions(host, &mut found);
    (found, subscriptions)
}

#[cfg(test)]
mod tests;
