//! Where backend configuration is read from: the variable source, the client
//! timeouts every store gets and the boolean grammar of the settings.

use object_store::ClientConfigKey;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

/// Where backend configuration is read from.
///
/// Production clients use [`Vars::Env`], the process environment. [`Vars::Map`]
/// is an injected, fixed set of variables, so clients never share (or mutate)
/// global environment state. Such a client ignores the system proxy setting
/// unless `system_proxy` is set.
#[derive(Clone, Default)]
pub enum Vars {
    #[default]
    Env,
    Map {
        vars: Arc<HashMap<String, String>>,
        system_proxy: bool,
    },
}

impl Vars {
    /// An injected variable set, for tests.
    #[cfg(test)]
    pub fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        Self::map(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        )
    }

    /// An injected variable set that ignores the system proxy setting.
    pub fn map(vars: HashMap<String, String>) -> Self {
        Self::Map {
            vars: Arc::new(vars),
            system_proxy: false,
        }
    }

    /// The value of `key`, if set.
    pub fn get(&self, key: &str) -> Option<String> {
        match self {
            Self::Env => std::env::var(key).ok(),
            Self::Map { vars, .. } => vars.get(key).cloned(),
        }
    }

    /// `AWS_REGION`, then `AWS_DEFAULT_REGION`; empty values are ignored. This is
    /// the AWS-only region, the one `STS` is called in.
    pub fn aws_region(&self) -> Option<String> {
        ["AWS_REGION", "AWS_DEFAULT_REGION"]
            .into_iter()
            .find_map(|key| self.get(key).filter(|v| !v.is_empty()))
    }

    /// Whether `key` is set to a value the builders read (Unicode, for the environment).
    pub(super) fn contains(&self, key: &str) -> bool {
        match self {
            Self::Env => std::env::var(key).is_ok(),
            Self::Map { vars, .. } => vars.contains_key(key),
        }
    }

    /// The settings a builder of config keys `K` is given on top of its start
    /// state (`from_env` for [`Vars::Env`], `new` for [`Vars::Map`]), in order.
    ///
    /// For [`Vars::Map`], first the entries whose name starts with `prefix` and
    /// whose lower-cased name parses as a key `K`, mirroring what the
    /// `object_store` builders' `from_env` does with the process environment.
    /// None for [`Vars::Env`], where `from_env` does the reading itself.
    ///
    /// Then the client timeouts every object-store builder gets on top of its
    /// own defaults: a 24 h total deadline instead of 30 s, and a 5 minute read
    /// timeout. A value the user set (`<prefix>TIMEOUT`, `<prefix>READ_TIMEOUT`)
    /// is left alone. The connect timeout keeps `object_store`'s 5 s. `client`
    /// is the key's variant that wraps a [`ClientConfigKey`].
    pub(super) fn entries<K: FromStr>(
        &self,
        prefix: &'static str,
        client: fn(ClientConfigKey) -> K,
    ) -> impl Iterator<Item = (K, String)> {
        let mapped = match self {
            Self::Env => None,
            Self::Map { vars, .. } => Some(vars),
        }
        .into_iter()
        .flat_map(move |vars| {
            vars.iter()
                .filter(move |(k, _)| k.starts_with(prefix))
                .filter_map(|(k, v)| Some((k.to_ascii_lowercase().parse().ok()?, v.clone())))
        });
        let timeouts = [
            ("TIMEOUT", ClientConfigKey::Timeout, TOTAL_TIMEOUT),
            ("READ_TIMEOUT", ClientConfigKey::ReadTimeout, READ_TIMEOUT),
        ]
        .into_iter()
        .filter(move |(name, ..)| !self.contains(&format!("{prefix}{name}")))
        .map(move |(_, key, value)| (client(key), format!("{}s", value.as_secs())));
        mapped.chain(timeouts)
    }

    /// Whether this is [`Vars::Env`], whose builders start from `from_env`.
    pub(super) const fn is_env(&self) -> bool {
        matches!(self, Self::Env)
    }
}

/// How long an object request may stay silent: the time to the response
/// headers and every gap between body reads. The first covers sending the
/// request body, so each upload request (one put or one part) must be sent and
/// answered within this time, even while bytes flow steadily.
pub const READ_TIMEOUT: Duration = Duration::from_mins(5);

/// The longest an object request may take in total (an effectively unlimited
/// stand-in for `object_store`'s 30 s deadline, which also covers the body).
const TOTAL_TIMEOUT: Duration = Duration::from_hours(24);

/// A boolean setting in `object_store`'s grammar; `None` for anything else.
pub(super) fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "y" => Some(true),
        "0" | "false" | "off" | "no" | "n" => Some(false),
        _ => None,
    }
}

/// Whether an optional setting is on: set, and a true value of [`parse_bool`].
pub(super) fn flag(value: Option<String>) -> bool {
    value.is_some_and(|v| parse_bool(&v) == Some(true))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_give_the_map_then_the_unset_timeouts() {
        use object_store::aws::AmazonS3ConfigKey::{Client, Region};
        let vars = Vars::from_pairs(&[
            ("AWS_TIMEOUT", "9s"),
            ("AWS_REGION", "eu"),
            ("AWS_NOT_A_KEY", "x"),
            ("OTHER_REGION", "y"),
        ]);
        let got: Vec<_> = vars.entries("AWS_", Client).collect();
        // The set TIMEOUT is not defaulted; the unset READ_TIMEOUT is, last.
        assert_eq!(
            got.last(),
            Some(&(Client(ClientConfigKey::ReadTimeout), "300s".to_string()))
        );
        assert!(got.contains(&(Region, "eu".to_string())));
        assert!(got.contains(&(Client(ClientConfigKey::Timeout), "9s".to_string())));
        assert!(
            !got.iter()
                .any(|(_, v)| v == "x" || v == "y" || v == "86400s")
        );
    }

    #[test]
    fn flag_is_on_only_for_a_true_value() {
        assert!(flag(Some("Yes".into())));
        assert!(!flag(Some("off".into())));
        assert!(!flag(Some("maybe".into())));
        assert!(!flag(None));
    }
}
