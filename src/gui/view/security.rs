//! The security indicators: whether the client encrypts, and whether a
//! connection uses TLS. Both are decided from configuration, before any
//! request.

use crate::backend::{Vars, tls};
use crate::gui::connection::{Connection, Provider, Source};
use crate::gui::model::{Encryption, Side};
use eframe::egui;
use std::sync::Arc;

/// What a connection's configuration says about TLS.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TlsState {
    /// An `https` endpoint, certificates verified.
    Verified,
    /// An `https` endpoint with certificate verification switched off.
    Unverified,
    /// No TLS: a plain `http` endpoint, or the local file system.
    Plain,
}

/// The TLS state of `connection`, read from the variables its client uses.
pub(super) fn tls_state(connection: &Connection) -> TlsState {
    let scheme = match connection.provider {
        Provider::Local => return TlsState::Plain,
        Provider::S3 => "s3",
        Provider::Gcs => "gs",
        Provider::Azure => "az",
    };
    let vars = match (connection.vars(), &connection.source) {
        // The profile's endpoint, read at discovery, counts as the endpoint.
        // A profile connection's variables never name one (only regions and
        // file paths), so nothing ranks above it.
        (
            Some(mut vars),
            Source::AwsProfile {
                endpoint: Some(endpoint),
                ..
            },
        ) => {
            vars.insert("AWS_ENDPOINT_URL_S3".to_owned(), endpoint.clone());
            Vars::map(vars)
        }
        (vars, _) => vars.map_or(Vars::Env, Vars::map),
    };
    state_of(scheme, &vars)
}

/// The TLS state of the connection on `side`, computed by `compute` only when
/// the connection is not the one it was last computed for. The state depends
/// only on the connection definition, and a changed definition arrives as a
/// new `Arc`, so this saves the variable map and environment scan per frame.
pub(super) fn cached_tls_state(
    ctx: &egui::Context,
    side: Side,
    connection: &Arc<Connection>,
    compute: impl FnOnce(&Connection) -> TlsState,
) -> TlsState {
    let id = egui::Id::unique(("osc-gui tls", side.index()));
    if let Some((cached, state)) = ctx.data(|d| d.get_temp::<(Arc<Connection>, TlsState)>(id))
        && Arc::ptr_eq(&cached, connection)
    {
        return state;
    }
    let state = compute(connection);
    ctx.data_mut(|d| d.insert_temp(id, (Arc::clone(connection), state)));
    state
}

fn state_of(scheme: &str, vars: &Vars) -> TlsState {
    match tls(scheme, vars) {
        Some(t) if !t.https => TlsState::Plain,
        Some(t) if t.allow_invalid_certificates => TlsState::Unverified,
        Some(_) => TlsState::Verified,
        None => TlsState::Plain,
    }
}

pub(super) const fn tls_icon(state: TlsState) -> &'static str {
    match state {
        TlsState::Verified => "🛡️",
        TlsState::Unverified => "⚠️",
        TlsState::Plain => "◌",
    }
}

pub(super) const fn tls_hover(state: TlsState) -> &'static str {
    match state {
        TlsState::Verified => "TLS: certificate verified",
        TlsState::Unverified => "TLS: certificate not verified",
        TlsState::Plain => "No TLS: plain connection",
    }
}

pub(super) const fn encryption_icon(encryption: Encryption) -> &'static str {
    match encryption {
        Encryption::Off => "⊘",
        Encryption::File | Encryption::Command => "🔑",
    }
}

pub(super) const fn encryption_hover(encryption: Encryption) -> &'static str {
    match encryption {
        Encryption::Off => "Client-side encryption off",
        Encryption::File => "Client-side encryption on · keyring file",
        Encryption::Command => "Client-side encryption on · keyring command",
    }
}

#[cfg(test)]
mod tests;
