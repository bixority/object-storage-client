//! Rewriting an object from one key to the active key.

use std::ops::ControlFlow;

use object_store::{GetOptions, ObjectStore, UpdateVersion};

use super::probe::StoredHeader;
use super::{Envelope, caller_pairs, read_err};
use crate::backend::body_stream;
use crate::codec::{CallerContext, Location, Resolved};
use crate::encryption::context::KEY_OBJECT;
use crate::encryption::header::Header;
use crate::encryption::keys::KeyError;
use crate::encryption::keys::raw_aes::key_name_in;
use crate::encryption::suite::DecryptError;
use crate::error::{Error, Result};
use crate::types::{ReencryptOptions, Reencrypted};
use crate::upload::{UploadOptions, upload_stream};
use crate::url::redacted;

impl Envelope {
    /// Whether an EDK of the header is wrapped by the key `name`.
    fn names_key(&self, header: &Header, name: &str) -> bool {
        let namespace = self.cfg.key_provider.namespace();
        header
            .edks
            .iter()
            .any(|e| key_name_in(e, namespace) == Some(name))
    }

    /// Refuses, before any I/O, a `from` key that is the active key or that
    /// the key provider does not hold.
    fn check_reencrypt_from(&self, opts: &ReencryptOptions) -> Result<()> {
        let active = self.cfg.key_provider.active_key_name();
        if opts.from == active {
            return Err(Error::InvalidInput(format!(
                "cannot re-encrypt from the active key {active:?}; rotate the keyring first"
            )));
        }
        // Also refused before any I/O: an unknown key would skip every object.
        if !self.cfg.key_provider.holds_key(&opts.from) {
            return Err(Error::Key(KeyError::UnknownId {
                id: opts.from.clone(),
            }));
        }
        Ok(())
    }

    /// Rewrites the object at `r` from key `opts.from` to the active key; see
    /// [`Client::reencrypt`](crate::Client::<Envelope>::reencrypt).
    pub(crate) async fn reencrypt(
        &self,
        r: &Resolved,
        opts: &ReencryptOptions,
    ) -> Result<Reencrypted> {
        self.check_reencrypt_from(opts)?;
        let stored = match self.read_header(r.backend.as_ref(), &r.loc).await {
            Ok(stored) => stored,
            Err(Error::NotEncrypted { .. }) => return Ok(Reencrypted::NotEncrypted),
            Err(e) => return Err(e),
        };
        let binding = match self.screen(&stored, &r.loc, opts)? {
            ControlFlow::Break(outcome) => return Ok(outcome),
            ControlFlow::Continue(binding) => binding,
        };

        // Before any write: a context that cannot be written fails here.
        let context = self.context_bound(binding.as_deref(), caller_pairs(&stored.header))?;

        // The body is pinned to the version whose header was just read.
        let version = UpdateVersion {
            e_tag: stored.meta.e_tag,
            version: stored.meta.version,
        };
        let get = GetOptions {
            if_match: version.e_tag.clone(),
            version: version
                .e_tag
                .is_none()
                .then(|| version.version.clone())
                .flatten(),
            ..GetOptions::default()
        };
        let got = match r.backend.store().get_opts(&r.loc.path, get).await {
            Ok(got) => got,
            Err(
                object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. },
            ) => return Ok(Reencrypted::Changed),
            Err(e) => return Err(e.into()),
        };
        let size = got.meta.size;
        let mut plain = self.decoder(
            r.loc.url.clone(),
            body_stream(got),
            binding,
            CallerContext::new(),
        );
        // The body must be the message whose header was screened.
        if plain.open().await? != stored.header {
            return Ok(Reencrypted::Changed);
        }
        let upload = self.encode_with(context, plain.into_stream());
        let options = UploadOptions {
            if_unchanged: Some(version),
            ..UploadOptions::copying_from(r.backend.as_ref(), &r.loc.path, size)
        };
        match upload_stream(r.backend.as_ref(), &r.loc.path, upload, &options).await {
            Ok(()) => {}
            Err(Error::Changed) => return Ok(Reencrypted::Changed),
            Err(e) => return Err(e),
        }

        self.verify_rewritten(r, &opts.from).await?;
        Ok(Reencrypted::Rewritten)
    }

    /// The decisions that need no store call, in order: the object must name
    /// `opts.from`, predate the cutoff, not be bound to another name, and carry
    /// an e-tag or version unless this is a dry run. `Continue` holds the
    /// object's own binding, which the rewrite keeps.
    fn screen(
        &self,
        stored: &StoredHeader,
        loc: &Location,
        opts: &ReencryptOptions,
    ) -> Result<ControlFlow<Reencrypted, Option<String>>> {
        if !self.names_key(&stored.header, &opts.from) {
            return Ok(ControlFlow::Break(Reencrypted::Skipped));
        }
        // A store that reports no modification time yields the epoch; such an
        // object cannot be shown to predate the cutoff.
        let modified = stored.meta.last_modified;
        if opts
            .before
            .is_some_and(|b| modified >= b || modified == chrono::DateTime::UNIX_EPOCH)
        {
            return Ok(ControlFlow::Break(Reencrypted::AfterCutoff));
        }
        // The object keeps its own binding (or none), whatever this client's
        // `bind_object_key`; a binding client still refuses an object bound to
        // another name, as its reads would.
        let binding = stored.header.context.get(KEY_OBJECT).map(str::to_owned);
        if self.cfg.bind_object_key
            && let Some(found) = &binding
            && found.as_str() != loc.path.as_ref()
        {
            return Err(read_err(
                &loc.url,
                DecryptError::BindingMismatch {
                    expected: loc.path.to_string(),
                    found: found.clone(),
                },
            ));
        }
        if opts.dry_run {
            return Ok(ControlFlow::Break(Reencrypted::WouldRewrite));
        }
        // Without an e-tag or version neither the pinned body read nor the
        // check before the commit could notice a concurrent writer.
        if stored.meta.e_tag.is_none() && stored.meta.version.is_none() {
            return Err(Error::Generic(format!(
                "{} reports neither an e-tag nor a version, so a concurrent change could not be detected; not re-encrypted",
                redacted(&loc.url)
            )));
        }
        Ok(ControlFlow::Continue(binding))
    }

    /// Reads the rewritten object back: its header must name a key of the
    /// keyring and not `from`.
    async fn verify_rewritten(&self, r: &Resolved, from: &str) -> Result<()> {
        let fresh = self.read_header(r.backend.as_ref(), &r.loc).await?;
        let usable = self
            .cfg
            .key_provider
            .unwrap(&fresh.header.edks, &fresh.header.context)
            .await;
        if self.names_key(&fresh.header, from) || usable.is_err() {
            return Err(Error::Generic(format!(
                "re-encrypted object {} failed verification: it must name a key of the keyring and not {from:?}",
                redacted(&r.loc.url)
            )));
        }
        Ok(())
    }
}
