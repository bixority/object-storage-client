//! The injected, reloadable [`Keyring`].
//!
//! A keyring is one UTF-8 text document (CRLF, a leading byte order mark and
//! blank lines are accepted):
//!
//! ```text
//! osc-keyring-v1
//! active=kek-2026-10-3f9a1b2c
//! key=kek-2026-10-3f9a1b2c created=2026-10-27 material=<64 hex> check=<16 hex>
//! key=kek-2025-10-8be01d44 created=2025-10-20 material=<64 hex> check=<16 hex>
//! ```
//!
//! `check` is the first 8 bytes of `HMAC-SHA256(material,
//! "osc-key-check-v1")`, and every key ID ends in the first 8 hex digits of
//! it. The `created`, `material` and `check` fields of a `key=` line may come
//! in any order. At most 256 keys and 64 KiB.
//!
//! A file-backed keyring ([`Keyring::from_file`]) follows symbolic links
//! (Kubernetes mounts every Secret key as one), opens the file without
//! blocking, and requires a regular file owned by the effective user or root
//! that its group cannot write and others cannot access (Unix; group read
//! stays allowed). Only the owner and the mode bits are read, as OpenSSH does:
//! ACL grants are not detected. Other platforms check neither the owner nor
//! the permissions. It notices a changed file on use, including
//! [`Keyring::status`]: at
//! most every 5 seconds, and at once when an unwrap meets an unknown key (at
//! most once a second). An invalid replacement keeps the
//! previous keys and is reported by [`KeyringStatus::last_reload_error`].
//!
//! Keep the keyring file on a local or tmpfs filesystem: a reload runs a
//! synchronous `stat` on the calling thread, which a stalled network or FUSE
//! mount can block.
//!
//! This is the only part of the encryption module that touches the file
//! system. Key bytes live in zeroizing buffers and never reach an error,
//! `Debug` output or log.

mod document;

use document::{Document, check_tag, parse_bytes, parse_document};
#[cfg(test)]
use document::{Entry, check_value, serialize};
pub use document::{
    activate_key, add_key, add_key_with_id, new_keyring, retire_key, rotate_keyring,
};

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use chrono::NaiveDate;
use zeroize::Zeroizing;

use super::raw_aes::{RawAesKey, unwrap_edks};
use super::{DataKey, KeyError, KeyProvider};
use crate::encryption::context::EncryptionContext;
use crate::encryption::header::EncryptedDataKey;

/// Provider ID written into EDKs.
pub(crate) const NAMESPACE: &str = "osc-file";
const MAGIC: &str = "osc-keyring-v1";
const CHECK_LABEL: &[u8] = b"osc-key-check-v1";
const MAX_ID_LEN: usize = 128;
/// Upper bound on a keyring document.
pub(crate) const MAX_KEYRING_LEN: usize = 64 * 1024;
const MAX_KEYS: usize = 256;
/// How often a file-backed keyring looks at its file while in use.
const RELOAD_INTERVAL: Duration = Duration::from_secs(5);
/// Least time between two checks forced by an unknown key.
const FORCED_INTERVAL: Duration = Duration::from_secs(1);

type Material = Box<Zeroizing<[u8; 32]>>;

/// A set of key-encryption keys. Every key unwraps; exactly one (the
/// `active` key) wraps.
pub struct Keyring {
    snapshot: RwLock<Arc<Snapshot>>,
    /// `None` for a fixed keyring.
    source: Option<Source>,
}

/// An immutable view of the keys; replaced as a whole on reload.
struct Snapshot {
    active: String,
    keys: BTreeMap<String, Held>,
}

/// One key of a [`Snapshot`].
struct Held {
    key: Arc<RawAesKey>,
    /// Full check tag, to recognize an unchanged key on reload.
    tag: [u8; 32],
    created: NaiveDate,
}

struct Source {
    path: PathBuf,
    interval: Duration,
    forced_interval: Duration,
    /// Set while one task reloads, so reloads are single-flight. The file is
    /// read with no lock held.
    reloading: AtomicBool,
    /// Held only for short reads and writes, never across file I/O.
    state: Mutex<ReloadState>,
    /// Runs before a reload touches the file (tests).
    #[cfg(test)]
    io_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// Clears [`Source::reloading`] when a reload ends, even by a panic.
struct Reloading<'a>(&'a AtomicBool);

impl Drop for Reloading<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct ReloadState {
    /// Of the file the current snapshot was read from.
    identity: Identity,
    last_check: Instant,
    last_forced: Option<Instant>,
    last_error: Option<String>,
}

/// What identifies the content of a file without reading it.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    modified: Option<SystemTime>,
    len: u64,
}

impl Identity {
    fn of(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            #[cfg(unix)]
            dev: meta.dev(),
            #[cfg(unix)]
            ino: meta.ino(),
            modified: meta.modified().ok(),
            len: meta.len(),
        }
    }
}

/// The state of a [`Keyring`] for health checks. Never carries key material.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyringStatus {
    /// ID of the key new objects are wrapped with.
    pub active: String,
    /// Every key, newest first (ties by ID).
    pub keys: Vec<KeyInfo>,
    /// Days from the active key's creation date to today (UTC).
    pub active_age_days: i64,
    /// Why the file on disk was not loaded; `None` while it is valid.
    pub last_reload_error: Option<String>,
}

/// One key of a [`KeyringStatus`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyInfo {
    pub id: String,
    pub created: NaiveDate,
}

impl std::fmt::Debug for Keyring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let snap = self.current();
        f.debug_struct("Keyring")
            .field("active", &snap.active)
            .field("keys", &snap.keys.keys())
            .field("path", &self.source.as_ref().map(|s| &s.path))
            .finish_non_exhaustive()
    }
}

impl Keyring {
    /// Loads and validates the file. Later changes are picked up on use.
    ///
    /// # Errors
    /// [`KeyError::Io`], [`KeyError::NotRegularFile`] and (Unix)
    /// [`KeyError::Permissions`] / [`KeyError::NotOwner`] for the file, then
    /// any parse or validation error of the document.
    pub fn from_file(path: impl Into<PathBuf>) -> Result<Self, KeyError> {
        Self::from_file_with(path, RELOAD_INTERVAL, FORCED_INTERVAL)
    }

    /// [`Keyring::from_file`] with other reload intervals (tests).
    pub(crate) fn from_file_with(
        path: impl Into<PathBuf>,
        interval: Duration,
        forced_interval: Duration,
    ) -> Result<Self, KeyError> {
        let given: PathBuf = path.into();
        // Resolved once, so a later `chdir` of the process cannot point the
        // reloads at another file. Not canonicalized: that would pin the
        // target of a Kubernetes `..data` symlink and miss Secret updates.
        let path = std::path::absolute(&given).map_err(KeyError::io(&given))?;
        let (doc, identity) = load(&path)?;
        let snapshot = Snapshot::build(doc, None);
        Ok(Self {
            snapshot: RwLock::new(Arc::new(snapshot)),
            source: Some(Source {
                path,
                interval,
                forced_interval,
                reloading: AtomicBool::new(false),
                #[cfg(test)]
                io_hook: Mutex::new(None),
                state: Mutex::new(ReloadState {
                    identity,
                    last_check: Instant::now(),
                    last_forced: None,
                    last_error: None,
                }),
            }),
        })
    }

    /// A fixed keyring from text; it never reloads.
    ///
    /// # Errors
    /// [`KeyError::Malformed`] with the line number, [`KeyError::BadCheck`],
    /// [`KeyError::IdMismatch`], [`KeyError::DuplicateId`],
    /// [`KeyError::ActiveKeyMissing`] or [`KeyError::TooManyKeys`].
    pub fn parse(text: &str) -> Result<Self, KeyError> {
        let snapshot = Snapshot::build(parse_document(text)?, None);
        Ok(Self {
            snapshot: RwLock::new(Arc::new(snapshot)),
            source: None,
        })
    }

    /// A keyring over in-memory keys, for unit tests.
    #[cfg(test)]
    pub(crate) fn from_material(active: &str, keys: &[(&str, &[u8; 32])]) -> Self {
        let doc = Document {
            active: active.to_owned(),
            keys: keys
                .iter()
                .map(|(id, m)| Entry {
                    id: (*id).to_owned(),
                    created: NaiveDate::default(),
                    material: Box::new(Zeroizing::new(**m)),
                })
                .collect(),
        };
        Self {
            snapshot: RwLock::new(Arc::new(Snapshot::build(doc, None))),
            source: None,
        }
    }

    /// The absolute path of the file this keyring reloads from, or `None` for
    /// a keyring built from keys in memory.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.source.as_ref().map(|s| s.path.as_path())
    }

    /// The keys, the active key's age today (UTC) and the last reload error.
    /// Like a wrap or unwrap, it first checks the file when the reload
    /// interval has passed, so a readiness probe on an idle process sees a
    /// broken or repaired file.
    #[must_use]
    pub fn status(&self) -> KeyringStatus {
        self.check(Check::Due);
        self.status_on(chrono::Utc::now().date_naive())
    }

    /// [`Keyring::status`] as of `today`.
    pub(crate) fn status_on(&self, today: NaiveDate) -> KeyringStatus {
        let snap = self.current();
        let age = snap
            .keys
            .get(&snap.active)
            .map_or(0, |k| (today - k.created).num_days());
        // Newest first, ties by ID. IDs are unique, so an unstable sort is
        // deterministic and needs no scratch space.
        let mut keys: Vec<KeyInfo> = snap
            .keys
            .iter()
            .map(|(id, k)| KeyInfo {
                id: id.clone(),
                created: k.created,
            })
            .collect();
        keys.sort_unstable_by(|a, b| b.created.cmp(&a.created).then_with(|| a.id.cmp(&b.id)));
        let last_reload_error = self.source.as_ref().and_then(|s| {
            s.state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .last_error
                .clone()
        });
        KeyringStatus {
            active: snap.active.clone(),
            keys,
            active_age_days: age,
            last_reload_error,
        }
    }

    /// ID of the active key in the current snapshot. Passive: never checks
    /// the file.
    pub(crate) fn active_id(&self) -> String {
        self.current().active.clone()
    }

    /// Number of wrap operations with the current active key in this process
    /// (not persisted; it survives a reload that keeps the key).
    #[must_use]
    pub fn wraps(&self) -> u64 {
        let snap = self.current();
        snap.keys.get(&snap.active).map_or(0, |k| k.key.wraps())
    }

    fn current(&self) -> Arc<Snapshot> {
        Arc::clone(&self.snapshot.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Looks at the file if a check is due (or, for [`Check::Forced`], if
    /// the last forced one is old enough) and swaps in a changed, valid
    /// keyring. A task that finds the check running carries on with the
    /// current snapshot. The state lock is not held while the file is read.
    fn check(&self, mode: Check) {
        let Some(src) = &self.source else { return };
        if src
            .reloading
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _reloading = Reloading(&src.reloading);
        let known = {
            let mut st = src.state.lock().unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            match mode {
                Check::Due if now.duration_since(st.last_check) < src.interval => return,
                Check::Forced
                    if st
                        .last_forced
                        .is_some_and(|t| now.duration_since(t) < src.forced_interval) =>
                {
                    return;
                }
                Check::Forced => st.last_forced = Some(now),
                Check::Due => {}
            }
            st.last_check = now;
            st.identity
        };

        src.record(self.reload(src, known));
    }

    /// Swaps in the file's keyring when the file differs from the one read
    /// before (`known`). Returns the identity of the file it loaded, or `None`
    /// when the file is unchanged.
    fn reload(&self, src: &Source, known: Identity) -> Result<Option<Identity>, KeyError> {
        #[cfg(test)]
        {
            let hook = src
                .io_hook
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let meta = std::fs::metadata(&src.path).map_err(KeyError::io(&src.path))?;
        if Identity::of(&meta) == known {
            return Ok(None);
        }
        let (doc, identity) = load(&src.path)?;
        let fresh = Arc::new(Snapshot::build(doc, Some(&self.current())));
        *self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner) = fresh;
        Ok(Some(identity))
    }
}

impl Source {
    /// Stores the outcome of a reload: a new file identity (if one was
    /// loaded) and the error, if any.
    fn record(&self, outcome: Result<Option<Identity>, KeyError>) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match outcome {
            Ok(identity) => {
                if let Some(identity) = identity {
                    st.identity = identity;
                }
                st.last_error = None;
            }
            Err(e) => st.last_error = Some(e.to_string()),
        }
    }
}

#[derive(Clone, Copy)]
enum Check {
    /// Only when the regular interval has passed.
    Due,
    /// Ignores the regular interval; limited to one per forced interval.
    Forced,
}

#[async_trait]
impl KeyProvider for Keyring {
    fn namespace(&self) -> &str {
        NAMESPACE
    }

    fn active_key_name(&self) -> String {
        self.check(Check::Due);
        self.active_id()
    }

    fn holds_key(&self, id: &str) -> bool {
        self.check(Check::Due);
        self.current().keys.contains_key(id)
    }

    async fn wrap(
        &self,
        dek: &DataKey,
        ctx: &EncryptionContext,
    ) -> Result<Vec<EncryptedDataKey>, KeyError> {
        self.check(Check::Due);
        let snap = self.current();
        let key = snap
            .key(&snap.active)
            .ok_or_else(|| KeyError::ActiveKeyMissing {
                id: snap.active.clone(),
            })?;
        Ok(vec![key.wrap(NAMESPACE, dek, &ctx.serialize()?)?])
    }

    async fn unwrap(
        &self,
        edks: &[EncryptedDataKey],
        ctx: &EncryptionContext,
    ) -> Result<DataKey, KeyError> {
        self.check(Check::Due);
        let snap = self.current();
        let aad = ctx.serialize()?;
        let unknown = match unwrap_edks(NAMESPACE, |n| snap.key(n), edks, &aad) {
            Err(e @ KeyError::UnknownKey { .. }) if self.source.is_some() => e,
            result => return result,
        };
        // The file may already hold the key: look now, then try once more.
        self.check(Check::Forced);
        let fresh = self.current();
        if Arc::ptr_eq(&snap, &fresh) {
            return Err(unknown);
        }
        unwrap_edks(NAMESPACE, |n| fresh.key(n), edks, &aad)
    }
}

impl Snapshot {
    /// Keys that `previous` holds with the same ID and material keep their
    /// `RawAesKey` (and so their wrap counter).
    fn build(doc: Document, previous: Option<&Self>) -> Self {
        let keys = doc
            .keys
            .into_iter()
            .map(|entry| {
                let tag = check_tag(&entry.material);
                let key = previous
                    .and_then(|p| p.keys.get(&entry.id))
                    .filter(|held| held.tag == tag)
                    .map_or_else(
                        || Arc::new(RawAesKey::new(entry.id.clone(), &entry.material)),
                        |held| Arc::clone(&held.key),
                    );
                let held = Held {
                    key,
                    tag,
                    created: entry.created,
                };
                (entry.id, held)
            })
            .collect();
        Self {
            active: doc.active,
            keys,
        }
    }

    /// The wrapping key with this ID.
    fn key(&self, id: &str) -> Option<&RawAesKey> {
        self.keys.get(id).map(|held| &*held.key)
    }
}

const fn malformed(line: usize, reason: &'static str) -> KeyError {
    KeyError::Malformed { line, reason }
}

// --- the file -------------------------------------------------------------

/// Opens for reading without blocking (a FIFO would otherwise wait for a
/// writer). Symbolic links are followed.
#[cfg(unix)]
fn open_read(path: &Path) -> std::io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NONBLOCK.bits().cast_signed())
        .open(path)
}

#[cfg(not(unix))]
fn open_read(path: &Path) -> std::io::Result<File> {
    OpenOptions::new().read(true).open(path)
}

/// Reads and parses the keyring file. The raw text, which holds key material,
/// is wiped before this returns.
fn load(path: &Path) -> Result<(Document, Identity), KeyError> {
    let (raw, identity) = read_file(path)?;
    Ok((parse_bytes(&raw)?, identity))
}

/// Opens the keyring file, checks the open handle (regular file, owner, mode,
/// size) and reads it, returning the identity of what was read.
fn read_file(path: &Path) -> Result<(Zeroizing<Vec<u8>>, Identity), KeyError> {
    let file = open_read(path).map_err(KeyError::io(path))?;
    let meta = file.metadata().map_err(KeyError::io(path))?;
    if !meta.is_file() {
        return Err(KeyError::NotRegularFile {
            path: path.to_path_buf(),
        });
    }
    check_access(path, &meta)?;
    let too_large = || malformed(0, "larger than 64 KiB");
    let cap = u64::try_from(MAX_KEYRING_LEN).map_err(|_| too_large())?;
    if meta.len() > cap {
        return Err(too_large());
    }
    let mut raw = Zeroizing::new(Vec::with_capacity(MAX_KEYRING_LEN + 1));
    file.take(cap + 1)
        .read_to_end(&mut raw)
        .map_err(KeyError::io(path))?;
    if raw.len() > MAX_KEYRING_LEN {
        return Err(too_large());
    }
    Ok((raw, Identity::of(&meta)))
}

#[cfg(unix)]
fn check_access(path: &Path, meta: &std::fs::Metadata) -> Result<(), KeyError> {
    use std::os::unix::fs::MetadataExt;
    check_owner_and_mode(
        path,
        meta.mode() & 0o7777,
        meta.uid(),
        rustix::process::geteuid().as_raw(),
    )
}

#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
const fn check_access(_path: &Path, _meta: &std::fs::Metadata) -> Result<(), KeyError> {
    Ok(())
}

/// No group write and no access for others; owned by the effective user or
/// root. Group read stays allowed (Kubernetes `fsGroup`).
#[cfg(unix)]
fn check_owner_and_mode(path: &Path, mode: u32, uid: u32, euid: u32) -> Result<(), KeyError> {
    if mode & 0o027 != 0 {
        return Err(KeyError::Permissions {
            path: path.to_path_buf(),
            mode,
        });
    }
    if uid != euid && uid != 0 {
        return Err(KeyError::NotOwner {
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
