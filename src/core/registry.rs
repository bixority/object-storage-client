//! Shared backend cache and HTTP client used by every [`Client`](crate::Client).

use crate::backend::{self, AwsProfile, Backend, Shared, Vars};
use crate::error::Result;
use crate::url::origin;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use url::Url;

/// How many backends a registry keeps. An application that addresses many
/// origins would otherwise grow the cache without bound; at the cap the least recently
/// used backend is dropped to make room (calls already holding it keep it).
const MAX_CACHED_STORES: usize = 256;

/// Values keyed by strings, each with the tick of its last use.
pub struct LruCache<V> {
    entries: HashMap<String, (u64, V)>,
    tick: u64,
}

impl<V> Default for LruCache<V> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            tick: 0,
        }
    }
}

impl<V> LruCache<V> {
    /// The value cached under `key`, marked as just used.
    pub fn get(&mut self, key: &str) -> Option<&V> {
        self.tick += 1;
        let tick = self.tick;
        let (used, value) = self.entries.get_mut(key)?;
        *used = tick;
        Some(value)
    }

    #[cfg(feature = "gui")]
    pub fn peek(&self, key: &str) -> Option<&V> {
        self.entries.get(key).map(|(_, value)| value)
    }

    #[cfg(feature = "gui")]
    pub fn remove(&mut self, key: &str) {
        self.entries.remove(key);
    }

    /// Inserts or refreshes a value, evicting the least recently used entry at
    /// the capacity. A zero capacity disables caching.
    pub fn insert(&mut self, key: String, value: V, capacity: usize) {
        self.tick += 1;
        let tick = self.tick;
        if let Some((used, current)) = self.entries.get_mut(&key) {
            *used = tick;
            *current = value;
            return;
        }
        if capacity == 0 {
            return;
        }
        if self.entries.len() >= capacity {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(key, (tick, value));
    }
}

/// Cache of resolved backends keyed on [`origin`], so each provider's
/// `object_store` is built once and reused across calls. The cache holds at
/// most [`MAX_CACHED_STORES`] backends and evicts the least recently used one.
pub struct StoreRegistry {
    stores: Mutex<LruCache<Arc<dyn Backend>>>,
    capacity: usize,
    vars: Vars,
    /// The named AWS profile for S3 credentials, shared by every S3 backend.
    /// It is fixed for the registry's lifetime: [`Self::with_profile`] starts
    /// a new, empty cache, which is what isolates profiles, so the profile is
    /// not part of the cache key.
    profile: Option<Arc<AwsProfile>>,
    /// The HTTP clients and credential providers the backends share. Outside
    /// the cache, so evicting a backend does not drop them; a new registry
    /// starts with its own, like the profile.
    shared: Shared,
}

impl Default for StoreRegistry {
    fn default() -> Self {
        Self::with_capacity(MAX_CACHED_STORES, Vars::default())
    }
}

impl StoreRegistry {
    /// Resolves the provider-specific [`Backend`] for a given URL, building it
    /// on first use and caching it by (scheme, userinfo, host, port) so
    /// subsequent calls reuse the same store and credentials.
    ///
    /// Concurrent first uses of a key may each build a backend, but all of
    /// them get the one that was stored first. Building is synchronous but not
    /// free of I/O (GCS reads its service-account file, and a first client of
    /// each kind loads the system CA store), so it runs outside the lock. The
    /// registry's backends share their HTTP clients and credential providers.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The URL scheme is unsupported.
    /// - The URL is missing required components (e.g., bucket name for S3/GCS).
    /// - There is an error building the underlying `ObjectStore`.
    pub fn backend(&self, url: &Url) -> Result<Arc<dyn Backend>> {
        let key = origin(url);
        let cached = self.lock().get(key).cloned();
        if let Some(backend) = cached {
            return Ok(backend);
        }
        let built = backend::build(url, &self.vars, self.profile.as_deref(), &self.shared)?;
        Ok(self.keep(key, built))
    }

    /// Resolves the two ends of a copy or move. URLs with the same origin get
    /// the one backend even when the cache is full and would build one per
    /// call, so a copy inside one store can still be done server-side (the
    /// caller tells that by `Arc::ptr_eq`).
    ///
    /// # Errors
    ///
    /// As [`Self::backend`].
    pub fn backends(&self, from: &Url, to: &Url) -> Result<(Arc<dyn Backend>, Arc<dyn Backend>)> {
        let first = self.backend(from)?;
        if origin(from) == origin(to) {
            let second = Arc::clone(&first);
            return Ok((first, second));
        }
        Ok((first, self.backend(to)?))
    }

    /// The names of all buckets or containers that this registry's credentials
    /// for `scheme` can list, sorted. Nothing is cached.
    ///
    /// # Errors
    ///
    /// As [`backend::list_buckets`].
    #[cfg(feature = "gui")]
    pub async fn list_buckets(&self, scheme: &str) -> Result<Vec<String>> {
        backend::list_buckets(scheme, &self.vars, self.profile.as_deref(), &self.shared).await
    }

    /// For an S3 `url`: drops the cached backend when this registry has learned
    /// a region for its bucket that differs from the backend's, so the next
    /// [`Self::backend`] builds one that signs with it. Returns whether it did.
    #[cfg(feature = "gui")]
    pub(crate) fn evict_for_learned_region(&self, url: &Url) -> bool {
        if url.scheme() != "s3" {
            return false;
        }
        let Some(bucket) = url.host_str() else {
            return false;
        };
        let Some(learned) = self.shared.learned_region(bucket) else {
            return false;
        };
        let mut cache = self.lock();
        let key = origin(url);
        let stale = cache.peek(key).is_some_and(|backend| {
            let any: &dyn std::any::Any = &**backend;
            any.downcast_ref::<backend::S3Backend>()
                .is_some_and(|s3| s3.region() != learned)
        });
        if stale {
            cache.remove(key);
        }
        stale
    }

    /// Caches `backend` as the one for the origin of `url`.
    #[cfg(all(test, feature = "encryption"))]
    pub(crate) fn preload(&self, url: &Url, backend: Arc<dyn Backend>) {
        self.keep(origin(url), backend);
    }

    /// Stores `built` under `key` unless the key is already cached (that
    /// backend wins), evicting the least recently used backend when the cache
    /// is full, and returns the backend to use.
    fn keep(&self, key: &str, built: Arc<dyn Backend>) -> Arc<dyn Backend> {
        let mut cache = self.lock();
        if let Some(existing) = cache.get(key).cloned() {
            return existing;
        }
        cache.insert(key.to_owned(), Arc::clone(&built), self.capacity);
        built
    }

    fn lock(&self) -> MutexGuard<'_, LruCache<Arc<dyn Backend>>> {
        self.stores.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A registry whose backends read configuration from `vars` instead of the
    /// process environment.
    pub fn with_vars(vars: HashMap<String, String>) -> Self {
        Self::with_capacity(MAX_CACHED_STORES, Vars::map(vars))
    }

    /// Like [`Self::with_vars`], but the backends honour the system proxy
    /// setting.
    #[cfg(feature = "gui")]
    pub(crate) fn isolated(vars: HashMap<String, String>) -> Self {
        Self::with_capacity(
            MAX_CACHED_STORES,
            Vars::Map {
                vars: Arc::new(vars),
                system_proxy: true,
            },
        )
    }

    /// A new, empty registry with this registry's configuration whose S3
    /// backends take their credentials from the AWS profile `profile`.
    #[cfg(any(feature = "aws-profile", test))]
    pub fn with_profile(&self, profile: String) -> Self {
        Self {
            profile: Some(Arc::new(AwsProfile::new(profile, &self.vars))),
            shared: self.shared.renewed(),
            ..Self::with_capacity(self.capacity, self.vars.clone())
        }
    }

    /// A new, empty registry with this registry's configuration whose backends
    /// retry a failed request for `window`.
    pub fn with_retry_window(&self, window: Duration) -> Self {
        Self {
            profile: self.profile.clone(),
            shared: Shared::with_retry_window(window),
            ..Self::with_capacity(self.capacity, self.vars.clone())
        }
    }

    fn with_capacity(capacity: usize, vars: Vars) -> Self {
        Self {
            stores: Mutex::default(),
            capacity,
            vars,
            profile: None,
            shared: Shared::default(),
        }
    }

    /// Number of distinct backends built so far.
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }
}

#[cfg(test)]
mod tests;
