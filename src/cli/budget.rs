//! The permits that bound the uploads and rewrites in flight at once.

use tokio::sync::Semaphore;

/// Size from which a file counts as large for `put -r` (one upload part).
const LARGE_FILE: u64 = 8 * 1024 * 1024;

/// Permits a large file holds, so at most `FILES_IN_FLIGHT / 4` run together.
const LARGE_FILE_WEIGHT: u32 = 4;

/// A pool of permits that a large file draws more of than a small one.
pub(super) struct Budget {
    /// Visible to the sibling tests that hold permits.
    pub(super) permits: Semaphore,
    /// Permits a large file takes: `LARGE_FILE_WEIGHT`, at most the whole pool.
    large: u32,
}

impl Budget {
    /// A pool of `total` permits.
    pub(super) fn new(total: usize) -> Self {
        Self {
            permits: Semaphore::new(total),
            large: LARGE_FILE_WEIGHT.min(u32::try_from(total).unwrap_or(u32::MAX)),
        }
    }

    /// Permits a file of `size` takes: one for a small file, the large weight
    /// (at most the whole pool) for a large one.
    pub(super) const fn weight(&self, size: u64) -> u32 {
        if size < LARGE_FILE { 1 } else { self.large }
    }

    /// Runs `job` while holding `weight` permits. The pool is never closed, so
    /// acquiring cannot fail.
    pub(super) async fn run<T>(&self, weight: u32, job: impl Future<Output = T>) -> T {
        let _permit = self.permits.acquire_many(weight).await.ok();
        job.await
    }
}

#[cfg(test)]
mod tests;
