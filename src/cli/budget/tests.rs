use super::*;
use futures::StreamExt;
use std::time::Duration;

#[test]
fn weight_counts_large_files_against_the_budget() {
    assert_eq!(Budget::new(8).weight(0), 1);
    assert_eq!(Budget::new(8).weight(LARGE_FILE - 1), 1);
    assert_eq!(Budget::new(8).weight(LARGE_FILE), LARGE_FILE_WEIGHT);
    // Never more than the whole budget, or the job could not start.
    assert_eq!(Budget::new(1).weight(LARGE_FILE), 1);
    assert_eq!(Budget::new(3).weight(LARGE_FILE), 3);
    assert_eq!(Budget::new(8).weight(u64::MAX), LARGE_FILE_WEIGHT);
}

#[tokio::test(start_paused = true)]
async fn large_jobs_share_the_budget() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let budget = Budget::new(8);
    let (running, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (budget, running, most) = (&budget, &running, &most);
    let done = futures::stream::iter(0..8)
        .map(|_| async move {
            budget
                .run(budget.weight(LARGE_FILE), async {
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                })
                .await;
        })
        .buffer_unordered(8)
        .count()
        .await;
    assert_eq!(done, 8);
    assert_eq!(most.load(Ordering::SeqCst), 2);
}
