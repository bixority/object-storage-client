use super::super::display;
use super::super::location::Location;
use super::super::model::{Entry, MAX_ENTRIES, Page};
use crate::{Client, Codec};

/// One page of the folder `dir`, `max` entries at most (the worker passes
/// `PAGE_SIZE`, 1,000).
///
/// # Errors
/// Returns display text when the listing fails.
pub async fn list_page<C: Codec>(
    client: &Client<C>,
    dir: &Location,
    token: Option<String>,
    max: usize,
) -> Result<Page, String> {
    let page = client
        .list_dir(dir.as_str(), token, max)
        .await
        .map_err(|err| display::error(&err))?;
    let mut entries = page.entries;
    // A store without paged listing sends a whole directory as one page.
    // Sort and cap it here so the UI thread's reducer finds it ordered, and
    // keep one entry past the cap, which is how it sees the listing is cut.
    if page.next.is_none() && entries.len() > MAX_ENTRIES {
        cap_listing(&mut entries);
    }
    Ok(Page {
        entries,
        next: page.next,
    })
}

/// Keeps the first `MAX_ENTRIES + 1` entries of `entries` in listing order,
/// sorted, and gives the rest of the buffer back. Selecting them first avoids
/// sorting a directory of a million entries to keep fifty thousand. Names are
/// unique within a directory, so the result equals a full sort and cut.
/// `entries` must hold more than `MAX_ENTRIES` entries.
pub(super) fn cap_listing(entries: &mut Vec<Entry>) {
    entries.select_nth_unstable_by(MAX_ENTRIES, Entry::listing_order);
    entries.truncate(MAX_ENTRIES + 1);
    entries.shrink_to_fit();
    entries.sort_unstable_by(Entry::listing_order);
}
