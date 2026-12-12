//! The worker's operations over the client: list a page, plan a batch and
//! execute the plan. Generic over the codec, so plain and encrypting clients
//! both work.

mod execute;
mod listing;
mod planning;

pub use execute::{Progress, execute};
pub use listing::list_page;
pub use planning::{make_folder, plan};

#[cfg(test)]
use execute::bulk_deletable;
#[cfg(test)]
use listing::cap_listing;

#[cfg(test)]
mod tests;
