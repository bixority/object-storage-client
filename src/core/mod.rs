//! The storage library shared by `osc` and `osc-gui`: clients, backends,
//! encryption, the registry and the Python bindings.

#[cfg(test)]
#[macro_use]
pub mod forward;

pub mod backend;
pub mod client;
pub mod codec;
#[cfg(feature = "encryption")]
pub mod encryption;
pub mod error;
pub mod fsmode;
#[cfg(any(unix, feature = "encryption", test))]
pub mod hex;
#[cfg(feature = "python")]
pub mod python;
pub mod registry;
pub mod sign;
pub mod text;
pub mod types;
pub mod upload;
pub mod url;
