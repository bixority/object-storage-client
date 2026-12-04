//! The error type of the command-line interface and its exit codes.

use super::keyring;
use crate::client::Error as StorageError;
use crate::encryption::keys::KeyError;
use std::path::Path;
use std::time::Duration;
use thiserror::Error;

/// Errors surfaced by the `osc` command-line interface.
///
/// Storage failures are delegated to the library's [`StorageError`]; the
/// remaining variants attach the offending local path to an I/O failure so the
/// user can see which file could not be read, written or created.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CliError {
    /// A failure from the underlying storage operation.
    #[error(transparent)]
    Storage(#[from] StorageError),

    /// The local source file for an upload could not be read.
    #[error("failed to read {path}")]
    ReadFile {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// A downloaded object could not be written to its local destination.
    #[error("failed to write {path}")]
    WriteFile {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// A directory was provided for upload without the recursive flag.
    #[error("directory {path} requires --recursive to upload")]
    DirectoryRecursiveRequired { path: String },

    /// A local path cannot be mapped to a destination key inside the target.
    #[error("refusing to upload {path}: {reason}")]
    UnsafePath { path: String, reason: &'static str },

    /// Writing streamed bytes to the output sink failed.
    #[error("failed to write output")]
    Output(#[source] std::io::Error),

    /// A background task panicked or was cancelled.
    #[error("internal error: a background task failed")]
    Task(#[source] tokio::task::JoinError),

    /// `--require-encryption` is set but no key source is configured.
    #[error(
        "--require-encryption is set but no key source is configured: use --keyring (OSC_KEYRING_FILE) or OSC_KEYRING_COMMAND"
    )]
    EncryptionRequired,

    /// A key-file problem.
    #[error(transparent)]
    Key(#[from] KeyError),

    /// Pre-signed URLs cannot be made for encrypted objects.
    #[error("sign is not available with a keyring")]
    SignWithKeys,

    /// Both `--keyring` (`OSC_KEYRING_FILE`) and `OSC_KEYRING_COMMAND` are set.
    #[error("--keyring (OSC_KEYRING_FILE) and OSC_KEYRING_COMMAND are both set; use only one")]
    KeyringSourcesConflict,

    /// `OSC_KEYRING_COMMAND` could not be run or read.
    #[error("OSC_KEYRING_COMMAND could not be run")]
    KeyringCommandStart(#[source] std::io::Error),

    /// `OSC_KEYRING_COMMAND` exited unsuccessfully (its output is discarded).
    #[error("OSC_KEYRING_COMMAND failed: {0}")]
    KeyringCommandStatus(String),

    /// `OSC_KEYRING_COMMAND` printed more than 64 KiB.
    #[error("OSC_KEYRING_COMMAND printed more than 64 KiB")]
    KeyringCommandTooLarge,

    /// `OSC_KEYRING_COMMAND` did not finish in time and was killed.
    #[error("OSC_KEYRING_COMMAND did not finish within {} seconds", .0.as_secs())]
    KeyringCommandTimeout(Duration),

    /// `OSC_KEYRING_COMMAND` printed text that is not UTF-8.
    #[error("OSC_KEYRING_COMMAND printed text that is not valid UTF-8")]
    KeyringCommandNotUtf8,

    /// Reading a keyring from standard input failed.
    #[error("failed to read the keyring from standard input")]
    KeyringStdin(#[source] std::io::Error),

    /// The keyring on standard input is larger than 64 KiB.
    #[error("the keyring on standard input is larger than 64 KiB")]
    KeyringInputTooLarge,

    /// The keyring on standard input is not UTF-8.
    #[error("the keyring on standard input is not valid UTF-8")]
    KeyringInputNotUtf8,

    /// A keyring was about to be written to a terminal.
    #[error("refusing to write a keyring to a terminal; redirect standard output or use --force")]
    KeyringToTerminal,

    /// `keyring status` without `--configured` on a terminal.
    #[error(
        "keyring status reads a keyring from standard input; pipe one in, or pass --configured to check the configured key source"
    )]
    KeyringStatusTerminal,

    /// `keyring add`, `activate`, `rotate` or `retire` with a terminal on standard input.
    #[error(
        "this keyring command reads a keyring from standard input; pipe one in, e.g. `< keyring`"
    )]
    KeyringStdinTerminal,

    /// `keyring status --configured` with no key source.
    #[error(
        "--configured needs a key source: use --keyring (OSC_KEYRING_FILE) or OSC_KEYRING_COMMAND"
    )]
    KeyringNotConfigured,

    /// `enc reencrypt` without a keyring.
    #[error("enc reencrypt needs a keyring: use --keyring or OSC_KEYRING_COMMAND")]
    KeyringRequired,

    /// `enc reencrypt` left objects unfinished (details are in its output).
    #[error(
        "re-encryption incomplete: {errors} failed, {changed} changed meanwhile, {after_cutoff} after the cutoff"
    )]
    ReencryptIncomplete {
        errors: usize,
        changed: usize,
        after_cutoff: usize,
    },

    /// `enc scan` could not read some objects, so its counts are incomplete.
    #[error("scan incomplete: {unreadable} objects could not be read")]
    ScanIncomplete { unreadable: usize },

    /// `keyring status`: the active key is older than the limit.
    #[error("the active key {id} is {age_days} days old, over the limit of {max_age_days} days")]
    KeyOverdue {
        id: String,
        age_days: i64,
        max_age_days: i64,
    },
}

/// Exit code when the output pipe is closed: 128 + SIGPIPE.
const EXIT_BROKEN_PIPE: u8 = 141;

impl CliError {
    /// A read failure on the local `path`.
    pub(super) fn read_file(path: &Path, source: impl Into<std::io::Error>) -> Self {
        Self::ReadFile {
            path: path.display().to_string(),
            source: source.into(),
        }
    }

    /// A write failure on the local `path`.
    pub(super) fn write_file(path: &Path, source: std::io::Error) -> Self {
        Self::WriteFile {
            path: path.display().to_string(),
            source,
        }
    }

    /// A refusal of the local `path` for `reason`.
    pub(super) fn unsafe_path(path: &Path, reason: &'static str) -> Self {
        Self::UnsafePath {
            path: path.display().to_string(),
            reason,
        }
    }

    /// The process exit code: 3 for an overdue key (`keyring status`), 141
    /// (128 + SIGPIPE, as for a tool killed by it) for a closed output pipe,
    /// 1 for every other failure.
    #[doc(hidden)]
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        if matches!(self, Self::KeyOverdue { .. }) {
            return keyring::EXIT_KEY_OVERDUE;
        }
        if self.is_broken_pipe() {
            EXIT_BROKEN_PIPE
        } else {
            1
        }
    }

    /// Whether the output pipe was closed by its reader.
    #[doc(hidden)]
    #[must_use]
    pub fn is_broken_pipe(&self) -> bool {
        matches!(self, Self::Output(e) if e.kind() == std::io::ErrorKind::BrokenPipe)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_constructors_name_the_path() {
        let path = Path::new("/a/b");
        let io = || std::io::Error::other("x");
        assert_eq!(
            CliError::read_file(path, io()).to_string(),
            "failed to read /a/b"
        );
        assert_eq!(
            CliError::write_file(path, io()).to_string(),
            "failed to write /a/b"
        );
        assert_eq!(
            CliError::unsafe_path(path, "why").to_string(),
            "refusing to upload /a/b: why"
        );
    }
}
