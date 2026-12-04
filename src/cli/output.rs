//! What the CLI prints: standard output and error lines, and escaping and
//! redaction of the names and URLs they show.

use super::CliError;
use crate::text;
use std::path::Path;

/// Writes one line to standard output. A closed pipe is an error, not a
/// panic as with `println!`, so the command stops and drops its in-flight work
/// (which cleans up) instead of aborting.
///
/// The write runs on the blocking pool, so a full pipe leaves the task
/// cancellable: a signal can drop the command while the write waits.
pub(super) async fn out(mut line: String) -> Result<(), CliError> {
    line.push('\n');
    write_stdout(line).await.map(drop)
}

/// [`out`] with `println!` syntax; await the result.
macro_rules! outln {
    ($($arg:tt)*) => {
        $crate::cli::output::out(format!($($arg)*))
    };
}

/// Writes one line to standard error and ignores a failure: a status or error
/// line must never abort the command.
macro_rules! errln {
    ($($arg:tt)*) => {{
        use std::io::Write as _;
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

/// Writes `text` to standard output exactly, without a trailing newline, in
/// one blocking task. The buffer is moved in and handed back, so no copy is
/// made (a zeroizing buffer stays the only one) and the caller may reuse it.
pub(super) async fn write_stdout<T: AsRef<[u8]> + Send + 'static>(text: T) -> Result<T, CliError> {
    use std::io::Write as _;
    tokio::task::spawn_blocking(move || {
        let mut out = std::io::stdout().lock();
        out.write_all(text.as_ref())
            .and_then(|()| out.flush())
            .map(|()| text)
    })
    .await
    .map_err(CliError::Task)?
    .map_err(CliError::Output)
}

/// Escapes control characters (C0, DEL, C1) and bidirectional controls as
/// `\u{..}`, so a name taken from a file system or a store cannot inject
/// terminal escape sequences or reorder the text around it.
///
/// For text printed to a terminal only; never for object bytes.
#[doc(hidden)]
#[must_use]
pub fn sanitize(text: &str) -> String {
    text::escape(text, usize::MAX).into_owned()
}

/// A URL made safe for a status line: redacted, then escaped.
pub(super) fn show_url(text: &str) -> String {
    sanitize(&crate::codec::redact_url(text))
}

/// A local path made safe for a status line.
pub(super) fn show_path(path: &Path) -> String {
    text::escape_display(&path.display(), usize::MAX)
}
