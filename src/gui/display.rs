//! Display text: every string the GUI shows passes through here.

use super::model::DISPLAY_MAX;
use crate::{codec, text as plain};

/// A URL for display: credentials and query redacted, control characters escaped.
pub fn url(raw: &str) -> String {
    plain::escape(&codec::redact_url(raw), DISPLAY_MAX).into_owned()
}

/// Arbitrary text for display: control characters escaped, length capped.
pub fn text(raw: &str) -> String {
    plain::escape(raw, DISPLAY_MAX).into_owned()
}

/// [`text`] for what `value` formats to, without building that text first.
pub fn text_fmt(value: &dyn std::fmt::Display) -> String {
    plain::escape_display(value, DISPLAY_MAX)
}

/// [`text`] for what an error formats to, without building that text first.
pub fn error(err: &dyn std::fmt::Display) -> String {
    text_fmt(err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_redacts() {
        let shown = url("https://u:pw@h/x?sig=1");
        assert!(!shown.contains("pw"), "{shown}");
        assert!(!shown.contains("sig"), "{shown}");
    }

    #[test]
    fn error_text_is_the_escaped_display_text() {
        let err = std::io::Error::other("bad\u{1b}[31m thing");
        assert_eq!(error(&err), text(&err.to_string()));
        assert!(!error(&err).contains('\u{1b}'));
        let long = "x".repeat(DISPLAY_MAX + 10);
        assert_eq!(error(&long), text(&long));
    }

    #[test]
    fn text_escapes_control_characters() {
        assert!(!text("a\u{1b}[31mb").contains('\u{1b}'));
    }
}
