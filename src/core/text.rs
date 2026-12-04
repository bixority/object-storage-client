//! Escaping of text that comes from a provider or a file system.

use std::borrow::Cow;
use std::fmt::{Display, Write as _};

/// Whether `c` can forge a log line or drive a terminal: control characters
/// (C0, DEL, C1) and the bidirectional controls.
pub const fn is_unsafe_char(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061C}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// Escapes every [`is_unsafe_char`] character as `\u{..}`, then cuts the
/// result at a char boundary at or below `max_bytes` and appends
/// `...[+N bytes]` for the `N` bytes dropped.
///
/// Nothing is kept past the cap: the dropped bytes are only counted, so a huge
/// input costs no more memory than `max_bytes`. Text that needs no escaping
/// and fits the cap is returned as it is, without a copy.
pub fn escape(text: &str, max_bytes: usize) -> Cow<'_, str> {
    if text.len() <= max_bytes && !text.contains(is_unsafe_char) {
        return Cow::Borrowed(text);
    }
    // Room for the text as it stands: one allocation unless it is cut or
    // has characters to escape.
    Cow::Owned(escape_sized(&text, max_bytes, text.len().min(max_bytes)))
}

/// [`escape`] for the text a value formats to, without building that text
/// first.
pub fn escape_display(value: &dyn Display, max_bytes: usize) -> String {
    escape_sized(value, max_bytes, 0)
}

/// [`escape_display`] appended to `out`, which a caller reuses for many
/// values. The cap applies to what this call appends.
pub fn escape_into(out: &mut String, value: &dyn Display, max_bytes: usize) {
    let mut capped = Capped {
        base: out.len(),
        out,
        max: max_bytes,
        total: 0,
        full: false,
    };
    let _ = write!(capped, "{value}");
    let Capped {
        out, total, base, ..
    } = capped;
    if total > max_bytes {
        let kept = out.len() - base;
        let _ = write!(out, "...[+{} bytes]", total - kept);
    }
}

/// [`escape_display`] with room for `capacity` bytes, at most `max_bytes`.
fn escape_sized(value: &dyn Display, max_bytes: usize, capacity: usize) -> String {
    let mut out = String::with_capacity(capacity);
    escape_into(&mut out, value, max_bytes);
    out
}

/// Text that displays as [`escape`] without a cap, written in runs and
/// straight into a formatter: no `String` is built. Padding and width of the
/// formatter are ignored.
// Only `osc ls` uses it; the library alone does not.
#[cfg_attr(not(feature = "cli"), allow(dead_code))]
pub struct Escaped<'a>(pub &'a str);

impl Display for Escaped<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut rest = self.0;
        while let Some(i) = rest.find(is_unsafe_char) {
            let (run, tail) = rest.split_at(i);
            f.write_str(run)?;
            let Some(c) = tail.chars().next() else { break };
            write!(f, "{}", c.escape_unicode())?;
            rest = &tail[c.len_utf8()..];
        }
        f.write_str(rest)
    }
}

/// A `fmt::Write` that escapes what it is given and appends the first `max`
/// bytes of the result to `out`, counting the rest in `total`.
struct Capped<'a> {
    out: &'a mut String,
    /// Length of `out` when the escaping began.
    base: usize,
    max: usize,
    total: usize,
    full: bool,
}

impl Capped<'_> {
    /// Counts `c` and keeps it if it fits whole. The first char that does not
    /// fit ends what is kept.
    fn push(&mut self, c: char) {
        self.total += c.len_utf8();
        if !self.full && self.out.len() - self.base + c.len_utf8() <= self.max {
            self.out.push(c);
        } else {
            self.full = true;
        }
    }

    /// [`Self::push`] for a run of safe text: one copy of what fits, cut at a
    /// char boundary.
    fn push_run(&mut self, run: &str) {
        self.total += run.len();
        if self.full {
            return;
        }
        let room = self.max - (self.out.len() - self.base);
        if run.len() <= room {
            self.out.push_str(run);
        } else {
            self.out.push_str(&run[..run.floor_char_boundary(room)]);
            self.full = true;
        }
    }
}

impl std::fmt::Write for Capped<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let mut rest = s;
        while let Some(i) = rest.find(is_unsafe_char) {
            let (run, tail) = rest.split_at(i);
            self.push_run(run);
            let Some(c) = tail.chars().next() else { break };
            // `\u{..}` with lowercase hex, all ASCII: a cut inside it is a
            // valid boundary.
            c.escape_unicode().for_each(|e| self.push(e));
            rest = &tail[c.len_utf8()..];
        }
        self.push_run(rest);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsafe_characters_are_escaped() {
        assert_eq!(escape("plain ünï/ok", usize::MAX), "plain ünï/ok");
        assert_eq!(
            escape("a\x1b[2J\n\u{202E}b\u{85}", usize::MAX),
            "a\\u{1b}[2J\\u{a}\\u{202e}b\\u{85}"
        );
    }

    #[test]
    fn plain_text_is_not_copied() {
        assert!(matches!(
            escape("plain/name.txt", usize::MAX),
            Cow::Borrowed("plain/name.txt")
        ));
        // Exactly at the cap it still fits.
        assert!(matches!(escape("abcd", 4), Cow::Borrowed("abcd")));
        // Escaped or cut text is built in one allocation with room for the
        // text as it stands, which never exceeds the cap.
        let out = escape("a\nb", usize::MAX);
        assert_eq!(out, "a\\u{a}b");
        assert!(escape(&"x".repeat(10_000), 8).into_owned().capacity() < 100);
    }

    #[test]
    fn escaped_displays_as_the_uncapped_escape() {
        for text in [
            "",
            "plain ünï/ok",
            "a\x1b[2J\n\u{202E}b\u{85}",
            "\u{1b}",
            "tail\n",
            "\n\n\nx",
        ] {
            assert_eq!(Escaped(text).to_string(), escape(text, usize::MAX));
        }
    }

    #[test]
    fn escape_into_appends_and_caps_each_call_on_its_own() {
        let mut out = String::from("keep:");
        escape_into(&mut out, &"a\nbcdef", usize::MAX);
        escape_into(&mut out, &"xyz", usize::MAX);
        assert_eq!(out, "keep:a\\u{a}bcdefxyz");
        let mut out = String::from("keep:");
        escape_into(&mut out, &"abcdef", 4);
        assert_eq!(out, "keep:abcd...[+2 bytes]");
    }

    #[test]
    fn a_cut_inside_a_run_moves_back_to_the_boundary() {
        // 'ü' is two bytes: a run cut inside it keeps nothing of it, and
        // nothing after it either.
        assert_eq!(escape("aüb\nc", 2), "a...[+9 bytes]");
        assert_eq!(escape("aü\nc", 3), "aü...[+6 bytes]");
    }

    #[test]
    fn the_cap_cuts_at_a_char_boundary_and_counts_the_rest() {
        assert_eq!(escape("abcdef", 6), "abcdef");
        assert_eq!(escape("abcdef", 4), "abcd...[+2 bytes]");
        // 'ü' is two bytes: a cut inside it moves back to the boundary.
        assert_eq!(escape("aüb", 2), "a...[+3 bytes]");
        // The cap applies to the escaped text.
        assert_eq!(escape("\n\n", 4), "\\u{a...[+6 bytes]");
    }

    #[test]
    fn a_huge_input_is_escaped_within_the_cap() {
        // 6 bytes per escaped char: 3_000_000 bytes of escapes in all.
        let text = "\u{1b}".repeat(500_000);
        let out = escape(&text, 4096).into_owned();
        let suffix = "...[+2995904 bytes]";
        assert_eq!(out.len(), 4096 + suffix.len());
        assert!(out.starts_with("\\u{1b}\\u{1b}"));
        assert!(out.ends_with(suffix), "{}", &out[4096..]);
        assert!(out.capacity() < 100_000);
        // A plain tail is counted, not copied.
        let long = "x".repeat(10_000);
        let out = escape(&long, 4);
        assert_eq!(out, "xxxx...[+9996 bytes]");
        // A value formatted in pieces gives the same result.
        let out = escape_display(&format_args!("{text}{text}"), 4096);
        assert!(out.ends_with("...[+5995904 bytes]"), "{}", &out[4096..]);
    }
}
