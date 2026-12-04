//! Lower-case hex encoding and decoding.

use std::fmt::Write;

/// Encodes bytes as lower-case hex.
pub fn encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Decodes hex (either case) into `out`, which must be exactly half as long as
/// `text`. Returns `false` for any other length or a non-hex digit; `out` then
/// holds a partial result, which the caller wipes if it is secret.
#[cfg(any(feature = "encryption", test))]
pub fn decode_into(text: &str, out: &mut [u8]) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() != out.len() * 2 {
        return false;
    }
    for (byte, pair) in out.iter_mut().zip(bytes.as_chunks::<2>().0) {
        let (Some(hi), Some(lo)) = (nibble(pair[0]), nibble(pair[1])) else {
            return false;
        };
        *byte = (hi << 4) | lo;
    }
    true
}

/// Decodes hex (either case). Returns `None` on odd length or a non-hex digit.
#[cfg(test)]
pub fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = vec![0; text.len() / 2];
    decode_into(text, &mut out).then_some(out)
}

#[cfg(any(feature = "encryption", test))]
const fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_rejects() {
        assert_eq!(encode(&[0x00, 0xab, 0xff]), "00abff");
        assert_eq!(decode("00ABff"), Some(vec![0x00, 0xab, 0xff]));
        assert_eq!(decode("abc"), None);
        assert_eq!(decode("zz"), None);
        assert_eq!(decode(""), Some(vec![]));
    }

    #[test]
    fn decode_into_needs_the_exact_length_and_hex_digits() {
        let mut out = [0u8; 2];
        assert!(decode_into("ab01", &mut out));
        assert_eq!(out, [0xab, 0x01]);
        assert!(!decode_into("ab0", &mut out));
        assert!(!decode_into("ab0102", &mut out));
        assert!(!decode_into("abzz", &mut out));
        assert!(decode_into("", &mut []));
    }
}
