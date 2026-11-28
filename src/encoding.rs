//! How Kafka bytes that may not be text land in Parquet text columns.
//!
//! Adapted from `udp-gnome`'s raw layout, with one change: every encoding here
//! is unambiguous. `udp-gnome` stored a non-UTF-8 key or header value as the
//! string `base64:<…>`, which a UTF-8 value starting with `base64:` would
//! imitate. Here the key is a binary column (no encoding needed), and a header
//! value that is not UTF-8 becomes a JSON object, which a string never is.
//!
//! # The payload in raw mode
//!
//! Text is the point of raw mode, so downstream scripts can read JSON or CSV
//! values directly. The value is stored as UTF-8 text when it is valid UTF-8,
//! as base64 otherwise, and as null for a tombstone. `payload_encoding` says
//! which, so `""` (an empty value) and null (no value) stay distinct.

use std::borrow::Cow;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

use crate::envelope::Header;

/// `payload_encoding` values.
pub const UTF8: &str = "utf8";
pub const BASE64: &str = "base64";
pub const NULL: &str = "null";

/// The value as stored: `(text, encoding)`.
#[must_use]
pub fn encode_payload(value: Option<&[u8]>) -> (Option<Cow<'_, str>>, &'static str) {
    match value {
        None => (None, NULL),
        Some(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => (Some(Cow::Borrowed(text)), UTF8),
            Err(_) => (Some(Cow::Owned(STANDARD.encode(bytes))), BASE64),
        },
    }
}

/// Headers as a JSON array of `[name, value]` pairs, in broker order with
/// duplicates kept. A value is a JSON string when it is UTF-8,
/// `{"base64": "…"}` when it is not, and `null` when the header has no value.
/// `None` when there are no headers.
#[must_use]
pub fn headers_json(headers: &[Header]) -> Option<String> {
    if headers.is_empty() {
        return None;
    }
    let pairs: Vec<serde_json::Value> = headers
        .iter()
        .map(|h| {
            let value = match h.value.as_deref() {
                None => serde_json::Value::Null,
                Some(bytes) => match std::str::from_utf8(bytes) {
                    Ok(text) => serde_json::Value::from(text),
                    Err(_) => serde_json::json!({ "base64": STANDARD.encode(bytes) }),
                },
            };
            serde_json::json!([h.name, value])
        })
        .collect();
    Some(serde_json::Value::Array(pairs).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(name: &str, value: Option<&[u8]>) -> Header {
        Header {
            name: name.to_owned(),
            value: value.map(<[u8]>::to_vec),
        }
    }

    #[test]
    fn a_text_payload_is_stored_verbatim() {
        let (text, enc) = encode_payload(Some(br#"{"a":1}"#));
        assert_eq!((text.as_deref(), enc), (Some(r#"{"a":1}"#), UTF8));
    }

    #[test]
    fn a_binary_payload_is_base64() {
        let (text, enc) = encode_payload(Some(&[0xff, 0xfe]));
        assert_eq!((text.as_deref(), enc), (Some("//4="), BASE64));
    }

    #[test]
    fn an_empty_value_and_a_tombstone_stay_distinct() {
        let (text, enc) = encode_payload(Some(b""));
        assert_eq!((text.as_deref(), enc), (Some(""), UTF8));
        let (text, enc) = encode_payload(None);
        assert_eq!((text.as_deref(), enc), (None, NULL));
    }

    #[test]
    fn control_bytes_are_still_utf8() {
        let (text, enc) = encode_payload(Some(b"a\x00b\x07"));
        assert_eq!(enc, UTF8);
        assert_eq!(text.unwrap().as_bytes(), b"a\x00b\x07");
    }

    #[test]
    fn headers_keep_order_and_duplicates() {
        let h = [header("t", Some(b"1")), header("t", Some(b"2"))];
        assert_eq!(headers_json(&h).unwrap(), r#"[["t","1"],["t","2"]]"#);
        assert_eq!(headers_json(&[]), None);
    }

    #[test]
    fn header_values_are_unambiguous() {
        let h = [
            header("bin", Some(&[0xff])),
            // Looks like udp-gnome's prefix encoding, and must stay a string.
            header("text", Some(b"base64:/w==")),
            header("none", None),
            header("empty", Some(b"")),
        ];
        assert_eq!(
            headers_json(&h).unwrap(),
            r#"[["bin",{"base64":"/w=="}],["text","base64:/w=="],["none",null],["empty",""]]"#
        );
    }
}
