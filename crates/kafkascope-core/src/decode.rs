use std::borrow::Cow;

use chrono::{DateTime, Local, NaiveDate, NaiveDateTime, TimeZone};
use regex::Regex;

use crate::model::KafkaMessage;

/// Returns `None` when the bytes are valid UTF-8, otherwise a lossy string.
pub fn as_text(bytes: &[u8]) -> Option<&str> {
    std::str::from_utf8(bytes).ok()
}

pub fn lossy(bytes: &[u8]) -> Cow<'_, str> {
    String::from_utf8_lossy(bytes)
}

/// Compact single-line preview used in tables.
pub fn preview(bytes: Option<&[u8]>, max_chars: usize) -> String {
    match bytes {
        None => "—".to_string(),
        Some([]) => "<empty>".to_string(),
        Some(bytes) => match as_text(bytes) {
            Some(text) => {
                let flattened = text.replace(['\n', '\r', '\t'], " ");
                truncate_chars(flattened.trim(), max_chars)
            }
            None => {
                let shown = bytes
                    .iter()
                    .take(12)
                    .map(|b| format!("{b:02x}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                if bytes.len() > 12 {
                    format!("0x{shown}… ({} bytes)", bytes.len())
                } else {
                    format!("0x{shown} ({} bytes)", bytes.len())
                }
            }
        },
    }
}

/// Full value rendering for the detail pane: pretty JSON when possible,
/// otherwise text, otherwise a hex dump.
pub fn render_value(bytes: Option<&[u8]>, pretty_json: bool) -> String {
    let Some(bytes) = bytes else {
        return "<null>".to_string();
    };
    if bytes.is_empty() {
        return "<empty>".to_string();
    }
    match as_text(bytes) {
        Some(text) => {
            let trimmed = text.trim();
            if pretty_json
                && (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed)
            {
                return serde_json::to_string_pretty(&value).unwrap_or_else(|_| text.to_string());
            }
            text.to_string()
        }
        None => hex_dump(bytes),
    }
}

pub fn json_value(bytes: Option<&[u8]>) -> Option<serde_json::Value> {
    let text = as_text(bytes?)?;
    serde_json::from_str(text.trim()).ok()
}

pub fn hex_dump(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 4);
    for (index, chunk) in bytes.chunks(16).enumerate() {
        out.push_str(&format!("{:08x}  ", index * 16));
        for byte in chunk {
            out.push_str(&format!("{byte:02x} "));
        }
        for _ in chunk.len()..16 {
            out.push_str("   ");
        }
        out.push_str(" |");
        for byte in chunk {
            let ch = if byte.is_ascii_graphic() || *byte == b' ' {
                *byte as char
            } else {
                '.'
            };
            out.push(ch);
        }
        out.push_str("|\n");
    }
    out
}

/// Case-insensitive substring match against key, value and headers.
pub fn matches_filter(message: &KafkaMessage, needle: &str) -> bool {
    if needle.is_empty() {
        return true;
    }
    let needle = needle.to_lowercase();
    let contains = |bytes: &[u8]| lossy(bytes).to_lowercase().contains(&needle);
    message.key.as_deref().is_some_and(contains)
        || message.value.as_deref().is_some_and(contains)
        || message
            .headers
            .iter()
            .any(|header| header.key.to_lowercase().contains(&needle) || contains(&header.value))
}

/// Same as [`matches_filter`] but reuses a compiled matcher when a regex-like
/// filter is requested by the UI (`re:` prefix).
pub fn matches_filter_ext(message: &KafkaMessage, needle: &str) -> bool {
    if let Some(pattern) = needle.strip_prefix("re:") {
        let Ok(regex) = Regex::new(pattern) else {
            return false;
        };
        let haystacks = [
            message.key.as_deref().map(lossy),
            message.value.as_deref().map(lossy),
        ];
        return haystacks
            .into_iter()
            .flatten()
            .any(|text| regex.is_match(&text))
            || message
                .headers
                .iter()
                .any(|header| regex.is_match(&lossy(&header.value)));
    }
    matches_filter(message, needle)
}

pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let truncated: String = text.chars().take(max_chars).collect();
    format!("{truncated}…")
}

pub fn human_count(value: i64) -> String {
    let digits = value.to_string();
    let (sign, digits) = match digits.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", digits.as_str()),
    };
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    format!("{sign}{out}")
}

pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

pub fn format_elapsed_ms(ms: u64) -> String {
    if ms < 1_000 {
        format!("{ms} ms")
    } else {
        format!("{:.2} s", ms as f64 / 1_000.0)
    }
}

/// Parses a user-supplied timestamp. Accepts RFC 3339, common local formats
/// and raw epoch milliseconds/seconds.
pub fn parse_timestamp_input(input: &str) -> Result<i64, String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("timestamp is empty".to_string());
    }
    if input.chars().all(|ch| ch.is_ascii_digit()) {
        let value: i64 = input
            .parse()
            .map_err(|_| "timestamp is not a valid number".to_string())?;
        // 10 digits are seconds, 13 digits are milliseconds. Anything else is
        // treated as milliseconds, matching Kafka's wire format.
        return Ok(if input.len() <= 10 {
            value * 1_000
        } else {
            value
        });
    }
    if let Ok(parsed) = DateTime::parse_from_rfc3339(input) {
        return Ok(parsed.timestamp_millis());
    }
    for format in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(input, format) {
            return Local
                .from_local_datetime(&naive)
                .single()
                .map(|dt| dt.timestamp_millis())
                .ok_or_else(|| "timestamp is ambiguous in the local timezone".to_string());
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(input, "%Y-%m-%d") {
        let naive = date
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| "invalid date".to_string())?;
        return Local
            .from_local_datetime(&naive)
            .single()
            .map(|dt| dt.timestamp_millis())
            .ok_or_else(|| "date is ambiguous in the local timezone".to_string());
    }
    Err("expected RFC 3339, YYYY-MM-DD HH:MM:SS, or epoch milliseconds".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::MessageHeader;

    fn message(key: &str, value: &str) -> KafkaMessage {
        KafkaMessage {
            topic: "orders".into(),
            partition: 0,
            offset: 1,
            timestamp: Some(1_700_000_000_000),
            key: Some(key.as_bytes().to_vec()),
            value: Some(value.as_bytes().to_vec()),
            headers: vec![MessageHeader {
                key: "trace-id".into(),
                value: b"abc123".to_vec(),
            }],
        }
    }

    #[test]
    fn preview_handles_text_and_binary() {
        assert_eq!(preview(Some(b"hello\nworld"), 20), "hello world");
        assert_eq!(preview(Some(b""), 20), "<empty>");
        assert_eq!(preview(None, 20), "—");
        assert!(preview(Some(&[0xff, 0x00]), 20).starts_with("0xff"));
    }

    #[test]
    fn pretty_prints_json() {
        let rendered = render_value(Some(br#"{"a":1,"b":[2,3]}"#), true);
        assert!(rendered.contains("\n"));
        assert!(rendered.contains("\"a\": 1"));
    }

    #[test]
    fn filters_match_key_value_and_headers() {
        let msg = message("order-42", r#"{"status":"paid"}"#);
        assert!(matches_filter(&msg, "ORDER"));
        assert!(matches_filter(&msg, "paid"));
        assert!(matches_filter(&msg, "abc123"));
        assert!(!matches_filter(&msg, "refund"));
        assert!(matches_filter_ext(&msg, "re:order-\\d+"));
        assert!(!matches_filter_ext(&msg, "re:["));
    }

    #[test]
    fn parses_timestamps() {
        assert_eq!(
            parse_timestamp_input("1700000000000").unwrap(),
            1_700_000_000_000
        );
        assert_eq!(
            parse_timestamp_input("1700000000").unwrap(),
            1_700_000_000_000
        );
        assert!(parse_timestamp_input("2026-01-02 03:04:05").is_ok());
        assert!(parse_timestamp_input("2026-01-02T03:04:05Z").is_ok());
        assert!(parse_timestamp_input("not-a-time").is_err());
    }

    #[test]
    fn formats_numbers() {
        assert_eq!(human_count(1_234_567), "1,234,567");
        assert_eq!(human_count(-42), "-42");
        assert_eq!(human_bytes(1_536), "1.5 KiB");
        assert_eq!(format_elapsed_ms(42), "42 ms");
        assert_eq!(format_elapsed_ms(1_250), "1.25 s");
    }
}
