use crate::error::{StormFlowError, Result};
use serde::{Serialize, Deserialize};

/// Time characteristic for stream processing
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeCharacteristic {
    EventTime,
    ProcessingTime,
    IngestionTime,
}

/// Parse a human-readable duration string into milliseconds.
/// Supports: ms, s, m, h, d (e.g., "500ms", "30s", "5m", "2h", "1d")
pub fn parse_duration_ms(input: &str) -> Result<u64> {
    let input = input.trim();
    if input.is_empty() {
        return Err(StormFlowError::ParseError("empty duration string".to_string()));
    }

    if let Some(val) = input.strip_suffix("ms") {
        val.trim()
            .parse::<u64>()
            .map_err(|e| StormFlowError::ParseError(format!("invalid milliseconds: {}", e)))
    } else if let Some(val) = input.strip_suffix('s') {
        val.trim()
            .parse::<u64>()
            .map(|v| v * 1000)
            .map_err(|e| StormFlowError::ParseError(format!("invalid seconds: {}", e)))
    } else if let Some(val) = input.strip_suffix('m') {
        val.trim()
            .parse::<u64>()
            .map(|v| v * 60 * 1000)
            .map_err(|e| StormFlowError::ParseError(format!("invalid minutes: {}", e)))
    } else if let Some(val) = input.strip_suffix('h') {
        val.trim()
            .parse::<u64>()
            .map(|v| v * 60 * 60 * 1000)
            .map_err(|e| StormFlowError::ParseError(format!("invalid hours: {}", e)))
    } else if let Some(val) = input.strip_suffix('d') {
        val.trim()
            .parse::<u64>()
            .map(|v| v * 24 * 60 * 60 * 1000)
            .map_err(|e| StormFlowError::ParseError(format!("invalid days: {}", e)))
    } else {
        // Try parsing as plain milliseconds
        input.parse::<u64>()
            .map_err(|_| StormFlowError::ParseError(
                format!("unknown duration format: '{}'. Use ms, s, m, h, or d suffix", input)
            ))
    }
}

/// Format milliseconds into a human-readable duration string.
/// Uses the largest appropriate unit.
pub fn format_duration(ms: u64) -> String {
    if ms == 0 {
        return "0ms".to_string();
    }

    let days = ms / (24 * 60 * 60 * 1000);
    let remaining = ms % (24 * 60 * 60 * 1000);
    let hours = remaining / (60 * 60 * 1000);
    let remaining = remaining % (60 * 60 * 1000);
    let minutes = remaining / (60 * 1000);
    let remaining = remaining % (60 * 1000);
    let seconds = remaining / 1000;
    let millis = remaining % 1000;

    let mut parts = Vec::new();
    if days > 0 { parts.push(format!("{}d", days)); }
    if hours > 0 { parts.push(format!("{}h", hours)); }
    if minutes > 0 { parts.push(format!("{}m", minutes)); }
    if seconds > 0 { parts.push(format!("{}s", seconds)); }
    if millis > 0 { parts.push(format!("{}ms", millis)); }

    parts.join(" ")
}

/// Get current time in milliseconds since Unix epoch
pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_milliseconds() {
        assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
    }

    #[test]
    fn test_parse_seconds() {
        assert_eq!(parse_duration_ms("30s").unwrap(), 30_000);
    }

    #[test]
    fn test_parse_minutes() {
        assert_eq!(parse_duration_ms("5m").unwrap(), 300_000);
    }

    #[test]
    fn test_parse_hours() {
        assert_eq!(parse_duration_ms("2h").unwrap(), 7_200_000);
    }

    #[test]
    fn test_parse_days() {
        assert_eq!(parse_duration_ms("1d").unwrap(), 86_400_000);
    }

    #[test]
    fn test_parse_plain_number() {
        assert_eq!(parse_duration_ms("1000").unwrap(), 1000);
    }

    #[test]
    fn test_parse_empty_error() {
        assert!(parse_duration_ms("").is_err());
    }

    #[test]
    fn test_parse_invalid_error() {
        assert!(parse_duration_ms("abc").is_err());
    }

    #[test]
    fn test_parse_invalid_number_with_suffix() {
        assert!(parse_duration_ms("abcs").is_err());
    }

    #[test]
    fn test_format_zero() {
        assert_eq!(format_duration(0), "0ms");
    }

    #[test]
    fn test_format_millis() {
        assert_eq!(format_duration(500), "500ms");
    }

    #[test]
    fn test_format_seconds() {
        assert_eq!(format_duration(5000), "5s");
    }

    #[test]
    fn test_format_complex() {
        assert_eq!(format_duration(90_061_001), "1d 1h 1m 1s 1ms");
    }

    #[test]
    fn test_now_millis_positive() {
        let now = now_millis();
        assert!(now > 0);
    }

    #[test]
    fn test_parse_trimmed() {
        assert_eq!(parse_duration_ms("  10s  ").unwrap(), 10_000);
    }

    #[test]
    fn test_time_characteristic_debug() {
        let tc = TimeCharacteristic::EventTime;
        assert_eq!(format!("{:?}", tc), "EventTime");
    }
}
