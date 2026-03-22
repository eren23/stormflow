/// Wire protocol constants and parsing helpers for the SF01 binary protocol.
///
/// Wire format:
///   Handshake: client sends 4-byte magic `SF01`, server responds with `SF01`.
///   Frames:    4-byte big-endian length prefix followed by JSON payload bytes.
///   Ack:       4-byte big-endian length prefix followed by `{"ack":<sequence>}`.

/// Magic bytes for the SF01 handshake.
pub const MAGIC: &[u8; 4] = b"SF01";

/// Maximum allowed frame payload size (16 MiB).
pub const MAX_FRAME_SIZE: u32 = 16 * 1024 * 1024;

/// Minimum frame: 4-byte length header.
pub const FRAME_HEADER_LEN: usize = 4;

/// Encode a length-prefixed frame from a JSON payload.
pub fn encode_frame(payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

/// Encode an ack frame for a given sequence number.
pub fn encode_ack(sequence: u64) -> Vec<u8> {
    let payload = format!("{{\"ack\":{}}}", sequence);
    encode_frame(payload.as_bytes())
}

/// Result of attempting to parse a frame from a byte buffer.
#[derive(Debug, PartialEq)]
pub enum FrameParseResult {
    /// A complete frame was parsed. Contains the payload and the total bytes consumed.
    Complete { payload: Vec<u8>, consumed: usize },
    /// Not enough data yet; need at least `needed` more bytes.
    Incomplete { needed: usize },
    /// The frame size exceeds the maximum allowed.
    TooLarge { size: u32 },
}

/// Try to parse a single length-prefixed frame from `buf`.
///
/// Returns `FrameParseResult` indicating whether a complete frame was found,
/// more data is needed, or the frame exceeds size limits.
pub fn parse_frame(buf: &[u8]) -> FrameParseResult {
    if buf.len() < FRAME_HEADER_LEN {
        return FrameParseResult::Incomplete {
            needed: FRAME_HEADER_LEN - buf.len(),
        };
    }

    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);

    if len > MAX_FRAME_SIZE {
        return FrameParseResult::TooLarge { size: len };
    }

    let total = FRAME_HEADER_LEN + len as usize;
    if buf.len() < total {
        return FrameParseResult::Incomplete {
            needed: total - buf.len(),
        };
    }

    let payload = buf[FRAME_HEADER_LEN..total].to_vec();
    FrameParseResult::Complete {
        payload,
        consumed: total,
    }
}

/// Validate that the first 4 bytes of `buf` match the SF01 magic.
pub fn validate_magic(buf: &[u8; 4]) -> bool {
    buf == MAGIC
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_magic_constant() {
        assert_eq!(MAGIC, b"SF01");
        assert_eq!(MAGIC.len(), 4);
    }

    #[test]
    fn test_validate_magic_valid() {
        assert!(validate_magic(b"SF01"));
    }

    #[test]
    fn test_validate_magic_invalid() {
        assert!(!validate_magic(b"SF02"));
        assert!(!validate_magic(b"\x00\x00\x00\x00"));
        assert!(!validate_magic(b"HTTP"));
    }

    #[test]
    fn test_encode_frame_empty() {
        let frame = encode_frame(b"");
        assert_eq!(frame, vec![0, 0, 0, 0]);
    }

    #[test]
    fn test_encode_frame_payload() {
        let payload = b"hello";
        let frame = encode_frame(payload);
        assert_eq!(frame.len(), 4 + 5);
        assert_eq!(&frame[..4], &[0, 0, 0, 5]);
        assert_eq!(&frame[4..], b"hello");
    }

    #[test]
    fn test_encode_ack() {
        let frame = encode_ack(42);
        let payload_str = std::str::from_utf8(&frame[4..]).unwrap();
        assert_eq!(payload_str, "{\"ack\":42}");
    }

    #[test]
    fn test_parse_frame_incomplete_header() {
        let buf = &[0u8, 0];
        assert_eq!(
            parse_frame(buf),
            FrameParseResult::Incomplete { needed: 2 }
        );
    }

    #[test]
    fn test_parse_frame_incomplete_payload() {
        // Header says 10 bytes, but only 3 bytes of payload present
        let buf = &[0, 0, 0, 10, 1, 2, 3];
        assert_eq!(
            parse_frame(buf),
            FrameParseResult::Incomplete { needed: 7 }
        );
    }

    #[test]
    fn test_parse_frame_complete() {
        let payload = b"{\"event\":1}";
        let frame = encode_frame(payload);
        match parse_frame(&frame) {
            FrameParseResult::Complete {
                payload: p,
                consumed,
            } => {
                assert_eq!(p, payload.to_vec());
                assert_eq!(consumed, 4 + payload.len());
            }
            other => panic!("expected Complete, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_frame_too_large() {
        // Encode a length that exceeds MAX_FRAME_SIZE
        let len = MAX_FRAME_SIZE + 1;
        let buf = len.to_be_bytes();
        assert_eq!(
            parse_frame(&buf),
            FrameParseResult::TooLarge { size: len }
        );
    }

    #[test]
    fn test_parse_frame_roundtrip() {
        let json = b"{\"type\":\"data\",\"value\":123}";
        let frame = encode_frame(json);
        match parse_frame(&frame) {
            FrameParseResult::Complete { payload, consumed } => {
                assert_eq!(payload, json.to_vec());
                assert_eq!(consumed, frame.len());
            }
            other => panic!("expected Complete, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_frame_with_trailing_data() {
        let payload = b"test";
        let mut buf = encode_frame(payload);
        buf.extend_from_slice(b"extra");
        match parse_frame(&buf) {
            FrameParseResult::Complete {
                payload: p,
                consumed,
            } => {
                assert_eq!(p, b"test".to_vec());
                assert_eq!(consumed, 8); // 4 header + 4 payload
            }
            other => panic!("expected Complete, got {:?}", other),
        }
    }

    #[test]
    fn test_encode_frame_large_payload() {
        let payload = vec![0xABu8; 1024];
        let frame = encode_frame(&payload);
        let expected_len = 1024u32.to_be_bytes();
        assert_eq!(&frame[..4], &expected_len);
        assert_eq!(frame.len(), 4 + 1024);
    }
}
