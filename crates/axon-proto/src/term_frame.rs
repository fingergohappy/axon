//! Binary terminal protocol for `/v1/ws/term`. One message carries one frame.

use std::io;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::address::{InstanceId, PaneKey};

pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 12;
/// Limit the payload alone, including snapshot coordinates and DEC markers.
pub const MAX_PAYLOAD_LEN: usize = 4 * 1024 * 1024;
pub const MAX_COLS: u16 = 512;
pub const MAX_ROWS: u16 = 512;
pub const MAX_CELLS: usize = 262_144;

pub const SYNC_FRAME: u16 = 0x01;
pub const ALT_SCREEN: u16 = 0x02;
pub const CURSOR_VISIBLE: u16 = 0x04;
/// A snapshot first replaces the scrollback of the main screen. That part is
/// between these two sequences, so clients that keep their own can drop it.
/// The end resets origin mode, which is off at that point anyway.
pub const HISTORY_START: &[u8] = b"\x1b[3J";
pub const HISTORY_END: &[u8] = b"\x1b[?6l";
/// Reserved until the transport supports compression.
pub const ZSTD_COMPRESSED: u16 = 0x08;

const SUBSCRIBE: u8 = 0x01;
const UNSUBSCRIBE: u8 = 0x02;
const PAUSE: u8 = 0x03;
const RESUME: u8 = 0x04;
const RESIZE: u8 = 0x05;
const INPUT: u8 = 0x06;
const SHOWN: u8 = 0x07;
const CONFIRMED_INPUT: u8 = 0x08;
const HYDRATE_SNAPSHOT: u8 = 0x10;
const OUTPUT: u8 = 0x11;
const STREAM_STATE: u8 = 0x12;
const ERROR: u8 = 0x13;
const INPUT_WRITTEN: u8 = 0x14;

/// Splits the bytes of a snapshot around its scrollback, without the markers.
/// Snapshots of older versions have none.
pub fn split_history(raw: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let find = |bytes: &[u8], part: &[u8]| bytes.windows(part.len()).position(|w| w == part);
    let start = find(raw, HISTORY_START)?;
    let history = &raw[start + HISTORY_START.len()..];
    let end = find(history, HISTORY_END)?;
    Some((
        &raw[..start],
        &history[..end],
        &history[end + HISTORY_END.len()..],
    ))
}

/// The fixed-width, big-endian prefix of a terminal frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub version: u8,
    pub frame_type: u8,
    pub flags: u16,
    pub stream_id: u32,
    /// Number of bytes following the header.
    pub payload_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermFrame {
    pub flags: u16,
    /// Clients allocate nonzero IDs monotonically and never reuse them within a connection.
    pub stream_id: u32,
    pub payload: Payload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    Subscribe(Subscribe),
    Unsubscribe,
    Pause,
    Resume,
    Resize {
        cols: u16,
        rows: u16,
    },
    Input(Vec<u8>),
    /// Whether the client has this terminal on a screen now. Only for a server that has said
    /// that it `hears_shown`.
    Shown(bool),
    /// Input that `InputWritten` answers with the same number once the program has it. Only for
    /// a server that has said that it `confirms_input`.
    ConfirmedInput {
        number: u32,
        bytes: Vec<u8>,
    },
    HydrateSnapshot {
        /// Zero-based, with `cols` representing a pending wrap at the right margin.
        cursor_x: u16,
        /// Zero-based row.
        cursor_y: u16,
        cols: u16,
        rows: u16,
        /// The complete screen update, including the DEC 2026 start and end.
        raw_bytes: Vec<u8>,
    },
    Output(Vec<u8>),
    StreamState(StreamState),
    Error(StreamError),
    InputWritten(u32),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Subscribe {
    pub pane_key: PaneKey,
    pub cols: u16,
    pub rows: u16,
    /// Requests the interactive lease. Only the server can grant it.
    pub is_owner: bool,
    /// It is connected, but not on a screen. `Shown` tells when that changes. Whoever does
    /// not say this counts as one that shows it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hidden: bool,
}

/// Subscription acknowledgement or subsequent stream status change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamState {
    #[serde(deserialize_with = "deserialize_status")]
    pub state: StreamStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pane_key: Option<PaneKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<InstanceId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_granted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_gen: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The client can send `Shown`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hears_shown: bool,
    /// The client can send `ConfirmedInput`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub confirms_input: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StreamStatus {
    Connected,
    Reconnecting,
    Exited,
}

// Require a string even though serde also accepts {"connected":null} for
// an externally tagged enum.
fn deserialize_status<'de, D: serde::Deserializer<'de>>(de: D) -> Result<StreamStatus, D::Error> {
    use serde::de::IntoDeserializer;
    StreamStatus::deserialize(String::deserialize(de)?.into_deserializer())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Error)]
pub enum FrameError {
    #[error("truncated terminal frame header")]
    TruncatedHeader,
    #[error("unsupported terminal frame version {0}")]
    UnsupportedVersion(u8),
    #[error("unknown terminal frame type {0:#04x}")]
    UnknownType(u8),
    #[error("terminal stream ID must be nonzero")]
    InvalidStreamId,
    #[error("unsupported terminal frame flags {0:#06x}")]
    UnsupportedFlags(u16),
    #[error("terminal payload exceeds {MAX_PAYLOAD_LEN} bytes")]
    PayloadTooLarge,
    #[error("declared payload length {declared} differs from actual length {actual}")]
    LengthMismatch { declared: u32, actual: usize },
    #[error("invalid payload length for frame type {0:#04x}")]
    InvalidLength(u8),
    #[error("invalid terminal dimensions {cols}x{rows}")]
    InvalidDimensions { cols: u16, rows: u16 },
    #[error("snapshot cursor is outside the terminal")]
    InvalidCursor,
    #[error("snapshot requires a single DEC 2026 synchronized output interval")]
    InvalidSnapshot,
    #[error("expected a JSON object for terminal control frame")]
    ExpectedObject,
    #[error("invalid terminal control frame JSON: {0}")]
    Json(#[from] serde_json::Error),
}

fn validate_header(stream_id: u32, flags: u16, is_snapshot: bool) -> Result<(), FrameError> {
    if stream_id == 0 {
        return Err(FrameError::InvalidStreamId);
    }
    let valid = if is_snapshot {
        flags & SYNC_FRAME != 0 && flags & !(SYNC_FRAME | ALT_SCREEN | CURSOR_VISIBLE) == 0
    } else {
        flags == 0
    };
    if !valid {
        return Err(FrameError::UnsupportedFlags(flags));
    }
    Ok(())
}

fn validate_dimensions(cols: u16, rows: u16) -> Result<(), FrameError> {
    if !(1..=MAX_COLS).contains(&cols)
        || !(1..=MAX_ROWS).contains(&rows)
        || usize::from(cols) * usize::from(rows) > MAX_CELLS
    {
        return Err(FrameError::InvalidDimensions { cols, rows });
    }
    Ok(())
}

fn validate_snapshot(
    cursor_x: u16,
    cursor_y: u16,
    cols: u16,
    rows: u16,
    bytes: &[u8],
) -> Result<(), FrameError> {
    const START: &[u8; 8] = b"\x1b[?2026h";
    const END: &[u8; 8] = b"\x1b[?2026l";

    validate_dimensions(cols, rows)?;
    if cursor_x > cols || cursor_y >= rows {
        return Err(FrameError::InvalidCursor);
    }
    if bytes.len() > MAX_PAYLOAD_LEN - 8 {
        return Err(FrameError::PayloadTooLarge);
    }
    let body = bytes
        .strip_prefix(START)
        .and_then(|rest| rest.strip_suffix(END))
        .ok_or(FrameError::InvalidSnapshot)?;
    if body
        .windows(START.len())
        .any(|seq| seq == END || seq == START)
    {
        return Err(FrameError::InvalidSnapshot);
    }
    Ok(())
}

fn decode_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, FrameError> {
    // A derived struct deserializer also accepts positional JSON arrays.
    if !bytes.trim_ascii_start().starts_with(b"{") {
        return Err(FrameError::ExpectedObject);
    }
    Ok(serde_json::from_slice(bytes)?)
}

// Bound even escaped strings during JSON serialization.
struct FrameBuffer(Vec<u8>);

impl FrameBuffer {
    fn append(&mut self, bytes: &[u8]) -> Result<(), FrameError> {
        if bytes.len() > HEADER_LEN + MAX_PAYLOAD_LEN - self.0.len() {
            return Err(FrameError::PayloadTooLarge);
        }
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    fn json(&mut self, value: &impl Serialize) -> Result<(), FrameError> {
        serde_json::to_writer(self, value).map_err(|err| {
            if err.io_error_kind() == Some(io::ErrorKind::FileTooLarge) {
                FrameError::PayloadTooLarge
            } else {
                FrameError::Json(err)
            }
        })
    }
}

impl io::Write for FrameBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.append(bytes)
            .map_err(|_| io::ErrorKind::FileTooLarge)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl TermFrame {
    pub fn encode(&self) -> Result<Vec<u8>, FrameError> {
        validate_header(
            self.stream_id,
            self.flags,
            matches!(self.payload, Payload::HydrateSnapshot { .. }),
        )?;
        let mut buf = FrameBuffer(vec![0; HEADER_LEN]);
        let kind = match &self.payload {
            Payload::Subscribe(sub) => {
                validate_dimensions(sub.cols, sub.rows)?;
                buf.json(sub)?;
                SUBSCRIBE
            }
            Payload::Unsubscribe => UNSUBSCRIBE,
            Payload::Pause => PAUSE,
            Payload::Resume => RESUME,
            Payload::Resize { cols, rows } => {
                validate_dimensions(*cols, *rows)?;
                buf.append(&cols.to_be_bytes())?;
                buf.append(&rows.to_be_bytes())?;
                RESIZE
            }
            Payload::Input(bytes) => {
                buf.append(bytes)?;
                INPUT
            }
            Payload::Shown(shown) => {
                buf.append(&[u8::from(*shown)])?;
                SHOWN
            }
            Payload::ConfirmedInput { number, bytes } => {
                buf.append(&number.to_be_bytes())?;
                buf.append(bytes)?;
                CONFIRMED_INPUT
            }
            Payload::HydrateSnapshot {
                cursor_x,
                cursor_y,
                cols,
                rows,
                raw_bytes,
            } => {
                validate_snapshot(*cursor_x, *cursor_y, *cols, *rows, raw_bytes)?;
                for field in [cursor_x, cursor_y, cols, rows] {
                    buf.append(&field.to_be_bytes())?;
                }
                buf.append(raw_bytes)?;
                HYDRATE_SNAPSHOT
            }
            Payload::Output(bytes) => {
                buf.append(bytes)?;
                OUTPUT
            }
            Payload::StreamState(state) => {
                buf.json(state)?;
                STREAM_STATE
            }
            Payload::Error(err) => {
                buf.json(err)?;
                ERROR
            }
            Payload::InputWritten(number) => {
                buf.append(&number.to_be_bytes())?;
                INPUT_WRITTEN
            }
        };
        let mut bytes = buf.0;
        let len = (bytes.len() - HEADER_LEN) as u32;
        bytes[0] = VERSION;
        bytes[1] = kind;
        bytes[2..4].copy_from_slice(&self.flags.to_be_bytes());
        bytes[4..8].copy_from_slice(&self.stream_id.to_be_bytes());
        bytes[8..12].copy_from_slice(&len.to_be_bytes());
        Ok(bytes)
    }

    /// Validate a stream header before allocating or reading its payload.
    /// Read exactly `payload_len` more bytes, then pass the full frame to [Self::decode].
    pub fn decode_header(header: &[u8; HEADER_LEN]) -> Result<FrameHeader, FrameError> {
        if header[0] != VERSION {
            return Err(FrameError::UnsupportedVersion(header[0]));
        }
        let frame_type = header[1];
        let flags = u16::from_be_bytes([header[2], header[3]]);
        let stream_id = u32::from_be_bytes(header[4..8].try_into().unwrap());
        let payload_len = u32::from_be_bytes(header[8..12].try_into().unwrap());
        validate_header(stream_id, flags, frame_type == HYDRATE_SNAPSHOT)?;
        if payload_len as usize > MAX_PAYLOAD_LEN {
            return Err(FrameError::PayloadTooLarge);
        }
        let valid_length = match frame_type {
            UNSUBSCRIBE | PAUSE | RESUME => payload_len == 0,
            SHOWN => payload_len == 1,
            RESIZE | INPUT_WRITTEN => payload_len == 4,
            CONFIRMED_INPUT => payload_len >= 4,
            HYDRATE_SNAPSHOT => payload_len >= 8,
            SUBSCRIBE | STREAM_STATE | ERROR | INPUT | OUTPUT => true,
            _ => return Err(FrameError::UnknownType(frame_type)),
        };
        if !valid_length {
            return Err(FrameError::InvalidLength(frame_type));
        }
        Ok(FrameHeader {
            version: header[0],
            frame_type,
            flags,
            stream_id,
            payload_len,
        })
    }

    /// Decode exactly one frame. Validate its declared length before copying
    /// any raw bytes or deserializing JSON.
    pub fn decode(bytes: &[u8]) -> Result<Self, FrameError> {
        let (header, data) = bytes
            .split_first_chunk::<HEADER_LEN>()
            .ok_or(FrameError::TruncatedHeader)?;
        let FrameHeader {
            frame_type: kind,
            flags,
            stream_id,
            payload_len: declared,
            ..
        } = Self::decode_header(header)?;
        if data.len() != declared as usize {
            return Err(FrameError::LengthMismatch {
                declared,
                actual: data.len(),
            });
        }
        let payload = match kind {
            SUBSCRIBE => {
                let sub: Subscribe = decode_json(data)?;
                validate_dimensions(sub.cols, sub.rows)?;
                Payload::Subscribe(sub)
            }
            UNSUBSCRIBE => Payload::Unsubscribe,
            PAUSE => Payload::Pause,
            RESUME => Payload::Resume,
            RESIZE => {
                let ([cols, rows], []) = data.as_chunks::<2>() else {
                    return Err(FrameError::InvalidLength(kind));
                };
                let cols = u16::from_be_bytes(*cols);
                let rows = u16::from_be_bytes(*rows);
                validate_dimensions(cols, rows)?;
                Payload::Resize { cols, rows }
            }
            INPUT => Payload::Input(data.to_vec()),
            SHOWN => Payload::Shown(data != [0]),
            CONFIRMED_INPUT | INPUT_WRITTEN => {
                let (number, bytes) = data
                    .split_first_chunk()
                    .ok_or(FrameError::InvalidLength(kind))?;
                let number = u32::from_be_bytes(*number);
                match kind {
                    INPUT_WRITTEN => Payload::InputWritten(number),
                    _ => Payload::ConfirmedInput {
                        number,
                        bytes: bytes.to_vec(),
                    },
                }
            }
            HYDRATE_SNAPSHOT => {
                let ([x, y, cols, rows, ..], _) = data.as_chunks::<2>() else {
                    return Err(FrameError::InvalidLength(kind));
                };
                let cursor_x = u16::from_be_bytes(*x);
                let cursor_y = u16::from_be_bytes(*y);
                let cols = u16::from_be_bytes(*cols);
                let rows = u16::from_be_bytes(*rows);
                let raw = &data[8..];
                validate_snapshot(cursor_x, cursor_y, cols, rows, raw)?;
                Payload::HydrateSnapshot {
                    cursor_x,
                    cursor_y,
                    cols,
                    rows,
                    raw_bytes: raw.to_vec(),
                }
            }
            OUTPUT => Payload::Output(data.to_vec()),
            STREAM_STATE => Payload::StreamState(decode_json(data)?),
            ERROR => Payload::Error(decode_json(data)?),
            _ => return Err(FrameError::UnknownType(kind)),
        };
        Ok(Self {
            flags,
            stream_id,
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(flags: u16, payload: Payload) -> TermFrame {
        TermFrame {
            flags,
            stream_id: 0x1234_abcd,
            payload,
        }
    }

    fn wire(kind: u8, flags: u16, data: &[u8]) -> Vec<u8> {
        let mut bytes = vec![1, kind];
        bytes.extend(flags.to_be_bytes());
        bytes.extend([0x12, 0x34, 0xab, 0xcd]);
        bytes.extend((data.len() as u32).to_be_bytes());
        bytes.extend(data);
        bytes
    }

    fn check(kind: u8, flags: u16, payload: Payload, data: &[u8]) {
        let frame = frame(flags, payload);
        let bytes = wire(kind, flags, data);
        assert_eq!(frame.encode().unwrap(), bytes);
        assert_eq!(
            TermFrame::decode_header(bytes.first_chunk().unwrap()).unwrap(),
            FrameHeader {
                version: VERSION,
                frame_type: kind,
                flags,
                stream_id: frame.stream_id,
                payload_len: data.len() as u32,
            }
        );
        assert_eq!(TermFrame::decode(&bytes).unwrap(), frame);
    }

    fn rejections(kind: u8, flags: u16, payload: Payload, data: &[u8]) -> [FrameError; 2] {
        [
            frame(flags, payload).encode().unwrap_err(),
            TermFrame::decode(&wire(kind, flags, data)).unwrap_err(),
        ]
    }

    fn snapshot(x: u16, y: u16, cols: u16, rows: u16, raw: &[u8]) -> (Payload, Vec<u8>) {
        let mut data = [x, y, cols, rows]
            .into_iter()
            .flat_map(u16::to_be_bytes)
            .collect::<Vec<_>>();
        data.extend_from_slice(raw);
        let payload = Payload::HydrateSnapshot {
            cursor_x: x,
            cursor_y: y,
            cols,
            rows,
            raw_bytes: raw.to_vec(),
        };
        (payload, data)
    }

    const SNAPSHOT: &[u8] = b"\x1b[?2026htext\x1b[?2026l";

    #[test]
    fn client_wire_format() {
        check(
            0x01,
            0,
            Payload::Subscribe(Subscribe {
                pane_key: "node:p1".parse().unwrap(),
                cols: 80,
                rows: 24,
                is_owner: false,
                hidden: false,
            }),
            br#"{"paneKey":"node:p1","cols":80,"rows":24,"isOwner":false}"#,
        );
        check(0x02, 0, Payload::Unsubscribe, b"");
        check(0x03, 0, Payload::Pause, b"");
        check(0x04, 0, Payload::Resume, b"");
        check(
            0x05,
            0,
            Payload::Resize {
                cols: 300,
                rows: 24,
            },
            &[1, 44, 0, 24],
        );
        check(0x06, 0, Payload::Input(vec![0x1b]), b"\x1b");
    }

    #[test]
    fn server_wire_format() {
        let snapshot = frame(
            SYNC_FRAME | ALT_SCREEN | CURSOR_VISIBLE,
            Payload::HydrateSnapshot {
                cursor_x: 257,
                cursor_y: 9,
                cols: 300,
                rows: 24,
                raw_bytes: b"\x1b[?2026h\x1b[?1049h\xff\x1b[?2026l".to_vec(),
            },
        );
        let bytes = wire(
            0x10,
            7,
            b"\x01\x01\x00\x09\x01\x2c\x00\x18\x1b[?2026h\x1b[?1049h\xff\x1b[?2026l",
        );
        assert_eq!(snapshot.encode().unwrap(), bytes);
        assert_eq!(TermFrame::decode(&bytes).unwrap(), snapshot);

        let raw = b"\x1b_G\xff\x00\x1b\\";
        check(0x11, 0, Payload::Output(raw.to_vec()), raw);
        let confirmed = |bytes: &[u8]| Payload::ConfirmedInput {
            number: 258,
            bytes: bytes.to_vec(),
        };
        check(0x08, 0, confirmed(b"hi"), b"\0\0\x01\x02hi");
        check(0x08, 0, confirmed(b""), b"\0\0\x01\x02");
        check(0x14, 0, Payload::InputWritten(258), b"\0\0\x01\x02");
        check(
            0x12,
            0,
            Payload::StreamState(StreamState {
                state: StreamStatus::Connected,
                pane_key: Some("node:local:p1".parse().unwrap()),
                instance_id: Some("550e8400-e29b-41d4-a716-446655440000".parse().unwrap()),
                lease_granted: Some(false),
                lease_gen: Some(42),
                reason: None,
                hears_shown: false,
                confirms_input: false,
            }),
            br#"{"state":"connected","paneKey":"node:local:p1","instanceId":"550e8400-e29b-41d4-a716-446655440000","leaseGranted":false,"leaseGen":42}"#,
        );
        check(
            0x12,
            0,
            Payload::StreamState(StreamState {
                state: StreamStatus::Reconnecting,
                pane_key: None,
                instance_id: None,
                lease_granted: None,
                lease_gen: None,
                reason: Some("retry".into()),
                hears_shown: false,
                confirms_input: false,
            }),
            br#"{"state":"reconnecting","reason":"retry"}"#,
        );
        check(
            0x12,
            0,
            Payload::StreamState(StreamState {
                state: StreamStatus::Exited,
                pane_key: None,
                instance_id: None,
                lease_granted: None,
                lease_gen: None,
                reason: None,
                hears_shown: false,
                confirms_input: false,
            }),
            br#"{"state":"exited"}"#,
        );
        check(
            0x13,
            0,
            Payload::Error(StreamError {
                code: "pane_not_found".into(),
                message: "gone".into(),
            }),
            br#"{"code":"pane_not_found","message":"gone"}"#,
        );
    }

    #[test]
    fn stream_header_bounds_reads_without_a_payload() {
        let mut header = [1, OUTPUT, 0, 0, 0x12, 0x34, 0xab, 0xcd, 0, 0x40, 0, 0];
        let parsed = TermFrame::decode_header(&header).unwrap();
        assert_eq!(parsed.stream_id, 0x1234_abcd);
        assert_eq!(parsed.payload_len as usize, MAX_PAYLOAD_LEN);
        assert!(matches!(
            TermFrame::decode(&header),
            Err(FrameError::LengthMismatch { actual: 0, .. })
        ));
        header[11] = 1;
        assert!(matches!(
            TermFrame::decode_header(&header),
            Err(FrameError::PayloadTooLarge)
        ));
    }

    #[test]
    fn rejects_invalid_stream_headers_before_reading_payloads() {
        let mut header = [1, 0xff, 0, 0, 0, 0, 0, 1, 0, 0, 0, 7];
        assert!(matches!(
            TermFrame::decode_header(&header),
            Err(FrameError::UnknownType(0xff))
        ));
        for kind in [CONFIRMED_INPUT, INPUT_WRITTEN] {
            header[1] = kind;
            header[11] = 3;
            assert!(matches!(
                TermFrame::decode_header(&header),
                Err(FrameError::InvalidLength(k)) if k == kind
            ));
        }
        header[11] = 7;
        for kind in [UNSUBSCRIBE, PAUSE, RESUME, RESIZE, HYDRATE_SNAPSHOT] {
            header[1] = kind;
            header[3] = u8::from(kind == HYDRATE_SNAPSHOT);
            assert!(matches!(
                TermFrame::decode_header(&header),
                Err(FrameError::InvalidLength(k)) if k == kind
            ));
        }
        header[1] = OUTPUT;
        header[3] = ZSTD_COMPRESSED as u8;
        assert!(matches!(
            TermFrame::decode_header(&header),
            Err(FrameError::UnsupportedFlags(ZSTD_COMPRESSED))
        ));
        header[3] = 0;
        header[7] = 0;
        assert!(matches!(
            TermFrame::decode_header(&header),
            Err(FrameError::InvalidStreamId)
        ));
        header[7] = 1;
        header[0] = 2;
        assert!(matches!(
            TermFrame::decode_header(&header),
            Err(FrameError::UnsupportedVersion(2))
        ));
    }

    #[test]
    fn rejects_bad_headers_and_inexact_lengths() {
        let mut bytes = wire(0x11, 0, b"abc");
        for i in 0..bytes.len() {
            assert!(TermFrame::decode(&bytes[..i]).is_err());
        }
        bytes[0] = 2;
        assert!(matches!(
            TermFrame::decode(&bytes),
            Err(FrameError::UnsupportedVersion(2))
        ));
        bytes[0] = 1;
        bytes.push(0);
        assert!(matches!(
            TermFrame::decode(&bytes),
            Err(FrameError::LengthMismatch { .. })
        ));
        assert!(matches!(
            TermFrame::decode(&wire(0xff, 0, &[])),
            Err(FrameError::UnknownType(0xff))
        ));
    }

    #[test]
    fn rejects_zero_stream_id_in_both_directions() {
        for payload in [Payload::Pause, Payload::Output(vec![1])] {
            let mut frame = frame(0, payload);
            let mut bytes = frame.encode().unwrap();
            frame.stream_id = 0;
            bytes[4..8].fill(0);
            assert!(matches!(frame.encode(), Err(FrameError::InvalidStreamId)));
            assert!(matches!(
                TermFrame::decode(&bytes),
                Err(FrameError::InvalidStreamId)
            ));
        }
    }

    #[test]
    fn only_snapshots_accept_flags_and_require_sync() {
        for (kind, data) in [
            (
                SUBSCRIBE,
                br#"{"paneKey":"node:p1","cols":1,"rows":1,"isOwner":true}"#.as_slice(),
            ),
            (UNSUBSCRIBE, b""),
            (PAUSE, b""),
            (RESUME, b""),
            (RESIZE, &[0, 1, 0, 1]),
            (INPUT, b"key"),
            (OUTPUT, b"data"),
            (STREAM_STATE, br#"{"state":"connected"}"#),
            (ERROR, br#"{"code":"error","message":"gone"}"#),
        ] {
            let payload = TermFrame::decode(&wire(kind, 0, data)).unwrap().payload;
            for flags in [
                SYNC_FRAME,
                ALT_SCREEN,
                CURSOR_VISIBLE,
                ZSTD_COMPRESSED,
                0x8000,
            ] {
                for err in rejections(kind, flags, payload.clone(), data) {
                    assert!(matches!(err, FrameError::UnsupportedFlags(f) if f == flags));
                }
            }
        }
        let (payload, data) = snapshot(0, 0, 80, 24, SNAPSHOT);
        for flags in [
            0,
            ALT_SCREEN,
            CURSOR_VISIBLE,
            SYNC_FRAME | ZSTD_COMPRESSED,
            SYNC_FRAME | 0x8000,
        ] {
            for err in rejections(HYDRATE_SNAPSHOT, flags, payload.clone(), &data) {
                assert!(matches!(err, FrameError::UnsupportedFlags(f) if f == flags));
            }
        }
        for flags in [1, 3, 5, 7] {
            check(HYDRATE_SNAPSHOT, flags, payload.clone(), &data);
        }
    }

    #[test]
    fn bounds_raw_and_serialized_payloads() {
        let mut bytes = wire(0x06, 0, b"");
        bytes[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(matches!(
            TermFrame::decode(&bytes),
            Err(FrameError::PayloadTooLarge)
        ));
        let max = frame(0, Payload::Input(vec![0; MAX_PAYLOAD_LEN]));
        let encoded = max.encode().unwrap();
        assert_eq!(TermFrame::decode(&encoded).unwrap(), max);
        let large = frame(0, Payload::Output(vec![0; MAX_PAYLOAD_LEN + 1]));
        assert!(matches!(large.encode(), Err(FrameError::PayloadTooLarge)));
        let escaped = frame(
            0,
            Payload::Error(StreamError {
                code: "error".into(),
                message: "\0".repeat(MAX_PAYLOAD_LEN / 6),
            }),
        );
        assert!(matches!(escaped.encode(), Err(FrameError::PayloadTooLarge)));
    }

    #[test]
    fn rejects_invalid_control_payloads() {
        for kind in [0x02, 0x03, 0x04] {
            assert!(matches!(
                TermFrame::decode(&wire(kind, 0, &[0])),
                Err(FrameError::InvalidLength(_))
            ));
        }
        for len in [0, 3, 5] {
            assert!(matches!(
                TermFrame::decode(&wire(0x05, 0, &vec![0; len])),
                Err(FrameError::InvalidLength(_))
            ));
        }
        for (kind, data) in [
            (
                0x01,
                br#"{"paneKey":"node:p1","cols":80,"rows":24}"#.as_slice(),
            ),
            (0x01, br#"["node:p1",80,24,true]"#),
            (
                0x01,
                br#"{"paneKey":"node:../p","cols":80,"rows":24,"isOwner":true}"#,
            ),
            (0x12, br#"{"state":"unknown"}"#),
            (0x12, br#"{"state":{"connected":null}}"#),
            (0x12, br#"{"state":"connected","instanceId":""}"#),
            (0x13, br#"{"code":"oops"}"#),
            (0x13, b"{"),
        ] {
            assert!(TermFrame::decode(&wire(kind, 0, data)).is_err());
        }
    }

    #[test]
    fn subscription_and_ack_require_absolute_pane_keys() {
        for key in ["p1", "native:p1", "local:p1"] {
            let sub = format!(r#"{{"paneKey":"{key}","cols":80,"rows":24,"isOwner":true}}"#);
            let ack = format!(r#"{{"state":"connected","paneKey":"{key}"}}"#);
            for (kind, data) in [(SUBSCRIBE, sub), (STREAM_STATE, ack)] {
                assert!(matches!(
                    TermFrame::decode(&wire(kind, 0, data.as_bytes())),
                    Err(FrameError::Json(_))
                ));
            }
        }
    }

    #[test]
    fn bounds_dimensions_for_all_screen_frames() {
        assert_eq!((MAX_COLS, MAX_ROWS, MAX_CELLS), (512, 512, 262_144));
        for (cols, rows) in [
            (1, 1),
            (512, 512),
            (0, 1),
            (1, 0),
            (513, 1),
            (1, 513),
            (u16::MAX, u16::MAX),
        ] {
            let sub = Subscribe {
                pane_key: "node:p1".parse().unwrap(),
                cols,
                rows,
                is_owner: false,
                hidden: false,
            };
            let sub_data = serde_json::to_vec(&sub).unwrap();
            let resize_data = [cols.to_be_bytes(), rows.to_be_bytes()].concat();
            let (snapshot, snapshot_data) = snapshot(0, 0, cols, rows, SNAPSHOT);
            for (kind, payload, data) in [
                (SUBSCRIBE, Payload::Subscribe(sub), sub_data),
                (RESIZE, Payload::Resize { cols, rows }, resize_data),
                (HYDRATE_SNAPSHOT, snapshot, snapshot_data),
            ] {
                let flags = if kind == HYDRATE_SNAPSHOT {
                    SYNC_FRAME
                } else {
                    0
                };
                if matches!((cols, rows), (1, 1) | (512, 512)) {
                    check(kind, flags, payload, &data);
                } else {
                    for err in rejections(kind, flags, payload, &data) {
                        assert!(matches!(err, FrameError::InvalidDimensions { .. }));
                    }
                }
            }
        }
    }

    #[test]
    fn cursor_allows_pending_wrap_but_never_an_extra_row() {
        let (payload, data) = snapshot(80, 23, 80, 24, SNAPSHOT);
        check(HYDRATE_SNAPSHOT, SYNC_FRAME, payload, &data);
        for (x, y) in [(81, 0), (0, 24)] {
            let (payload, data) = snapshot(x, y, 80, 24, SNAPSHOT);
            for err in rejections(HYDRATE_SNAPSHOT, SYNC_FRAME, payload, &data) {
                assert!(matches!(err, FrameError::InvalidCursor));
            }
        }
    }

    #[test]
    fn snapshots_require_coordinates_and_dec_2026_wrapping() {
        assert!(matches!(
            TermFrame::decode(&wire(0x10, 1, &[0; 7])),
            Err(FrameError::InvalidLength(_))
        ));
        for raw in [
            b"".as_slice(),
            b"\x1b[?2026htext",
            b"text\x1b[?2026l",
            b"\x1b[?2026htext\x1b[?2026lextra\x1b[?2026l",
            b"\x1b[?2026htext\x1b[?2026hextra\x1b[?2026l",
            b"\x1b[?2026h\x1b[?2026l\x1b[?2026h\x1b[?2026l",
        ] {
            let (payload, data) = snapshot(0, 0, 80, 24, raw);
            for err in rejections(HYDRATE_SNAPSHOT, SYNC_FRAME, payload, &data) {
                assert!(matches!(err, FrameError::InvalidSnapshot));
            }
        }
    }
}
