//! Compression belongs to the negotiated transport. The terminal protocol
//! sees only uncompressed payloads and validates both headers and contents.

use std::io::Read;

use anyhow::{Context, Result, ensure};
use axon_proto::term_frame::{FrameError, HEADER_LEN, MAX_PAYLOAD_LEN, TermFrame, ZSTD_COMPRESSED};
use tokio::io::{AsyncRead, AsyncReadExt};

// Only a transport read failure is eligible for an automatic WSS retry.
// A bad header or decoder error must end the tab, even for an I/O error
// raised inside libzstd.
#[derive(Debug)]
pub(super) struct Disconnected;

impl std::fmt::Display for Disconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QUIC stream disconnected")
    }
}

const COMPRESS_AT: usize = 1024;

// Only server data frames in the v1 envelope support compression.
fn compressible(kind: u8) -> bool {
    matches!(kind, 0x10 | 0x11) // HydrateSnapshot | Output
}

pub(crate) fn encode(frame: &TermFrame, zstd: bool) -> Result<Vec<u8>> {
    let mut bytes = frame.encode()?;
    let payload = &bytes[HEADER_LEN..];
    if zstd && compressible(bytes[1]) && payload.len() >= COMPRESS_AT {
        let compressed = zstd::bulk::compress(payload, 1)?;
        if compressed.len() < payload.len() {
            bytes[3] |= ZSTD_COMPRESSED as u8;
            bytes[8..12].copy_from_slice(&(compressed.len() as u32).to_be_bytes());
            bytes.truncate(HEADER_LEN);
            bytes.extend_from_slice(&compressed);
        }
    }
    Ok(bytes)
}

/// Read one complete frame. Cancelling mid-read requires discarding the stream.
pub(crate) async fn read(rx: &mut quinn::RecvStream, zstd: bool) -> Result<TermFrame> {
    read_frame(rx, zstd).await
}

async fn read_frame(rx: &mut (impl AsyncRead + Unpin), zstd: bool) -> Result<TermFrame> {
    let mut header = [0; HEADER_LEN];
    rx.read_exact(&mut header).await.context(Disconnected)?;
    read_payload(rx, header, zstd).await
}

pub(super) async fn read_after_first_byte(
    rx: &mut (impl AsyncRead + Unpin),
    b0: u8,
    zstd: bool,
) -> Result<TermFrame> {
    let mut header = [0; HEADER_LEN];
    header[0] = b0;
    rx.read_exact(&mut header[1..])
        .await
        .context(Disconnected)?;
    read_payload(rx, header, zstd).await
}

async fn read_payload(
    rx: &mut (impl AsyncRead + Unpin),
    mut header: [u8; HEADER_LEN],
    zstd: bool,
) -> Result<TermFrame> {
    let compressed = header[3] & ZSTD_COMPRESSED as u8 != 0;
    if compressed {
        ensure!(zstd, "terminal compression was not negotiated");
        ensure!(
            compressible(header[1]),
            "invalid compressed terminal frame type"
        );
        header[3] &= !(ZSTD_COMPRESSED as u8);
    }
    let len = TermFrame::decode_header(&header)?.payload_len as usize;
    let mut bytes = header.to_vec();
    if compressed {
        let mut wire = vec![0; len];
        rx.read_exact(&mut wire).await.context(Disconnected)?;
        // Exactly one ordinary zstd frame, with no skippable or trailing data.
        ensure!(
            wire.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]),
            "invalid zstd frame"
        );
        let mut decoder = zstd::stream::read::Decoder::with_buffer(&wire[..])?.single_frame();
        // The window allocation and the number of emitted bytes are independent.
        decoder.window_log_max(MAX_PAYLOAD_LEN.ilog2())?;
        (&mut decoder)
            .take(MAX_PAYLOAD_LEN as u64 + 1)
            .read_to_end(&mut bytes)?;
        let size = bytes.len() - HEADER_LEN;
        ensure!(size <= MAX_PAYLOAD_LEN, FrameError::PayloadTooLarge);
        ensure!(decoder.finish().is_empty(), "trailing zstd data");
        bytes[8..12].copy_from_slice(&(size as u32).to_be_bytes());
    } else {
        bytes.resize(HEADER_LEN + len, 0);
        rx.read_exact(&mut bytes[HEADER_LEN..])
            .await
            .context(Disconnected)?;
    }
    Ok(TermFrame::decode(&bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::term_frame::{ALT_SCREEN, CURSOR_VISIBLE, Payload, SYNC_FRAME};

    fn output(data: Vec<u8>) -> TermFrame {
        TermFrame {
            flags: 0,
            stream_id: 0x1234_abcd,
            payload: Payload::Output(data),
        }
    }

    fn compressed_output(wire: Vec<u8>) -> Vec<u8> {
        let mut bytes = output(wire).encode().unwrap();
        bytes[3] |= ZSTD_COMPRESSED as u8;
        bytes
    }

    #[tokio::test]
    async fn compression_preserves_headers_snapshot_coordinates_and_frame_boundaries() {
        let mut raw = b"\x1b[?2026h".to_vec();
        raw.extend([b'x'; 4096]);
        raw.extend(b"\x1b[?2026l");
        let snapshot = TermFrame {
            flags: SYNC_FRAME | ALT_SCREEN | CURSOR_VISIBLE,
            stream_id: 42,
            payload: Payload::HydrateSnapshot {
                cursor_x: 42,
                cursor_y: 8,
                cols: 80,
                rows: 24,
                raw_bytes: raw,
            },
        };
        for frame in [snapshot, output(vec![b'y'; 1024])] {
            let plain = frame.encode().unwrap();
            assert_eq!(encode(&frame, false).unwrap(), plain);
            let mut bytes = encode(&frame, true).unwrap();
            assert!(bytes.len() < plain.len());
            assert_eq!(bytes[3], plain[3] | 0x08);
            assert_eq!(
                &bytes[8..12],
                &((bytes.len() - HEADER_LEN) as u32).to_be_bytes()
            );
            assert!(read_frame(&mut &bytes[..], false).await.is_err());
            bytes.extend(plain);
            let mut rx = &bytes[..];
            assert_eq!(read_frame(&mut rx, true).await.unwrap(), frame);
            assert_eq!(read_frame(&mut rx, true).await.unwrap(), frame);
            assert!(rx.is_empty());
        }
    }

    #[tokio::test]
    async fn only_large_compressible_server_data_is_compressed() {
        let mut seed = 42_u32;
        let noise = (0..256)
            .flat_map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 17;
                seed ^= seed << 5;
                seed.to_le_bytes()
            })
            .collect();
        let input = TermFrame {
            payload: Payload::Input(vec![0; 2048]),
            ..output(vec![])
        };
        for frame in [output(vec![0; 1023]), output(noise), input] {
            assert_eq!(encode(&frame, true).unwrap(), frame.encode().unwrap());
        }
        let mut bytes = encode(&output(vec![0; 2048]), true).unwrap();
        bytes[1] = 0x06; // Input
        assert!(read_frame(&mut &bytes[..], true).await.is_err());
    }

    #[tokio::test]
    async fn bounds_wire_and_streamed_output_even_without_a_content_size() {
        let max = output(vec![0; MAX_PAYLOAD_LEN]);
        let mut bytes = encode(&max, true).unwrap();
        assert_eq!(read_frame(&mut &bytes[..], true).await.unwrap(), max);
        bytes[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
        let bomb = zstd::stream::encode_all(&vec![0; MAX_PAYLOAD_LEN + 1][..], 1).unwrap();
        for wire in [bytes, compressed_output(bomb)] {
            let err = read_frame(&mut &wire[..], true).await.unwrap_err();
            assert!(matches!(
                err.downcast_ref::<FrameError>(),
                Some(FrameError::PayloadTooLarge)
            ));
        }
    }

    #[tokio::test]
    async fn rejects_large_window_even_for_one_byte_of_output() {
        // Unknown content size, 8 MiB window, final raw block containing 'x'.
        let data = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x68, 9, 0, 0, b'x'];
        assert_eq!(zstd::stream::decode_all(&data[..]).unwrap(), b"x");
        let bytes = compressed_output(data.to_vec());
        assert!(read_frame(&mut &bytes[..], true).await.is_err());
    }

    #[tokio::test]
    async fn rejects_malformed_compressed_frames_and_invalid_inflated_snapshots() {
        let data = zstd::bulk::compress(&[0; 1024], 1).unwrap();
        for wire in [
            vec![],
            vec![0; 32],
            data[..data.len() - 1].to_vec(),
            data.repeat(2),
        ] {
            let bytes = compressed_output(wire);
            assert!(read_frame(&mut &bytes[..], true).await.is_err());
        }
        let mut bytes = compressed_output(data);
        bytes[2] = 0x80;
        assert!(read_frame(&mut &bytes[..], true).await.is_err());
        bytes[2] = 0;
        bytes[1] = 0x10;
        bytes[3] |= SYNC_FRAME as u8;
        let err = read_frame(&mut &bytes[..], true).await.unwrap_err();
        assert!(matches!(
            err.downcast_ref::<FrameError>(),
            Some(FrameError::InvalidDimensions { .. })
        ));
    }
}
