use bytes::{Bytes, BytesMut};
use proptest::prelude::*;

use dtnpm_cla_mercury_arq::cscl::{
    CSCL_VERSION, CsclFrame, CsclStreamDecoder, FRAME_TYPE_ACK, FRAME_TYPE_BACKPRESSURE,
    FRAME_TYPE_DATA, FRAME_TYPE_HELLO, FRAME_TYPE_PING, FRAME_TYPE_PONG, FRAME_TYPE_RESERVED,
    cobs_decode, cobs_encode, encode_frame, encode_raw_envelope,
};

fn arb_frame(max_payload: usize) -> impl Strategy<Value = CsclFrame> {
    prop_oneof![
        (
            any::<bool>(),
            0u8..=127u8,
            prop::collection::vec(any::<u8>(), 1..=max_payload.max(1))
        )
            .prop_map(|(ack_req, seq, payload)| CsclFrame::Data {
                ack_req,
                seq: if ack_req { seq } else { 0 },
                payload: Bytes::from(payload),
            }),
        any::<u16>().prop_map(|nonce| CsclFrame::Ping { nonce }),
        any::<u16>().prop_map(|nonce| CsclFrame::Pong { nonce }),
        any::<u16>().prop_map(|pause_ms| CsclFrame::Backpressure { pause_ms }),
        (0u8..=127u8).prop_map(|seq| CsclFrame::Ack { seq }),
        (
            any::<bool>(),
            any::<u16>(),
            prop::option::of(prop_oneof![
                "[a-z0-9-]{1,24}".prop_map(|name| format!("dtn://{name}/")),
                (1u64..=999_999u64).prop_map(|num| format!("ipn:{num}.0")),
            ])
        )
            .prop_map(|(reply_req, local_mru, node_eid)| CsclFrame::Hello {
                version: CSCL_VERSION,
                reply_req,
                local_mru,
                node_eid,
            }),
    ]
}

proptest! {
    #[test]
    fn prop_cobs_roundtrip_never_emits_zero(data in prop::collection::vec(any::<u8>(), 0..=4096)) {
        let mut encoded = BytesMut::new();
        cobs_encode(&data, &mut encoded);
        prop_assert!(!encoded.contains(&0x00));
        let decoded = cobs_decode(&encoded).expect("valid COBS must decode");
        prop_assert_eq!(decoded, data);
    }

    #[test]
    fn prop_valid_frame_roundtrip_arbitrary_chunking(
        frames in prop::collection::vec(arb_frame(512), 1..=16),
        chunk_sizes in prop::collection::vec(1usize..=64usize, 1..=16),
    ) {
        let mut wire = Vec::new();
        for f in &frames {
            wire.extend_from_slice(&encode_frame(f));
        }

        let mut decoder = CsclStreamDecoder::new(512);
        let mut decoded = Vec::new();
        let mut offset = 0usize;
        let mut chunk_idx = 0usize;
        while offset < wire.len() {
            let step = chunk_sizes[chunk_idx % chunk_sizes.len()];
            let end = (offset + step).min(wire.len());
            decoded.extend(decoder.push_bytes(&wire[offset..end]));
            offset = end;
            chunk_idx += 1;
        }

        prop_assert_eq!(decoded, frames);
        let stats = decoder.stats();
        prop_assert_eq!(stats.crc_errors, 0);
        prop_assert_eq!(stats.decode_errors, 0);
        prop_assert_eq!(stats.overruns, 0);
        prop_assert_eq!(stats.malformed_frames, 0);
    }

    /// Valid CSCL envelope (valid COBS + valid CRC-16 + 0x00) with arbitrary/invalid content.
    #[test]
    fn prop_valid_envelope_invalid_content_never_panics_and_resyncs(
        frame_type in any::<u8>(),
        body in prop::collection::vec(any::<u8>(), 0..=600),
        chunk_size in 1usize..=64usize,
    ) {
        const MRU: u16 = 256;
        let wire = encode_raw_envelope(frame_type, &body);
        let mut decoder = CsclStreamDecoder::new(MRU);
        let mut decoded = Vec::new();
        for chunk in wire.chunks(chunk_size) {
            decoded.extend(decoder.push_bytes(chunk));
        }

        // Verify strict RFC content validation against what we generated
        let expected_valid = match frame_type {
            FRAME_TYPE_RESERVED => false,
            FRAME_TYPE_DATA => body.len() >= 2 && (body.len() - 1) <= usize::from(MRU),
            FRAME_TYPE_PING | FRAME_TYPE_PONG | FRAME_TYPE_BACKPRESSURE => body.len() == 2,
            FRAME_TYPE_ACK => body.len() == 1 && (body[0] & 0x80) == 0,
            FRAME_TYPE_HELLO => {
                body.len() >= 5
                    && body[0] == CSCL_VERSION
                    && usize::from(body[2]) == body.len() - 5
                    && (body[2] == 0
                        || std::str::from_utf8(&body[5..])
                            .is_ok_and(|s| s.parse::<hardy_bpv7::eid::NodeId>().is_ok()))
            }
            _ => false,
        };

        prop_assert_eq!(!decoded.is_empty(), expected_valid);

        // Decoder must always accept a subsequent valid frame cleanly.
        let sentinel = CsclFrame::Ping { nonce: 0xA55A };
        let trailing = decoder.push_bytes(&encode_frame(&sentinel));
        prop_assert_eq!(trailing, vec![sentinel]);
    }

    #[test]
    fn prop_bitflip_corruption_detected_and_recovers(
        frame in arb_frame(256),
        bit_idx in 0usize..=2048usize,
    ) {
        let mut wire = encode_frame(&frame).to_vec();
        let body_len = wire.len().saturating_sub(1);
        prop_assume!(body_len > 0);
        let byte_idx = (bit_idx / 8) % body_len;
        let bit_mask = 1u8 << (bit_idx % 8);
        wire[byte_idx] ^= bit_mask;

        let mut decoder = CsclStreamDecoder::new(256);
        let corrupted = decoder.push_bytes(&wire);
        prop_assert!(corrupted.is_empty(), "single-bit flip in CSCL frame must not decode");

        // Flush delimiter + valid frame must recover cleanly
        let mut recovery = vec![0x00];
        let sentinel = CsclFrame::Pong { nonce: 0x1337 };
        recovery.extend_from_slice(&encode_frame(&sentinel));
        prop_assert_eq!(decoder.push_bytes(&recovery), vec![sentinel]);
    }
}
