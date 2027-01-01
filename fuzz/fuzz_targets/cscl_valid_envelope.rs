#![no_main]

use dtnpm_cla_mercury_arq::cscl::{
    CsclFrame, CsclStreamDecoder, encode_frame, encode_raw_envelope, max_cobs_wire_len,
};
use libfuzzer_sys::fuzz_target;

const FUZZ_MRU: u16 = 2048;

fn assert_frame_invariants(frame: &CsclFrame, max_payload_len: usize) {
    match frame {
        CsclFrame::Data {
            ack_req,
            seq,
            payload,
        } => {
            assert!(!payload.is_empty());
            assert!(payload.len() <= max_payload_len);
            assert!(*seq <= 0x7F);
            if !*ack_req {
                assert_eq!(*seq, 0);
            }
        }
        CsclFrame::Ack { seq } => {
            assert!(*seq <= 0x7F);
        }
        CsclFrame::Hello { node_eid, .. } => {
            if let Some(eid) = node_eid {
                assert!(eid.len() <= usize::from(u8::MAX));
            }
        }
        CsclFrame::Ping { .. } | CsclFrame::Pong { .. } | CsclFrame::Backpressure { .. } => {}
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&frame_type, rest)) = data.split_first() else {
        return;
    };

    let (chunk_byte, body) = match rest.split_first() {
        Some((&c, b)) => (c, b),
        None => (1, &[][..]),
    };
    let chunk_size = usize::from(chunk_byte).max(1);

    // Valid CSCL envelope (valid COBS + valid CRC-16 + 0x00) with arbitrary/invalid content
    let wire = encode_raw_envelope(frame_type, body);
    assert!(wire.len() <= max_cobs_wire_len(body.len().saturating_add(3)));

    let mut decoder = CsclStreamDecoder::new(FUZZ_MRU);
    let max_buf = decoder.max_encoded_body();
    let max_payload = decoder.max_payload_len();

    for chunk in wire.chunks(chunk_size) {
        let frames = decoder.push_bytes(chunk);
        assert!(decoder.buffered_len() <= max_buf);
        for frame in &frames {
            assert_frame_invariants(frame, max_payload);
        }
    }
    assert_eq!(decoder.buffered_len(), 0);

    // Decoder must always resync and accept a subsequent valid frame with zero retained buffer
    let sentinel = CsclFrame::Ping { nonce: 0xBEEF };
    let trailing = decoder.push_bytes(&encode_frame(&sentinel));
    assert_eq!(trailing, vec![sentinel]);
    assert_eq!(decoder.buffered_len(), 0);
});
