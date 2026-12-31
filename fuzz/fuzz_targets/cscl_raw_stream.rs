#![no_main]

use dtnpm_cla_mercury_arq::cscl::{CsclFrame, CsclStreamDecoder, encode_frame};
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
    let mut decoder = CsclStreamDecoder::new(FUZZ_MRU);
    let max_buf = decoder.max_encoded_body();
    let max_payload = decoder.max_payload_len();

    for chunk in data.chunks(17) {
        let frames = decoder.push_bytes(chunk);
        assert!(decoder.buffered_len() <= max_buf);
        for frame in &frames {
            assert_frame_invariants(frame, max_payload);
        }
    }

    // Flush any partial/overflowed frame and verify clean recovery + zero retained buffer
    let mut recovery = vec![0x00];
    let sentinel = CsclFrame::Ping { nonce: 0x1234 };
    recovery.extend_from_slice(&encode_frame(&sentinel));
    let decoded = decoder.push_bytes(&recovery);
    assert!(decoded.contains(&sentinel));
    assert_eq!(decoder.buffered_len(), 0);
});
