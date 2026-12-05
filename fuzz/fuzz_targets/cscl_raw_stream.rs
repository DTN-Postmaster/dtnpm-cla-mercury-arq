#![no_main]

use dtnpm_cla_mercury_arq::cscl::{CsclFrame, CsclStreamDecoder, encode_frame};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut decoder = CsclStreamDecoder::new(2048);
    for chunk in data.chunks(17) {
        let _ = decoder.push_bytes(chunk);
    }
    // Flush any partial/overflowed frame and verify clean recovery
    let mut recovery = vec![0x00];
    let sentinel = CsclFrame::Ping { nonce: 0x1234 };
    recovery.extend_from_slice(&encode_frame(&sentinel));
    let decoded = decoder.push_bytes(&recovery);
    assert!(decoded.contains(&sentinel));
});
