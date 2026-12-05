#![no_main]

use dtnpm_cla_mercury_arq::cscl::{CsclFrame, CsclStreamDecoder, encode_frame, encode_raw_envelope};
use libfuzzer_sys::fuzz_target;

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
    let mut decoder = CsclStreamDecoder::new(2048);
    for chunk in wire.chunks(chunk_size) {
        let _ = decoder.push_bytes(chunk);
    }

    // Decoder must always resync and accept a subsequent valid frame
    let sentinel = CsclFrame::Ping { nonce: 0xBEEF };
    let trailing = decoder.push_bytes(&encode_frame(&sentinel));
    assert_eq!(trailing, vec![sentinel]);
});
