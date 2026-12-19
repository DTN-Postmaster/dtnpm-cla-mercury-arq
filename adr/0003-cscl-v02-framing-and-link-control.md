# ADR 0003: CSCL (`draft-f4jxq-dtn-cscl-02`) Framing and Link Control

- **Status**: Accepted
- **Date**: 2026-12-05

## Context

Previously, `dtnpm-cla-mercury-arq` framed bundles over the Mercury ARQ data socket using a naive 4-byte big-endian length prefix (`[u32 len][payload]`) with no integrity check, no frame-level resynchronization, no peer MRU/EID advertisement, no backpressure signaling, no liveness keepalive, and no bundle-level persistence acknowledgment (`TransferOutcome`).

`draft-f4jxq-dtn-cscl-02` specifies the COBS-Framed Stream Convergence Layer (CSCL) for BPv7 over reliable byte-stream transports (including Mercury ARQ data ports), providing:
- Self-synchronizing `0x00`-delimited COBS framing with CRC-16/CCITT-FALSE integrity verification.
- Six frame types: `FRAME_DATA (0x01)`, `FRAME_PING (0x02)`, `FRAME_PONG (0x03)`, `FRAME_BACKPRESSURE (0x04)`, `FRAME_ACK (0x05)`, and `FRAME_HELLO (0x06)`.

## Decision

1. **Pure-Rust Zero-Dependency Codec (`src/cscl.rs`)**:
   - Implement CRC-16/CCITT-FALSE (polynomial `0x1021`, init `0xFFFF`, check value `0x29B1`), COBS encoding/decoding, and bounded `CsclStreamDecoder` with overrun recovery and silent discard of empty frames, CRC mismatches, and unknown frame types (Section 5.6).
2. **HF-Safe Operational Defaults (`CsclConfig` & `Config`)**:
   - `local_mru = 2048` (per RFC Section 4.6 HF ARQ recommendation; configurable up to `65535`).
   - `ack_enabled = true`, `ack_rto = 180s`, `ack_max_retries = 3` to match slow HF ARQ round-trips without premature retransmissions.
   - `connect_timeout = 180s` (3min), `grace_period = 60s`, `disconnect_timeout = 90s` (aligned with Mercury's 45s deferred `DISCONNECT` drain + teardown), `keepalive_idle = Some(120s)`, `keepalive_max_retries = 3`, `backpressure_pause_ms = 15000`, and at most one `FRAME_HELLO` emitted per Mercury session (`hello_sent_at.is_none()`).
3. **Defensive Protocol Choices**:
   - **Stop-and-Wait (`window = 1`)** for `ACK_REQ = 1` outbound transfers, matching the 1-entry duplicate suppression cache recommended in Section 5.3.
   - **Deferred `DISCONNECT` Drain Preservation**: While in `SessionState::Disconnecting`, `CsclSession` and `in_flight` remain active to receive `FRAME_DATA` / `FRAME_ACK` / `FRAME_PING` until Mercury emits `DISCONNECTED` (or `disconnect_timeout` expires), preventing packet drops during Mercury's 45s TX drain.
   - **Strict BPA Refusal Handling**: `FRAME_ACK` is emitted only after `Sink::dispatch` returns `Acceptance::Accepted`; `Acceptance::Refused` withholds `FRAME_ACK`.
   - **RTO & Keepalive Gating**: RTO retransmission is deferred while `FRAME_BACKPRESSURE` is active; `FRAME_PING` keepalives are suppressed while modem TX is active (`ptt_tx` or `buffer_bytes > 0`) and reset on any inbound byte activity.
   - **Prioritized Control Channel**: Data socket writes prioritize control frames (`HELLO`, `PONG`, `ACK`, `BACKPRESSURE`, `PING`) ahead of `FRAME_DATA`.

## Consequences

- Stream desynchronization and silent half-open drops are eliminated without transport-layer reassembly state.
- `MercuryCla` provides end-to-end persistence semantics via `ForwardBundleResult::Accepted` and `Sink::transfer_outcome` (`Completed` / `Failed`).
- Effective link MTU is dynamically bounded by `M_eff = min(max_tx_mru, peer_mru)`.
