//! Mercury TNC ARQ driver managing TCP control and CSCL-framed data sockets.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use dtnpm_core::bounded::BoundedVecDeque;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::Instant;
use tracing::{debug, error, info, trace, warn};

use hardy_async::TaskPool;
use hardy_bpa::cla::{Acceptance, ClaAddress, ForwardBundleResult, Sink, TransferOutcome};
use hardy_bpv7::bundle::Id;
use hardy_bpv7::eid::NodeId;

use crate::config::{
    Config, DEFAULT_CONNECT_TIMEOUT, PeerEntry, is_valid_callsign, normalize_callsign,
};
use crate::cscl::{CSCL_VERSION, CsclDecoderStats, CsclFrame, CsclStreamDecoder, encode_frame};
use crate::error::{Error, Result};

/// Maximum bundle frame length permitted by CSCL (`uint16` MRU max = 65,535 octets).
pub const MAX_MERCURY_FRAME: usize = u16::MAX as usize;

/// Maximum number of outbound bundles queued per active CSCL session.
const MAX_TX_QUEUE: usize = 64;

/// Maximum concurrent inbound bundle dispatches before emitting `FRAME_BACKPRESSURE`.
const MAX_INBOUND_DISPATCHES: usize = 16;
const BACKPRESSURE_HIGH_WATER: usize = 12;

const DEFAULT_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(90);

/// Mercury TNC ASCII control command sent to immediately abort an active call
/// and disable inbound ARQ listening while paused/disabled.
const PAUSED_ABORT_CTL_CMD: &[u8] = b"ABORT\rDISCONNECT\rLISTEN OFF\r";

/// Converts a callsign into a canonical normalized Mercury [`ClaAddress`].
#[must_use]
pub fn callsign_to_cla_address(callsign: &str) -> ClaAddress {
    ClaAddress::Private(Bytes::from(normalize_callsign(callsign).into_bytes()))
}

/// Extracts a normalized callsign string from a Mercury [`ClaAddress`], if applicable.
#[must_use]
pub fn cla_address_to_callsign(addr: &ClaAddress) -> Option<String> {
    match addr {
        ClaAddress::Private(bytes) => std::str::from_utf8(bytes)
            .ok()
            .map(normalize_callsign)
            .filter(|s| !s.is_empty()),
        _ => None,
    }
}

/// Structured operator/UI event emitted by the Mercury ARQ + CSCL driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MercuryEvent {
    pub tag: &'static str,
    pub message: String,
}

/// Kind of passive RF / beacon observation decoded by Mercury `MONITOR` mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MercuryHeardKind {
    Beacon,
    Call,
    Cq,
}

/// Passive RF or gateway beacon observation parsed from Mercury `MONITOR` lines.
#[derive(Debug, Clone, PartialEq)]
pub struct MercuryHeardEvent {
    pub callsign: String,
    pub kind: MercuryHeardKind,
    pub mode: String,
    pub freq_hz: Option<u64>,
    pub grid: Option<String>,
    pub bw_hz: Option<u32>,
    pub snr_db: Option<f32>,
}

/// Live telemetry snapshot exposed by the Mercury ARQ driver.
#[derive(Debug, Clone, Default)]
pub struct MercuryDriverSnapshot {
    pub tnc_connected: bool,
    pub connected_peer: Option<String>,
    pub connecting_peer: Option<String>,
    pub peer_mru: Option<u16>,
    pub snr_db: Option<f32>,
    pub ptt_tx: bool,
    pub phy_rate_bps: Option<u32>,
    pub buffer_bytes: Option<u32>,
    pub tx_frames: u64,
    pub rx_frames: u64,
    pub retries: u32,
    pub cscl_crc_errors: u64,
    pub cscl_acks_rx: u64,
    pub cscl_retransmissions: u64,
    pub backpressure_active: bool,
    pub has_pending_transfers: bool,
    pub in_flight_bundle_id: Option<String>,
    pub in_flight_seq: Option<u8>,
    pub in_flight_payload_bytes: u64,
    pub in_flight_sent_bytes: u64,
    pub in_flight_progress_pct: u8,
    pub in_flight_waiting_ack: bool,
    pub tx_queue_len: usize,
    pub last_error: Option<String>,
    pub updated_at_ms: u64,
}

/// Commands sent to the background driver task.
pub enum DriverCommand {
    /// Initiate an ARQ connection to the remote callsign.
    Connect {
        callsign: String,
        node_id: NodeId,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Disconnect any active ARQ session.
    Disconnect { reply: oneshot::Sender<Result<()>> },
    /// Immediately abort any active call/session (`ABORT\rDISCONNECT\r`).
    Abort { reply: oneshot::Sender<Result<()>> },
    /// Pause the driver (`PAUSED_BY_USER`): abort active TX/session, `LISTEN OFF\r`, reject inbound, reset backoff.
    Pause { reply: oneshot::Sender<Result<()>> },
    /// Resume the driver from `PAUSED_BY_USER`: `LISTEN ON\r`, reset backoff.
    Resume { reply: oneshot::Sender<Result<()>> },
    /// Send a sanitized raw control command to the Mercury TNC.
    SendRawCommand {
        command: String,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Forward a bundle across the active data socket to a specific callsign.
    ForwardBundle {
        bundle_id: Id,
        target_callsign: String,
        data: Bytes,
        reply: oneshot::Sender<Result<ForwardBundleResult>>,
    },
    /// Register a known peer mapping.
    RegisterPeer { peer: PeerEntry },
    /// Query if the CLA currently has an active ARQ connection.
    IsConnected { reply: oneshot::Sender<bool> },
    /// Terminate the driver.
    Shutdown,
}

#[derive(Debug)]
enum DataRxEvent {
    Activity,
    Frame(CsclFrame),
    Stats(CsclDecoderStats),
}

#[derive(Debug)]
struct InFlightBundle {
    bundle_id: Id,
    seq: u8,
    payload: Bytes,
    wire_len: usize,
    sent_at: Instant,
    retries: u8,
    peak_buffer: u32,
    last_progress_milestone: u8,
    waiting_ack_logged: bool,
}

#[derive(Debug)]
struct QueuedBundle {
    bundle_id: Id,
    payload: Bytes,
    ack_req: bool,
}

#[derive(Debug)]
struct CsclSession {
    peer_mru: Option<u16>,
    hello_sent_at: Option<Instant>,
    hello_received: bool,
    tx_seq: u8,
    in_flight: Option<InFlightBundle>,
    tx_queue: BoundedVecDeque<QueuedBundle>,
    last_acked_rx_seq: Option<u8>,
    backpressure_until: Option<Instant>,
    last_rx_activity: Instant,
    ping_pending: Option<(u16, Instant)>,
    ping_retries: u8,
    next_ping_nonce: u16,
    pending_dispatches: usize,
}

impl CsclSession {
    fn new() -> Self {
        let seed = RandomState::new().hash_one(Instant::now());
        Self {
            peer_mru: None,
            hello_sent_at: None,
            hello_received: false,
            tx_seq: (seed as u8) & 0x7F,
            in_flight: None,
            tx_queue: BoundedVecDeque::new(MAX_TX_QUEUE),
            last_acked_rx_seq: None,
            backpressure_until: None,
            last_rx_activity: Instant::now(),
            ping_pending: None,
            ping_retries: 0,
            next_ping_nonce: ((seed >> 16) as u16) | 1,
            pending_dispatches: 0,
        }
    }

    fn has_pending(&self) -> bool {
        self.in_flight.is_some() || !self.tx_queue.is_empty() || self.pending_dispatches > 0
    }

    fn is_backpressured(&self, now: Instant) -> bool {
        self.backpressure_until.is_some_and(|until| now < until)
    }

    fn next_nonce(&mut self) -> u16 {
        let nonce = self.next_ping_nonce;
        self.next_ping_nonce = self.next_ping_nonce.wrapping_add(1);
        nonce
    }

    fn record_rx_activity(&mut self, now: Instant) {
        self.last_rx_activity = now;
        self.ping_pending = None;
        self.ping_retries = 0;
    }
}

#[derive(Debug)]
enum SessionState {
    Disconnected,
    Connecting {
        peer_callsign: String,
        entered_at: Instant,
    },
    Connected {
        peer_callsign: String,
        peer_node_id: NodeId,
        last_activity: Instant,
        cscl: Box<CsclSession>,
    },
    Disconnecting {
        peer_callsign: Option<String>,
        peer_node_id: Option<NodeId>,
        entered_at: Instant,
        cscl: Option<Box<CsclSession>>,
    },
}

impl PartialEq for SessionState {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Disconnected, Self::Disconnected)
                | (Self::Connecting { .. }, Self::Connecting { .. })
                | (Self::Connected { .. }, Self::Connected { .. })
                | (Self::Disconnecting { .. }, Self::Disconnecting { .. })
        )
    }
}

impl Eq for SessionState {}

pub struct Driver {
    config: Config,
    local_node_id: Option<NodeId>,
    sink: Arc<dyn Sink>,
    tasks: Arc<TaskPool>,
    cmd_rx: mpsc::Receiver<DriverCommand>,
    static_peers: HashMap<String, NodeId>,
    dynamic_peers: HashMap<String, NodeId>,
    dynamic_peers_order: VecDeque<String>,
    telemetry_tx: watch::Sender<MercuryDriverSnapshot>,
    event_tx: broadcast::Sender<MercuryEvent>,
    heard_tx: broadcast::Sender<MercuryHeardEvent>,
    last_logged_snr: Option<f32>,
    last_logged_ptt: Option<bool>,
    paused: bool,
}

impl Driver {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        mut config: Config,
        local_node_id: Option<NodeId>,
        sink: Arc<dyn Sink>,
        tasks: Arc<TaskPool>,
        cmd_rx: mpsc::Receiver<DriverCommand>,
        telemetry_tx: watch::Sender<MercuryDriverSnapshot>,
        event_tx: broadcast::Sender<MercuryEvent>,
        heard_tx: broadcast::Sender<MercuryHeardEvent>,
        initial_paused: bool,
    ) -> tokio::task::JoinHandle<()> {
        if let Err(e) = config.validate_callsign() {
            error!("Mercury CLA callsign validation failed: {e}");
            let mut snap = telemetry_tx.borrow().clone();
            snap.last_error = Some(e.to_string());
            snap.updated_at_ms = dtnpm_core::cla_supervisor::now_epoch_ms();
            let _ = telemetry_tx.send(snap);
            return tokio::spawn(async {});
        }
        config.my_callsign = normalize_callsign(&config.my_callsign);

        let mut static_peers = HashMap::new();
        for p in &config.peers {
            let norm = normalize_callsign(&p.callsign);
            if !is_valid_callsign(&norm) {
                warn!(
                    "ignoring invalid preconfigured Mercury peer callsign {:?}",
                    p.callsign
                );
                continue;
            }
            static_peers.insert(norm, p.effective_node_id());
        }
        let driver = Self {
            config,
            local_node_id,
            sink,
            tasks,
            cmd_rx,
            static_peers,
            dynamic_peers: HashMap::new(),
            dynamic_peers_order: VecDeque::new(),
            telemetry_tx,
            event_tx,
            heard_tx,
            last_logged_snr: None,
            last_logged_ptt: None,
            paused: initial_paused,
        };
        tokio::spawn(driver.run())
    }

    fn static_peer_node_id(&self, callsign: &str) -> Option<NodeId> {
        let norm = normalize_callsign(callsign);
        self.static_peers.get(&norm).cloned()
    }

    fn touch_dynamic_peer(&mut self, norm: &str) {
        if let Some(pos) = self.dynamic_peers_order.iter().position(|c| c == norm) {
            self.dynamic_peers_order.remove(pos);
        }
        self.dynamic_peers_order.push_back(norm.to_string());
    }

    fn derived_callsign_node_id(norm: &str) -> NodeId {
        let lower = norm.to_lowercase();
        format!("dtn://{lower}/").parse().unwrap_or_else(|_| {
            NodeId::Dtn(hardy_bpv7::eid::DtnNodeId {
                node_name: lower.into_boxed_str(),
            })
        })
    }

    fn cache_peer(&mut self, callsign: &str, node_id: Option<NodeId>) -> Option<NodeId> {
        let norm = normalize_callsign(callsign);
        if !is_valid_callsign(&norm) {
            warn!("rejecting invalid Mercury peer callsign {:?}", callsign);
            return None;
        }
        if let Some(static_nid) = self.static_peers.get(&norm) {
            return Some(static_nid.clone());
        }
        if self.dynamic_peers.contains_key(&norm) {
            self.touch_dynamic_peer(&norm);
            if let Some(nid) = node_id {
                self.dynamic_peers.insert(norm, nid.clone());
                return Some(nid);
            }
            return self.dynamic_peers.get(&norm).cloned();
        }
        let cap = self.config.max_dynamic_peers;
        if cap == 0 {
            warn!(
                "Mercury dynamic peer cache disabled (max_dynamic_peers=0); rejecting dynamic peer {norm}"
            );
            return None;
        }
        while self.dynamic_peers.len() >= cap {
            if let Some(evicted) = self.dynamic_peers_order.pop_front() {
                self.dynamic_peers.remove(&evicted);
                debug!(
                    evicted = %evicted,
                    cap,
                    "Evicted least-recently-used dynamic Mercury peer"
                );
            } else {
                self.dynamic_peers.clear();
                break;
            }
        }
        let effective = node_id.unwrap_or_else(|| Self::derived_callsign_node_id(&norm));
        self.dynamic_peers.insert(norm.clone(), effective.clone());
        self.dynamic_peers_order.push_back(norm);
        Some(effective)
    }

    async fn remove_active_session_peer(&self, session: &SessionState) {
        if let SessionState::Connected { peer_callsign, .. }
        | SessionState::Connecting { peer_callsign, .. } = session
        {
            let cla_addr = callsign_to_cla_address(peer_callsign);
            let _ = self.sink.remove_peer(&cla_addr).await;
        }
    }

    async fn fail_queued_unsent_transfers(&self, cscl: &mut CsclSession) {
        while let Some(queued) = cscl.tx_queue.pop_front() {
            if queued.ack_req {
                let _ = self
                    .sink
                    .transfer_outcome(&queued.bundle_id, TransferOutcome::Failed)
                    .await;
            }
        }
    }

    async fn fail_pending_transfers(&self, session: &mut SessionState) {
        let cscl = match session {
            SessionState::Connected { cscl, .. } => cscl.as_mut(),
            SessionState::Disconnecting {
                cscl: Some(cscl), ..
            } => cscl.as_mut(),
            _ => return,
        };
        if let Some(flight) = cscl.in_flight.take() {
            let _ = self
                .sink
                .transfer_outcome(&flight.bundle_id, TransferOutcome::Failed)
                .await;
        }
        self.fail_queued_unsent_transfers(cscl).await;
    }

    async fn write_and_flush_ctl<W: AsyncWrite + Unpin>(
        ctl_writer: &mut W,
        cmd: &[u8],
    ) -> std::io::Result<()> {
        ctl_writer.write_all(cmd).await?;
        ctl_writer.flush().await
    }

    async fn begin_graceful_disconnect<W: AsyncWrite + Unpin>(
        &self,
        session: &mut SessionState,
        ctl_writer: &mut W,
    ) -> std::io::Result<()> {
        self.remove_active_session_peer(session).await;
        let prev = std::mem::replace(session, SessionState::Disconnected);
        match prev {
            SessionState::Connected {
                peer_callsign,
                peer_node_id,
                mut cscl,
                ..
            } => {
                // Fail only unsent queued items; keep `in_flight` alive during Mercury's deferred drain.
                self.fail_queued_unsent_transfers(&mut cscl).await;
                if let Err(err) = ctl_writer.write_all(b"DISCONNECT\r").await {
                    if let Some(flight) = cscl.in_flight.take() {
                        let _ = self
                            .sink
                            .transfer_outcome(&flight.bundle_id, TransferOutcome::Failed)
                            .await;
                    }
                    return Err(err);
                }
                *session = SessionState::Disconnecting {
                    peer_callsign: Some(peer_callsign),
                    peer_node_id: Some(peer_node_id),
                    entered_at: Instant::now(),
                    cscl: Some(cscl),
                };
            }
            SessionState::Connecting { .. } => {
                ctl_writer.write_all(b"DISCONNECT\r").await?;
                *session = SessionState::Disconnecting {
                    peer_callsign: None,
                    peer_node_id: None,
                    entered_at: Instant::now(),
                    cscl: None,
                };
            }
            other => {
                *session = other;
            }
        }
        Ok(())
    }

    fn emit_event(&self, tag: &'static str, message: impl Into<String>) {
        let msg = message.into();
        info!(tag, "{msg}");
        let _ = self.event_tx.send(MercuryEvent { tag, message: msg });
    }

    fn refresh_pending_telemetry(&self, session: &SessionState) {
        let (pending, bundle_id, seq, payload_bytes, sent_bytes, progress_pct, waiting_ack, qlen) =
            match session {
                SessionState::Connected { cscl, .. }
                | SessionState::Disconnecting {
                    cscl: Some(cscl), ..
                } => {
                    let qlen = cscl.tx_queue.len();
                    if let Some(ref flight) = cscl.in_flight {
                        let total = flight.payload.len() as u64;
                        let (sent, pct, waiting) = if flight.peak_buffer > 0 {
                            let cur_buf = self
                                .telemetry_tx
                                .borrow()
                                .buffer_bytes
                                .unwrap_or(flight.peak_buffer);
                            let drained = flight
                                .peak_buffer
                                .saturating_sub(cur_buf.min(flight.peak_buffer));
                            let pct = ((u64::from(drained) * 100) / u64::from(flight.peak_buffer))
                                .min(100) as u8;
                            let sent = (u64::from(drained) * total) / u64::from(flight.peak_buffer);
                            (sent, pct, cur_buf == 0)
                        } else {
                            (0, 0, false)
                        };
                        (
                            true,
                            Some(flight.bundle_id.to_string()),
                            Some(flight.seq),
                            total,
                            sent,
                            pct,
                            waiting,
                            qlen,
                        )
                    } else {
                        (cscl.has_pending(), None, None, 0, 0, 0, false, qlen)
                    }
                }
                _ => (false, None, None, 0, 0, 0, false, 0),
            };
        self.update_telemetry(|s| {
            s.has_pending_transfers = pending;
            s.in_flight_bundle_id = bundle_id;
            s.in_flight_seq = seq;
            s.in_flight_payload_bytes = payload_bytes;
            s.in_flight_sent_bytes = sent_bytes;
            s.in_flight_progress_pct = progress_pct;
            s.in_flight_waiting_ack = waiting_ack;
            s.tx_queue_len = qlen;
        });
    }

    fn update_telemetry(&self, f: impl FnOnce(&mut MercuryDriverSnapshot)) {
        let mut snap = self.telemetry_tx.borrow().clone();
        f(&mut snap);
        snap.updated_at_ms = dtnpm_core::cla_supervisor::now_epoch_ms();
        let _ = self.telemetry_tx.send(snap);
    }

    fn build_hello_wire(&self, reply_req: bool, prepend_flush_zero: bool) -> Bytes {
        // Omit Node EID URI when it matches the callsign-derived default `dtn://<callsign>/`
        // (RFC Section 4.6 allows EID Length = 0 when known out-of-band), keeping FRAME_HELLO
        // compact enough to fit inside a single Mercury DATAC15 startup frame.
        let default_eid = format!("dtn://{}/", self.config.my_callsign.trim().to_lowercase());
        let node_eid = self
            .local_node_id
            .as_ref()
            .map(ToString::to_string)
            .filter(|eid| !eid.eq_ignore_ascii_case(&default_eid));
        let frame = CsclFrame::Hello {
            version: CSCL_VERSION,
            reply_req,
            local_mru: self.config.cscl.effective_local_mru(),
            node_eid,
        };
        let encoded = encode_frame(&frame);
        if prepend_flush_zero {
            let mut buf = BytesMut::with_capacity(1 + encoded.len());
            buf.put_u8(0x00);
            buf.extend_from_slice(&encoded);
            buf.freeze()
        } else {
            encoded
        }
    }

    async fn try_flush_tx(
        &self,
        cscl: &mut CsclSession,
        data_frame_tx: &mpsc::Sender<Bytes>,
    ) -> bool {
        let now = Instant::now();
        if cscl.is_backpressured(now) {
            return true;
        }
        while let Some(front) = cscl.tx_queue.iter().next() {
            if front.ack_req {
                if cscl.in_flight.is_some() {
                    break;
                }
                let Some(item) = cscl.tx_queue.pop_front() else {
                    break;
                };
                let seq = cscl.tx_seq;
                cscl.tx_seq = (cscl.tx_seq.wrapping_add(1)) & 0x7F;
                let wire = encode_frame(&CsclFrame::Data {
                    ack_req: true,
                    seq,
                    payload: item.payload.clone(),
                });
                let wire_len = wire.len();
                let payload_len = item.payload.len();
                if data_frame_tx.send(wire).await.is_err() {
                    let _ = self
                        .sink
                        .transfer_outcome(&item.bundle_id, TransferOutcome::Failed)
                        .await;
                    return false;
                }
                self.emit_event(
                    "CSCL",
                    format!(
                        "TX start seq={seq} bundle={} ({payload_len}B payload / {wire_len}B COBS, queue={})",
                        item.bundle_id,
                        cscl.tx_queue.len()
                    ),
                );
                cscl.in_flight = Some(InFlightBundle {
                    bundle_id: item.bundle_id,
                    seq,
                    payload: item.payload,
                    wire_len,
                    sent_at: now,
                    retries: 0,
                    peak_buffer: 0,
                    last_progress_milestone: 0,
                    waiting_ack_logged: false,
                });
                self.update_telemetry(|s| {
                    s.tx_frames = s.tx_frames.saturating_add(1);
                    s.has_pending_transfers = true;
                });
                break;
            } else {
                let Some(item) = cscl.tx_queue.pop_front() else {
                    break;
                };
                let wire = encode_frame(&CsclFrame::Data {
                    ack_req: false,
                    seq: 0,
                    payload: item.payload,
                });
                if data_frame_tx.send(wire).await.is_err() {
                    return false;
                }
                self.update_telemetry(|s| {
                    s.tx_frames = s.tx_frames.saturating_add(1);
                    s.has_pending_transfers = true;
                });
            }
        }
        true
    }

    async fn run(mut self) {
        info!(
            "starting Mercury ARQ CLA driver (mycall={}, ctl={}, data={}, mru={})",
            self.config.my_callsign,
            self.config.control_addr,
            self.config.data_addr,
            self.config.cscl.effective_local_mru()
        );

        let mut backoff = dtnpm_core::backoff::ExponentialBackoff::new(
            dtnpm_core::backoff::BackoffConfig::with_bounds(
                Duration::from_millis(500),
                Duration::from_secs(5),
                None,
            ),
        );

        'outer: loop {
            while self.paused {
                if !self
                    .wait_offline_or_command(
                        Duration::from_secs(3600),
                        "Mercury CLA is paused or disabled",
                        &mut backoff,
                    )
                    .await
                {
                    break 'outer;
                }
            }
            let (mut ctl_stream, data_stream) = match self.connect_mercury_ports().await {
                Ok(streams) => {
                    backoff.reset();
                    streams
                }
                Err(err) => {
                    let delay = backoff.next_delay().unwrap_or(Duration::from_secs(5));
                    warn!(
                        "failed to connect to Mercury TNC: {err}. Retrying in {:?}",
                        delay
                    );
                    if !self
                        .wait_offline_or_command(delay, "Mercury TNC offline", &mut backoff)
                        .await
                    {
                        break 'outer;
                    }
                    continue 'outer;
                }
            };

            if let Err(err) = self.init_mercury_tnc(&mut ctl_stream).await {
                let delay = backoff.next_delay().unwrap_or(Duration::from_secs(5));
                warn!(
                    "failed to initialize Mercury TNC via control port: {err}. Retrying in {:?}",
                    delay
                );
                if !self
                    .wait_offline_or_command(delay, "Mercury TNC init failed", &mut backoff)
                    .await
                {
                    break 'outer;
                }
                continue 'outer;
            }

            info!("connected and initialized Mercury TNC control and CSCL data interfaces");
            self.update_telemetry(|s| {
                s.tnc_connected = true;
            });

            let (ctl_reader, mut ctl_writer) = ctl_stream.into_split();
            let (data_reader, data_writer) = data_stream.into_split();

            let mut session = SessionState::Disconnected;
            let mut pending_connect_reply: Option<oneshot::Sender<Result<()>>> = None;
            let mut pending_disconnect_reply: Option<oneshot::Sender<Result<()>>> = None;

            let (data_rx_tx, mut data_rx_rx) = mpsc::channel::<DataRxEvent>(64);
            let (ctl_frame_tx, ctl_frame_rx) = mpsc::channel::<Bytes>(64);
            let (data_frame_tx, data_frame_rx) = mpsc::channel::<Bytes>(64);
            let (ctl_line_tx, mut ctl_line_rx) = mpsc::channel::<String>(64);
            let (dispatch_done_tx, mut dispatch_done_rx) =
                mpsc::channel::<(Option<u8>, Acceptance)>(MAX_INBOUND_DISPATCHES * 2);

            let ctl_reader_task = tokio::spawn(Self::control_read_loop(ctl_reader, ctl_line_tx));
            let data_reader_task = tokio::spawn(Self::cscl_data_read_loop(
                data_reader,
                self.config.cscl.effective_local_mru(),
                data_rx_tx,
            ));
            let data_writer_task = tokio::spawn(Self::cscl_data_writer_loop(
                data_writer,
                ctl_frame_rx,
                data_frame_rx,
            ));

            let mut idle_interval = tokio::time::interval(Duration::from_millis(500));

            'session_loop: loop {
                tokio::select! {
                    _ = idle_interval.tick() => {
                        if !self
                            .handle_periodic_tick(
                                &mut session,
                                &mut ctl_writer,
                                &ctl_frame_tx,
                                &data_frame_tx,
                                &mut pending_connect_reply,
                                &mut pending_disconnect_reply,
                            )
                            .await
                        {
                            break 'session_loop;
                        }
                    }

                    line = ctl_line_rx.recv() => {
                        let Some(line) = line else {
                            warn!("Mercury control connection closed");
                            break 'session_loop;
                        };
                        trace!("Mercury CTL << {line}");
                        if !self
                            .handle_ctl_line(
                                &line,
                                &mut session,
                                &mut ctl_writer,
                                &ctl_frame_tx,
                                &mut pending_connect_reply,
                                &mut pending_disconnect_reply,
                            )
                            .await
                        {
                            break 'session_loop;
                        }
                    }

                    ev = data_rx_rx.recv() => {
                        let Some(ev) = ev else {
                            warn!("Mercury data connection closed");
                            break 'session_loop;
                        };
                        if !self
                            .handle_data_rx_event(
                                ev,
                                &mut session,
                                &ctl_frame_tx,
                                &data_frame_tx,
                                &dispatch_done_tx,
                            )
                            .await
                        {
                            break 'session_loop;
                        }
                    }

                    done = dispatch_done_rx.recv() => {
                        if let Some((ack_seq_opt, acceptance)) = done {
                            let cscl_opt = match &mut session {
                                SessionState::Connected { cscl, .. } => Some(cscl.as_mut()),
                                SessionState::Disconnecting { cscl: Some(cscl), .. } => Some(cscl.as_mut()),
                                _ => None,
                            };
                            if let Some(cscl) = cscl_opt {
                                cscl.pending_dispatches = cscl.pending_dispatches.saturating_sub(1);
                                if acceptance == Acceptance::Accepted
                                    && let Some(seq) = ack_seq_opt
                                {
                                    cscl.last_acked_rx_seq = Some(seq);
                                    let ack = encode_frame(&CsclFrame::Ack { seq });
                                    if ctl_frame_tx.send(ack).await.is_err() {
                                        break 'session_loop;
                                    }
                                    self.emit_event(
                                        "CSCL",
                                        format!("RX seq={seq} accepted by BPA (FRAME_ACK sent)"),
                                    );
                                } else if acceptance == Acceptance::Refused
                                    && let Some(seq) = ack_seq_opt
                                {
                                    self.emit_event(
                                        "CSCL",
                                        format!("RX seq={seq} refused by BPA (FRAME_ACK withheld)"),
                                    );
                                }
                            }
                        }
                    }

                    cmd = self.cmd_rx.recv() => {
                        let Some(cmd) = cmd else {
                            break 'outer;
                        };

                        if !self
                            .handle_driver_command(
                                cmd,
                                &mut session,
                                &mut ctl_writer,
                                &data_frame_tx,
                                &mut pending_connect_reply,
                                &mut pending_disconnect_reply,
                            )
                            .await
                        {
                            if matches!(session, SessionState::Disconnected) && self.cmd_rx.is_closed() {
                                break 'outer;
                            }
                            // Shutdown or fatal writer close: check if Shutdown was requested
                            break 'session_loop;
                        }
                    }
                }
                self.refresh_pending_telemetry(&session);
            }

            self.fail_pending_transfers(&mut session).await;
            self.remove_active_session_peer(&session).await;
            session = SessionState::Disconnected;
            self.update_telemetry(|s| {
                s.tnc_connected = false;
                s.ptt_tx = false;
                s.connecting_peer = None;
                s.connected_peer = None;
                s.peer_mru = None;
                s.backpressure_active = false;
                s.has_pending_transfers = false;
            });
            let _ = &session;
            if let Some(reply) = pending_connect_reply.take() {
                let _ = reply.send(Err(Error::ConnectionFailed));
            }
            if let Some(reply) = pending_disconnect_reply.take() {
                let _ = reply.send(Ok(()));
            }

            ctl_reader_task.abort();
            data_reader_task.abort();
            data_writer_task.abort();

            if self.cmd_rx.is_closed() {
                break 'outer;
            }
        }

        info!("Mercury ARQ CLA driver shutdown");
    }

    async fn wait_offline_or_command(
        &mut self,
        delay: Duration,
        offline_msg: &str,
        backoff: &mut dtnpm_core::backoff::ExponentialBackoff,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + delay;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => return true,
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(DriverCommand::Shutdown) | None => return false,
                        Some(DriverCommand::Connect { reply, .. }) => {
                            let _ = reply.send(Err(Error::Control(offline_msg.into())));
                        }
                        Some(DriverCommand::Disconnect { reply })
                        | Some(DriverCommand::Abort { reply }) => {
                            let _ = reply.send(Ok(()));
                        }
                        Some(DriverCommand::Pause { reply }) => {
                            self.paused = true;
                            backoff.reset();
                            let _ = reply.send(Ok(()));
                            return true;
                        }
                        Some(DriverCommand::Resume { reply }) => {
                            self.paused = false;
                            backoff.reset();
                            let _ = reply.send(Ok(()));
                            return true;
                        }
                        Some(DriverCommand::SendRawCommand { reply, .. }) => {
                            let _ = reply.send(Err(Error::Control(offline_msg.into())));
                        }
                        Some(DriverCommand::ForwardBundle { reply, .. }) => {
                            let _ = reply.send(Err(Error::Control(offline_msg.into())));
                        }
                        Some(DriverCommand::IsConnected { reply }) => {
                            let _ = reply.send(false);
                        }
                        Some(DriverCommand::RegisterPeer { peer }) => {
                            let _ = self.cache_peer(&peer.callsign, Some(peer.effective_node_id()));
                        }
                    }
                }
            }
        }
    }

    fn record_data_rx_activity(session: &mut SessionState, now: Instant) {
        match session {
            SessionState::Connected {
                last_activity,
                cscl,
                ..
            } => {
                *last_activity = now;
                cscl.record_rx_activity(now);
            }
            SessionState::Disconnecting {
                cscl: Some(cscl), ..
            } => {
                cscl.record_rx_activity(now);
            }
            _ => {}
        }
    }

    async fn handle_data_rx_event(
        &mut self,
        ev: DataRxEvent,
        session: &mut SessionState,
        ctl_frame_tx: &mpsc::Sender<Bytes>,
        data_frame_tx: &mpsc::Sender<Bytes>,
        dispatch_done_tx: &mpsc::Sender<(Option<u8>, Acceptance)>,
    ) -> bool {
        match ev {
            DataRxEvent::Activity => {
                Self::record_data_rx_activity(session, Instant::now());
                true
            }
            DataRxEvent::Stats(stats) => {
                self.update_telemetry(|s| {
                    s.cscl_crc_errors = stats.crc_errors;
                });
                true
            }
            DataRxEvent::Frame(frame) => {
                self.handle_cscl_frame(
                    frame,
                    session,
                    ctl_frame_tx,
                    data_frame_tx,
                    dispatch_done_tx,
                )
                .await
            }
        }
    }

    async fn handle_periodic_tick<W: AsyncWrite + Unpin>(
        &self,
        session: &mut SessionState,
        ctl_writer: &mut W,
        ctl_frame_tx: &mpsc::Sender<Bytes>,
        data_frame_tx: &mpsc::Sender<Bytes>,
        pending_connect_reply: &mut Option<oneshot::Sender<Result<()>>>,
        pending_disconnect_reply: &mut Option<oneshot::Sender<Result<()>>>,
    ) -> bool {
        self.handle_periodic_tick_at(
            Instant::now(),
            session,
            ctl_writer,
            ctl_frame_tx,
            data_frame_tx,
            pending_connect_reply,
            pending_disconnect_reply,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_periodic_tick_at<W: AsyncWrite + Unpin>(
        &self,
        now: Instant,
        session: &mut SessionState,
        ctl_writer: &mut W,
        ctl_frame_tx: &mpsc::Sender<Bytes>,
        data_frame_tx: &mpsc::Sender<Bytes>,
        pending_connect_reply: &mut Option<oneshot::Sender<Result<()>>>,
        pending_disconnect_reply: &mut Option<oneshot::Sender<Result<()>>>,
    ) -> bool {
        match session {
            SessionState::Connected {
                peer_callsign,
                last_activity,
                cscl,
                ..
            } => {
                if let Some(idle_to) = self.config.idle_timeout
                    && now.saturating_duration_since(*last_activity) >= idle_to
                {
                    info!("idle timeout reached for peer {peer_callsign}, issuing disconnect");
                    let _ = self.begin_graceful_disconnect(session, ctl_writer).await;
                    return true;
                }

                // Clear expired backpressure timer and resume TX queue.
                if let Some(until) = cscl.backpressure_until
                    && now >= until
                {
                    cscl.backpressure_until = None;
                    self.update_telemetry(|s| {
                        s.backpressure_active = false;
                    });
                    if !self.try_flush_tx(cscl, data_frame_tx).await {
                        return false;
                    }
                }

                // Check ACK_REQ retransmission timer (deferred while backpressured).
                if !cscl.is_backpressured(now) {
                    let mut failed_bundle: Option<Id> = None;
                    let mut retransmit_wire: Option<Bytes> = None;

                    if let Some(ref mut flight) = cscl.in_flight
                        && now.saturating_duration_since(flight.sent_at) >= self.config.cscl.ack_rto
                    {
                        if flight.retries < self.config.cscl.ack_max_retries {
                            flight.retries = flight.retries.saturating_add(1);
                            flight.sent_at = now;
                            retransmit_wire = Some(encode_frame(&CsclFrame::Data {
                                ack_req: true,
                                seq: flight.seq,
                                payload: flight.payload.clone(),
                            }));
                        } else {
                            failed_bundle = Some(flight.bundle_id.clone());
                        }
                    }

                    if let Some(wire) = retransmit_wire {
                        if data_frame_tx.send(wire).await.is_err() {
                            return false;
                        }
                        if let Some(ref flight) = cscl.in_flight {
                            self.emit_event(
                                "CSCL",
                                format!(
                                    "RTO retry {}/{} seq={} bundle={}",
                                    flight.retries,
                                    self.config.cscl.ack_max_retries,
                                    flight.seq,
                                    flight.bundle_id
                                ),
                            );
                        }
                        self.update_telemetry(|s| {
                            s.cscl_retransmissions = s.cscl_retransmissions.saturating_add(1);
                            s.retries = s.retries.saturating_add(1);
                        });
                    } else if let Some(bundle_id) = failed_bundle {
                        self.emit_event(
                            "CSCL",
                            format!(
                                "TX failed bundle={bundle_id} (ACK retries exhausted after {})",
                                self.config.cscl.ack_max_retries
                            ),
                        );
                        cscl.in_flight = None;
                        let _ = self
                            .sink
                            .transfer_outcome(&bundle_id, TransferOutcome::Failed)
                            .await;
                        if !self.try_flush_tx(cscl, data_frame_tx).await {
                            return false;
                        }
                    }
                }

                // Keepalive liveness check (gated on half-duplex modem TX quiescence).
                let (ptt_tx, buffer_bytes) = {
                    let snap = self.telemetry_tx.borrow();
                    (snap.ptt_tx, snap.buffer_bytes.unwrap_or(0))
                };
                if let Some(t_idle) = self.config.cscl.keepalive_idle
                    && !ptt_tx
                    && buffer_bytes == 0
                {
                    let due = match cscl.ping_pending {
                        None => now.saturating_duration_since(cscl.last_rx_activity) >= t_idle,
                        Some((_, sent_at)) => now.saturating_duration_since(sent_at) >= t_idle,
                    };
                    if due {
                        if cscl.ping_retries >= self.config.cscl.keepalive_max_retries {
                            warn!(
                                "CSCL keepalive failed after {} unanswered PINGs for {peer_callsign}; closing link",
                                cscl.ping_retries
                            );
                            self.fail_pending_transfers(session).await;
                            self.remove_active_session_peer(session).await;
                            let _ = ctl_writer.write_all(b"DISCONNECT\r").await;
                            *session = SessionState::Disconnecting {
                                peer_callsign: None,
                                peer_node_id: None,
                                entered_at: now,
                                cscl: None,
                            };
                            return false;
                        }
                        let nonce = cscl.next_nonce();
                        cscl.ping_retries = cscl.ping_retries.saturating_add(1);
                        cscl.ping_pending = Some((nonce, now));
                        let ping_wire = encode_frame(&CsclFrame::Ping { nonce });
                        if ctl_frame_tx.send(ping_wire).await.is_err() {
                            return false;
                        }
                    }
                    self.refresh_pending_telemetry(session);
                }
            }
            SessionState::Connecting {
                peer_callsign,
                entered_at,
                ..
            } => {
                let connect_to = self
                    .config
                    .connect_timeout
                    .unwrap_or(DEFAULT_CONNECT_TIMEOUT);
                if now.saturating_duration_since(*entered_at) >= connect_to {
                    warn!(
                        "Mercury connect handshake to {peer_callsign} timed out after {connect_to:?}; resetting to Disconnected"
                    );
                    let _ = ctl_writer.write_all(b"DISCONNECT\r").await;
                    *session = SessionState::Disconnected;
                    if let Some(reply) = pending_connect_reply.take() {
                        let _ = reply.send(Err(Error::Timeout));
                    }
                }
            }
            SessionState::Disconnecting { entered_at, .. }
                if now.saturating_duration_since(*entered_at)
                    >= self
                        .config
                        .disconnect_timeout
                        .unwrap_or(DEFAULT_DISCONNECT_TIMEOUT) =>
            {
                let disconnect_to = self
                    .config
                    .disconnect_timeout
                    .unwrap_or(DEFAULT_DISCONNECT_TIMEOUT);
                warn!(
                    "Mercury disconnect handshake timed out after {disconnect_to:?}; forcing Disconnected"
                );
                self.fail_pending_transfers(session).await;
                *session = SessionState::Disconnected;
                if let Some(reply) = pending_disconnect_reply.take() {
                    let _ = reply.send(Err(Error::Timeout));
                }
            }
            _ => {}
        }
        true
    }

    async fn handle_cscl_frame(
        &mut self,
        frame: CsclFrame,
        session: &mut SessionState,
        ctl_frame_tx: &mpsc::Sender<Bytes>,
        data_frame_tx: &mpsc::Sender<Bytes>,
        dispatch_done_tx: &mpsc::Sender<(Option<u8>, Acceptance)>,
    ) -> bool {
        let now = Instant::now();
        let (is_disconnecting, peer_callsign, peer_node_id, cscl) = match session {
            SessionState::Connected {
                peer_callsign,
                peer_node_id,
                last_activity,
                cscl,
            } => {
                *last_activity = now;
                (false, peer_callsign, peer_node_id, cscl)
            }
            SessionState::Disconnecting {
                peer_callsign: Some(peer_callsign),
                peer_node_id: Some(peer_node_id),
                cscl: Some(cscl),
                ..
            } => (true, peer_callsign, peer_node_id, cscl),
            _ => {
                warn!("received CSCL frame while session not connected; dropping");
                return true;
            }
        };

        cscl.record_rx_activity(now);

        match frame {
            CsclFrame::Hello {
                reply_req,
                local_mru,
                node_eid,
                ..
            } => {
                // Clear 1-entry duplicate cache on valid FRAME_HELLO (Section 5.1 & 5.3).
                cscl.last_acked_rx_seq = None;
                let first_hello = !cscl.hello_received;
                cscl.hello_received = true;
                if local_mru > 0 {
                    cscl.peer_mru = Some(local_mru);
                    self.update_telemetry(|s| {
                        s.peer_mru = Some(local_mru);
                    });
                }
                let m_eff = self
                    .config
                    .cscl
                    .effective_max_tx_mru()
                    .min(cscl.peer_mru.unwrap_or(u16::MAX));
                self.emit_event(
                    "CSCL",
                    format!(
                        "HELLO from {peer_callsign}: eid={}, peer_mru={local_mru}B, M_eff={m_eff}B",
                        node_eid.as_deref().unwrap_or("<none>")
                    ),
                );
                if let Some(eid_str) = node_eid {
                    if let Ok(parsed_nid) = eid_str.parse::<NodeId>() {
                        if let Some(pinned_nid) = self.static_peer_node_id(peer_callsign) {
                            if parsed_nid != pinned_nid {
                                warn!(
                                    peer = %peer_callsign,
                                    pinned = %pinned_nid,
                                    claimed = %parsed_nid,
                                    "rejecting FRAME_HELLO NodeId mismatch for static peer"
                                );
                            }
                        } else if !first_hello {
                            if parsed_nid != *peer_node_id {
                                warn!(
                                    peer = %peer_callsign,
                                    current = %peer_node_id,
                                    claimed = %parsed_nid,
                                    "rejecting NodeId change in subsequent FRAME_HELLO for active session"
                                );
                            }
                        } else if parsed_nid != *peer_node_id {
                            if self.config.allow_hello_eid_override {
                                // Explicit opt-in: bind for this session only without poisoning `self.peers`.
                                *peer_node_id = parsed_nid.clone();
                                if !is_disconnecting {
                                    let cla_addr = callsign_to_cla_address(peer_callsign);
                                    let _ = self
                                        .sink
                                        .add_peer(cla_addr, std::slice::from_ref(&parsed_nid))
                                        .await;
                                }
                            } else {
                                warn!(
                                    peer = %peer_callsign,
                                    expected = %peer_node_id,
                                    claimed = %parsed_nid,
                                    "rejecting unverified FRAME_HELLO NodeId mismatch (enable allow_hello_eid_override to opt in)"
                                );
                            }
                        }
                    } else {
                        warn!("ignoring invalid Node EID URI in FRAME_HELLO: {eid_str:?}");
                    }
                }
                if !is_disconnecting && reply_req && cscl.hello_sent_at.is_none() {
                    let hello_wire = self.build_hello_wire(false, false);
                    if ctl_frame_tx.send(hello_wire).await.is_err() {
                        return false;
                    }
                    cscl.hello_sent_at = Some(now);
                }
            }
            CsclFrame::Data {
                ack_req,
                seq,
                mut payload,
            } => {
                self.update_telemetry(|s| {
                    s.rx_frames = s.rx_frames.saturating_add(1);
                });
                if ack_req && cscl.last_acked_rx_seq == Some(seq) {
                    self.emit_event(
                        "CSCL",
                        format!("RX duplicate seq={seq} -> re-emitted FRAME_ACK"),
                    );
                    let ack = encode_frame(&CsclFrame::Ack { seq });
                    if ctl_frame_tx.send(ack).await.is_err() {
                        return false;
                    }
                    return true;
                }
                self.emit_event(
                    "CSCL",
                    format!(
                        "RX {} ({}B) from {peer_callsign}",
                        if ack_req {
                            format!("seq={seq}")
                        } else {
                            "unacked".to_string()
                        },
                        payload.len()
                    ),
                );

                if cscl.pending_dispatches >= MAX_INBOUND_DISPATCHES {
                    warn!(
                        peer = %peer_callsign,
                        pending = cscl.pending_dispatches,
                        max = MAX_INBOUND_DISPATCHES,
                        "inbound CSCL dispatch limit reached; dropping frame and emitting FRAME_BACKPRESSURE"
                    );
                    let bp = encode_frame(&CsclFrame::Backpressure {
                        pause_ms: self.config.cscl.backpressure_pause_ms,
                    });
                    if ctl_frame_tx.send(bp).await.is_err() {
                        return false;
                    }
                    return true;
                }

                if cscl.pending_dispatches >= BACKPRESSURE_HIGH_WATER {
                    let bp = encode_frame(&CsclFrame::Backpressure {
                        pause_ms: self.config.cscl.backpressure_pause_ms,
                    });
                    if ctl_frame_tx.send(bp).await.is_err() {
                        return false;
                    }
                }

                cscl.pending_dispatches = cscl.pending_dispatches.saturating_add(1);
                let peer_addr = callsign_to_cla_address(peer_callsign);
                let node_id = peer_node_id.clone();
                let sink = self.sink.clone();
                let done_tx = dispatch_done_tx.clone();
                let ack_seq = ack_req.then_some(seq);
                self.tasks.spawn(async move {
                    debug!(
                        "delivering received CSCL bundle ({} bytes) from peer {node_id}",
                        payload.len()
                    );
                    let verdict = match sink
                        .dispatch(Some(&node_id), Some(&peer_addr), &mut payload)
                        .await
                    {
                        Ok(Acceptance::Accepted) => Acceptance::Accepted,
                        Ok(Acceptance::Refused) => {
                            warn!("bundle from {node_id} refused by BPA; withholding FRAME_ACK");
                            Acceptance::Refused
                        }
                        Err(err) => {
                            error!("dispatch to BPA failed: {err}");
                            Acceptance::Refused
                        }
                    };
                    let _ = done_tx.send((ack_seq, verdict)).await;
                });
            }
            CsclFrame::Ack { seq } => {
                let matched = cscl.in_flight.as_ref().is_some_and(|f| f.seq == seq);
                if matched && let Some(flight) = cscl.in_flight.take() {
                    let elapsed_s = flight.sent_at.elapsed().as_secs_f32();
                    self.emit_event(
                        "CSCL",
                        format!(
                            "ACK seq={seq} bundle={} completed in {elapsed_s:.1}s",
                            flight.bundle_id
                        ),
                    );
                    self.update_telemetry(|s| {
                        s.cscl_acks_rx = s.cscl_acks_rx.saturating_add(1);
                    });
                    let _ = self
                        .sink
                        .transfer_outcome(&flight.bundle_id, TransferOutcome::Completed)
                        .await;
                    if !is_disconnecting && !self.try_flush_tx(cscl, data_frame_tx).await {
                        return false;
                    }
                } else {
                    debug!("ignoring unexpected or stale CSCL FRAME_ACK seq={seq}");
                }
            }
            CsclFrame::Ping { nonce } => {
                let pong = encode_frame(&CsclFrame::Pong { nonce });
                if ctl_frame_tx.send(pong).await.is_err() {
                    return false;
                }
            }
            CsclFrame::Pong { nonce: _ } => {
                // `ping_pending` and `ping_retries` already cleared on inbound byte activity / frame receipt.
            }
            CsclFrame::Backpressure { pause_ms } => {
                if pause_ms == 0 {
                    self.emit_event("CSCL", "BACKPRESSURE cleared (resuming TX)");
                    cscl.backpressure_until = None;
                    self.update_telemetry(|s| {
                        s.backpressure_active = false;
                    });
                    if !is_disconnecting && !self.try_flush_tx(cscl, data_frame_tx).await {
                        return false;
                    }
                } else {
                    self.emit_event("CSCL", format!("BACKPRESSURE pause {pause_ms}ms"));
                    cscl.backpressure_until =
                        Some(now + Duration::from_millis(u64::from(pause_ms)));
                    self.update_telemetry(|s| {
                        s.backpressure_active = true;
                    });
                }
            }
        }
        self.refresh_pending_telemetry(session);
        true
    }

    async fn handle_driver_command<W: AsyncWrite + Unpin>(
        &mut self,
        cmd: DriverCommand,
        session: &mut SessionState,
        ctl_writer: &mut W,
        data_frame_tx: &mpsc::Sender<Bytes>,
        pending_connect_reply: &mut Option<oneshot::Sender<Result<()>>>,
        pending_disconnect_reply: &mut Option<oneshot::Sender<Result<()>>>,
    ) -> bool {
        match cmd {
            DriverCommand::Connect {
                callsign,
                node_id,
                reply,
            } => {
                if self.paused {
                    let _ = reply.send(Err(Error::Control(
                        "Mercury CLA is paused or disabled".into(),
                    )));
                    return true;
                }
                let upper_call = normalize_callsign(&callsign);
                let mycall = normalize_callsign(&self.config.my_callsign);
                if !is_valid_callsign(&upper_call) || !is_valid_callsign(&mycall) {
                    let _ = reply.send(Err(Error::InvalidCallsign(format!(
                        "Invalid callsign format (my={}, remote={})",
                        mycall, upper_call
                    ))));
                    return true;
                }
                match session {
                    SessionState::Disconnected => {
                        info!("dialing Mercury ARQ: CONNECT {} {}", mycall, upper_call);
                        let connect_cmd = format!("CONNECT {mycall} {upper_call}\r");
                        if let Err(err) = ctl_writer.write_all(connect_cmd.as_bytes()).await {
                            let _ = reply.send(Err(Error::Io(err)));
                        } else {
                            let _ = self.cache_peer(&upper_call, Some(node_id.clone()));
                            *session = SessionState::Connecting {
                                peer_callsign: upper_call,
                                entered_at: Instant::now(),
                            };
                            *pending_connect_reply = Some(reply);
                        }
                    }
                    SessionState::Connected { peer_callsign, .. }
                        if *peer_callsign == upper_call =>
                    {
                        let _ = reply.send(Ok(()));
                    }
                    _ => {
                        let _ = reply.send(Err(Error::Busy));
                    }
                }
            }

            DriverCommand::Disconnect { reply } => match session {
                SessionState::Connected { .. } | SessionState::Connecting { .. } => {
                    if let Err(err) = self.begin_graceful_disconnect(session, ctl_writer).await {
                        *session = SessionState::Disconnected;
                        let _ = reply.send(Err(Error::Io(err)));
                    } else {
                        *pending_disconnect_reply = Some(reply);
                    }
                }
                _ => {
                    let _ = reply.send(Ok(()));
                }
            },

            DriverCommand::Abort { reply } => {
                self.fail_pending_transfers(session).await;
                self.remove_active_session_peer(session).await;
                let _ = ctl_writer.write_all(b"ABORT\rDISCONNECT\r").await;
                *session = SessionState::Disconnected;
                if let Some(pending) = pending_connect_reply.take() {
                    let _ = pending.send(Err(Error::ConnectionFailed));
                }
                self.update_telemetry(|s| {
                    s.connected_peer = None;
                    s.connecting_peer = None;
                    s.peer_mru = None;
                    s.backpressure_active = false;
                    s.has_pending_transfers = false;
                    s.ptt_tx = false;
                });
                let _ = reply.send(Ok(()));
            }

            DriverCommand::Pause { reply } => {
                self.paused = true;
                self.fail_pending_transfers(session).await;
                self.remove_active_session_peer(session).await;
                let ctl_ok = match Self::write_and_flush_ctl(ctl_writer, PAUSED_ABORT_CTL_CMD).await
                {
                    Ok(()) => true,
                    Err(err) => {
                        warn!("failed to send pause abort to Mercury control socket: {err}");
                        false
                    }
                };
                *session = SessionState::Disconnected;
                if let Some(pending) = pending_connect_reply.take() {
                    let _ = pending.send(Err(Error::ConnectionFailed));
                }
                self.update_telemetry(|s| {
                    s.connected_peer = None;
                    s.connecting_peer = None;
                    s.peer_mru = None;
                    s.backpressure_active = false;
                    s.has_pending_transfers = false;
                    s.ptt_tx = false;
                });
                let _ = reply.send(Ok(()));
                if !ctl_ok {
                    return false;
                }
            }

            DriverCommand::Resume { reply } => {
                self.paused = false;
                let _ = ctl_writer.write_all(b"LISTEN ON\r").await;
                let _ = ctl_writer.flush().await;
                let _ = reply.send(Ok(()));
            }

            DriverCommand::SendRawCommand { command, reply } => {
                let line = format!("{command}\r");
                match ctl_writer.write_all(line.as_bytes()).await {
                    Ok(()) => {
                        let _ = ctl_writer.flush().await;
                        let _ = reply.send(Ok(()));
                    }
                    Err(e) => {
                        let _ = reply.send(Err(Error::Io(e)));
                    }
                }
            }

            DriverCommand::ForwardBundle {
                bundle_id,
                target_callsign,
                data,
                reply,
            } => {
                let SessionState::Connected {
                    peer_callsign,
                    last_activity,
                    cscl,
                    ..
                } = session
                else {
                    let _ = reply.send(Err(Error::ConnectionFailed));
                    return true;
                };

                let target = normalize_callsign(&target_callsign);
                if target != *peer_callsign {
                    warn!(
                        "dropping bundle addressed to {target}: active Mercury ARQ session is with {peer_callsign}"
                    );
                    let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                    return true;
                }

                let m_eff = usize::from(
                    self.config
                        .cscl
                        .effective_max_tx_mru()
                        .min(cscl.peer_mru.unwrap_or(u16::MAX)),
                );
                if data.len() > m_eff {
                    let _ = reply.send(Err(Error::PayloadTooLarge {
                        size: data.len() as u64,
                        max: m_eff as u64,
                    }));
                    return true;
                }

                if cscl.tx_queue.len() >= cscl.tx_queue.capacity() {
                    let _ = reply.send(Err(Error::Busy));
                    return true;
                }

                *last_activity = Instant::now();
                let ack_req = self.config.cscl.ack_enabled;
                if !cscl.tx_queue.push_back_or_drop(QueuedBundle {
                    bundle_id,
                    payload: data,
                    ack_req,
                }) {
                    let _ = reply.send(Err(Error::Busy));
                    return true;
                }

                let verdict = if ack_req {
                    ForwardBundleResult::Accepted
                } else {
                    ForwardBundleResult::Sent
                };
                let _ = reply.send(Ok(verdict));

                if !self.try_flush_tx(cscl, data_frame_tx).await {
                    return false;
                }
                self.refresh_pending_telemetry(session);
            }

            DriverCommand::IsConnected { reply } => {
                let is_conn = matches!(session, SessionState::Connected { .. });
                let _ = reply.send(is_conn);
            }

            DriverCommand::RegisterPeer { peer } => {
                let _ = self.cache_peer(&peer.callsign, Some(peer.effective_node_id()));
            }

            DriverCommand::Shutdown => {
                self.fail_pending_transfers(session).await;
                self.remove_active_session_peer(session).await;
                if matches!(
                    session,
                    SessionState::Connected { .. } | SessionState::Connecting { .. }
                ) {
                    let _ = ctl_writer.write_all(b"DISCONNECT\r").await;
                }
                *session = SessionState::Disconnected;
                self.cmd_rx.close();
                return false;
            }
        }
        true
    }

    async fn connect_mercury_ports(&self) -> Result<(TcpStream, TcpStream)> {
        let ctl = TcpStream::connect(self.config.control_addr).await?;
        let data = TcpStream::connect(self.config.data_addr).await?;
        Ok((ctl, data))
    }

    async fn init_mercury_tnc(&self, ctl: &mut TcpStream) -> Result<()> {
        let mycall = normalize_callsign(&self.config.my_callsign);
        if !is_valid_callsign(&mycall) {
            return Err(Error::InvalidCallsign(format!(
                "Invalid configured my_callsign: {mycall}"
            )));
        }
        let monitor_cmd = if self.config.monitor_beacons {
            "MONITOR ON\r"
        } else {
            ""
        };
        let listen_cmd = if self.paused {
            "LISTEN OFF\r"
        } else {
            "LISTEN ON\r"
        };
        let setup = format!(
            "MYCALL {}\rBW{}\r{}{}",
            mycall, self.config.bandwidth, listen_cmd, monitor_cmd
        );
        ctl.write_all(setup.as_bytes()).await?;
        ctl.flush().await?;
        Ok(())
    }

    async fn control_read_loop(
        mut reader: tokio::net::tcp::OwnedReadHalf,
        tx: mpsc::Sender<String>,
    ) {
        let mut buf = Vec::with_capacity(1024);
        let mut temp = [0u8; 256];
        const MAX_CTL_BUF: usize = 4096;

        loop {
            match reader.read(&mut temp).await {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&temp[..n]);
                    while let Some(pos) = buf.iter().position(|&b| b == b'\r' || b == b'\n') {
                        let line_bytes: Vec<u8> = buf.drain(..=pos).collect();
                        let line = String::from_utf8_lossy(&line_bytes).trim().to_string();
                        if !line.is_empty() && tx.send(line).await.is_err() {
                            return;
                        }
                    }
                    if buf.len() > MAX_CTL_BUF {
                        warn!(
                            "Mercury TNC control buffer exceeded {} bytes without newline, dropping",
                            MAX_CTL_BUF
                        );
                        buf.clear();
                    }
                }
                Err(_) => break,
            }
        }
    }

    async fn cscl_data_read_loop(
        mut reader: tokio::net::tcp::OwnedReadHalf,
        local_mru: u16,
        tx: mpsc::Sender<DataRxEvent>,
    ) {
        let mut decoder = CsclStreamDecoder::new(local_mru);
        let mut buf = [0u8; 4096];
        let mut last_crc_errors = 0u64;

        loop {
            match reader.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if tx.send(DataRxEvent::Activity).await.is_err() {
                        break;
                    }
                    let frames = decoder.push_bytes(&buf[..n]);
                    let stats = decoder.stats();
                    if stats.crc_errors != last_crc_errors {
                        last_crc_errors = stats.crc_errors;
                        if tx.send(DataRxEvent::Stats(stats)).await.is_err() {
                            break;
                        }
                    }
                    for frame in frames {
                        if tx.send(DataRxEvent::Frame(frame)).await.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn cscl_data_writer_loop(
        mut writer: tokio::net::tcp::OwnedWriteHalf,
        mut ctl_frame_rx: mpsc::Receiver<Bytes>,
        mut data_frame_rx: mpsc::Receiver<Bytes>,
    ) {
        loop {
            let wire = tokio::select! {
                biased;
                msg = ctl_frame_rx.recv() => match msg {
                    Some(b) => b,
                    None => break,
                },
                msg = data_frame_rx.recv() => match msg {
                    Some(b) => b,
                    None => break,
                },
            };
            if writer.write_all(&wire).await.is_err() {
                break;
            }
            let _ = writer.flush().await;
        }
    }

    fn update_buffer_progress(&self, session: &mut SessionState, buffer_bytes: u32) {
        let cscl = match session {
            SessionState::Connected { cscl, .. }
            | SessionState::Disconnecting {
                cscl: Some(cscl), ..
            } => cscl.as_mut(),
            _ => return,
        };
        let Some(ref mut flight) = cscl.in_flight else {
            return;
        };

        flight.peak_buffer = flight.peak_buffer.max(buffer_bytes);
        if flight.peak_buffer == 0 {
            return;
        }

        let drained = flight
            .peak_buffer
            .saturating_sub(buffer_bytes.min(flight.peak_buffer));
        let pct = ((u64::from(drained) * 100) / u64::from(flight.peak_buffer)).min(100) as u8;
        let payload_len = flight.payload.len() as u64;
        let sent_est = (u64::from(drained) * payload_len) / u64::from(flight.peak_buffer);

        if buffer_bytes == 0 && !flight.waiting_ack_logged {
            flight.waiting_ack_logged = true;
            flight.last_progress_milestone = 100;
            self.emit_event(
                "CSCL",
                format!(
                    "TX seq={} modem buffer drained (100% of {}B / {}B COBS), waiting FRAME_ACK",
                    flight.seq, payload_len, flight.wire_len
                ),
            );
        } else {
            let milestone = match pct {
                75..=99 => 75,
                50..=74 => 50,
                25..=49 => 25,
                _ => 0,
            };
            if milestone > flight.last_progress_milestone {
                flight.last_progress_milestone = milestone;
                self.emit_event(
                    "CSCL",
                    format!(
                        "TX seq={} progress {milestone}% (~{sent_est}/{payload_len}B, modem buffer={buffer_bytes}B)",
                        flight.seq
                    ),
                );
            }
        }
    }

    async fn handle_ctl_line<W: AsyncWrite + Unpin>(
        &mut self,
        line: &str,
        session: &mut SessionState,
        ctl_writer: &mut W,
        ctl_frame_tx: &mpsc::Sender<Bytes>,
        pending_connect_reply: &mut Option<oneshot::Sender<Result<()>>>,
        pending_disconnect_reply: &mut Option<oneshot::Sender<Result<()>>>,
    ) -> bool {
        if line.starts_with("CONNECTED") {
            if self.paused {
                warn!("rejecting inbound CONNECTED while Mercury CLA is paused/disabled: {line}");
                if let Err(err) = Self::write_and_flush_ctl(ctl_writer, PAUSED_ABORT_CTL_CMD).await
                {
                    warn!("failed to send paused inbound abort to Mercury control socket: {err}");
                    return false;
                }
                return true;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 3 {
                warn!("ignoring malformed CONNECTED control frame: {line}");
                if let Err(err) = Self::write_and_flush_ctl(ctl_writer, b"DISCONNECT\r").await {
                    warn!("failed to send DISCONNECT after malformed CONNECTED: {err}");
                    return false;
                }
                return true;
            }
            let src = normalize_callsign(parts[1]);
            let dst = normalize_callsign(parts[2]);
            if !is_valid_callsign(&src) || !is_valid_callsign(&dst) {
                warn!("ignoring CONNECTED control frame with invalid callsign: {line}");
                if let Err(err) = Self::write_and_flush_ctl(ctl_writer, b"DISCONNECT\r").await {
                    warn!("failed to send DISCONNECT after invalid CONNECTED callsign: {err}");
                    return false;
                }
                return true;
            }

            let peer = if src == normalize_callsign(&self.config.my_callsign) {
                dst
            } else {
                src
            };

            let Some(peer_node) = self.cache_peer(&peer, None) else {
                warn!(
                    "rejecting CONNECTED frame for {peer}: callsign rejected or dynamic peer cache disabled"
                );
                if let Err(err) = Self::write_and_flush_ctl(ctl_writer, b"DISCONNECT\r").await {
                    warn!("failed to send DISCONNECT after rejected CONNECTED peer {peer}: {err}");
                    return false;
                }
                return true;
            };

            self.last_logged_snr = None;
            self.last_logged_ptt = None;
            self.emit_event("TNC", format!("CONNECTED to {peer} ({peer_node})"));

            let cla_addr = callsign_to_cla_address(&peer);
            let _ = self
                .sink
                .add_peer(cla_addr, std::slice::from_ref(&peer_node))
                .await;

            let mut cscl = Box::new(CsclSession::new());
            let hello_wire = self.build_hello_wire(true, true);
            if ctl_frame_tx.send(hello_wire).await.is_ok() {
                cscl.hello_sent_at = Some(Instant::now());
            }

            *session = SessionState::Connected {
                peer_callsign: peer.clone(),
                peer_node_id: peer_node,
                last_activity: Instant::now(),
                cscl,
            };

            let phy_rate_bps = parts.get(3).and_then(|s| s.parse::<u32>().ok());
            self.update_telemetry(|s| {
                s.tnc_connected = true;
                s.connected_peer = Some(peer);
                s.connecting_peer = None;
                s.peer_mru = None;
                s.backpressure_active = false;
                s.phy_rate_bps = phy_rate_bps;
                s.last_error = None;
            });

            if let Some(reply) = pending_connect_reply.take() {
                let _ = reply.send(Ok(()));
            }
        } else if line == "DISCONNECTED" {
            self.last_logged_snr = None;
            self.last_logged_ptt = None;
            self.emit_event("TNC", "DISCONNECTED");
            self.fail_pending_transfers(session).await;
            self.remove_active_session_peer(session).await;
            *session = SessionState::Disconnected;

            self.update_telemetry(|s| {
                s.connected_peer = None;
                s.connecting_peer = None;
                s.peer_mru = None;
                s.backpressure_active = false;
                s.has_pending_transfers = false;
                s.ptt_tx = false;
            });

            if let Some(reply) = pending_connect_reply.take() {
                let _ = reply.send(Err(Error::ConnectionFailed));
            }
            if let Some(reply) = pending_disconnect_reply.take() {
                let _ = reply.send(Ok(()));
            }
        } else if line == "WRONG" {
            if matches!(*session, SessionState::Disconnected)
                && pending_connect_reply.is_none()
                && pending_disconnect_reply.is_none()
            {
                debug!(
                    "Mercury TNC returned WRONG while Disconnected (likely unsupported MONITOR ON on <1.9.23); ignoring"
                );
                return true;
            }
            warn!("Mercury TNC returned WRONG while in state {:?}", *session);
            self.fail_pending_transfers(session).await;
            self.remove_active_session_peer(session).await;
            *session = SessionState::Disconnected;
            if let Some(reply) = pending_connect_reply.take() {
                let _ = reply.send(Err(Error::Control("Mercury rejected command".into())));
            }
            if let Some(reply) = pending_disconnect_reply.take() {
                let _ = reply.send(Err(Error::Control(
                    "Mercury rejected disconnect command".into(),
                )));
            }
        } else if let Some(rest) = line
            .strip_prefix("SNR ")
            .or_else(|| line.strip_prefix("SN "))
        {
            if let Ok(snr) = rest.trim().parse::<f32>() {
                let significant = self
                    .last_logged_snr
                    .is_none_or(|prev| (snr - prev).abs() >= 1.0);
                if significant {
                    self.last_logged_snr = Some(snr);
                    self.emit_event("TNC", format!("SNR {snr:.1} dB"));
                }
                self.update_telemetry(|s| {
                    s.snr_db = Some(snr);
                });
            }
        } else if line.eq_ignore_ascii_case("PTT ON") {
            if self.last_logged_ptt != Some(true) {
                self.last_logged_ptt = Some(true);
                self.emit_event("TNC", "PTT ON");
            }
            self.update_telemetry(|s| {
                s.ptt_tx = true;
            });
        } else if line.eq_ignore_ascii_case("PTT OFF") {
            if self.last_logged_ptt != Some(false) {
                self.last_logged_ptt = Some(false);
                self.emit_event("TNC", "PTT OFF");
            }
            self.update_telemetry(|s| {
                s.ptt_tx = false;
            });
        } else if let Some(rest) = line.strip_prefix("BUFFER ")
            && let Ok(bytes) = rest.trim().parse::<u32>()
        {
            self.update_telemetry(|s| {
                s.buffer_bytes = Some(bytes);
            });
            self.update_buffer_progress(session, bytes);
        } else if self.config.monitor_beacons
            && line.starts_with("MONITOR ")
            && let Some(ev) = parse_monitor_line(line, &self.config.my_callsign)
        {
            let msg = format_monitor_console_msg(&ev);
            let tag = match ev.kind {
                MercuryHeardKind::Beacon => "BEACON",
                MercuryHeardKind::Call | MercuryHeardKind::Cq => "MON",
            };
            self.emit_event(tag, msg);
            let _ = self.heard_tx.send(ev);
        }
        true
    }
}

fn format_monitor_console_msg(ev: &MercuryHeardEvent) -> String {
    let mut parts = vec![ev.callsign.clone(), ev.mode.clone()];
    if let Some(freq) = ev.freq_hz {
        let mhz = (freq as f64) / 1_000_000.0;
        parts.push(format!("{mhz:.4} MHz"));
    }
    if let Some(ref grid) = ev.grid {
        parts.push(grid.clone());
    }
    if let Some(bw) = ev.bw_hz {
        parts.push(format!("BW{bw}"));
    }
    if let Some(snr) = ev.snr_db {
        parts.push(format!("SNR {snr:.1} dB"));
    }
    parts.join(" ")
}

/// Parses a Mercury 1.9.23+ `MONITOR` control-port line into a [`MercuryHeardEvent`].
///
/// Supported formats:
/// - `MONITOR <mode> STATION LAYOUT=2 CALL=<call> [FREQ=<Hz>] [GRID=<grid>] [BW=<bw>] [SNR=<dB>]`
/// - `MONITOR <mode> CALL FROM=<call> [BW=<bw>] [SNR=<dB>]`
/// - `MONITOR <mode> CQ FROM=<call> [BW=<bw>] [SNR=<dB>]`
///
/// Returns `None` for lines without a recoverable remote callsign or self-transmissions.
#[must_use]
pub fn parse_monitor_line(line: &str, local_callsign: &str) -> Option<MercuryHeardEvent> {
    let mut tokens = line.split_whitespace();
    if tokens.next()? != "MONITOR" {
        return None;
    }
    let mode = tokens.next()?.trim().to_ascii_uppercase();
    if mode.is_empty()
        || mode.len() > 24
        || !mode
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return None;
    }
    let kind_tok = tokens.next()?.trim().to_ascii_uppercase();

    let kind = match kind_tok.as_str() {
        "STATION" => MercuryHeardKind::Beacon,
        "CALL" => MercuryHeardKind::Call,
        "CQ" => MercuryHeardKind::Cq,
        _ => return None,
    };

    let mut layout: Option<u32> = None;
    let mut callsign: Option<String> = None;
    let mut freq_hz: Option<u64> = None;
    let mut grid: Option<String> = None;
    let mut bw_hz: Option<u32> = None;
    let mut snr_db: Option<f32> = None;

    for tok in tokens {
        let Some((k, v)) = tok.split_once('=') else {
            continue;
        };
        let key = k.trim().to_ascii_uppercase();
        let val = v.trim();
        match key.as_str() {
            "LAYOUT" => layout = val.parse::<u32>().ok(),
            "CALL" if kind == MercuryHeardKind::Beacon => {
                let norm = normalize_callsign(val);
                if is_valid_callsign(&norm) {
                    callsign = Some(norm);
                }
            }
            "FROM" if matches!(kind, MercuryHeardKind::Call | MercuryHeardKind::Cq) => {
                let norm = normalize_callsign(val);
                if is_valid_callsign(&norm) {
                    callsign = Some(norm);
                }
            }
            "FREQ" => freq_hz = val.parse::<u64>().ok().filter(|&f| f > 0),
            "GRID" => {
                let g = val.to_ascii_uppercase();
                if (4..=10).contains(&g.len()) && g.bytes().all(|b| b.is_ascii_alphanumeric()) {
                    grid = Some(g);
                }
            }
            "BW" => bw_hz = val.parse::<u32>().ok().filter(|&b| b > 0),
            "SNR" => snr_db = val.parse::<f32>().ok().filter(|v| v.is_finite()),
            _ => {}
        }
    }

    if kind == MercuryHeardKind::Beacon && layout != Some(2) {
        return None;
    }

    let callsign = callsign?;
    let local_norm = normalize_callsign(local_callsign);
    let call_base = callsign.strip_suffix("-0").unwrap_or(&callsign);
    let local_base = local_norm.strip_suffix("-0").unwrap_or(&local_norm);
    if !local_base.is_empty() && call_base == local_base {
        return None;
    }

    Some(MercuryHeardEvent {
        callsign,
        kind,
        mode,
        freq_hz,
        grid,
        bw_hz,
        snr_db,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hardy_bpa::async_trait;
    use hardy_bpa::cla::{Result as ClaResult, Segment, Sink, TransferOutcome};
    use hardy_bpa::stream::Receiver;
    use hardy_bpv7::bundle::Id;

    struct NoopSink;

    #[async_trait]
    impl Sink for NoopSink {
        async fn unregister(&self) {}

        async fn dispatch(
            &self,
            _peer: Option<&NodeId>,
            _peer_addr: Option<&ClaAddress>,
            _bundle: &mut dyn Receiver<Segment>,
        ) -> ClaResult<Acceptance> {
            Ok(Acceptance::Accepted)
        }

        async fn add_peer(&self, _cla_addr: ClaAddress, _node_ids: &[NodeId]) -> ClaResult<bool> {
            Ok(true)
        }

        async fn remove_peer(&self, _cla_addr: &ClaAddress) -> ClaResult<bool> {
            Ok(true)
        }

        async fn transfer_outcome(&self, _bundle: &Id, _outcome: TransferOutcome) -> ClaResult<()> {
            Ok(())
        }
    }

    fn make_test_driver() -> Driver {
        let (_tx, rx) = mpsc::channel(8);
        let (tel_tx, _tel_rx) = watch::channel(MercuryDriverSnapshot::default());
        let (event_tx, _) = broadcast::channel(16);
        let (heard_tx, _) = broadcast::channel(16);
        let config = Config {
            my_callsign: "F4JXQ".into(),
            ..Default::default()
        };
        Driver {
            config,
            local_node_id: Some("dtn://f4jxq/".parse().unwrap()),
            sink: Arc::new(NoopSink),
            tasks: Arc::new(TaskPool::new()),
            cmd_rx: rx,
            static_peers: HashMap::new(),
            dynamic_peers: HashMap::new(),
            dynamic_peers_order: VecDeque::new(),
            telemetry_tx: tel_tx,
            event_tx,
            heard_tx,
            last_logged_snr: None,
            last_logged_ptt: None,
            paused: false,
        }
    }

    #[tokio::test]
    async fn test_wrong_frame_resets_connecting_and_disconnecting_to_disconnected() {
        let mut driver = make_test_driver();
        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, _ctl_frame_rx) = mpsc::channel(8);

        let (conn_tx, conn_rx) = oneshot::channel();
        let mut pending_connect = Some(conn_tx);
        let mut pending_disconnect = None;
        let mut session = SessionState::Connecting {
            peer_callsign: "ON4KST".into(),
            entered_at: Instant::now(),
        };

        assert!(
            driver
                .handle_ctl_line(
                    "WRONG",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_connect,
                    &mut pending_disconnect,
                )
                .await
        );

        assert_eq!(session, SessionState::Disconnected);
        assert!(matches!(conn_rx.await.unwrap(), Err(Error::Control(_))));

        // Also resets Disconnecting state when WRONG arrives without pending connect reply
        let (disc_tx, disc_rx) = oneshot::channel();
        pending_disconnect = Some(disc_tx);
        session = SessionState::Disconnecting {
            peer_callsign: None,
            peer_node_id: None,
            entered_at: Instant::now(),
            cscl: None,
        };
        assert!(
            driver
                .handle_ctl_line(
                    "WRONG",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_connect,
                    &mut pending_disconnect,
                )
                .await
        );
        assert_eq!(session, SessionState::Disconnected);
        assert!(matches!(disc_rx.await.unwrap(), Err(Error::Control(_))));
        assert!(ctl_writer.is_empty());
    }

    #[tokio::test]
    async fn test_connected_validates_callsigns_and_caps_peers_at_256() {
        let mut driver = make_test_driver();
        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, _ctl_frame_rx) = mpsc::channel(512);
        let mut session = SessionState::Disconnected;
        let mut pending_conn = None;
        let mut pending_disc = None;

        // Reject invalid callsigns from forged/corrupted CONNECTED lines and issue DISCONNECT\r
        for bad_line in [
            "CONNECTED",
            "CONNECTED F4JXQ",
            "CONNECTED F4JXQ AB",
            "CONNECTED F4JXQ 123456",
            "CONNECTED F4JXQ BAD-99",
            "CONNECTED INVALID! F4JXQ",
        ] {
            ctl_writer.clear();
            assert!(
                driver
                    .handle_ctl_line(
                        bad_line,
                        &mut session,
                        &mut ctl_writer,
                        &ctl_frame_tx,
                        &mut pending_conn,
                        &mut pending_disc,
                    )
                    .await
            );
            assert_eq!(session, SessionState::Disconnected);
            assert!(driver.dynamic_peers.is_empty());
            assert_eq!(ctl_writer.as_slice(), b"DISCONNECT\r");
        }
        ctl_writer.clear();

        // Insert 300 distinct valid remote stations -> dynamic peer cache caps at 256 via LRU eviction
        for i in 0..300usize {
            let call = format!("ST{:04X}", i);
            let line = format!("CONNECTED F4JXQ {call}");
            assert!(
                driver
                    .handle_ctl_line(
                        &line,
                        &mut session,
                        &mut ctl_writer,
                        &ctl_frame_tx,
                        &mut pending_conn,
                        &mut pending_disc,
                    )
                    .await
            );
        }
        assert_eq!(
            driver.dynamic_peers.len(),
            crate::config::DEFAULT_MAX_DYNAMIC_PEERS
        );
        assert_eq!(crate::config::DEFAULT_MAX_DYNAMIC_PEERS, 256);
        assert!(ctl_writer.is_empty());
    }

    #[test]
    fn test_callsign_address_roundtrip_normalizes_whitespace_and_case() {
        let addr = callsign_to_cla_address("  on4kst-1 ");
        assert_eq!(cla_address_to_callsign(&addr).as_deref(), Some("ON4KST-1"));
    }

    #[test]
    fn test_build_hello_omits_default_callsign_eid_and_keeps_custom_eid() {
        let mut driver = make_test_driver();
        // Default EID "dtn://f4jxq/" matches my_callsign "F4JXQ" -> omitted (<= 11B with 0x00)
        let wire_default = driver.build_hello_wire(true, true);
        assert!(wire_default.len() <= 11);
        let mut dec = CsclStreamDecoder::new(2048);
        assert_eq!(
            dec.push_bytes(&wire_default),
            vec![CsclFrame::Hello {
                version: CSCL_VERSION,
                reply_req: true,
                local_mru: 2048,
                node_eid: None,
            }]
        );

        // Non-default EID "ipn:42.0" -> explicitly advertised
        driver.local_node_id = Some("ipn:42.0".parse().unwrap());
        let wire_custom = driver.build_hello_wire(false, false);
        assert_eq!(
            dec.push_bytes(&wire_custom),
            vec![CsclFrame::Hello {
                version: CSCL_VERSION,
                reply_req: false,
                local_mru: 2048,
                node_eid: Some("ipn:42.0".to_string()),
            }]
        );
    }

    #[test]
    fn test_parse_monitor_gateway_beacon_and_passive_frames() {
        let beacon =
            "MONITOR DATAC16 STATION LAYOUT=2 CALL=k6orj FREQ=7102500 GRID=cm87 BW=2300 SNR=-4.5";
        let ev = parse_monitor_line(beacon, "F4JXQ").expect("expected beacon event");
        assert_eq!(ev.callsign, "K6ORJ");
        assert_eq!(ev.kind, MercuryHeardKind::Beacon);
        assert_eq!(ev.mode, "DATAC16");
        assert_eq!(ev.freq_hz, Some(7_102_500));
        assert_eq!(ev.grid.as_deref(), Some("CM87"));
        assert_eq!(ev.bw_hz, Some(2300));
        assert_eq!(ev.snr_db, Some(-4.5));

        // Partial beacon (no FREQ or GRID)
        let partial = "MONITOR DATAC16 STATION LAYOUT=2 CALL=VA3NB SNR=11.0";
        let ev2 = parse_monitor_line(partial, "F4JXQ").expect("expected partial beacon");
        assert_eq!(ev2.callsign, "VA3NB");
        assert_eq!(ev2.freq_hz, None);
        assert_eq!(ev2.grid, None);
        assert_eq!(ev2.snr_db, Some(11.0));

        // Passive CALL and CQ
        let call_line = "MONITOR DATAC16 CALL FROM=K7EK BW=2300 SID=42 SNR=18.1";
        let ev3 = parse_monitor_line(call_line, "F4JXQ").expect("expected CALL event");
        assert_eq!(ev3.kind, MercuryHeardKind::Call);
        assert_eq!(ev3.callsign, "K7EK");
        assert_eq!(ev3.bw_hz, Some(2300));

        let cq_line = "MONITOR DATAC16 CQ FROM=ON4KST BW=500 SNR=2.0";
        let ev4 = parse_monitor_line(cq_line, "F4JXQ").expect("expected CQ event");
        assert_eq!(ev4.kind, MercuryHeardKind::Cq);
        assert_eq!(ev4.callsign, "ON4KST");

        // Self-callsign and unknown layout ignored
        assert!(
            parse_monitor_line(
                "MONITOR DATAC16 STATION LAYOUT=2 CALL=f4jxq SNR=20.0",
                "F4JXQ"
            )
            .is_none()
        );
        assert!(
            parse_monitor_line("MONITOR DATAC16 STATION LAYOUT=1 CALL=K6ORJ", "F4JXQ").is_none()
        );
        assert!(
            parse_monitor_line("MONITOR DATAC16 ACCEPT BW=2300 SID=42 SNR=17.9", "F4JXQ").is_none()
        );

        // -0 SSID normalization on self-callsign
        assert!(
            parse_monitor_line("MONITOR DATAC16 STATION LAYOUT=2 CALL=F4JXQ-0", "F4JXQ").is_none()
        );
        assert!(
            parse_monitor_line("MONITOR DATAC16 STATION LAYOUT=2 CALL=F4JXQ", "F4JXQ-0").is_none()
        );

        // Invalid callsign, oversized mode, invalid grid, and non-finite SNR rejected
        assert!(
            parse_monitor_line(
                "MONITOR DATAC16 STATION LAYOUT=2 CALL=BAD\x1b[31m!",
                "F4JXQ"
            )
            .is_none()
        );
        assert!(
            parse_monitor_line(
                "MONITOR THIS_MODE_IS_WAY_TOO_LONG_TO_BE_VALID STATION LAYOUT=2 CALL=K6ORJ",
                "F4JXQ"
            )
            .is_none()
        );
        let ev_bad_extras = parse_monitor_line(
            "MONITOR DATAC16 STATION LAYOUT=2 CALL=K6ORJ GRID=X SNR=NaN",
            "F4JXQ",
        )
        .expect("valid callsign still parsed with bad optional fields stripped");
        assert_eq!(ev_bad_extras.grid, None);
        assert_eq!(ev_bad_extras.snr_db, None);
    }

    #[tokio::test]
    async fn test_handle_ctl_line_monitor_dispatch_and_disable() {
        let mut driver = make_test_driver();
        let mut heard_rx = driver.heard_tx.subscribe();
        let mut event_rx = driver.event_tx.subscribe();
        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, _ctl_frame_rx) = mpsc::channel(8);
        let mut pending_connect = None;
        let mut pending_disconnect = None;
        let mut session = SessionState::Disconnected;

        assert!(
            driver
                .handle_ctl_line(
                    "MONITOR DATAC16 STATION LAYOUT=2 CALL=K6ORJ FREQ=7102500 GRID=CM87 SNR=5.0",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_connect,
                    &mut pending_disconnect,
                )
                .await
        );

        let heard_ev = heard_rx.try_recv().expect("expected heard event");
        assert_eq!(heard_ev.callsign, "K6ORJ");
        let log_ev = event_rx.try_recv().expect("expected BEACON console event");
        assert_eq!(log_ev.tag, "BEACON");

        // When monitor_beacons is false, MONITOR lines are ignored.
        driver.config.monitor_beacons = false;
        assert!(
            driver
                .handle_ctl_line(
                    "MONITOR DATAC16 CALL FROM=VA3NB SNR=10.0",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_connect,
                    &mut pending_disconnect,
                )
                .await
        );
        assert!(heard_rx.try_recv().is_err());
        assert!(ctl_writer.is_empty());
    }

    #[tokio::test]
    async fn test_paused_driver_rejects_inbound_connected() {
        let mut driver = make_test_driver();
        driver.paused = true;
        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, mut ctl_frame_rx) = mpsc::channel(8);
        let mut pending_connect = None;
        let mut pending_disconnect = None;
        let mut session = SessionState::Disconnected;

        let keep_running = driver
            .handle_ctl_line(
                "CONNECTED F4JXQ STATB 2400",
                &mut session,
                &mut ctl_writer,
                &ctl_frame_tx,
                &mut pending_connect,
                &mut pending_disconnect,
            )
            .await;

        assert!(keep_running);
        assert!(matches!(session, SessionState::Disconnected));
        assert!(driver.dynamic_peers.is_empty());
        assert!(
            ctl_frame_rx.try_recv().is_err(),
            "CSCL data socket channel must not receive ASCII control commands"
        );
        assert_eq!(ctl_writer.as_slice(), b"ABORT\rDISCONNECT\rLISTEN OFF\r");
    }

    struct FailingCtlWriter {
        fail_on_flush_only: bool,
        written: Vec<u8>,
    }

    impl AsyncWrite for FailingCtlWriter {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.fail_on_flush_only {
                self.written.extend_from_slice(buf);
                std::task::Poll::Ready(Ok(buf.len()))
            } else {
                std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "control socket write failed",
                )))
            }
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "control socket flush failed",
            )))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn test_paused_driver_inbound_connected_ctl_write_error_breaks_session_loop() {
        for fail_on_flush_only in [false, true] {
            let mut driver = make_test_driver();
            driver.paused = true;
            let mut ctl_writer = FailingCtlWriter {
                fail_on_flush_only,
                written: Vec::new(),
            };
            let (ctl_frame_tx, mut ctl_frame_rx) = mpsc::channel(8);
            let mut pending_connect = None;
            let mut pending_disconnect = None;
            let mut session = SessionState::Disconnected;

            let keep_running = driver
                .handle_ctl_line(
                    "CONNECTED F4JXQ STATB 2400",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_connect,
                    &mut pending_disconnect,
                )
                .await;

            assert!(!keep_running);
            assert!(matches!(session, SessionState::Disconnected));
            assert!(driver.dynamic_peers.is_empty());
            assert!(
                ctl_frame_rx.try_recv().is_err(),
                "CSCL data socket channel must remain untouched on control write error"
            );
            if fail_on_flush_only {
                assert_eq!(
                    ctl_writer.written.as_slice(),
                    b"ABORT\rDISCONNECT\rLISTEN OFF\r"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_pause_command_ctl_write_error_breaks_session_loop() {
        for fail_on_flush_only in [false, true] {
            let mut driver = make_test_driver();
            let mut ctl_writer = FailingCtlWriter {
                fail_on_flush_only,
                written: Vec::new(),
            };
            let (data_frame_tx, mut data_frame_rx) = mpsc::channel(8);
            let (reply_tx, reply_rx) = oneshot::channel();
            let mut pending_connect = None;
            let mut pending_disconnect = None;
            let mut session = SessionState::Connecting {
                peer_callsign: "STATB".into(),
                entered_at: Instant::now(),
            };

            let keep_running = driver
                .handle_driver_command(
                    DriverCommand::Pause { reply: reply_tx },
                    &mut session,
                    &mut ctl_writer,
                    &data_frame_tx,
                    &mut pending_connect,
                    &mut pending_disconnect,
                )
                .await;

            assert!(!keep_running);
            assert!(driver.paused);
            assert!(matches!(session, SessionState::Disconnected));
            assert!(matches!(reply_rx.await, Ok(Ok(()))));
            assert!(data_frame_rx.try_recv().is_err());
            if fail_on_flush_only {
                assert_eq!(
                    ctl_writer.written.as_slice(),
                    b"ABORT\rDISCONNECT\rLISTEN OFF\r"
                );
            }
        }
    }

    fn make_connected_session_with_pending_ping(
        t_old: Instant,
        ping_nonce: u16,
        ping_retries: u8,
    ) -> SessionState {
        let mut cscl = Box::new(CsclSession::new());
        cscl.last_rx_activity = t_old;
        cscl.ping_pending = Some((ping_nonce, t_old));
        cscl.ping_retries = ping_retries;
        SessionState::Connected {
            peer_callsign: "STATB".into(),
            peer_node_id: NodeId::Dtn(hardy_bpv7::eid::DtnNodeId {
                node_name: Box::from("statb"),
            }),
            last_activity: t_old,
            cscl,
        }
    }

    #[tokio::test]
    async fn test_data_rx_activity_resets_keepalive_state_and_prevents_teardown()
    -> std::result::Result<(), &'static str> {
        let mut driver = make_test_driver();
        driver.config.idle_timeout = None;
        let t_idle = driver
            .config
            .cscl
            .keepalive_idle
            .ok_or("default keepalive_idle must be enabled")?;
        let max_retries = driver.config.cscl.keepalive_max_retries;
        assert!(max_retries > 0);

        let t_old = Instant::now();
        tokio::time::sleep(Duration::from_millis(2)).await;

        let mut session = make_connected_session_with_pending_ping(t_old, 0x1234, max_retries);
        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, mut ctl_frame_rx) = mpsc::channel(8);
        let (data_frame_tx, _data_frame_rx) = mpsc::channel(8);
        let (dispatch_done_tx, _dispatch_done_rx) = mpsc::channel(8);
        let mut pending_connect = None;
        let mut pending_disconnect = None;

        // Inbound byte activity clears pending ping + retries and updates timestamps.
        let keep_running = driver
            .handle_data_rx_event(
                DataRxEvent::Activity,
                &mut session,
                &ctl_frame_tx,
                &data_frame_tx,
                &dispatch_done_tx,
            )
            .await;
        assert!(keep_running);

        let activity_at = match &session {
            SessionState::Connected {
                last_activity,
                cscl,
                ..
            } => {
                assert!(cscl.ping_pending.is_none());
                assert_eq!(cscl.ping_retries, 0);
                assert!(cscl.last_rx_activity > t_old);
                assert_eq!(*last_activity, cscl.last_rx_activity);
                cscl.last_rx_activity
            }
            _ => return Err("expected Connected session after DataRxEvent::Activity"),
        };

        // Real-clock tick immediately after activity must neither retry nor tear down.
        let keep_running = driver
            .handle_periodic_tick(
                &mut session,
                &mut ctl_writer,
                &ctl_frame_tx,
                &data_frame_tx,
                &mut pending_connect,
                &mut pending_disconnect,
            )
            .await;
        assert!(keep_running);
        assert!(ctl_writer.is_empty());
        assert!(ctl_frame_rx.try_recv().is_err());

        // Tick just before t_idle elapses from activity_at must also stay quiet.
        let before_idle = activity_at + t_idle.saturating_sub(Duration::from_secs(1));
        let keep_running = driver
            .handle_periodic_tick_at(
                before_idle,
                &mut session,
                &mut ctl_writer,
                &ctl_frame_tx,
                &data_frame_tx,
                &mut pending_connect,
                &mut pending_disconnect,
            )
            .await;
        assert!(keep_running);
        assert!(ctl_writer.is_empty());
        assert!(ctl_frame_rx.try_recv().is_err());
        match &session {
            SessionState::Connected { cscl, .. } => {
                assert!(cscl.ping_pending.is_none());
                assert_eq!(cscl.ping_retries, 0);
            }
            _ => return Err("expected Connected session before t_idle elapsed"),
        }

        // Once a full t_idle passes without further bytes, a fresh PING probe starts at retry 1
        // instead of immediately tearing down the link.
        let at_idle = activity_at + t_idle;
        let keep_running = driver
            .handle_periodic_tick_at(
                at_idle,
                &mut session,
                &mut ctl_writer,
                &ctl_frame_tx,
                &data_frame_tx,
                &mut pending_connect,
                &mut pending_disconnect,
            )
            .await;
        assert!(keep_running);
        assert!(ctl_writer.is_empty());

        let fresh_nonce = match &session {
            SessionState::Connected { cscl, .. } => {
                assert_eq!(cscl.ping_retries, 1);
                let Some((nonce, sent_at)) = cscl.ping_pending else {
                    return Err("expected ping_pending to be populated on fresh PING");
                };
                assert_eq!(sent_at, at_idle);
                nonce
            }
            _ => return Err("expected Connected session after fresh PING"),
        };

        let Ok(ping_wire) = ctl_frame_rx.try_recv() else {
            return Err("expected FRAME_PING to be queued on control frame channel");
        };
        let mut decoder = CsclStreamDecoder::new(2048);
        assert_eq!(
            decoder.push_bytes(&ping_wire),
            vec![CsclFrame::Ping { nonce: fresh_nonce }]
        );

        // Inbound byte activity clears the new pending PING, and a subsequent late FRAME_PONG
        // must be safely ignored without error or state corruption.
        assert!(
            driver
                .handle_data_rx_event(
                    DataRxEvent::Activity,
                    &mut session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        match &session {
            SessionState::Connected { cscl, .. } => {
                assert!(cscl.ping_pending.is_none());
                assert_eq!(cscl.ping_retries, 0);
            }
            _ => return Err("expected Connected session after second DataRxEvent::Activity"),
        }
        assert!(
            driver
                .handle_data_rx_event(
                    DataRxEvent::Frame(CsclFrame::Pong { nonce: fresh_nonce }),
                    &mut session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );

        match &session {
            SessionState::Connected { cscl, .. } => {
                assert!(cscl.ping_pending.is_none());
                assert_eq!(cscl.ping_retries, 0);
            }
            _ => return Err("expected Connected session after late FRAME_PONG"),
        }
        assert!(ctl_frame_rx.try_recv().is_err());
        assert!(ctl_writer.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_keepalive_tears_down_when_ping_unanswered_without_activity()
    -> std::result::Result<(), &'static str> {
        let mut driver = make_test_driver();
        driver.config.idle_timeout = None;
        let t_idle = driver
            .config
            .cscl
            .keepalive_idle
            .ok_or("default keepalive_idle must be enabled")?;
        let max_retries = driver.config.cscl.keepalive_max_retries;

        let t_old = Instant::now();
        let mut session = make_connected_session_with_pending_ping(t_old, 0x1234, max_retries);
        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, mut ctl_frame_rx) = mpsc::channel(8);
        let (data_frame_tx, _data_frame_rx) = mpsc::channel(8);
        let mut pending_connect = None;
        let mut pending_disconnect = None;

        let keep_running = driver
            .handle_periodic_tick_at(
                t_old + t_idle,
                &mut session,
                &mut ctl_writer,
                &ctl_frame_tx,
                &data_frame_tx,
                &mut pending_connect,
                &mut pending_disconnect,
            )
            .await;

        assert!(!keep_running);
        assert!(matches!(session, SessionState::Disconnecting { .. }));
        assert_eq!(ctl_writer.as_slice(), b"DISCONNECT\r");
        assert!(ctl_frame_rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_data_rx_activity_and_late_pong_in_non_connected_states()
    -> std::result::Result<(), &'static str> {
        let mut driver = make_test_driver();
        let (ctl_frame_tx, mut ctl_frame_rx) = mpsc::channel(8);
        let (data_frame_tx, _data_frame_rx) = mpsc::channel(8);
        let (dispatch_done_tx, _dispatch_done_rx) = mpsc::channel(8);

        let t_old = Instant::now();
        tokio::time::sleep(Duration::from_millis(2)).await;
        let mut cscl = Box::new(CsclSession::new());
        cscl.last_rx_activity = t_old;
        cscl.ping_pending = Some((0xABCD, t_old));
        cscl.ping_retries = 2;

        let mut disconnecting = SessionState::Disconnecting {
            peer_callsign: Some("STATB".into()),
            peer_node_id: Some(NodeId::Dtn(hardy_bpv7::eid::DtnNodeId {
                node_name: Box::from("statb"),
            })),
            entered_at: t_old,
            cscl: Some(cscl),
        };

        assert!(
            driver
                .handle_data_rx_event(
                    DataRxEvent::Activity,
                    &mut disconnecting,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        match &disconnecting {
            SessionState::Disconnecting {
                cscl: Some(cscl), ..
            } => {
                assert!(cscl.ping_pending.is_none());
                assert_eq!(cscl.ping_retries, 0);
                assert!(cscl.last_rx_activity > t_old);
            }
            _ => return Err("expected Disconnecting session with active CSCL state"),
        }

        let mut disconnected = SessionState::Disconnected;
        assert!(
            driver
                .handle_data_rx_event(
                    DataRxEvent::Activity,
                    &mut disconnected,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        assert!(
            driver
                .handle_data_rx_event(
                    DataRxEvent::Frame(CsclFrame::Pong { nonce: 0xABCD }),
                    &mut disconnected,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        assert_eq!(disconnected, SessionState::Disconnected);
        assert!(ctl_frame_rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_inbound_dispatch_hard_cap_and_bounded_tx_queue() {
        let mut driver = make_test_driver();
        let (ctl_frame_tx, mut ctl_frame_rx) = mpsc::channel(32);
        let (data_frame_tx, _data_frame_rx) = mpsc::channel(32);
        let (dispatch_done_tx, _dispatch_done_rx) = mpsc::channel(32);

        let mut cscl = Box::new(CsclSession::new());
        cscl.pending_dispatches = MAX_INBOUND_DISPATCHES;
        let mut session = SessionState::Connected {
            peer_callsign: "STATB".into(),
            peer_node_id: NodeId::Dtn(hardy_bpv7::eid::DtnNodeId {
                node_name: Box::from("statb"),
            }),
            last_activity: Instant::now(),
            cscl,
        };

        // At MAX_INBOUND_DISPATCHES, incoming FRAME_DATA must be dropped (not spawned)
        // and must emit FRAME_BACKPRESSURE.
        assert!(
            driver
                .handle_cscl_frame(
                    CsclFrame::Data {
                        ack_req: true,
                        seq: 1,
                        payload: Bytes::from_static(b"overload"),
                    },
                    &mut session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        match &session {
            SessionState::Connected { cscl, .. } => {
                assert_eq!(cscl.pending_dispatches, MAX_INBOUND_DISPATCHES);
                assert_eq!(cscl.tx_queue.capacity(), MAX_TX_QUEUE);
            }
            _ => unreachable!("expected connected session"),
        }
        let bp_wire = ctl_frame_rx
            .try_recv()
            .expect("expected FRAME_BACKPRESSURE");
        let mut dec = CsclStreamDecoder::new(2048);
        assert!(matches!(
            dec.push_bytes(&bp_wire).as_slice(),
            [CsclFrame::Backpressure { .. }]
        ));

        // Verify tx_queue rejects once full (BoundedVecDeque::capacity == MAX_TX_QUEUE).
        if let SessionState::Connected { ref mut cscl, .. } = session {
            cscl.in_flight = Some(InFlightBundle {
                bundle_id: Id::default(),
                seq: 0,
                payload: Bytes::from_static(b"in-flight"),
                wire_len: 16,
                sent_at: Instant::now(),
                retries: 0,
                peak_buffer: 0,
                last_progress_milestone: 0,
                waiting_ack_logged: false,
            });
        }
        let mut ctl_writer = Vec::new();
        let mut pending_conn = None;
        let mut pending_disc = None;
        for _ in 0..MAX_TX_QUEUE {
            let (tx, rx) = oneshot::channel();
            assert!(
                driver
                    .handle_driver_command(
                        DriverCommand::ForwardBundle {
                            bundle_id: Id::default(),
                            target_callsign: "STATB".into(),
                            data: Bytes::from_static(b"queued"),
                            reply: tx,
                        },
                        &mut session,
                        &mut ctl_writer,
                        &data_frame_tx,
                        &mut pending_conn,
                        &mut pending_disc,
                    )
                    .await
            );
            assert!(matches!(rx.await, Ok(Ok(ForwardBundleResult::Accepted))));
        }

        let (tx, rx) = oneshot::channel();
        assert!(
            driver
                .handle_driver_command(
                    DriverCommand::ForwardBundle {
                        bundle_id: Id::default(),
                        target_callsign: "STATB".into(),
                        data: Bytes::from_static(b"overflow"),
                        reply: tx,
                    },
                    &mut session,
                    &mut ctl_writer,
                    &data_frame_tx,
                    &mut pending_conn,
                    &mut pending_disc,
                )
                .await
        );
        assert!(matches!(rx.await, Ok(Err(Error::Busy))));
    }

    #[tokio::test]
    async fn test_frame_hello_cannot_overwrite_static_peer_or_spoof_node_id() {
        struct RecordingSink {
            added: std::sync::Mutex<Vec<(ClaAddress, Vec<NodeId>)>>,
        }
        #[async_trait]
        impl Sink for RecordingSink {
            async fn unregister(&self) {}
            async fn dispatch(
                &self,
                _peer: Option<&NodeId>,
                _peer_addr: Option<&ClaAddress>,
                _bundle: &mut dyn Receiver<Segment>,
            ) -> ClaResult<Acceptance> {
                Ok(Acceptance::Accepted)
            }
            async fn add_peer(&self, cla_addr: ClaAddress, node_ids: &[NodeId]) -> ClaResult<bool> {
                self.added
                    .lock()
                    .unwrap()
                    .push((cla_addr, node_ids.to_vec()));
                Ok(true)
            }
            async fn remove_peer(&self, _cla_addr: &ClaAddress) -> ClaResult<bool> {
                Ok(true)
            }
            async fn transfer_outcome(
                &self,
                _bundle: &Id,
                _outcome: TransferOutcome,
            ) -> ClaResult<()> {
                Ok(())
            }
        }

        let sink = Arc::new(RecordingSink {
            added: std::sync::Mutex::new(Vec::new()),
        });
        let f4aaa_nid: NodeId = "dtn://f4aaa/".parse().unwrap();
        let gateway_nid: NodeId = "dtn://gateway/".parse().unwrap();

        let (_tx, rx) = mpsc::channel(8);
        let (tel_tx, _tel_rx) = watch::channel(MercuryDriverSnapshot::default());
        let (event_tx, _) = broadcast::channel(16);
        let (heard_tx, _) = broadcast::channel(16);
        let config = Config {
            my_callsign: "F4JXQ".into(),
            peers: vec![PeerEntry {
                callsign: "F4AAA".into(),
                node_id: Some(f4aaa_nid.clone()),
            }],
            ..Default::default()
        };
        let mut static_peers = HashMap::new();
        static_peers.insert("F4AAA".to_string(), f4aaa_nid.clone());

        let mut driver = Driver {
            config,
            local_node_id: Some("dtn://f4jxq/".parse().unwrap()),
            sink: sink.clone(),
            tasks: Arc::new(TaskPool::new()),
            cmd_rx: rx,
            static_peers,
            dynamic_peers: HashMap::new(),
            dynamic_peers_order: VecDeque::new(),
            telemetry_tx: tel_tx,
            event_tx,
            heard_tx,
            last_logged_snr: None,
            last_logged_ptt: None,
            paused: false,
        };

        let (ctl_frame_tx, _ctl_frame_rx) = mpsc::channel(8);
        let (data_frame_tx, _data_frame_rx) = mpsc::channel(8);
        let (dispatch_done_tx, _dispatch_done_rx) = mpsc::channel(8);

        let mut session = SessionState::Connected {
            peer_callsign: "F4AAA".into(),
            peer_node_id: f4aaa_nid.clone(),
            last_activity: Instant::now(),
            cscl: Box::new(CsclSession::new()),
        };

        // 1. Static peer F4AAA sending spoofed FRAME_HELLO("dtn://gateway/") must be rejected
        assert!(
            driver
                .handle_cscl_frame(
                    CsclFrame::Hello {
                        version: CSCL_VERSION,
                        reply_req: false,
                        local_mru: 2048,
                        node_eid: Some("dtn://gateway/".to_string()),
                    },
                    &mut session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );

        let added = sink.added.lock().unwrap().clone();
        assert!(
            !added.iter().any(|(_, nids)| nids.contains(&gateway_nid)),
            "add_peer must NOT be called with spoofed dtn://gateway/; got {added:?}"
        );
        assert_eq!(
            driver.static_peers.get("F4AAA"),
            Some(&f4aaa_nid),
            "static peer F4AAA NodeId must remain dtn://f4aaa/"
        );
        match &session {
            SessionState::Connected { peer_node_id, .. } => {
                assert_eq!(peer_node_id, &f4aaa_nid);
            }
            _ => panic!("expected connected session"),
        }

        // 2. Dynamic peer F4BBB sending spoofed FRAME_HELLO("dtn://gateway/") must also be rejected by default
        let f4bbb_nid: NodeId = "dtn://f4bbb/".parse().unwrap();
        driver
            .dynamic_peers
            .insert("F4BBB".to_string(), f4bbb_nid.clone());
        let mut dyn_session = SessionState::Connected {
            peer_callsign: "F4BBB".into(),
            peer_node_id: f4bbb_nid.clone(),
            last_activity: Instant::now(),
            cscl: Box::new(CsclSession::new()),
        };
        assert!(
            driver
                .handle_cscl_frame(
                    CsclFrame::Hello {
                        version: CSCL_VERSION,
                        reply_req: false,
                        local_mru: 2048,
                        node_eid: Some("dtn://gateway/".to_string()),
                    },
                    &mut dyn_session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        let added = sink.added.lock().unwrap().clone();
        assert!(
            !added.iter().any(|(_, nids)| nids.contains(&gateway_nid)),
            "add_peer must NOT be called with unverified dtn://gateway/ for dynamic peer"
        );
        assert_eq!(driver.dynamic_peers.get("F4BBB"), Some(&f4bbb_nid));

        // 3. Even with allow_hello_eid_override=true:
        //    - static peer F4AAA still rejects dtn://gateway/
        //    - dynamic peer F4CCC accepts first HELLO override without poisoning dynamic_peers,
        //      and rejects any NodeId change on a second HELLO in the same session.
        driver.config.allow_hello_eid_override = true;
        let mut static_session2 = SessionState::Connected {
            peer_callsign: "F4AAA".into(),
            peer_node_id: f4aaa_nid.clone(),
            last_activity: Instant::now(),
            cscl: Box::new(CsclSession::new()),
        };
        assert!(
            driver
                .handle_cscl_frame(
                    CsclFrame::Hello {
                        version: CSCL_VERSION,
                        reply_req: false,
                        local_mru: 2048,
                        node_eid: Some("dtn://gateway/".to_string()),
                    },
                    &mut static_session2,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        assert_eq!(driver.static_peers.get("F4AAA"), Some(&f4aaa_nid));
        assert!(
            !sink
                .added
                .lock()
                .unwrap()
                .iter()
                .any(|(_, nids)| nids.contains(&gateway_nid))
        );

        let f4ccc_nid: NodeId = "dtn://f4ccc/".parse().unwrap();
        let custom_nid: NodeId = "dtn://custom/".parse().unwrap();
        driver
            .dynamic_peers
            .insert("F4CCC".to_string(), f4ccc_nid.clone());
        let mut optin_session = SessionState::Connected {
            peer_callsign: "F4CCC".into(),
            peer_node_id: f4ccc_nid.clone(),
            last_activity: Instant::now(),
            cscl: Box::new(CsclSession::new()),
        };
        assert!(
            driver
                .handle_cscl_frame(
                    CsclFrame::Hello {
                        version: CSCL_VERSION,
                        reply_req: false,
                        local_mru: 2048,
                        node_eid: Some("dtn://custom/".to_string()),
                    },
                    &mut optin_session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        // Session updated, but dynamic_peers NOT poisoned with unverified NodeId
        assert_eq!(driver.dynamic_peers.get("F4CCC"), Some(&f4ccc_nid));
        match &optin_session {
            SessionState::Connected { peer_node_id, .. } => assert_eq!(peer_node_id, &custom_nid),
            _ => panic!("expected connected session"),
        }

        // Second HELLO in the same session cannot switch NodeId
        assert!(
            driver
                .handle_cscl_frame(
                    CsclFrame::Hello {
                        version: CSCL_VERSION,
                        reply_req: false,
                        local_mru: 2048,
                        node_eid: Some("dtn://gateway/".to_string()),
                    },
                    &mut optin_session,
                    &ctl_frame_tx,
                    &data_frame_tx,
                    &dispatch_done_tx,
                )
                .await
        );
        match &optin_session {
            SessionState::Connected { peer_node_id, .. } => assert_eq!(peer_node_id, &custom_nid),
            _ => panic!("expected connected session"),
        }
        assert!(
            !sink
                .added
                .lock()
                .unwrap()
                .iter()
                .any(|(_, nids)| nids.contains(&gateway_nid))
        );
    }

    #[tokio::test]
    async fn test_dynamic_peer_lru_eviction_preserves_static_and_disconnects_on_reject() {
        let mut driver = make_test_driver();
        driver.config.max_dynamic_peers = 4;
        let static_nid: NodeId = "dtn://f4stat/".parse().unwrap();
        driver.config.peers.push(PeerEntry {
            callsign: "F4STAT".into(),
            node_id: Some(static_nid.clone()),
        });
        driver
            .static_peers
            .insert("F4STAT".to_string(), static_nid.clone());

        let mut ctl_writer = Vec::new();
        let (ctl_frame_tx, _ctl_frame_rx) = mpsc::channel(512);
        let mut session = SessionState::Disconnected;
        let mut pending_conn = None;
        let mut pending_disc = None;

        // 1. Rejected CONNECTED must send DISCONNECT\r to TNC
        assert!(
            driver
                .handle_ctl_line(
                    "CONNECTED F4JXQ BAD-99",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_conn,
                    &mut pending_disc,
                )
                .await
        );
        assert_eq!(
            ctl_writer.as_slice(),
            b"DISCONNECT\r",
            "rejected CONNECTED must send DISCONNECT\\r to TNC"
        );
        ctl_writer.clear();

        // 2. 260 distinct dynamic peers with max_dynamic_peers = 4: 5th, 6th, ..., 260th peers
        //    must all establish a session via LRU eviction without ever evicting static F4STAT.
        for i in 1..=260usize {
            let call = format!("DY{i:04}");
            let line = format!("CONNECTED F4JXQ {call}");
            assert!(
                driver
                    .handle_ctl_line(
                        &line,
                        &mut session,
                        &mut ctl_writer,
                        &ctl_frame_tx,
                        &mut pending_conn,
                        &mut pending_disc,
                    )
                    .await
            );
            match &session {
                SessionState::Connected { peer_callsign, .. } => {
                    assert_eq!(
                        peer_callsign, &call,
                        "dynamic peer #{i} ({call}) must be able to establish a session"
                    );
                }
                other => panic!("expected Connected for {call}, got {other:?}"),
            }
            assert!(
                driver.dynamic_peers.len() <= 4,
                "dynamic_peers exceeded max_dynamic_peers=4: {}",
                driver.dynamic_peers.len()
            );
            assert_eq!(
                driver.static_peers.get("F4STAT"),
                Some(&static_nid),
                "static peer F4STAT must remain intact"
            );
        }
        assert_eq!(driver.dynamic_peers.len(), 4);
        assert!(ctl_writer.is_empty());

        // 3. Static peer F4STAT can still connect even when dynamic_peers is disabled (cap = 0),
        //    while an unknown dynamic peer is rejected with DISCONNECT\r.
        driver.config.max_dynamic_peers = 0;
        driver.dynamic_peers.clear();
        driver.dynamic_peers_order.clear();
        session = SessionState::Disconnected;
        assert!(
            driver
                .handle_ctl_line(
                    "CONNECTED F4JXQ F4STAT",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_conn,
                    &mut pending_disc,
                )
                .await
        );
        assert!(matches!(
            &session,
            SessionState::Connected { peer_callsign, peer_node_id, .. }
                if peer_callsign == "F4STAT" && peer_node_id == &static_nid
        ));
        assert!(ctl_writer.is_empty());

        session = SessionState::Disconnected;
        assert!(
            driver
                .handle_ctl_line(
                    "CONNECTED F4JXQ F4NEW",
                    &mut session,
                    &mut ctl_writer,
                    &ctl_frame_tx,
                    &mut pending_conn,
                    &mut pending_disc,
                )
                .await
        );
        assert_eq!(session, SessionState::Disconnected);
        assert_eq!(ctl_writer.as_slice(), b"DISCONNECT\r");
    }
}
