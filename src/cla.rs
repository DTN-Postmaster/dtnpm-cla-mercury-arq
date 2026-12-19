//! BPA Convergence Layer Adapter implementation for Mercury connected ARQ mode.

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;

use tokio::sync::{RwLock, broadcast, mpsc, oneshot, watch};
use tracing::{debug, info};

use hardy_async::TaskPool;
use hardy_bpa::async_trait;
use hardy_bpa::cla::{
    Cla, ClaAddress, ClaInit, ForwardBundleResult, Result as ClaResult, Segment, Sink,
};
use hardy_bpa::stream::{Receiver, buffer_stream};
use hardy_bpv7::bundle::Id;
use hardy_bpv7::eid::NodeId;

use crate::config::{
    Config, DEFAULT_CONNECT_TIMEOUT, PeerEntry, is_valid_callsign, normalize_callsign,
};
use crate::driver::{
    Driver, DriverCommand, MercuryDriverSnapshot, MercuryEvent, MercuryHeardEvent,
    cla_address_to_callsign,
};
use crate::error::{Error, Result};

struct ClaInner {
    sink: Arc<dyn Sink>,
    tasks: Arc<TaskPool>,
    cmd_tx: mpsc::Sender<DriverCommand>,
    telemetry_rx: watch::Receiver<MercuryDriverSnapshot>,
    _driver_handle: tokio::task::JoinHandle<()>,
}

/// The Mercury Connected ARQ Convergence Layer Adapter.
#[derive(Clone)]
pub struct MercuryCla {
    config: Config,
    event_tx: broadcast::Sender<MercuryEvent>,
    heard_tx: broadcast::Sender<MercuryHeardEvent>,
    inner: Arc<RwLock<Option<ClaInner>>>,
    initial_paused: Arc<std::sync::atomic::AtomicBool>,
}

impl MercuryCla {
    /// Creates a new Mercury CLA instance with the given configuration.
    #[must_use]
    pub fn new(config: Config) -> Self {
        let (event_tx, _) = broadcast::channel(128);
        let (heard_tx, _) = broadcast::channel(128);
        Self {
            config,
            event_tx,
            heard_tx,
            inner: Arc::new(RwLock::new(None)),
            initial_paused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Configures whether the driver starts dormant/paused before `on_register` is called.
    pub fn set_initial_paused(&self, paused: bool) {
        self.initial_paused
            .store(paused, std::sync::atomic::Ordering::Release);
    }

    /// Subscribes to structured CSCL + Mercury TNC events (`TNC`, `CSCL`).
    #[must_use]
    pub fn subscribe_events(&self) -> broadcast::Receiver<MercuryEvent> {
        self.event_tx.subscribe()
    }

    /// Subscribes to passive RF / gateway beacon heard events from Mercury `MONITOR` mode.
    #[must_use]
    pub fn subscribe_heard(&self) -> broadcast::Receiver<MercuryHeardEvent> {
        self.heard_tx.subscribe()
    }

    /// Returns the initialisation parameters for registering this CLA with the BPA.
    ///
    /// Declares `max_bundle_size` from [`crate::CsclConfig::effective_local_mru`] as this CLA's
    /// pre-registration inbound receive limit (per `hardy_bpa::cla::ClaInit`, the BPA folds it
    /// with its own cap and reports the effective receive limit back via [`Cla::on_register`],
    /// where `MercuryCla` clamps its advertised `FRAME_HELLO` MRU and `CsclStreamDecoder` bound).
    /// Outbound forwarding is not gated by `ClaInit::max_bundle_size`; [`Cla::forward`]
    /// independently enforces [`crate::CsclConfig::effective_max_tx_mru`] (and active sessions
    /// further cap outbound transfers to `min(effective_max_tx_mru(), peer_mru)`).
    #[must_use]
    pub fn cla_init(&self) -> ClaInit {
        ClaInit {
            address_type: None,
            lane_count: NonZeroU32::new(1),
            max_bundle_size: NonZeroU64::new(u64::from(self.config.cscl.effective_local_mru())),
        }
    }

    /// Proactively initiates an ARQ connection to the remote station.
    pub async fn connect_peer(&self, callsign: &str, node_id: Option<NodeId>) -> Result<()> {
        let normalized = normalize_callsign(callsign);
        if !is_valid_callsign(&normalized) {
            return Err(Error::InvalidCallsign(callsign.to_string()));
        }
        let (cmd_tx, node_id) = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            let effective_node_id = if let Some(nid) = node_id {
                nid
            } else {
                let uri = format!("dtn://{}/", normalized.to_lowercase());
                uri.parse()
                    .map_err(|e| Error::InvalidConfig(format!("Invalid node EID: {e}")))?
            };
            (inner.cmd_tx.clone(), effective_node_id)
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(DriverCommand::Connect {
                callsign: normalized,
                node_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::DriverClosed)?;

        let timeout = self
            .config
            .connect_timeout
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT);
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(Error::DriverClosed),
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Disconnects any active ARQ session (bounded by `disconnect_timeout`, default 90s).
    pub async fn disconnect(&self) -> Result<()> {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            inner.cmd_tx.clone()
        };

        let timeout = self
            .config
            .disconnect_timeout
            .unwrap_or(std::time::Duration::from_secs(90));
        let (reply_tx, reply_rx) = oneshot::channel();
        match tokio::time::timeout(timeout, async {
            cmd_tx
                .send(DriverCommand::Disconnect { reply: reply_tx })
                .await
                .map_err(|_| Error::DriverClosed)?;
            reply_rx.await.map_err(|_| Error::DriverClosed)?
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Checks if the CLA currently has an active ARQ session.
    pub async fn is_connected(&self) -> bool {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            if let Some(inner) = inner_guard.as_ref() {
                inner.cmd_tx.clone()
            } else {
                return false;
            }
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        if cmd_tx
            .send(DriverCommand::IsConnected { reply: reply_tx })
            .await
            .is_err()
        {
            return false;
        }
        reply_rx.await.unwrap_or(false)
    }

    /// Registers a peer mapping dynamically.
    pub async fn register_peer(&self, peer: PeerEntry) -> Result<()> {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            inner.cmd_tx.clone()
        };

        cmd_tx
            .send(DriverCommand::RegisterPeer { peer })
            .await
            .map_err(|_| Error::DriverClosed)
    }

    /// Immediately aborts any active call/session (`ABORT\rDISCONNECT\r`).
    pub async fn abort(&self) -> Result<()> {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            inner.cmd_tx.clone()
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        match tokio::time::timeout(std::time::Duration::from_secs(2), async {
            cmd_tx
                .send(DriverCommand::Abort { reply: reply_tx })
                .await
                .map_err(|_| Error::DriverClosed)?;
            reply_rx.await.map_err(|_| Error::DriverClosed)?
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Pauses the driver (`PAUSED_BY_USER`): aborts active TX/session, sends `LISTEN OFF\r`,
    /// rejects inbound connections, and resets reconnect backoff.
    pub async fn pause(&self) -> Result<()> {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            inner.cmd_tx.clone()
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        match tokio::time::timeout(std::time::Duration::from_secs(2), async {
            cmd_tx
                .send(DriverCommand::Pause { reply: reply_tx })
                .await
                .map_err(|_| Error::DriverClosed)?;
            reply_rx.await.map_err(|_| Error::DriverClosed)?
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Resumes the driver from `PAUSED_BY_USER`, re-enabling `LISTEN ON\r` and resetting backoff.
    pub async fn resume(&self) -> Result<()> {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            inner.cmd_tx.clone()
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        match tokio::time::timeout(std::time::Duration::from_secs(2), async {
            cmd_tx
                .send(DriverCommand::Resume { reply: reply_tx })
                .await
                .map_err(|_| Error::DriverClosed)?;
            reply_rx.await.map_err(|_| Error::DriverClosed)?
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Sends a sanitized raw control command to the Mercury TNC.
    pub async fn send_raw_command(&self, command: &str) -> Result<()> {
        let trimmed = command.trim();
        if trimmed.is_empty() || trimmed.len() > 256 || trimmed.chars().any(|c| c.is_control()) {
            return Err(Error::Control("Invalid or unsafe raw command".into()));
        }
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard.as_ref().ok_or(Error::NotRegistered)?;
            inner.cmd_tx.clone()
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(DriverCommand::SendRawCommand {
                command: trimmed.to_string(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::DriverClosed)?;
        match tokio::time::timeout(std::time::Duration::from_secs(5), reply_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(Error::DriverClosed),
            Err(_) => Err(Error::Timeout),
        }
    }

    /// Returns the latest telemetry snapshot from the Mercury driver.
    pub async fn telemetry_snapshot(&self) -> MercuryDriverSnapshot {
        let inner_guard = self.inner.read().await;
        if let Some(ref inner) = *inner_guard {
            inner.telemetry_rx.borrow().clone()
        } else {
            MercuryDriverSnapshot::default()
        }
    }

    /// Unregisters this CLA from the BPA and shuts down the background driver.
    pub async fn unregister(&self) {
        let inner = {
            let mut inner_guard = self.inner.write().await;
            inner_guard.take()
        };
        if let Some(inner) = inner {
            inner.sink.unregister().await;
            let _ = inner.cmd_tx.send(DriverCommand::Shutdown).await;
            let _ = inner._driver_handle.await;
            inner.tasks.shutdown().await;
        }
    }
}

/// Returns a driver configuration whose CSCL inbound receive MRU (`local_mru`) is clamped to
/// the BPA-negotiated `max_bundle_size` cap while preserving `effective_max_tx_mru()`.
fn clamp_driver_receive_mru(config: &Config, max_bundle_size: Option<NonZeroU64>) -> Config {
    let mut driver_config = config.clone();
    let Some(cap) = max_bundle_size else {
        return driver_config;
    };

    let configured_rx = driver_config.cscl.effective_local_mru();
    let configured_tx = driver_config.cscl.effective_max_tx_mru();
    let clamped_rx =
        u16::try_from(cap.get().min(u64::from(configured_rx))).unwrap_or(configured_rx);
    if clamped_rx < configured_rx {
        info!(
            configured_local_mru = configured_rx,
            bpa_max_bundle_size = cap.get(),
            effective_local_mru = clamped_rx,
            "clamping Mercury CSCL receive MRU to BPA max_bundle_size"
        );
        // Pin max_tx_mru before lowering local_mru so implicit max_tx_mru (None / Some(0))
        // does not unintentionally shrink the outbound forwarding limit.
        driver_config.cscl.max_tx_mru = Some(configured_tx);
        driver_config.cscl.local_mru = clamped_rx;
    }
    driver_config
}

#[async_trait]
impl Cla for MercuryCla {
    async fn on_register(
        &self,
        sink: Box<dyn Sink>,
        node_ids: &[NodeId],
        max_bundle_size: Option<NonZeroU64>,
    ) {
        info!("registering Mercury ARQ CLA with BPA");
        let sink: Arc<dyn Sink> = sink.into();
        let tasks = Arc::new(TaskPool::new());
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (telemetry_tx, telemetry_rx) = watch::channel(MercuryDriverSnapshot::default());
        let local_node_id = node_ids.first().cloned();
        let driver_config = clamp_driver_receive_mru(&self.config, max_bundle_size);

        let driver_handle = Driver::spawn(
            driver_config,
            local_node_id,
            sink.clone(),
            tasks.clone(),
            cmd_rx,
            telemetry_tx,
            self.event_tx.clone(),
            self.heard_tx.clone(),
            self.initial_paused
                .load(std::sync::atomic::Ordering::Acquire),
        );

        let mut inner_guard = self.inner.write().await;
        *inner_guard = Some(ClaInner {
            sink,
            tasks,
            cmd_tx,
            telemetry_rx,
            _driver_handle: driver_handle,
        });
    }

    async fn on_unregister(&self) {
        info!("unregistering Mercury ARQ CLA from BPA");
        let inner = {
            let mut inner_guard = self.inner.write().await;
            inner_guard.take()
        };
        if let Some(inner) = inner {
            let _ = inner.cmd_tx.send(DriverCommand::Shutdown).await;
            let _ = inner._driver_handle.await;
            inner.tasks.shutdown().await;
        }
    }

    async fn forward(
        &self,
        _lane: Option<u32>,
        cla_addr: &ClaAddress,
        bundle_id: &Id,
        total_len: u64,
        stream: &mut dyn Receiver<Segment>,
    ) -> ClaResult<ForwardBundleResult> {
        let cmd_tx = {
            let inner_guard = self.inner.read().await;
            let inner = inner_guard
                .as_ref()
                .ok_or(hardy_bpa::cla::Error::Disconnected)?;
            inner.cmd_tx.clone()
        };

        let max_tx = u64::from(self.config.cscl.effective_max_tx_mru());
        if total_len > max_tx {
            return Err(hardy_bpa::cla::Error::from(Error::PayloadTooLarge {
                size: total_len,
                max: max_tx,
            }));
        }

        let Some(target_callsign) = cla_address_to_callsign(cla_addr) else {
            return Ok(ForwardBundleResult::NoNeighbour);
        };

        let bundle_bytes = buffer_stream(stream, total_len)
            .await
            .map_err(crate::error::Error::Buffer)?;

        debug!(
            "forwarding bundle {bundle_id} ({} bytes) for {target_callsign} over Mercury ARQ CSCL",
            bundle_bytes.len()
        );

        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(DriverCommand::ForwardBundle {
                bundle_id: bundle_id.clone(),
                target_callsign,
                data: bundle_bytes,
                reply: reply_tx,
            })
            .await
            .map_err(|_| hardy_bpa::cla::Error::Disconnected)?;

        match reply_rx.await {
            Ok(Ok(res)) => Ok(res),
            Ok(Err(e)) => Err(hardy_bpa::cla::Error::from(e)),
            Err(_) => Err(hardy_bpa::cla::Error::Disconnected),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use bytes::Bytes;
    use hardy_bpa::cla::{Acceptance, TransferOutcome};
    use hardy_bpv7::creation_timestamp::CreationTimestamp;

    use super::*;
    use crate::config::CsclConfig;
    use crate::driver::callsign_to_cla_address;

    struct NoopSink;

    #[async_trait]
    impl Sink for NoopSink {
        async fn unregister(&self) {}

        async fn add_peer(&self, _address: ClaAddress, _node_ids: &[NodeId]) -> ClaResult<bool> {
            Ok(true)
        }

        async fn remove_peer(&self, _address: &ClaAddress) -> ClaResult<bool> {
            Ok(true)
        }

        async fn dispatch(
            &self,
            _source_node: Option<&NodeId>,
            _cla_address: Option<&ClaAddress>,
            _bundle: &mut dyn Receiver<Segment>,
        ) -> ClaResult<Acceptance> {
            Ok(Acceptance::Accepted)
        }

        async fn transfer_outcome(&self, _bundle: &Id, _outcome: TransferOutcome) -> ClaResult<()> {
            Ok(())
        }
    }

    async fn install_fake_driver(cla: &MercuryCla) -> Arc<Mutex<Vec<usize>>> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(16);
        let (_telemetry_tx, telemetry_rx) = watch::channel(MercuryDriverSnapshot::default());
        let forwarded_lens = Arc::new(Mutex::new(Vec::new()));
        let recorded = forwarded_lens.clone();

        let driver_handle = tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    DriverCommand::ForwardBundle { data, reply, .. } => {
                        if let Ok(mut guard) = recorded.lock() {
                            guard.push(data.len());
                        }
                        let _ = reply.send(Ok(ForwardBundleResult::Accepted));
                    }
                    DriverCommand::Shutdown => break,
                    _ => {}
                }
            }
        });

        let mut inner_guard = cla.inner.write().await;
        *inner_guard = Some(ClaInner {
            sink: Arc::new(NoopSink),
            tasks: Arc::new(TaskPool::new()),
            cmd_tx,
            telemetry_rx,
            _driver_handle: driver_handle,
        });
        forwarded_lens
    }

    async fn assert_directional_mru_limits(
        cscl: CsclConfig,
        expected_rx: u64,
        expected_tx: u64,
        extra_allowed_tx_len: Option<u64>,
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let cfg = Config {
            my_callsign: "STATA".to_string(),
            cscl,
            ..Config::default()
        };
        let cla = MercuryCla::new(cfg);

        // ClaInit::max_bundle_size declares the inbound receive limit (effective_local_mru).
        let init = cla.cla_init();
        assert_eq!(init.address_type, None);
        assert_eq!(init.lane_count, NonZeroU32::new(1));
        assert_eq!(init.max_bundle_size, NonZeroU64::new(expected_rx));

        let forwarded_lens = install_fake_driver(&cla).await;
        let peer_b = callsign_to_cla_address("STATB");
        let bundle_id = Id {
            source: "dtn://stata/".parse()?,
            timestamp: CreationTimestamp::now(),
            fragment_info: None,
        };

        let mut expected_forwarded = Vec::new();

        if let Some(mid_len) = extra_allowed_tx_len {
            let mid_size = usize::try_from(mid_len)?;
            let mut mid_stream = Bytes::from(vec![0x55; mid_size]);
            let res = cla
                .forward(None, &peer_b, &bundle_id, mid_len, &mut mid_stream)
                .await?;
            assert!(matches!(res, ForwardBundleResult::Accepted));
            expected_forwarded.push(mid_size);
        }

        // Exact outbound limit (effective_max_tx_mru) passes forward().
        let exact_size = usize::try_from(expected_tx)?;
        let mut exact_stream = Bytes::from(vec![0xAA; exact_size]);
        let exact_res = cla
            .forward(None, &peer_b, &bundle_id, expected_tx, &mut exact_stream)
            .await?;
        assert!(matches!(exact_res, ForwardBundleResult::Accepted));
        expected_forwarded.push(exact_size);

        // One byte above the outbound limit is rejected before buffering.
        let over_len = expected_tx + 1;
        let mut empty_stream = Bytes::new();
        let over_res = cla
            .forward(None, &peer_b, &bundle_id, over_len, &mut empty_stream)
            .await;
        let over_err = match over_res {
            Err(err) => err,
            Ok(_) => {
                return Err(format!(
                    "expected PayloadTooLarge(size={over_len}, max={expected_tx}), got Ok"
                )
                .into());
            }
        };
        assert!(
            matches!(
                over_err,
                hardy_bpa::cla::Error::PayloadTooLarge { size, max }
                    if size == over_len && max == expected_tx
            ),
            "expected PayloadTooLarge(size={over_len}, max={expected_tx}), got {over_err:?}"
        );

        let observed = forwarded_lens
            .lock()
            .map_err(|_| "forwarded_lens mutex poisoned")?
            .clone();
        assert_eq!(observed, expected_forwarded);

        cla.on_unregister().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_cla_init_and_forward_directional_mru_limits()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        // Symmetric default (local_mru = 2048, max_tx_mru = None).
        assert_directional_mru_limits(CsclConfig::default(), 2048, 2048, None).await?;

        // Symmetric explicit equal (local_mru = 1500, max_tx_mru = Some(1500)).
        assert_directional_mru_limits(
            CsclConfig {
                local_mru: 1500,
                max_tx_mru: Some(1500),
                ..CsclConfig::default()
            },
            1500,
            1500,
            None,
        )
        .await?;

        // Asymmetric max_tx_mru > local_mru: cla_init declares receive MRU (1024), while
        // forward() enforces outbound max_tx_mru (4096), accepting payloads > local_mru.
        assert_directional_mru_limits(
            CsclConfig {
                local_mru: 1024,
                max_tx_mru: Some(4096),
                ..CsclConfig::default()
            },
            1024,
            4096,
            Some(1025),
        )
        .await?;

        // Asymmetric max_tx_mru < local_mru: cla_init declares receive MRU (4096), while
        // forward() enforces tighter outbound max_tx_mru (1024), rejecting 1025 (< local_mru).
        assert_directional_mru_limits(
            CsclConfig {
                local_mru: 4096,
                max_tx_mru: Some(1024),
                ..CsclConfig::default()
            },
            4096,
            1024,
            None,
        )
        .await?;

        // Zero fallback edge cases: both 0 -> DEFAULT_CSCL_MRU, max_tx_mru=Some(0) -> local_mru,
        // local_mru=0 with explicit max_tx_mru -> rx DEFAULT_CSCL_MRU and tx max_tx_mru.
        let default_mru = u64::from(crate::cscl::DEFAULT_CSCL_MRU);
        assert_directional_mru_limits(
            CsclConfig {
                local_mru: 0,
                max_tx_mru: Some(0),
                ..CsclConfig::default()
            },
            default_mru,
            default_mru,
            None,
        )
        .await?;
        assert_directional_mru_limits(
            CsclConfig {
                local_mru: 3000,
                max_tx_mru: Some(0),
                ..CsclConfig::default()
            },
            3000,
            3000,
            None,
        )
        .await?;
        assert_directional_mru_limits(
            CsclConfig {
                local_mru: 0,
                max_tx_mru: Some(512),
                ..CsclConfig::default()
            },
            default_mru,
            512,
            None,
        )
        .await?;

        Ok(())
    }

    #[test]
    fn test_clamp_driver_receive_mru_preserves_outbound_tx_limit() {
        let base_cfg = |local_mru: u16, max_tx_mru: Option<u16>| Config {
            cscl: CsclConfig {
                local_mru,
                max_tx_mru,
                ..CsclConfig::default()
            },
            ..Config::default()
        };

        // No BPA cap -> both RX and TX unchanged.
        let cfg = base_cfg(2048, None);
        let clamped = clamp_driver_receive_mru(&cfg, None);
        assert_eq!(clamped.cscl.effective_local_mru(), 2048);
        assert_eq!(clamped.cscl.effective_max_tx_mru(), 2048);

        // BPA cap larger than local_mru (including > u16::MAX) -> unchanged.
        for cap in [2048, 4096, u64::MAX] {
            let clamped = clamp_driver_receive_mru(&cfg, NonZeroU64::new(cap));
            assert_eq!(clamped.cscl.effective_local_mru(), 2048);
            assert_eq!(clamped.cscl.effective_max_tx_mru(), 2048);
        }

        // Tighter BPA cap on symmetric default (max_tx_mru = None): clamps RX only, keeps TX 2048.
        let clamped = clamp_driver_receive_mru(&cfg, NonZeroU64::new(1024));
        assert_eq!(clamped.cscl.effective_local_mru(), 1024);
        assert_eq!(clamped.cscl.effective_max_tx_mru(), 2048);

        // Tighter BPA cap on asymmetric max_tx_mru > local_mru: clamps RX to 512, keeps TX 4096.
        let asym_gt = base_cfg(1024, Some(4096));
        let clamped = clamp_driver_receive_mru(&asym_gt, NonZeroU64::new(512));
        assert_eq!(clamped.cscl.effective_local_mru(), 512);
        assert_eq!(clamped.cscl.effective_max_tx_mru(), 4096);

        // BPA cap between max_tx_mru and local_mru (asymmetric max_tx_mru < local_mru):
        // clamps RX from 4096 to 2048, keeps TX 1024.
        let asym_lt = base_cfg(4096, Some(1024));
        let clamped = clamp_driver_receive_mru(&asym_lt, NonZeroU64::new(2048));
        assert_eq!(clamped.cscl.effective_local_mru(), 2048);
        assert_eq!(clamped.cscl.effective_max_tx_mru(), 1024);

        // BPA cap smaller than both max_tx_mru and local_mru: clamps RX to 512, keeps TX 1024.
        let clamped = clamp_driver_receive_mru(&asym_lt, NonZeroU64::new(512));
        assert_eq!(clamped.cscl.effective_local_mru(), 512);
        assert_eq!(clamped.cscl.effective_max_tx_mru(), 1024);

        // Zero fallback config clamped to 512 keeps TX at DEFAULT_CSCL_MRU (2048).
        let zero_cfg = base_cfg(0, Some(0));
        let clamped = clamp_driver_receive_mru(&zero_cfg, NonZeroU64::new(512));
        assert_eq!(clamped.cscl.effective_local_mru(), 512);
        assert_eq!(
            clamped.cscl.effective_max_tx_mru(),
            crate::cscl::DEFAULT_CSCL_MRU
        );

        // Minimum NonZeroU64 (1 byte) clamps RX to 1 without triggering zero fallback.
        let clamped = clamp_driver_receive_mru(&cfg, Some(NonZeroU64::MIN));
        assert_eq!(clamped.cscl.effective_local_mru(), 1);
        assert_eq!(clamped.cscl.effective_max_tx_mru(), 2048);
    }
}
