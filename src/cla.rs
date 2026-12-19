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

use crate::config::{Config, PeerEntry, is_valid_callsign, normalize_callsign};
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
            .unwrap_or(std::time::Duration::from_secs(60));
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

#[async_trait]
impl Cla for MercuryCla {
    async fn on_register(
        &self,
        sink: Box<dyn Sink>,
        node_ids: &[NodeId],
        _max_bundle_size: Option<NonZeroU64>,
    ) {
        info!("registering Mercury ARQ CLA with BPA");
        let sink: Arc<dyn Sink> = sink.into();
        let tasks = Arc::new(TaskPool::new());
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (telemetry_tx, telemetry_rx) = watch::channel(MercuryDriverSnapshot::default());
        let local_node_id = node_ids.first().cloned();

        let driver_handle = Driver::spawn(
            self.config.clone(),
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
