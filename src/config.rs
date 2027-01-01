use std::net::SocketAddr;
use std::time::Duration;

use hardy_bpv7::eid::NodeId;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// Normalizes an amateur radio callsign by trimming whitespace and uppercasing ASCII characters.
#[must_use]
pub fn normalize_callsign(call: &str) -> String {
    call.trim().to_uppercase()
}

/// Validates Mercury ARQ / AX.25 callsign syntax:
/// `3..=10` ASCII alphanumeric characters (at least one ASCII letter) plus optional `-SSID` (`0..=15`),
/// rejecting control characters such as `\r` or `\n`.
#[must_use]
pub fn is_valid_callsign(call: &str) -> bool {
    if call.contains(['\r', '\n', '\0']) {
        return false;
    }
    let trimmed = call.trim();
    if trimmed.is_empty() {
        return false;
    }
    let mut parts = trimmed.split('-');
    let Some(base) = parts.next() else {
        return false;
    };
    if !(3..=10).contains(&base.len())
        || !base.chars().all(|c| c.is_ascii_alphanumeric())
        || !base.chars().any(|c| c.is_ascii_alphabetic())
    {
        return false;
    }
    match parts.next() {
        Some(ssid) => {
            if parts.next().is_some()
                || ssid.is_empty()
                || ssid.len() > 2
                || !ssid.chars().all(|c| c.is_ascii_digit())
            {
                return false;
            }
            ssid.parse::<u8>().is_ok_and(|n| n <= 15)
        }
        None => true,
    }
}

/// Returns `true` if `callsign` is blank or uses placeholder `N0CALL` (with optional `-SSID`).
#[must_use]
pub fn is_unidentified_callsign(callsign: &str) -> bool {
    let trimmed = callsign.trim();
    if trimmed.is_empty() {
        return true;
    }
    let base = trimmed.split('-').next().unwrap_or(trimmed);
    base.is_empty() || base.eq_ignore_ascii_case("N0CALL")
}

fn default_control_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8300))
}

fn default_data_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8301))
}

fn default_bandwidth() -> u32 {
    2300
}

/// Default connect handshake timeout (3min / 180s).
pub(crate) const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(180);

fn default_connect_timeout() -> Duration {
    DEFAULT_CONNECT_TIMEOUT
}

fn default_connect_timeout_opt() -> Option<Duration> {
    Some(default_connect_timeout())
}

fn default_grace_period() -> Duration {
    Duration::from_secs(60)
}

fn default_grace_period_opt() -> Option<Duration> {
    Some(default_grace_period())
}

fn default_idle_timeout() -> Option<Duration> {
    Some(Duration::from_secs(120))
}

fn default_disconnect_timeout() -> Duration {
    Duration::from_secs(90)
}

fn default_disconnect_timeout_opt() -> Option<Duration> {
    Some(default_disconnect_timeout())
}

#[cfg(feature = "serde")]
fn default_true() -> bool {
    true
}

/// Default maximum number of dynamically learned peer entries retained in memory.
pub const DEFAULT_MAX_DYNAMIC_PEERS: usize = 256;

#[allow(dead_code)]
const fn default_max_dynamic_peers() -> usize {
    DEFAULT_MAX_DYNAMIC_PEERS
}

pub use dtnpm_cscl::CsclConfig;

/// Configuration entry for a known Mercury peer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(rename_all = "kebab-case")
)]
pub struct PeerEntry {
    /// Amateur radio callsign of the remote station.
    pub callsign: String,

    /// Node EID of the remote station. If omitted, defaults to `dtn://<callsign>/`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub node_id: Option<NodeId>,
}

impl PeerEntry {
    /// Returns the effective NodeId for this peer.
    #[must_use]
    pub fn effective_node_id(&self) -> NodeId {
        if let Some(ref nid) = self.node_id {
            nid.clone()
        } else {
            let normalized = self.callsign.trim().to_lowercase();
            let uri = format!("dtn://{normalized}/");
            uri.parse().unwrap_or_else(|_| {
                NodeId::Dtn(hardy_bpv7::eid::DtnNodeId {
                    node_name: normalized.into_boxed_str(),
                })
            })
        }
    }
}

/// Configuration for the Mercury Connected ARQ CLA.
#[derive(Debug, Clone)]
#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(default, rename_all = "kebab-case")
)]
pub struct Config {
    /// Local amateur radio callsign.
    pub my_callsign: String,

    /// Require an identified, syntactically valid amateur radio callsign (reject `N0CALL` / blank).
    #[cfg_attr(feature = "serde", serde(default))]
    pub require_callsign: bool,

    /// Mercury TNC control TCP port address (default: 127.0.0.1:8300).
    pub control_addr: SocketAddr,

    /// Mercury TNC ARQ data TCP port address (default: 127.0.0.1:8301).
    pub data_addr: SocketAddr,

    /// ARQ bandwidth in Hz (e.g. 500, 2300, 2750; default 2300).
    pub bandwidth: u32,

    /// Connect handshake timeout (default: 3min / 180s).
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "dtnpm_core::duration::serde_duration_opt",
            default = "default_connect_timeout_opt"
        )
    )]
    pub connect_timeout: Option<Duration>,

    /// Grace period after contact duration expires to drain an in-flight bundle (default: 60s).
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "dtnpm_core::duration::serde_duration_opt",
            default = "default_grace_period_opt"
        )
    )]
    pub grace_period: Option<Duration>,

    /// Timeout waiting for Mercury `DISCONNECTED` during deferred ARQ drain (default: 90s).
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "dtnpm_core::duration::serde_duration_opt",
            default = "default_disconnect_timeout_opt"
        )
    )]
    pub disconnect_timeout: Option<Duration>,

    /// Idle timeout after which an active session with no traffic is closed (default: 2min).
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "dtnpm_core::duration::serde_duration_opt",
            default = "default_idle_timeout"
        )
    )]
    pub idle_timeout: Option<Duration>,

    /// Static or scheduled peers.
    pub peers: Vec<PeerEntry>,

    /// CSCL (`draft-f4jxq-dtn-cscl-02`) framing and link-control parameters.
    #[cfg_attr(feature = "serde", serde(default))]
    pub cscl: CsclConfig,

    /// Enable Mercury `MONITOR ON` to passively collect gateway beacons and heard calls (default: true).
    #[cfg_attr(feature = "serde", serde(default = "default_true"))]
    pub monitor_beacons: bool,

    /// Allow dynamic (non-static) peers to advertise a `FRAME_HELLO` `NodeId` differing from
    /// their callsign-derived `dtn://<callsign>/` identity on the first `HELLO` of a session
    /// (default: `false`).
    ///
    /// Statically configured peers in [`Self::peers`] and subsequent `FRAME_HELLO` frames
    /// within an active session are never allowed to override `NodeId`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub allow_hello_eid_override: bool,

    /// Maximum number of dynamically learned peers retained in memory with LRU eviction
    /// (default: 256). Statically configured [`Self::peers`] are never evicted.
    #[cfg_attr(feature = "serde", serde(default = "default_max_dynamic_peers"))]
    pub max_dynamic_peers: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            my_callsign: "N0CALL".to_string(),
            require_callsign: false,
            control_addr: default_control_addr(),
            data_addr: default_data_addr(),
            bandwidth: default_bandwidth(),
            connect_timeout: default_connect_timeout_opt(),
            grace_period: default_grace_period_opt(),
            disconnect_timeout: default_disconnect_timeout_opt(),
            idle_timeout: default_idle_timeout(),
            peers: Vec::new(),
            cscl: CsclConfig::default(),
            monitor_beacons: true,
            allow_hello_eid_override: false,
            max_dynamic_peers: DEFAULT_MAX_DYNAMIC_PEERS,
        }
    }
}

impl Config {
    /// Validate local callsign configuration according to [`Self::require_callsign`].
    ///
    /// Syntactically invalid non-empty callsigns always return [`crate::Error::InvalidCallsign`].
    /// Blank or `N0CALL` callsigns emit a warning when `require_callsign` is `false`, or fail
    /// with [`crate::Error::InvalidCallsign`] when `require_callsign` is `true`.
    pub fn validate_callsign(&self) -> crate::Result<()> {
        if self.my_callsign.contains(['\r', '\n', '\0']) {
            return Err(crate::Error::InvalidCallsign(format!(
                "callsign contains control characters: {:?}",
                self.my_callsign
            )));
        }
        let trimmed = self.my_callsign.trim();
        if !trimmed.is_empty() && !is_valid_callsign(trimmed) {
            return Err(crate::Error::InvalidCallsign(format!(
                "invalid callsign syntax '{}'",
                self.my_callsign
            )));
        }
        if is_unidentified_callsign(trimmed) {
            if self.require_callsign {
                return Err(crate::Error::InvalidCallsign(
                    "identified amateur radio callsign is required (got blank or N0CALL); set `my_callsign` or pass `--allow-unidentified-rf`".to_string(),
                ));
            }
            tracing::warn!(
                my_callsign = %self.my_callsign,
                "Mercury CLA running with unidentified RF callsign (blank or N0CALL); set `my_callsign` or pass `--require-callsign` before on-air transmission"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_callsign_normalization_and_validation() {
        assert_eq!(normalize_callsign("  f4jxq-1 "), "F4JXQ-1");
        assert!(is_valid_callsign("F4JXQ"));
        assert!(is_valid_callsign("F4JXQ-15"));
        assert!(is_valid_callsign("STATA"));
        assert!(is_valid_callsign("STATB"));
        assert!(is_valid_callsign("N0CALL"));

        assert!(!is_valid_callsign(""));
        assert!(!is_valid_callsign("AB"));
        assert!(!is_valid_callsign("12345"));
        assert!(!is_valid_callsign("F4JXQ-16"));
        assert!(!is_valid_callsign("F4JXQ-99"));
        assert!(!is_valid_callsign("F4JXQ\r\nDISCONNECT"));
        assert!(!is_valid_callsign("TOO_LONG_CALLSIGN"));

        let mut cfg = Config::default();
        assert!(!cfg.require_callsign);
        assert!(cfg.validate_callsign().is_ok());

        cfg.require_callsign = true;
        assert!(matches!(
            cfg.validate_callsign(),
            Err(crate::Error::InvalidCallsign(_))
        ));

        cfg.my_callsign = "F4JXQ".into();
        assert!(cfg.validate_callsign().is_ok());

        cfg.require_callsign = false;
        cfg.my_callsign = "INVALID\r\n".into();
        assert!(matches!(
            cfg.validate_callsign(),
            Err(crate::Error::InvalidCallsign(_))
        ));
    }

    #[test]
    fn test_default_config_matches_adr_0003() {
        let cfg = Config::default();
        assert_eq!(cfg.connect_timeout, Some(Duration::from_secs(180)));
        assert_eq!(cfg.grace_period, Some(Duration::from_secs(60)));
        assert_eq!(cfg.disconnect_timeout, Some(Duration::from_secs(90)));
        assert_eq!(cfg.idle_timeout, Some(Duration::from_secs(120)));
        assert_eq!(cfg.cscl.local_mru, 2048);
        assert!(cfg.cscl.ack_enabled);
        assert_eq!(cfg.cscl.ack_rto, Duration::from_secs(180));
        assert_eq!(cfg.cscl.ack_max_retries, 3);
        assert_eq!(cfg.cscl.keepalive_idle, Some(Duration::from_secs(120)));
        assert_eq!(cfg.cscl.keepalive_max_retries, 3);
        assert_eq!(cfg.cscl.backpressure_pause_ms, 15_000);
    }

    #[cfg(feature = "cli")]
    fn assert_default_fields_except_callsign(parsed: &Config, expected: &Config) {
        assert_eq!(parsed.require_callsign, expected.require_callsign);
        assert_eq!(parsed.control_addr, expected.control_addr);
        assert_eq!(parsed.data_addr, expected.data_addr);
        assert_eq!(parsed.bandwidth, expected.bandwidth);
        assert_eq!(parsed.connect_timeout, Some(Duration::from_secs(180)));
        assert_eq!(parsed.grace_period, Some(Duration::from_secs(60)));
        assert_eq!(parsed.disconnect_timeout, Some(Duration::from_secs(90)));
        assert_eq!(parsed.idle_timeout, Some(Duration::from_secs(120)));
        assert_eq!(parsed.connect_timeout, expected.connect_timeout);
        assert_eq!(parsed.grace_period, expected.grace_period);
        assert_eq!(parsed.disconnect_timeout, expected.disconnect_timeout);
        assert_eq!(parsed.idle_timeout, expected.idle_timeout);
        assert_eq!(parsed.peers, expected.peers);
        assert_eq!(parsed.cscl, expected.cscl);
        assert_eq!(parsed.monitor_beacons, expected.monitor_beacons);
        assert_eq!(
            parsed.allow_hello_eid_override,
            expected.allow_hello_eid_override
        );
        assert!(!parsed.allow_hello_eid_override);
        assert_eq!(parsed.max_dynamic_peers, expected.max_dynamic_peers);
        assert_eq!(parsed.max_dynamic_peers, DEFAULT_MAX_DYNAMIC_PEERS);
    }

    #[cfg(feature = "cli")]
    #[test]
    fn test_yaml_omitted_timeouts_match_config_default() -> Result<(), yaml_serde::Error> {
        let expected = Config::default();

        let empty: Config = yaml_serde::from_str("{}\n")?;
        assert_eq!(empty.my_callsign, expected.my_callsign);
        assert_default_fields_except_callsign(&empty, &expected);

        let minimal: Config = yaml_serde::from_str("my-callsign: F4JXQ\n")?;
        assert_eq!(minimal.my_callsign, "F4JXQ");
        assert_default_fields_except_callsign(&minimal, &expected);

        Ok(())
    }

    #[cfg(feature = "cli")]
    #[test]
    fn test_yaml_explicit_null_and_values_override_defaults() -> Result<(), yaml_serde::Error> {
        let null_yaml = "\
connect-timeout: null
grace-period: null
disconnect-timeout: null
idle-timeout: null
cscl:
  keepalive-idle: null
";
        let parsed_null: Config = yaml_serde::from_str(null_yaml)?;
        assert_eq!(parsed_null.connect_timeout, None);
        assert_eq!(parsed_null.grace_period, None);
        assert_eq!(parsed_null.disconnect_timeout, None);
        assert_eq!(parsed_null.idle_timeout, None);
        assert_eq!(parsed_null.cscl.keepalive_idle, None);

        let custom_yaml = "\
connect-timeout: 45s
grace-period: 15s
disconnect-timeout: 30s
idle-timeout: 5min
cscl:
  keepalive-idle: 90s
";
        let parsed_custom: Config = yaml_serde::from_str(custom_yaml)?;
        assert_eq!(parsed_custom.connect_timeout, Some(Duration::from_secs(45)));
        assert_eq!(parsed_custom.grace_period, Some(Duration::from_secs(15)));
        assert_eq!(
            parsed_custom.disconnect_timeout,
            Some(Duration::from_secs(30))
        );
        assert_eq!(parsed_custom.idle_timeout, Some(Duration::from_secs(300)));
        assert_eq!(
            parsed_custom.cscl.keepalive_idle,
            Some(Duration::from_secs(90))
        );

        let partial_yaml = "connect-timeout: 45s\n";
        let parsed_partial: Config = yaml_serde::from_str(partial_yaml)?;
        assert_eq!(
            parsed_partial.connect_timeout,
            Some(Duration::from_secs(45))
        );
        assert_eq!(parsed_partial.grace_period, Some(Duration::from_secs(60)));
        assert_eq!(
            parsed_partial.disconnect_timeout,
            Some(Duration::from_secs(90))
        );

        Ok(())
    }

    #[cfg(feature = "cli")]
    #[test]
    fn test_toml_omitted_timeouts_match_config_default() -> Result<(), toml::de::Error> {
        let expected = Config::default();

        let empty: Config = toml::from_str("")?;
        assert_eq!(empty.my_callsign, expected.my_callsign);
        assert_default_fields_except_callsign(&empty, &expected);

        let minimal: Config = toml::from_str("my-callsign = \"F4JXQ\"\n")?;
        assert_eq!(minimal.my_callsign, "F4JXQ");
        assert_default_fields_except_callsign(&minimal, &expected);

        Ok(())
    }

    #[cfg(feature = "cli")]
    #[test]
    fn test_toml_explicit_values_override_defaults() -> Result<(), toml::de::Error> {
        let custom_toml = "\
connect-timeout = \"45s\"
grace-period = \"15s\"
disconnect-timeout = \"30s\"
idle-timeout = \"5min\"

[cscl]
keepalive-idle = \"90s\"
";
        let parsed_custom: Config = toml::from_str(custom_toml)?;
        assert_eq!(parsed_custom.connect_timeout, Some(Duration::from_secs(45)));
        assert_eq!(parsed_custom.grace_period, Some(Duration::from_secs(15)));
        assert_eq!(
            parsed_custom.disconnect_timeout,
            Some(Duration::from_secs(30))
        );
        assert_eq!(parsed_custom.idle_timeout, Some(Duration::from_secs(300)));
        assert_eq!(
            parsed_custom.cscl.keepalive_idle,
            Some(Duration::from_secs(90))
        );

        let partial_toml = "grace-period = \"20s\"\n";
        let parsed_partial: Config = toml::from_str(partial_toml)?;
        assert_eq!(
            parsed_partial.connect_timeout,
            Some(Duration::from_secs(180))
        );
        assert_eq!(parsed_partial.grace_period, Some(Duration::from_secs(20)));
        assert_eq!(
            parsed_partial.disconnect_timeout,
            Some(Duration::from_secs(90))
        );

        Ok(())
    }
}
