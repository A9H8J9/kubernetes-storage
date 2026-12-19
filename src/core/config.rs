use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;

/// Selects how pod block I/O reaches storage.
///
/// `Nbd` (the default) exports a volume through the userspace NBD server so
/// pod I/O is routed through the control plane's replicated agents. `Loop`
/// is the local-device compatibility path and can be selected explicitly for
/// development hosts without kernel NBD support; it is not replicated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DataPath {
    Loop,
    #[default]
    Nbd,
}

impl DataPath {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Loop => "loop",
            Self::Nbd => "nbd",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "loop" => Some(Self::Loop),
            "nbd" => Some(Self::Nbd),
            _ => None,
        }
    }
}

/// Application configuration shared by all services.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub node_name: String,
    pub log_level: String,
    /// Local data directory for agent state and storage pools.
    #[serde(default = "default_data_dir")]
    pub data_dir: String,
    /// Address the node agent listens on.
    #[serde(default = "default_agent_addr")]
    pub agent_bind: String,
    /// Address the control plane listens on.
    #[serde(default = "default_control_plane_addr")]
    pub control_plane_bind: String,
    /// Control plane endpoint used by agents and the CSI controller.
    #[serde(default = "default_control_plane_addr")]
    pub control_plane_endpoint: String,
    /// Address for the metrics and health HTTP endpoint.
    #[serde(default = "default_metrics_addr")]
    pub metrics_bind: String,
    /// Directory that hosts storage pools on this node.
    #[serde(default = "default_pool_root")]
    pub pool_root: String,
    /// Default capacity of the local pool created on startup.
    #[serde(default = "default_pool_size")]
    pub default_pool_size_bytes: u64,
    /// LVM volume group that holds the thin pool.
    #[serde(default = "default_lvm_vg")]
    pub lvm_vg: String,
    /// Thin pool logical volume inside the volume group.
    #[serde(default = "default_lvm_thin_pool")]
    pub lvm_thin_pool: String,
    /// Prefix for volume and snapshot logical volume names.
    #[serde(default = "default_lvm_lv_prefix")]
    pub lvm_lv_prefix: String,
    /// Block devices used to create the volume group on first start.
    #[serde(default)]
    pub lvm_devices: Vec<String>,
    /// Thin pool size in bytes; zero uses all free extents in the VG.
    #[serde(default)]
    pub lvm_thin_pool_size_bytes: u64,
    /// Heartbeat period.
    #[serde(default = "default_heartbeat_ms")]
    pub heartbeat_interval_ms: u64,
    /// A node is marked offline after this long without a heartbeat.
    #[serde(default = "default_node_timeout_ms")]
    pub node_timeout_ms: i64,
    /// Optional shared secret that protects internal gRPC calls.
    #[serde(default)]
    pub auth_token: Option<String>,
    /// Allow privileged mount/stage operations in the CSI node plugin
    /// (requires root). Kept under the historical `enable_loop_mounts` name.
    #[serde(default)]
    pub enable_loop_mounts: bool,
    /// Failure-domain identity reported to the control plane.
    #[serde(default)]
    pub node_host: String,
    #[serde(default)]
    pub node_rack: String,
    #[serde(default)]
    pub node_availability_zone: String,
    /// Per-volume lease TTL and renewal period.
    #[serde(default = "default_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
    #[serde(default = "default_lease_renew_interval_ms")]
    pub lease_renew_interval_ms: u64,
    /// Pod data path selection. `nbd` (replicated) is the default.
    #[serde(default)]
    pub data_path: DataPath,
    /// Timeout for a quorum write/read/flush in the NBD data path.
    #[serde(default = "default_quorum_timeout_ms")]
    pub quorum_timeout_ms: u64,
    /// How long a resolved volume route may be reused before refreshing.
    #[serde(default = "default_nbd_route_cache_ttl_ms")]
    pub nbd_route_cache_ttl_ms: u64,
    /// Timeout for fetching a volume route from the control plane.
    #[serde(default = "default_nbd_route_fetch_timeout_ms")]
    pub nbd_route_fetch_timeout_ms: u64,
    /// Backstop timeout for a single NBD request.
    #[serde(default = "default_nbd_request_timeout_ms")]
    pub nbd_request_timeout_ms: u64,
    /// Maximum time to wait for in-flight NBD writes during shutdown.
    #[serde(default = "default_nbd_shutdown_grace_ms")]
    pub nbd_shutdown_grace_ms: u64,
    /// Kernel NBD request timeout in seconds.
    #[serde(default = "default_nbd_device_timeout_secs")]
    pub nbd_device_timeout_secs: u32,
    /// Largest NBD request accepted by the server.
    #[serde(default = "default_nbd_max_request_bytes")]
    pub nbd_max_request_bytes: u32,
    /// Opt-in data services: snapshots, clones and group snapshots.
    #[serde(default)]
    pub enable_snapshots: bool,
    /// Interval for reference-count scrub checks.
    #[serde(default = "default_snapshot_scrub_interval_ms")]
    pub snapshot_scrub_interval_ms: u64,
    /// Opt-in intelligent automation. Disabled by default.
    #[serde(default)]
    pub enable_autopilot: bool,
    /// Evaluate rules without mutating cluster state.
    #[serde(default)]
    pub autopilot_dry_run: bool,
    /// Require approval before autopilot actions execute.
    #[serde(default)]
    pub autopilot_approval_required: bool,
    /// Autopilot rule evaluation interval (default 30 seconds).
    #[serde(default = "default_autopilot_evaluation_interval_ms")]
    pub autopilot_evaluation_interval_ms: u64,
    /// Maximum volume size autopilot may expand to.
    #[serde(default = "default_autopilot_max_expand_bytes")]
    pub autopilot_max_expand_bytes: u64,
    /// Maximum pool capacity autopilot may expand to.
    #[serde(default = "default_autopilot_max_pool_bytes")]
    pub autopilot_max_pool_bytes: u64,
    /// Maximum replication factor autopilot may reach.
    #[serde(default = "default_autopilot_max_replication_factor")]
    pub autopilot_max_replication_factor: u32,
    /// Attempts per failing autopilot action.
    #[serde(default = "default_autopilot_retry_attempts")]
    pub autopilot_retry_attempts: u32,
    /// Base exponential backoff between retries.
    #[serde(default = "default_autopilot_retry_backoff_ms")]
    pub autopilot_retry_backoff_ms: u64,
    /// Consecutive failures before emitting a failure alert metric.
    #[serde(default = "default_autopilot_failure_alert_threshold")]
    pub autopilot_failure_alert_threshold: u32,
}

fn default_data_dir() -> String {
    "/var/lib/ksp".to_string()
}
fn default_agent_addr() -> String {
    "127.0.0.1:7001".to_string()
}
fn default_control_plane_addr() -> String {
    "127.0.0.1:7000".to_string()
}
fn default_metrics_addr() -> String {
    "127.0.0.1:9100".to_string()
}
fn default_pool_root() -> String {
    "/var/lib/ksp/pools".to_string()
}
fn default_pool_size() -> u64 {
    8 * 1024 * 1024 * 1024
}
fn default_lvm_vg() -> String {
    "ksp".to_string()
}
fn default_lvm_thin_pool() -> String {
    "thin".to_string()
}
fn default_lvm_lv_prefix() -> String {
    "ksp".to_string()
}
fn default_heartbeat_ms() -> u64 {
    2000
}
fn default_node_timeout_ms() -> i64 {
    10000
}
fn default_quorum_timeout_ms() -> u64 {
    30_000
}
fn default_nbd_route_cache_ttl_ms() -> u64 {
    5_000
}
fn default_nbd_route_fetch_timeout_ms() -> u64 {
    5_000
}
fn default_nbd_request_timeout_ms() -> u64 {
    35_000
}
fn default_nbd_shutdown_grace_ms() -> u64 {
    30_000
}
fn default_nbd_device_timeout_secs() -> u32 {
    30
}
fn default_nbd_max_request_bytes() -> u32 {
    4 * 1024 * 1024
}
fn default_lease_ttl_ms() -> u64 {
    10_000
}
fn default_lease_renew_interval_ms() -> u64 {
    3_000
}
fn default_snapshot_scrub_interval_ms() -> u64 {
    3_600_000
}
fn default_autopilot_evaluation_interval_ms() -> u64 {
    30_000
}
fn default_autopilot_max_expand_bytes() -> u64 {
    1024 * 1024 * 1024 * 1024
}
fn default_autopilot_max_pool_bytes() -> u64 {
    16 * 1024 * 1024 * 1024 * 1024
}
fn default_autopilot_max_replication_factor() -> u32 {
    crate::core::domain::MAX_REPLICATION_FACTOR
}
fn default_autopilot_retry_attempts() -> u32 {
    3
}
fn default_autopilot_retry_backoff_ms() -> u64 {
    100
}
fn default_autopilot_failure_alert_threshold() -> u32 {
    3
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            node_name: "localhost".to_string(),
            log_level: "info".to_string(),
            data_dir: default_data_dir(),
            agent_bind: default_agent_addr(),
            control_plane_bind: default_control_plane_addr(),
            control_plane_endpoint: default_control_plane_addr(),
            metrics_bind: default_metrics_addr(),
            pool_root: default_pool_root(),
            default_pool_size_bytes: default_pool_size(),
            lvm_vg: default_lvm_vg(),
            lvm_thin_pool: default_lvm_thin_pool(),
            lvm_lv_prefix: default_lvm_lv_prefix(),
            lvm_devices: Vec::new(),
            lvm_thin_pool_size_bytes: 0,
            heartbeat_interval_ms: default_heartbeat_ms(),
            node_timeout_ms: default_node_timeout_ms(),
            auth_token: None,
            enable_loop_mounts: false,
            node_host: String::new(),
            node_rack: String::new(),
            node_availability_zone: String::new(),
            lease_ttl_ms: default_lease_ttl_ms(),
            lease_renew_interval_ms: default_lease_renew_interval_ms(),
            data_path: DataPath::Nbd,
            quorum_timeout_ms: default_quorum_timeout_ms(),
            nbd_route_cache_ttl_ms: default_nbd_route_cache_ttl_ms(),
            nbd_route_fetch_timeout_ms: default_nbd_route_fetch_timeout_ms(),
            nbd_request_timeout_ms: default_nbd_request_timeout_ms(),
            nbd_shutdown_grace_ms: default_nbd_shutdown_grace_ms(),
            nbd_device_timeout_secs: default_nbd_device_timeout_secs(),
            nbd_max_request_bytes: default_nbd_max_request_bytes(),
            enable_snapshots: false,
            snapshot_scrub_interval_ms: default_snapshot_scrub_interval_ms(),
            enable_autopilot: false,
            autopilot_dry_run: false,
            autopilot_approval_required: false,
            autopilot_evaluation_interval_ms: default_autopilot_evaluation_interval_ms(),
            autopilot_max_expand_bytes: default_autopilot_max_expand_bytes(),
            autopilot_max_pool_bytes: default_autopilot_max_pool_bytes(),
            autopilot_max_replication_factor: default_autopilot_max_replication_factor(),
            autopilot_retry_attempts: default_autopilot_retry_attempts(),
            autopilot_retry_backoff_ms: default_autopilot_retry_backoff_ms(),
            autopilot_failure_alert_threshold: default_autopilot_failure_alert_threshold(),
        }
    }
}

impl AppConfig {
    /// Loads configuration from a TOML-like environment prefix and JSON file.
    /// The file is optional; missing fields fall back to defaults.
    pub fn load(path: Option<&str>) -> Result<Self, AppError> {
        let mut config = match path {
            Some(path) => {
                let content = std::fs::read_to_string(path).map_err(|error| {
                    AppError::Configuration(format!("cannot read config {path}: {error}"))
                })?;
                serde_json::from_str(&content).map_err(|error| {
                    AppError::Configuration(format!("invalid config {path}: {error}"))
                })?
            }
            None => Self::default(),
        };

        if let Ok(node_name) = std::env::var("KSP_NODE_NAME") {
            config.node_name = node_name;
        }
        if let Ok(bind) = std::env::var("KSP_AGENT_BIND") {
            config.agent_bind = bind;
        }
        if let Ok(bind) = std::env::var("KSP_CONTROL_PLANE_BIND") {
            config.control_plane_bind = bind;
        }
        if let Ok(endpoint) = std::env::var("KSP_CONTROL_PLANE_ENDPOINT") {
            config.control_plane_endpoint = endpoint;
        }
        if let Ok(root) = std::env::var("KSP_POOL_ROOT") {
            config.pool_root = root;
        }
        if let Ok(value) = std::env::var("KSP_LVM_VG") {
            config.lvm_vg = value;
        }
        if let Ok(value) = std::env::var("KSP_LVM_THIN_POOL") {
            config.lvm_thin_pool = value;
        }
        if let Ok(value) = std::env::var("KSP_LVM_LV_PREFIX") {
            config.lvm_lv_prefix = value;
        }
        if let Ok(value) = std::env::var("KSP_LVM_DEVICES") {
            config.lvm_devices = value
                .split(',')
                .map(str::trim)
                .filter(|device| !device.is_empty())
                .map(str::to_string)
                .collect();
        }
        if let Some(value) = env_u64("KSP_LVM_THIN_POOL_SIZE_BYTES")? {
            config.lvm_thin_pool_size_bytes = value;
        }
        if let Ok(dir) = std::env::var("KSP_DATA_DIR") {
            config.data_dir = dir;
        }
        if let Ok(token) = std::env::var("KSP_AUTH_TOKEN")
            && !token.is_empty()
        {
            config.auth_token = Some(token);
        }
        if let Ok(bind) = std::env::var("KSP_METRICS_BIND") {
            config.metrics_bind = bind;
        }
        if let Ok(value) = std::env::var("KSP_ENABLE_LOOP_MOUNTS") {
            config.enable_loop_mounts = matches!(value.as_str(), "1" | "true" | "TRUE");
        }
        if let Ok(value) = std::env::var("KSP_DATA_PATH") {
            config.data_path = DataPath::parse(&value).ok_or_else(|| {
                AppError::Configuration(format!(
                    "invalid KSP_DATA_PATH {value:?}; expected loop or nbd"
                ))
            })?;
        }
        if let Some(value) = env_u64("KSP_QUORUM_TIMEOUT_MS")? {
            config.quorum_timeout_ms = value;
        }
        if let Some(value) = env_u64("KSP_NBD_ROUTE_CACHE_TTL_MS")? {
            config.nbd_route_cache_ttl_ms = value;
        }
        if let Some(value) = env_u64("KSP_NBD_ROUTE_FETCH_TIMEOUT_MS")? {
            config.nbd_route_fetch_timeout_ms = value;
        }
        if let Some(value) = env_u64("KSP_NBD_REQUEST_TIMEOUT_MS")? {
            config.nbd_request_timeout_ms = value;
        }
        if let Some(value) = env_u64("KSP_NBD_SHUTDOWN_GRACE_MS")? {
            config.nbd_shutdown_grace_ms = value;
        }
        if let Some(value) = env_u64("KSP_NBD_DEVICE_TIMEOUT_SECS")? {
            config.nbd_device_timeout_secs = value as u32;
        }
        if let Ok(value) = std::env::var("KSP_NBD_MAX_REQUEST_BYTES") {
            config.nbd_max_request_bytes = value.parse::<u32>().map_err(|error| {
                AppError::Configuration(format!(
                    "invalid KSP_NBD_MAX_REQUEST_BYTES {value:?}: {error}"
                ))
            })?;
        }
        if let Ok(value) = std::env::var("KSP_NODE_HOST") {
            config.node_host = value;
        }
        if let Ok(value) = std::env::var("KSP_NODE_RACK") {
            config.node_rack = value;
        }
        if let Ok(value) = std::env::var("KSP_NODE_AZ") {
            config.node_availability_zone = value;
        }
        if let Some(value) = env_u64("KSP_LEASE_TTL_MS")? {
            config.lease_ttl_ms = value;
        }
        if let Some(value) = env_u64("KSP_LEASE_RENEW_INTERVAL_MS")? {
            config.lease_renew_interval_ms = value;
        }
        if let Ok(value) = std::env::var("KSP_ENABLE_SNAPSHOTS") {
            config.enable_snapshots = matches!(value.as_str(), "1" | "true" | "TRUE");
        }
        if let Some(value) = env_u64("KSP_SNAPSHOT_SCRUB_INTERVAL_MS")? {
            config.snapshot_scrub_interval_ms = value;
        }
        if let Ok(value) = std::env::var("KSP_ENABLE_AUTOPILOT") {
            config.enable_autopilot = matches!(value.as_str(), "1" | "true" | "TRUE");
        }
        if let Ok(value) = std::env::var("KSP_AUTOPILOT_DRY_RUN") {
            config.autopilot_dry_run = matches!(value.as_str(), "1" | "true" | "TRUE");
        }
        if let Ok(value) = std::env::var("KSP_AUTOPILOT_APPROVAL_REQUIRED") {
            config.autopilot_approval_required = matches!(value.as_str(), "1" | "true" | "TRUE");
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_EVALUATION_INTERVAL_MS")? {
            config.autopilot_evaluation_interval_ms = value;
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_MAX_EXPAND_BYTES")? {
            config.autopilot_max_expand_bytes = value;
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_MAX_POOL_BYTES")? {
            config.autopilot_max_pool_bytes = value;
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_MAX_REPLICATION_FACTOR")? {
            config.autopilot_max_replication_factor = value as u32;
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_RETRY_ATTEMPTS")? {
            config.autopilot_retry_attempts = value as u32;
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_RETRY_BACKOFF_MS")? {
            config.autopilot_retry_backoff_ms = value;
        }
        if let Some(value) = env_u64("KSP_AUTOPILOT_FAILURE_ALERT_THRESHOLD")? {
            config.autopilot_failure_alert_threshold = value as u32;
        }

        if config.node_name.is_empty() {
            return Err(AppError::Configuration(
                "node_name must not be empty".into(),
            ));
        }
        if config.heartbeat_interval_ms == 0 || config.node_timeout_ms <= 0 {
            return Err(AppError::Configuration(
                "heartbeat interval and node timeout must be positive".into(),
            ));
        }
        config.lvm_config().validate().map_err(|error| {
            AppError::Configuration(format!("invalid LVM configuration: {error}"))
        })?;
        if config.quorum_timeout_ms == 0
            || config.nbd_route_cache_ttl_ms == 0
            || config.nbd_route_fetch_timeout_ms == 0
            || config.nbd_request_timeout_ms == 0
            || config.nbd_shutdown_grace_ms == 0
            || config.nbd_device_timeout_secs == 0
        {
            return Err(AppError::Configuration(
                "NBD timeouts and the route cache TTL must be positive".into(),
            ));
        }
        if config.nbd_max_request_bytes < 4096 || config.nbd_max_request_bytes % 4096 != 0 {
            return Err(AppError::Configuration(
                "nbd_max_request_bytes must be a positive multiple of 4096".into(),
            ));
        }
        if config.lease_ttl_ms == 0 || config.lease_renew_interval_ms == 0 {
            return Err(AppError::Configuration(
                "lease TTL and renewal interval must be positive".into(),
            ));
        }
        if config.lease_renew_interval_ms >= config.lease_ttl_ms {
            return Err(AppError::Configuration(
                "lease renewal interval must be shorter than the lease TTL".into(),
            ));
        }
        if config.snapshot_scrub_interval_ms == 0 {
            return Err(AppError::Configuration(
                "snapshot scrub interval must be positive".into(),
            ));
        }
        if config.autopilot_evaluation_interval_ms == 0 {
            return Err(AppError::Configuration(
                "autopilot evaluation interval must be positive".into(),
            ));
        }
        if config.autopilot_max_expand_bytes == 0 || config.autopilot_max_pool_bytes == 0 {
            return Err(AppError::Configuration(
                "autopilot max expand and pool limits must be positive".into(),
            ));
        }
        if config.autopilot_max_replication_factor == 0
            || config.autopilot_max_replication_factor > crate::core::domain::MAX_REPLICATION_FACTOR
        {
            return Err(AppError::Configuration(format!(
                "autopilot max replication factor must be between 1 and {}",
                crate::core::domain::MAX_REPLICATION_FACTOR
            )));
        }
        if config.autopilot_retry_attempts == 0 {
            return Err(AppError::Configuration(
                "autopilot retry attempts must be at least 1".into(),
            ));
        }
        if config.autopilot_failure_alert_threshold == 0 {
            return Err(AppError::Configuration(
                "autopilot failure alert threshold must be at least 1".into(),
            ));
        }
        Ok(config)
    }

    /// LVM geometry for the node agent pool.
    pub fn lvm_config(&self) -> crate::storage::lvm::LvmConfig {
        crate::storage::lvm::LvmConfig {
            vg: self.lvm_vg.clone(),
            thin_pool: self.lvm_thin_pool.clone(),
            prefix: self.lvm_lv_prefix.clone(),
            devices: self.lvm_devices.clone(),
            thin_pool_size_bytes: self.lvm_thin_pool_size_bytes,
        }
    }

    pub fn quorum_timeout(&self) -> Duration {
        Duration::from_millis(self.quorum_timeout_ms)
    }

    pub fn nbd_route_cache_ttl(&self) -> Duration {
        Duration::from_millis(self.nbd_route_cache_ttl_ms)
    }

    pub fn nbd_route_fetch_timeout(&self) -> Duration {
        Duration::from_millis(self.nbd_route_fetch_timeout_ms)
    }

    pub fn nbd_request_timeout(&self) -> Duration {
        Duration::from_millis(self.nbd_request_timeout_ms)
    }

    /// Effective server backstop. It is always later than the quorum timeout,
    /// so setting `KSP_QUORUM_TIMEOUT_MS` alone cannot make the server cut a
    /// legitimate quorum operation short.
    pub fn nbd_effective_request_timeout(&self) -> Duration {
        self.nbd_request_timeout()
            .max(self.quorum_timeout() + Duration::from_secs(5))
    }

    pub fn nbd_shutdown_grace(&self) -> Duration {
        Duration::from_millis(self.nbd_shutdown_grace_ms)
    }

    pub fn lease_ttl(&self) -> Duration {
        Duration::from_millis(self.lease_ttl_ms)
    }

    pub fn lease_renew_interval(&self) -> Duration {
        Duration::from_millis(self.lease_renew_interval_ms)
    }
}

fn env_u64(name: &str) -> Result<Option<u64>, AppError> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .map(Some)
            .map_err(|error| AppError::Configuration(format!("invalid {name} {value:?}: {error}"))),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(AppError::Configuration(format!(
            "cannot read {name}: {error}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        let config = AppConfig::default();

        assert_eq!(config.node_name, "localhost");
        assert_eq!(config.log_level, "info");
    }

    #[test]
    fn config_file_round_trips_with_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let original = AppConfig {
            node_name: "worker-1".to_string(),
            ..Default::default()
        };
        std::fs::write(&path, serde_json::to_string(&original).unwrap()).unwrap();
        let loaded = AppConfig::load(Some(path.to_str().unwrap())).unwrap();
        assert_eq!(loaded.node_name, "worker-1");
        assert_eq!(
            loaded.default_pool_size_bytes,
            original.default_pool_size_bytes
        );
    }

    #[test]
    fn missing_config_file_is_an_error() {
        assert!(AppConfig::load(Some("/nonexistent/config.json")).is_err());
    }

    #[test]
    fn nbd_defaults_are_conservative() {
        let config = AppConfig::default();
        assert_eq!(config.data_path, DataPath::Nbd);
        assert_eq!(config.quorum_timeout_ms, 30_000);
        assert_eq!(config.nbd_route_cache_ttl_ms, 5_000);
        assert_eq!(config.nbd_route_fetch_timeout_ms, 5_000);
        assert_eq!(config.nbd_request_timeout_ms, 35_000);
        assert_eq!(config.nbd_shutdown_grace_ms, 30_000);
        assert_eq!(config.nbd_device_timeout_secs, 30);
        assert_eq!(config.nbd_max_request_bytes, 4 * 1024 * 1024);
    }

    #[test]
    fn data_path_parsing_is_strict() {
        assert_eq!(DataPath::parse("loop"), Some(DataPath::Loop));
        assert_eq!(DataPath::parse("NBD"), Some(DataPath::Nbd));
        assert_eq!(DataPath::parse("ublk"), None);
        assert_eq!(DataPath::Loop.as_str(), "loop");
        assert_eq!(DataPath::Nbd.as_str(), "nbd");
    }

    #[test]
    fn new_config_fields_deserialize_with_defaults() {
        let mut value = serde_json::to_value(AppConfig::default()).unwrap();
        let object = value.as_object_mut().unwrap();
        for field in [
            "data_path",
            "quorum_timeout_ms",
            "nbd_route_cache_ttl_ms",
            "nbd_route_fetch_timeout_ms",
            "nbd_request_timeout_ms",
            "nbd_shutdown_grace_ms",
            "nbd_device_timeout_secs",
            "nbd_max_request_bytes",
        ] {
            object.remove(field);
        }
        let loaded: AppConfig = serde_json::from_value(value).unwrap();
        assert_eq!(loaded.data_path, DataPath::Nbd);
        assert_eq!(loaded.quorum_timeout_ms, 30_000);
        assert_eq!(loaded.nbd_max_request_bytes, 4 * 1024 * 1024);
    }
}
