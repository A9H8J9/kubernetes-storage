//! Volume exporter: combines the NBD server, replication backend and kernel
//! device lifecycle.
//!
//! One export owns one `/dev/nbdN` and one server task. The device lease is
//! moved into the server task, so an abrupt client disconnect ends the task
//! and releases the device without waiting for CSI to call unstage. The
//! exporter map only holds the device path, a cancellation token and the task
//! handle; finished entries are reaped on the next lookup or export.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core::error::AppError;
use crate::core::ids::{VolumeId, validate_path_component};
use crate::nbd::backend::{BlockBackend, ReplicatedBlockBackend};
use crate::nbd::device::{DeviceSpec, NbdDeviceBackend};
use crate::nbd::route::RouteCache;
use crate::nbd::server::{self, NbdServerConfig};
use crate::observability::Metrics;
use crate::observability::http::names;
use crate::replication::ReplicationCoordinator;
use crate::replication::lease::LeaseProvider;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedDevice {
    pub volume_id: String,
    pub device_path: String,
    /// Socket path for transports that use a filesystem socket. The kernel
    /// client uses a private `socketpair`, so this is `None` in this
    /// implementation.
    pub socket_path: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NbdExporterConfig {
    pub quorum_timeout: Duration,
    pub request_timeout: Duration,
    pub route_fetch_timeout: Duration,
    pub shutdown_grace: Duration,
    pub device_timeout_secs: u32,
    pub max_request_bytes: u32,
}

impl Default for NbdExporterConfig {
    fn default() -> Self {
        Self {
            quorum_timeout: Duration::from_secs(30),
            request_timeout: Duration::from_secs(35),
            route_fetch_timeout: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(30),
            device_timeout_secs: 30,
            max_request_bytes: 4 * 1024 * 1024,
        }
    }
}

#[async_trait]
pub trait BlockExporter: Send + Sync {
    async fn export(&self, volume_id: &str) -> Result<ExportedDevice, AppError>;
    async fn unexport(&self, volume_id: &str) -> Result<(), AppError>;
    fn exported(&self, volume_id: &str) -> Option<ExportedDevice>;
}

struct ExportEntry {
    device_path: String,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

#[derive(Clone)]
struct LeaseWiring {
    provider: Arc<dyn LeaseProvider>,
    node_name: String,
    renew_interval: Duration,
}

pub struct NbdExporter {
    config: NbdExporterConfig,
    routes: Arc<RouteCache>,
    coordinator: ReplicationCoordinator,
    devices: Arc<dyn NbdDeviceBackend>,
    metrics: Arc<Metrics>,
    exports: Mutex<BTreeMap<String, ExportEntry>>,
    /// Serializes export/unexport so two requests for one volume cannot both
    /// allocate a device.
    export_lock: tokio::sync::Mutex<()>,
    leases: Option<LeaseWiring>,
}

impl NbdExporter {
    pub fn new(
        config: NbdExporterConfig,
        routes: Arc<RouteCache>,
        devices: Arc<dyn NbdDeviceBackend>,
        metrics: Arc<Metrics>,
    ) -> Self {
        let coordinator = ReplicationCoordinator::new(Arc::clone(&metrics));
        Self {
            config,
            routes,
            coordinator,
            devices,
            metrics,
            exports: Mutex::new(BTreeMap::new()),
            export_lock: tokio::sync::Mutex::new(()),
            leases: None,
        }
    }

    /// Enables lease acquisition, renewal and fencing for exported writes.
    pub fn with_leases(
        mut self,
        provider: Arc<dyn LeaseProvider>,
        node_name: impl Into<String>,
        renew_interval: Duration,
    ) -> Self {
        self.leases = Some(LeaseWiring {
            provider,
            node_name: node_name.into(),
            renew_interval,
        });
        self
    }

    /// Cancels every export and waits up to the configured grace period for
    /// in-flight requests and device cleanup to finish.
    pub async fn shutdown_all(&self) {
        let _guard = self.export_lock.lock().await;
        let entries = {
            let mut exports = self.exports.lock().unwrap();
            std::mem::take(&mut *exports)
        };
        for entry in entries.values() {
            entry.shutdown.cancel();
        }
        if entries.is_empty() {
            return;
        }
        let count = entries.len();
        let joins = futures::future::join_all(entries.into_values().map(|entry| entry.task));
        match tokio::time::timeout(self.config.shutdown_grace, joins).await {
            Ok(_) => tracing::info!(exports = count, "NBD exports shut down"),
            Err(_) => tracing::warn!(
                exports = count,
                grace_ms = self.config.shutdown_grace.as_millis(),
                "NBD exports did not finish within the shutdown grace period"
            ),
        }
    }

    async fn export_inner(&self, volume_id: &str) -> Result<ExportedDevice, AppError> {
        validate_path_component(volume_id, "volume")?;
        let _guard = self.export_lock.lock().await;

        // Reap sessions that ended because the kernel client disconnected.
        {
            let mut exports = self.exports.lock().unwrap();
            exports.retain(|_, entry| !entry.task.is_finished());
            if let Some(device_path) = exports
                .get(volume_id)
                .map(|entry| entry.device_path.clone())
            {
                return Ok(ExportedDevice {
                    volume_id: volume_id.to_string(),
                    device_path,
                    socket_path: None,
                });
            }
        }

        let route = tokio::time::timeout(
            self.config.route_fetch_timeout,
            self.routes.route(volume_id),
        )
        .await
        .map_err(|_| {
            AppError::Timeout(format!(
                "route fetch for volume {volume_id} timed out after {:?}",
                self.config.route_fetch_timeout
            ))
        })??;

        let volume = VolumeId::new(volume_id)?;
        let mut backend = ReplicatedBlockBackend::new(
            volume,
            route.clone(),
            Arc::clone(&self.routes),
            self.coordinator.clone(),
            self.config.quorum_timeout,
            Arc::clone(&self.metrics),
        );
        if let Some(leases) = &self.leases {
            backend = backend.with_lease_provider(
                Arc::clone(&leases.provider),
                leases.node_name.clone(),
                leases.renew_interval,
            );
        }
        let backend: Arc<dyn BlockBackend> = Arc::new(backend);

        let spec = DeviceSpec {
            size_bytes: route.size_bytes,
            block_size: crate::nbd::backend::NBD_BLOCK_SIZE as u64,
            timeout_secs: self.config.device_timeout_secs,
            flags: crate::nbd::protocol::DEFAULT_SERVER_FLAGS,
        };
        let devices = Arc::clone(&self.devices);
        let attached = tokio::task::spawn_blocking(move || devices.attach(spec))
            .await
            .map_err(|error| AppError::Internal(format!("NBD attach task failed: {error}")))??;
        let (device_path, userspace, lease) = attached.into_parts();
        userspace.set_nonblocking(true).map_err(|error| {
            // `lease` drops here and releases the kernel device.
            AppError::Unavailable(format!("cannot make NBD socket nonblocking: {error}"))
        })?;
        let userspace = tokio::net::UnixStream::from_std(userspace).map_err(|error| {
            AppError::Unavailable(format!("cannot register NBD socket with tokio: {error}"))
        })?;

        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let metrics = Arc::clone(&self.metrics);
        let volume_name = volume_id.to_string();
        let server_config = NbdServerConfig {
            request_timeout: self.config.request_timeout,
            max_request_bytes: self.config.max_request_bytes,
            shutdown_grace: self.config.shutdown_grace,
        };
        let task = tokio::spawn(async move {
            match server::serve_connection(
                userspace,
                backend,
                server_config,
                Arc::clone(&metrics),
                token,
            )
            .await
            {
                Ok(summary) => tracing::info!(
                    volume = %volume_name,
                    requests = summary.requests,
                    end = ?summary.end,
                    "NBD session ended"
                ),
                Err(error) => tracing::warn!(
                    volume = %volume_name,
                    error = %error,
                    "NBD session failed"
                ),
            }
            // Device cleanup performs blocking ioctls, so keep it off the
            // async worker. The lease is dropped even if the session failed.
            let _ = tokio::task::spawn_blocking(move || drop(lease)).await;
        });

        {
            let mut exports = self.exports.lock().unwrap();
            exports.insert(
                volume_id.to_string(),
                ExportEntry {
                    device_path: device_path.clone(),
                    shutdown,
                    task,
                },
            );
        }
        tracing::info!(
            volume = volume_id,
            device = %device_path,
            size_bytes = route.size_bytes,
            epoch = route.epoch,
            replicas = route.target_count(),
            "exported NBD device"
        );
        Ok(ExportedDevice {
            volume_id: volume_id.to_string(),
            device_path,
            socket_path: None,
        })
    }
}

#[async_trait]
impl BlockExporter for NbdExporter {
    async fn export(&self, volume_id: &str) -> Result<ExportedDevice, AppError> {
        match self.export_inner(volume_id).await {
            Ok(device) => {
                self.metrics.counter_inc(
                    names::NBD_EXPORTS_TOTAL,
                    &[("op", "export"), ("result", "ok")],
                );
                Ok(device)
            }
            Err(error) => {
                self.metrics.counter_inc(
                    names::NBD_EXPORTS_TOTAL,
                    &[("op", "export"), ("result", "error")],
                );
                Err(error)
            }
        }
    }

    async fn unexport(&self, volume_id: &str) -> Result<(), AppError> {
        validate_path_component(volume_id, "volume")?;
        let _guard = self.export_lock.lock().await;
        let entry = {
            let mut exports = self.exports.lock().unwrap();
            exports.remove(volume_id)
        };
        let Some(entry) = entry else {
            return Ok(());
        };
        entry.shutdown.cancel();
        match tokio::time::timeout(self.config.shutdown_grace, entry.task).await {
            Ok(Ok(())) => {
                self.metrics.counter_inc(
                    names::NBD_EXPORTS_TOTAL,
                    &[("op", "unexport"), ("result", "ok")],
                );
                Ok(())
            }
            Ok(Err(error)) => {
                self.metrics.counter_inc(
                    names::NBD_EXPORTS_TOTAL,
                    &[("op", "unexport"), ("result", "error")],
                );
                Err(AppError::Internal(format!(
                    "NBD session task failed during unexport: {error}"
                )))
            }
            Err(_) => {
                self.metrics.counter_inc(
                    names::NBD_EXPORTS_TOTAL,
                    &[("op", "unexport"), ("result", "timeout")],
                );
                Err(AppError::Timeout(format!(
                    "unexport of {volume_id} exceeded {:?}",
                    self.config.shutdown_grace
                )))
            }
        }
    }

    fn exported(&self, volume_id: &str) -> Option<ExportedDevice> {
        let mut exports = self.exports.lock().ok()?;
        if exports
            .get(volume_id)
            .is_some_and(|entry| entry.task.is_finished())
        {
            exports.remove(volume_id);
            return None;
        }
        exports.get(volume_id).map(|entry| ExportedDevice {
            volume_id: volume_id.to_string(),
            device_path: entry.device_path.clone(),
            socket_path: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use tokio::sync::RwLock;

    use crate::nbd::device::test_attached;
    use crate::nbd::route::{VolumeRoute, VolumeRouteSource};

    struct FixedSource {
        route: RwLock<VolumeRoute>,
    }

    #[async_trait]
    impl VolumeRouteSource for FixedSource {
        async fn fetch_route(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
            let route = self.route.read().await.clone();
            if route.volume_id.as_str() != volume_id {
                return Err(AppError::NotFound("no such volume".into()));
            }
            Ok(route)
        }
    }

    fn route(volume: &str) -> VolumeRoute {
        VolumeRoute {
            volume_id: VolumeId::new(volume).unwrap(),
            epoch: 1,
            size_bytes: 8192,
            replication_factor: 1,
            targets: Vec::new(),
        }
    }

    struct FakeDevices {
        fail: AtomicBool,
        attaches: AtomicUsize,
        released: Arc<AtomicUsize>,
    }

    impl NbdDeviceBackend for FakeDevices {
        fn attach(
            &self,
            _spec: DeviceSpec,
        ) -> Result<crate::nbd::device::AttachedDevice, AppError> {
            self.attaches.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err(AppError::Unavailable("injected attach failure".into()));
            }
            Ok(test_attached("/dev/nbd0", Arc::clone(&self.released)))
        }
    }

    fn exporter(
        fake: Arc<FakeDevices>,
        route: VolumeRoute,
    ) -> (NbdExporter, Arc<Metrics>, Arc<RouteCache>) {
        let metrics = Arc::new(Metrics::new());
        let cache = Arc::new(RouteCache::new(
            Arc::new(FixedSource {
                route: RwLock::new(route),
            }),
            Duration::from_secs(60),
            Duration::from_secs(1),
            Arc::clone(&metrics),
        ));
        (
            NbdExporter::new(
                NbdExporterConfig {
                    quorum_timeout: Duration::from_millis(50),
                    request_timeout: Duration::from_millis(100),
                    route_fetch_timeout: Duration::from_millis(100),
                    shutdown_grace: Duration::from_millis(500),
                    device_timeout_secs: 30,
                    max_request_bytes: 8192,
                },
                Arc::clone(&cache),
                fake,
                Arc::clone(&metrics),
            ),
            metrics,
            cache,
        )
    }

    #[tokio::test]
    async fn export_is_idempotent_and_unexport_releases_the_device() {
        let fake = Arc::new(FakeDevices {
            fail: AtomicBool::new(false),
            attaches: AtomicUsize::new(0),
            released: Arc::new(AtomicUsize::new(0)),
        });
        let (exporter, _metrics, _cache) = exporter(Arc::clone(&fake), route("vol-1"));

        let first = exporter.export("vol-1").await.unwrap();
        assert_eq!(first.device_path, "/dev/nbd0");
        assert_eq!(fake.attaches.load(Ordering::SeqCst), 1);

        let second = exporter.export("vol-1").await.unwrap();
        assert_eq!(second.device_path, first.device_path);
        assert_eq!(fake.attaches.load(Ordering::SeqCst), 1);
        assert!(exporter.exported("vol-1").is_some());

        exporter.unexport("vol-1").await.unwrap();
        assert!(exporter.exported("vol-1").is_none());
        assert_eq!(fake.released.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn attach_failure_leaves_no_export() {
        let fake = Arc::new(FakeDevices {
            fail: AtomicBool::new(true),
            attaches: AtomicUsize::new(0),
            released: Arc::new(AtomicUsize::new(0)),
        });
        let (exporter, metrics, _cache) = exporter(Arc::clone(&fake), route("vol-1"));
        let error = exporter.export("vol-1").await.unwrap_err();
        assert!(matches!(error, AppError::Unavailable(_)));
        assert!(exporter.exported("vol-1").is_none());
        assert_eq!(fake.released.load(Ordering::SeqCst), 0);
        assert!(
            metrics
                .render()
                .contains("ksp_nbd_exports_total{op=\"export\",result=\"error\"} 1")
        );
    }

    #[tokio::test]
    async fn shutdown_all_cancels_and_releases_exports() {
        let fake = Arc::new(FakeDevices {
            fail: AtomicBool::new(false),
            attaches: AtomicUsize::new(0),
            released: Arc::new(AtomicUsize::new(0)),
        });
        let (exporter, _metrics, _cache) = exporter(Arc::clone(&fake), route("vol-1"));
        exporter.export("vol-1").await.unwrap();
        exporter.shutdown_all().await;
        assert!(exporter.exported("vol-1").is_none());
        assert_eq!(fake.released.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn invalid_volume_ids_are_rejected() {
        let fake = Arc::new(FakeDevices {
            fail: AtomicBool::new(false),
            attaches: AtomicUsize::new(0),
            released: Arc::new(AtomicUsize::new(0)),
        });
        let (exporter, _metrics, _cache) = exporter(fake, route("vol-1"));
        assert!(exporter.export("../escape").await.is_err());
        assert!(exporter.unexport("../escape").await.is_err());
    }
}
