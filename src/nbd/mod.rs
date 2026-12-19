//! Replicated block data path over Linux NBD.
//!
//! The replicated NBD data path is selected by default with
//! `KSP_DATA_PATH=nbd`. `KSP_DATA_PATH=loop` selects the local-device
//! compatibility path, which is not replicated through the NBD exporter.

pub mod backend;
pub mod device;
pub mod export;
pub mod protocol;
pub mod route;
pub mod server;

pub use backend::{BlockBackend, NBD_BLOCK_SIZE, ReplicatedBlockBackend, errno_for};
pub use device::{
    AttachedDevice, DeviceLease, DeviceSpec, LinuxNbdDeviceBackend, NbdDeviceBackend,
};
pub use export::{BlockExporter, ExportedDevice, NbdExporter, NbdExporterConfig};
pub use protocol::{Reply, Request};
pub use route::{
    GrpcRouteSource, InProcessRouteSource, RouteCache, VolumeRoute, VolumeRouteSource,
};
pub use server::{NbdServerConfig, SessionEnd, SessionSummary, serve_connection};
