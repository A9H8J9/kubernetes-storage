//! Storage inventory: joins sysfs discovery with the mount table.

pub mod mount_resolver;
pub mod sysfs;

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;
use crate::storage::discovery::mount_resolver::{ResolvedMount, resolve_mounts};
use crate::storage::discovery::sysfs::{BlockDeviceInfo, DeviceMount, SysfsDiscovery};
use crate::storage::filesystem::MountInfo;

pub const AGENT_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inventory {
    pub devices: Vec<BlockDeviceInfo>,
    pub mounts: Vec<ResolvedMount>,
    pub collected_at_ms: i64,
}

impl Inventory {
    /// Collects a full read-only inventory from an injectable sysfs root and
    /// mount table. Tests pass fixture paths; production passes `/sys` and
    /// parsed `/proc/self/mountinfo`.
    pub fn collect(sysfs_root: &Path, mounts: &[MountInfo]) -> Result<Self, AppError> {
        let device_mounts: Vec<DeviceMount> = mounts
            .iter()
            .map(|m| DeviceMount {
                major_minor: m.major_minor.clone(),
                mount_point: m.mount_point.clone(),
                filesystem_type: m.filesystem_type.clone(),
                source: m.source.clone(),
            })
            .collect();

        let discovery = SysfsDiscovery::new(sysfs_root);
        let devices = discovery.scan(&device_mounts)?;
        let resolved = resolve_mounts(sysfs_root, mounts)?;

        Ok(Self {
            devices,
            mounts: resolved,
            collected_at_ms: crate::core::health::now_ms(),
        })
    }

    pub fn usable_devices(&self) -> Vec<&BlockDeviceInfo> {
        self.devices
            .iter()
            .filter(|device| device.is_usable_as_storage())
            .collect()
    }

    /// Total capacity of unique underlying disks. Multiple mounts of the same
    /// device are never counted as independent capacity.
    pub fn raw_capacity_bytes(&self) -> u64 {
        self.devices
            .iter()
            .filter(|device| device.kind == sysfs::DeviceKind::Disk)
            .map(|device| device.size_bytes)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::discovery::sysfs::fixture::{FakeDevice, FakeSysfs};

    fn mount(major_minor: &str, mount_point: &str) -> MountInfo {
        MountInfo {
            mount_id: 1,
            parent_mount_id: 0,
            major_minor: major_minor.to_string(),
            root: "/".to_string(),
            mount_point: mount_point.to_string(),
            filesystem_type: "ext4".to_string(),
            source: "/dev/sdd".to_string(),
        }
    }

    #[test]
    fn collects_inventory_and_resolves_mounts() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 2_048))
            .add_device(FakeDevice::disk("sdb", "8:16", 1_024));

        let inventory = Inventory::collect(&sys.root, &[mount("8:48", "/mnt/a")]).unwrap();
        assert_eq!(inventory.devices.len(), 2);
        // sdd is mounted, so only sdb is usable.
        assert_eq!(inventory.usable_devices().len(), 1);
        assert_eq!(inventory.usable_devices()[0].name.as_str(), "sdb");
        assert_eq!(inventory.raw_capacity_bytes(), 3_072 * 512);

        let resolved = &inventory.mounts[0];
        assert_eq!(resolved.block_device.as_ref().unwrap().name.as_str(), "sdd");
    }

    #[test]
    fn same_device_mounted_twice_counts_once() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 2_048));
        let mounts = vec![mount("8:48", "/"), mount("8:48", "/var/lib")];
        let inventory = Inventory::collect(&sys.root, &mounts).unwrap();
        assert_eq!(inventory.raw_capacity_bytes(), 2_048 * 512);
        assert_eq!(inventory.devices[0].mounts.len(), 2);
    }
}
