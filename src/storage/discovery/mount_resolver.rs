//! Mount-to-block-device topology resolution.
//!
//! Replaces the earlier `storage::topology` + `storage::device` pair. The
//! resolver is backed by an injectable sysfs root and caches repeated
//! resolutions by `major:minor`.

use std::collections::HashMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;
use crate::storage::discovery::sysfs::{BlockDeviceInfo, DeviceResolver};
use crate::storage::filesystem::MountInfo;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedMount {
    pub mount: MountInfo,
    pub block_device: Option<BlockDeviceInfo>,
}

pub fn resolve_mounts(
    sysfs_root: &Path,
    mounts: &[MountInfo],
) -> Result<Vec<ResolvedMount>, AppError> {
    let resolver = DeviceResolver::new(sysfs_root);

    // One scan produces all devices; build the major:minor index once.
    let devices = crate::storage::discovery::sysfs::SysfsDiscovery::new(sysfs_root).scan(&[])?;
    let mut by_major_minor: HashMap<String, Option<BlockDeviceInfo>> = HashMap::new();
    for device in devices {
        by_major_minor.insert(device.major_minor.clone(), Some(device));
    }

    let mut resolved = Vec::with_capacity(mounts.len());
    for mount in mounts {
        let block_device = if let Some(cached) = by_major_minor.get(&mount.major_minor) {
            cached.clone()
        } else {
            // Fall back to symlink resolution through dev/block.
            let found = resolver.resolve(&mount.major_minor)?;
            by_major_minor.insert(mount.major_minor.clone(), found.clone());
            found
        };
        resolved.push(ResolvedMount {
            mount: mount.clone(),
            block_device,
        });
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::discovery::sysfs::fixture::{FakeDevice, FakeSysfs};

    fn create_mount(major_minor: &str) -> MountInfo {
        MountInfo {
            mount_id: 1,
            parent_mount_id: 0,
            major_minor: major_minor.to_string(),
            root: "/".to_string(),
            mount_point: "/test".to_string(),
            filesystem_type: "ext4".to_string(),
            source: "/dev/sdd".to_string(),
        }
    }

    #[test]
    fn resolves_mount_to_block_device() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 1_024));

        let mounts = vec![create_mount("8:48")];
        let result = resolve_mounts(&sys.root, &mounts).unwrap();

        assert_eq!(result.len(), 1);
        let device = result[0].block_device.as_ref().unwrap();
        assert_eq!(device.name.as_str(), "sdd");
        assert_eq!(device.major_minor, "8:48");
    }

    #[test]
    fn preserves_mount_without_block_device() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 1_024));

        let mounts = vec![create_mount("0:65")];
        let result = resolve_mounts(&sys.root, &mounts).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].block_device.is_none());
        assert_eq!(result[0].mount.major_minor, "0:65");
    }

    #[test]
    fn repeated_mounts_resolve_to_same_device() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 1_024));

        let mounts = vec![create_mount("8:48"), create_mount("8:48")];
        let result = resolve_mounts(&sys.root, &mounts).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(
            result[0].block_device.as_ref().unwrap().name,
            result[1].block_device.as_ref().unwrap().name
        );
    }
}
