//! Read-only Linux block-device discovery through sysfs.
//!
//! Every read goes through an injectable sysfs root so tests use temporary
//! fixtures and never touch the host's devices. Discovery never opens a
//! device node for writing and never formats, partitions or mounts anything.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;
use crate::core::ids::{DevPath, DeviceName};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceKind {
    /// A whole disk exposed by a hardware bus (SCSI, NVMe, virtio, ...).
    Disk,
    /// A partition of a parent disk.
    Partition,
    /// A loop device.
    Loop,
    /// A RAM disk.
    Ram,
    /// A device-mapper (LVM, crypt, multipath) virtual device.
    DeviceMapper,
    /// A software RAID device.
    MdRaid,
    /// A block device whose type cannot be determined from sysfs.
    Unknown,
}

impl DeviceKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disk => "disk",
            Self::Partition => "partition",
            Self::Loop => "loop",
            Self::Ram => "ram",
            Self::DeviceMapper => "device_mapper",
            Self::MdRaid => "md_raid",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "disk" => Self::Disk,
            "partition" => Self::Partition,
            "loop" => Self::Loop,
            "ram" => Self::Ram,
            "device_mapper" => Self::DeviceMapper,
            "md_raid" => Self::MdRaid,
            _ => Self::Unknown,
        }
    }

    /// Virtual devices do not represent dedicated physical capacity.
    pub fn is_virtual(&self) -> bool {
        matches!(
            self,
            Self::Loop | Self::Ram | Self::DeviceMapper | Self::MdRaid
        )
    }
}

/// A filesystem attachment found in the mount table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountAttachment {
    pub mount_point: String,
    pub filesystem_type: String,
    pub source: String,
}

/// Facts about one block device, as observed in sysfs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockDeviceInfo {
    pub name: DeviceName,
    pub sysfs_path: PathBuf,
    pub dev_path: DevPath,
    pub major_minor: String,
    pub size_bytes: u64,
    pub kind: DeviceKind,
    pub parent: Option<DeviceName>,
    pub children: Vec<DeviceName>,
    pub logical_sector_size: Option<u32>,
    pub physical_sector_size: Option<u32>,
    pub rotational: Option<bool>,
    pub removable: Option<bool>,
    pub model: Option<String>,
    pub serial: Option<String>,
    pub wwid: Option<String>,
    pub stable_ids: Vec<String>,
    pub mounts: Vec<MountAttachment>,
}

impl BlockDeviceInfo {
    /// Returns `Ok(())` when the device can be offered as raw storage.
    ///
    /// This is advisory discovery only. It never grants permission to write.
    pub fn eligibility(&self) -> Result<(), String> {
        match self.kind {
            DeviceKind::Disk => {}
            DeviceKind::Partition => return Err("partition".to_string()),
            DeviceKind::Loop => return Err("loop device".to_string()),
            DeviceKind::Ram => return Err("ram device".to_string()),
            DeviceKind::DeviceMapper => return Err("device-mapper device".to_string()),
            DeviceKind::MdRaid => return Err("software raid device".to_string()),
            DeviceKind::Unknown => return Err("unknown device type".to_string()),
        }
        if !self.children.is_empty() {
            return Err("device has partitions".to_string());
        }
        if !self.mounts.is_empty() {
            return Err("device is mounted or holds a filesystem in use".to_string());
        }
        if self.size_bytes == 0 {
            return Err("device has zero size".to_string());
        }
        if self.removable == Some(true) {
            return Err("removable device".to_string());
        }
        Ok(())
    }

    pub fn is_usable_as_storage(&self) -> bool {
        self.eligibility().is_ok()
    }

    pub fn stable_identity(&self) -> Option<&str> {
        self.wwid
            .as_deref()
            .or_else(|| self.stable_ids.first().map(String::as_str))
            .or(self.serial.as_deref())
    }
}

/// Raw mount entry needed to annotate devices.
#[derive(Debug, Clone)]
pub struct DeviceMount {
    pub major_minor: String,
    pub mount_point: String,
    pub filesystem_type: String,
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct SysfsDiscovery {
    root: PathBuf,
}

impl SysfsDiscovery {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn host() -> Self {
        Self::new("/sys")
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Scans all block devices and partitions below `<sysfs>/block`.
    pub fn scan(&self, mounts: &[DeviceMount]) -> Result<Vec<BlockDeviceInfo>, AppError> {
        let block_dir = self.root.join("block");
        let entries = fs::read_dir(&block_dir).map_err(|error| {
            AppError::Storage(format!(
                "failed to read block devices at {}: {error}",
                block_dir.display()
            ))
        })?;

        let stable_index = self.load_stable_ids();

        let mut devices: BTreeMap<String, BlockDeviceInfo> = BTreeMap::new();
        let mut raw_entries: Vec<(String, PathBuf, Option<String>)> = Vec::new();

        for entry in entries {
            let entry = entry.map_err(|error| {
                AppError::Storage(format!("failed to read sysfs entry: {error}"))
            })?;
            let name = entry.file_name().to_string_lossy().to_string();
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            raw_entries.push((name.clone(), path.clone(), None));

            // Partitions are directories named after the parent device that
            // contain a file called "partition".
            if let Ok(children) = fs::read_dir(&path) {
                for child in children.flatten() {
                    let child_path = child.path();
                    if child_path.is_dir() && child_path.join("partition").exists() {
                        let child_name = child.file_name().to_string_lossy().to_string();
                        raw_entries.push((child_name, child_path, Some(name.clone())));
                    }
                }
            }
        }

        for (name, path, parent) in raw_entries {
            let device_name = DeviceName::new(name.clone()).map_err(|error| {
                AppError::Storage(format!("invalid device name from sysfs: {error}"))
            })?;

            let dev_path = DevPath::new(format!("/dev/{name}"))?;

            let dev_id = self.read_trim(&path.join("dev")).unwrap_or_default();
            let major_minor = if dev_id.is_empty() {
                // The major:minor pair is unknown for this fixture entry.
                "unknown".to_string()
            } else {
                dev_id
            };

            let sectors = self
                .read_trim(&path.join("size"))
                .and_then(|value| value.parse::<u64>().ok());

            // sysfs reports size in 512-byte sectors. Unknown stays unknown
            // and is reported as zero with the device marked ineligible.
            let size_bytes = sectors
                .and_then(|sectors| sectors.checked_mul(512))
                .unwrap_or(0);

            let kind = classify(&name, &path, parent.as_deref());
            let parent = parent
                .map(|parent| {
                    DeviceName::new(parent).map_err(|error| {
                        AppError::Storage(format!("invalid parent device name: {error}"))
                    })
                })
                .transpose()?;

            let logical_sector_size = self
                .read_trim(&path.join("queue/logical_block_size"))
                .and_then(|v| v.parse::<u32>().ok());
            let physical_sector_size = self
                .read_trim(&path.join("queue/physical_block_size"))
                .and_then(|v| v.parse::<u32>().ok());
            let rotational = self
                .read_trim(&path.join("queue/rotational"))
                .and_then(|v| parse_bool(&v));
            let removable = self
                .read_trim(&path.join("removable"))
                .and_then(|v| parse_bool(&v));

            let model = self.read_trim(&path.join("device/model"));
            let serial = self.read_trim(&path.join("device/serial"));
            let wwid = self.read_trim(&path.join("device/wwid"));

            let mut stable_ids = stable_index.get(&name).cloned().unwrap_or_default();
            stable_ids.sort();
            stable_ids.dedup();

            let mut device_mounts = Vec::new();
            if major_minor != "unknown" {
                for mount in mounts.iter().filter(|m| m.major_minor == major_minor) {
                    if !device_mounts.iter().any(|m: &MountAttachment| {
                        m.mount_point == mount.mount_point
                            && m.filesystem_type == mount.filesystem_type
                    }) {
                        device_mounts.push(MountAttachment {
                            mount_point: mount.mount_point.clone(),
                            filesystem_type: mount.filesystem_type.clone(),
                            source: mount.source.clone(),
                        });
                    }
                }
            }

            devices.insert(
                name,
                BlockDeviceInfo {
                    name: device_name,
                    sysfs_path: path,
                    dev_path,
                    major_minor,
                    size_bytes,
                    kind,
                    parent,
                    children: Vec::new(),
                    logical_sector_size,
                    physical_sector_size,
                    rotational,
                    removable,
                    model,
                    serial,
                    wwid,
                    stable_ids,
                    mounts: device_mounts,
                },
            );
        }

        // Fill in parent -> children links now that all devices exist.
        let links: Vec<(String, String)> = devices
            .values()
            .filter_map(|device| {
                device
                    .parent
                    .as_ref()
                    .map(|parent| (parent.to_string(), device.name.to_string()))
            })
            .collect();
        for (parent, child) in links {
            if let Some(entry) = devices.get_mut(&parent) {
                entry.children.push(DeviceName::new(child)?);
            }
        }
        for device in devices.values_mut() {
            device.children.sort();
        }

        Ok(devices.into_values().collect())
    }

    /// Reads `/dev/disk/by-id`-style symlinks and maps them to device names.
    fn load_stable_ids(&self) -> BTreeMap<String, Vec<String>> {
        let by_id_dir = self.root.join("dev/disk/by-id");
        let mut index: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let Ok(entries) = fs::read_dir(&by_id_dir) else {
            return index;
        };
        for entry in entries.flatten() {
            let id = entry.file_name().to_string_lossy().to_string();
            let path = entry.path();
            // Prefer the symlink target; fall back to the link name suffix.
            let target_name = fs::read_link(&path)
                .ok()
                .and_then(|target| target.file_name().map(|n| n.to_string_lossy().to_string()))
                .or_else(|| {
                    path.file_name()
                        .and_then(|_| id.rsplit('-').next().map(str::to_string))
                });
            if let Some(device_name) = target_name {
                let is_link = fs::symlink_metadata(&path)
                    .map(|m| m.file_type().is_symlink())
                    .unwrap_or(false);
                if is_link || by_id_dir.join(&device_name).exists() {
                    index.entry(device_name).or_default().push(id);
                }
            }
        }
        index
    }

    fn read_trim(&self, path: &Path) -> Option<String> {
        fs::read_to_string(path)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    }
}

fn classify(name: &str, path: &Path, parent: Option<&str>) -> DeviceKind {
    if parent.is_some() || path.join("partition").exists() {
        return DeviceKind::Partition;
    }
    if name.starts_with("loop") {
        return DeviceKind::Loop;
    }
    if name.starts_with("ram") {
        return DeviceKind::Ram;
    }
    if name.starts_with("dm-") {
        return DeviceKind::DeviceMapper;
    }
    if name.starts_with("md") && path.join("md").exists() {
        return DeviceKind::MdRaid;
    }
    // A hardware-backed disk has a "device" link or directory in sysfs.
    if path.join("device").exists() {
        return DeviceKind::Disk;
    }
    DeviceKind::Unknown
}

pub fn parse_bool(value: &str) -> Option<bool> {
    match value.trim() {
        "0" => Some(false),
        "1" => Some(true),
        _ => None,
    }
}

/// Resolves a `major:minor` pair against a sysfs root.
///
/// Replaces the earlier, duplicated device resolver. Works with both the real
/// `/sys` and injected test fixtures through `dev/block` or the `dev` files of
/// scanned devices.
#[derive(Debug, Clone)]
pub struct DeviceResolver {
    root: PathBuf,
}

impl DeviceResolver {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn resolve(&self, major_minor: &str) -> Result<Option<BlockDeviceInfo>, AppError> {
        if !is_major_minor(major_minor) {
            return Ok(None);
        }

        // Fast path: /sys/dev/block/<major:minor> in the classic layout.
        let link = self.root.join("dev/block").join(major_minor);
        if let Ok(resolved) = fs::canonicalize(&link) {
            // Only trust a resolved path that stays inside the sysfs root.
            let canonical_root = fs::canonicalize(&self.root).unwrap_or_else(|_| self.root.clone());
            if resolved.starts_with(&canonical_root)
                && let Some(name) = resolved.file_name().and_then(|n| n.to_str())
                && let Some(device) = self.find_by_dev_file(name)?
            {
                return Ok(Some(device));
            }
        }

        // Robust path: scan block devices and match their `dev` attribute.
        let devices = SysfsDiscovery::new(&self.root).scan(&[])?;
        Ok(devices
            .into_iter()
            .find(|device| device.major_minor == major_minor))
    }

    fn find_by_dev_file(&self, name: &str) -> Result<Option<BlockDeviceInfo>, AppError> {
        let devices = SysfsDiscovery::new(&self.root).scan(&[])?;
        Ok(devices
            .into_iter()
            .find(|device| device.name.as_str() == name))
    }
}

pub fn is_major_minor(value: &str) -> bool {
    let Some((major, minor)) = value.split_once(':') else {
        return false;
    };
    !major.is_empty()
        && !minor.is_empty()
        && major.bytes().all(|b| b.is_ascii_digit())
        && minor.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
pub mod fixture {
    //! Builds a realistic sysfs tree in a temporary directory for tests.

    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};

    pub struct FakeDevice<'a> {
        pub name: &'a str,
        pub dev: &'a str,
        pub sectors: u64,
        pub bus: Option<&'a str>,
        pub model: Option<&'a str>,
        pub serial: Option<&'a str>,
        pub wwid: Option<&'a str>,
        pub rotational: Option<bool>,
        pub removable: Option<bool>,
        pub logical_sector: Option<u32>,
        pub physical_sector: Option<u32>,
        pub partitions: Vec<(&'a str, &'a str, u64)>,
    }

    impl<'a> FakeDevice<'a> {
        pub fn disk(name: &'a str, dev: &'a str, sectors: u64) -> Self {
            Self {
                name,
                dev,
                sectors,
                bus: Some("pci"),
                model: None,
                serial: None,
                wwid: None,
                rotational: Some(false),
                removable: Some(false),
                logical_sector: Some(512),
                physical_sector: Some(4096),
                partitions: Vec::new(),
            }
        }

        pub fn virtual_kind(
            name: &'a str,
            dev: &'a str,
            sectors: u64,
            bus: Option<&'a str>,
        ) -> Self {
            Self {
                name,
                dev,
                sectors,
                bus,
                model: None,
                serial: None,
                wwid: None,
                rotational: Some(false),
                removable: Some(false),
                logical_sector: Some(512),
                physical_sector: Some(512),
                partitions: Vec::new(),
            }
        }

        pub fn with_partition(mut self, name: &'a str, dev: &'a str, sectors: u64) -> Self {
            self.partitions.push((name, dev, sectors));
            self
        }

        pub fn with_model(mut self, model: &'a str) -> Self {
            self.model = Some(model);
            self
        }

        pub fn with_serial(mut self, serial: &'a str) -> Self {
            self.serial = Some(serial);
            self
        }

        pub fn with_wwid(mut self, wwid: &'a str) -> Self {
            self.wwid = Some(wwid);
            self
        }

        pub fn with_rotational(mut self, rotational: bool) -> Self {
            self.rotational = Some(rotational);
            self
        }

        pub fn with_removable(mut self, removable: bool) -> Self {
            self.removable = Some(removable);
            self
        }
    }

    pub struct FakeSysfs {
        pub root: PathBuf,
    }

    impl FakeSysfs {
        pub fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "ksp-fake-sysfs-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            fs::create_dir_all(root.join("block")).unwrap();
            fs::create_dir_all(root.join("dev/disk/by-id")).unwrap();
            Self { root }
        }

        pub fn add_device(&self, device: FakeDevice<'_>) -> &Self {
            let block = self.root.join("block").join(device.name);
            fs::create_dir_all(block.join("queue")).unwrap();
            write(&block.join("dev"), device.dev);
            write(&block.join("size"), &device.sectors.to_string());
            if let Some(rotational) = device.rotational {
                write(
                    &block.join("queue/rotational"),
                    if rotational { "1" } else { "0" },
                );
            }
            if let Some(removable) = device.removable {
                write(&block.join("removable"), if removable { "1" } else { "0" });
            }
            if let Some(logical) = device.logical_sector {
                write(
                    &block.join("queue/logical_block_size"),
                    &logical.to_string(),
                );
            }
            if let Some(physical) = device.physical_sector {
                write(
                    &block.join("queue/physical_block_size"),
                    &physical.to_string(),
                );
            }
            if let Some(bus) = device.bus {
                let device_dir = block.join("device");
                fs::create_dir_all(&device_dir).unwrap();
                let target = self.root.join("devices").join(bus).join(device.name);
                fs::create_dir_all(&target).unwrap();
                write(&target.join("model"), device.model.unwrap_or("FakeDisk"));
                if let Some(serial) = device.serial {
                    write(&target.join("serial"), serial);
                }
                if let Some(wwid) = device.wwid {
                    write(&target.join("wwid"), wwid);
                }
                // Standard sysfs layout: block/sda/device -> ../../devices/...
                let _ = fs::remove_dir_all(&device_dir);
                let relative = format!("../../devices/{bus}/{name}", bus = bus, name = device.name);
                symlink(&relative, &device_dir).unwrap();
            }

            for (name, dev, sectors) in &device.partitions {
                let part = block.join(name);
                fs::create_dir_all(&part).unwrap();
                write(&part.join("dev"), dev);
                write(&part.join("size"), &sectors.to_string());
                write(&part.join("partition"), "1");
            }
            self
        }

        pub fn add_by_id(&self, id: &str, target_device: &str) -> &Self {
            let link = self.root.join("dev/disk/by-id").join(id);
            let target = format!("../../{}", target_device);
            let _ = symlink(target, link);
            self
        }

        pub fn write_file(&self, relative: &str, content: &str) -> &Self {
            let path = self.root.join(relative);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            write(&path, content);
            self
        }
    }

    impl Default for FakeSysfs {
        fn default() -> Self {
            Self::new()
        }
    }

    impl Drop for FakeSysfs {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn write(path: &Path, value: &str) {
        fs::write(path, value).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::fixture::{FakeDevice, FakeSysfs};
    use super::*;

    #[test]
    fn parses_bool_values() {
        assert_eq!(parse_bool("0"), Some(false));
        assert_eq!(parse_bool("1"), Some(true));
        assert_eq!(parse_bool("2"), None);
    }

    #[test]
    fn validates_major_minor() {
        assert!(is_major_minor("8:48"));
        assert!(!is_major_minor("8"));
        assert!(!is_major_minor("a:b"));
    }

    #[test]
    fn discovers_disks_partitions_and_virtual_devices() {
        let sys = FakeSysfs::new();
        sys.add_device(
            FakeDevice::disk("sdb", "8:16", 2_048)
                .with_model("Test SSD")
                .with_serial("SN123")
                .with_wwid("wwn-0x1234"),
        )
        .add_device(FakeDevice::disk("sda", "8:0", 4_096).with_partition("sda1", "8:1", 2_048))
        .add_device(FakeDevice::virtual_kind("loop0", "7:0", 1_024, None))
        .add_device(FakeDevice::virtual_kind("ram0", "1:0", 1_024, None))
        .add_device(FakeDevice::virtual_kind(
            "dm-0",
            "253:0",
            2_048,
            Some("virtual"),
        ))
        .add_by_id("scsi-0TEST", "sdb");

        let discovery = SysfsDiscovery::new(&sys.root);
        let devices = discovery.scan(&[]).unwrap();

        let names: Vec<&str> = devices.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(names, vec!["dm-0", "loop0", "ram0", "sda", "sda1", "sdb"]);

        let sdb = devices.iter().find(|d| d.name.as_str() == "sdb").unwrap();
        assert_eq!(sdb.kind, DeviceKind::Disk);
        assert_eq!(sdb.size_bytes, 2_048 * 512);
        assert_eq!(sdb.model.as_deref(), Some("Test SSD"));
        assert_eq!(sdb.serial.as_deref(), Some("SN123"));
        assert_eq!(sdb.wwid.as_deref(), Some("wwn-0x1234"));
        assert_eq!(sdb.logical_sector_size, Some(512));
        assert_eq!(sdb.physical_sector_size, Some(4096));
        assert_eq!(sdb.rotational, Some(false));
        assert_eq!(sdb.removable, Some(false));
        assert_eq!(sdb.stable_ids, vec!["scsi-0TEST".to_string()]);
        assert_eq!(sdb.dev_path.as_str(), "/dev/sdb");
        assert!(sdb.is_usable_as_storage());

        let sda = devices.iter().find(|d| d.name.as_str() == "sda").unwrap();
        assert_eq!(sda.kind, DeviceKind::Disk);
        assert_eq!(sda.children.len(), 1);
        assert_eq!(sda.children[0].as_str(), "sda1");
        // A disk with partitions is not offered as raw storage.
        assert!(!sda.is_usable_as_storage());
        assert_eq!(sda.eligibility().unwrap_err(), "device has partitions");

        let sda1 = devices.iter().find(|d| d.name.as_str() == "sda1").unwrap();
        assert_eq!(sda1.kind, DeviceKind::Partition);
        assert_eq!(sda1.parent.as_ref().unwrap().as_str(), "sda");
        assert!(!sda1.is_usable_as_storage());

        assert_eq!(
            devices
                .iter()
                .find(|d| d.name.as_str() == "loop0")
                .unwrap()
                .kind,
            DeviceKind::Loop
        );
        assert_eq!(
            devices
                .iter()
                .find(|d| d.name.as_str() == "ram0")
                .unwrap()
                .kind,
            DeviceKind::Ram
        );
        assert_eq!(
            devices
                .iter()
                .find(|d| d.name.as_str() == "dm-0")
                .unwrap()
                .kind,
            DeviceKind::DeviceMapper
        );
        for name in ["loop0", "ram0", "dm-0"] {
            let device = devices.iter().find(|d| d.name.as_str() == name).unwrap();
            assert!(!device.is_usable_as_storage());
        }
    }

    #[test]
    fn marks_mounted_device_as_in_use() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 4_096));

        let mounts = vec![DeviceMount {
            major_minor: "8:48".into(),
            mount_point: "/data".into(),
            filesystem_type: "ext4".into(),
            source: "/dev/sdd".into(),
        }];
        let devices = SysfsDiscovery::new(&sys.root).scan(&mounts).unwrap();
        let sdd = &devices[0];
        assert_eq!(sdd.mounts.len(), 1);
        assert_eq!(sdd.mounts[0].mount_point, "/data");
        assert_eq!(
            sdd.eligibility().unwrap_err(),
            "device is mounted or holds a filesystem in use"
        );
    }

    #[test]
    fn unknown_information_stays_unknown() {
        let sys = FakeSysfs::new();
        // No device bus link and no queue attributes.
        let root = &sys.root;
        let block = root.join("block/sdz");
        fs::create_dir_all(&block).unwrap();
        fs::write(block.join("dev"), "65:0").unwrap();
        fs::write(block.join("size"), "100").unwrap();

        let devices = SysfsDiscovery::new(root).scan(&[]).unwrap();
        let sdz = &devices[0];
        assert_eq!(sdz.kind, DeviceKind::Unknown);
        assert_eq!(sdz.rotational, None);
        assert_eq!(sdz.removable, None);
        assert_eq!(sdz.logical_sector_size, None);
        assert_eq!(sdz.model, None);
        assert!(!sdz.is_usable_as_storage());
    }

    #[test]
    fn removable_device_is_not_usable() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sde", "8:64", 4_096).with_removable(true));
        let devices = SysfsDiscovery::new(&sys.root).scan(&[]).unwrap();
        assert_eq!(devices[0].eligibility().unwrap_err(), "removable device");
    }

    #[test]
    fn zero_sized_device_is_not_usable() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdf", "8:80", 0));
        let devices = SysfsDiscovery::new(&sys.root).scan(&[]).unwrap();
        assert_eq!(
            devices[0].eligibility().unwrap_err(),
            "device has zero size"
        );
    }

    #[test]
    fn scans_missing_block_directory_as_error() {
        let dir = tempfile::tempdir().unwrap();
        let error = SysfsDiscovery::new(dir.path()).scan(&[]).unwrap_err();
        assert!(error.to_string().contains("failed to read block devices"));
    }

    #[test]
    fn resolver_finds_device_via_dev_file() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 1_024));
        let resolver = DeviceResolver::new(&sys.root);
        let device = resolver.resolve("8:48").unwrap().unwrap();
        assert_eq!(device.name.as_str(), "sdd");
        assert!(resolver.resolve("8:64").unwrap().is_none());
        assert!(resolver.resolve("invalid").unwrap().is_none());
    }

    #[test]
    fn resolver_follows_dev_block_symlink_and_rejects_escape() {
        let sys = FakeSysfs::new();
        sys.add_device(FakeDevice::disk("sdd", "8:48", 1_024));
        let link_dir = sys.root.join("dev/block");
        fs::create_dir_all(&link_dir).unwrap();
        std::os::unix::fs::symlink("../../block/sdd", link_dir.join("8:48")).unwrap();

        let resolver = DeviceResolver::new(&sys.root);
        let device = resolver.resolve("8:48").unwrap().unwrap();
        assert_eq!(device.name.as_str(), "sdd");

        // A symlink pointing outside the sysfs root must not resolve.
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), link_dir.join("9:99")).unwrap();
        assert!(resolver.resolve("9:99").unwrap().is_none());
    }
}
