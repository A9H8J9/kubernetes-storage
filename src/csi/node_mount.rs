//! Mount backend for the CSI node service.
//!
//! `MountBackend` isolates privileged host operations (LVM logical volume and
//! exported NBD device staging, `mount`, `mkfs`, `resize2fs`) from the CSI
//! request handling. The real backend uses nix syscalls and fixed-argument
//! commands only (never a shell). Tests use a pure in-memory fake.
//!
//! Safety rules:
//! - A filesystem is created only when the volume device is completely empty.
//! - Existing unknown data is never overwritten.
//! - Only validated LVM logical-volume and node-plugin NBD device paths are
//!   accepted.

use std::fs;
use std::path::Path;
use std::process::Command;

use crate::core::error::AppError;
use crate::core::ids::DevPath;
use crate::storage::filesystem::MountInfoScanner;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VolumeStats {
    pub total_bytes: u64,
    pub available_bytes: u64,
    pub used_bytes: u64,
    pub total_inodes: u64,
    pub free_inodes: u64,
}

pub trait MountBackend: Send + Sync {
    fn is_mounted(&self, path: &str) -> bool;
    fn publish(
        &self,
        staging_path: &str,
        target_path: &str,
        readonly: bool,
    ) -> Result<(), AppError>;
    fn unpublish(&self, target_path: &str) -> Result<(), AppError>;
    fn stats(&self, volume_path: &str) -> Result<VolumeStats, AppError>;

    /// Stages an exported block device (`/dev/nbdN`). The default is used by
    /// test backends that only know the LVM path.
    fn stage_device(
        &self,
        _device_path: &str,
        _staging_path: &str,
        _fs_type: &str,
    ) -> Result<(), AppError> {
        Err(AppError::Unavailable(
            "mount backend does not support exported block devices".into(),
        ))
    }

    fn unstage_device(&self, _device_path: &str, _staging_path: &str) -> Result<(), AppError> {
        Err(AppError::Unavailable(
            "mount backend does not support exported block devices".into(),
        ))
    }

    fn expand_device(
        &self,
        _device_path: &str,
        _volume_path: &str,
        _fs_type: &str,
    ) -> Result<(), AppError> {
        Err(AppError::Unavailable(
            "mount backend does not support exported block devices".into(),
        ))
    }

    /// Stages an LVM logical volume device (`/dev/<vg>/<lv>`). The real
    /// backend formats a blank LV and mounts it; test backends can override.
    fn stage_lv(
        &self,
        _device_path: &str,
        _staging_path: &str,
        _fs_type: &str,
    ) -> Result<(), AppError> {
        Err(AppError::Unavailable(
            "mount backend does not support LVM logical volumes".into(),
        ))
    }

    /// Unmounts a staged LVM logical volume device.
    fn unstage_lv(&self, _device_path: &str, _staging_path: &str) -> Result<(), AppError> {
        Err(AppError::Unavailable(
            "mount backend does not support LVM logical volumes".into(),
        ))
    }

    /// Grows the filesystem on an LVM logical volume device.
    fn expand_lv(
        &self,
        _device_path: &str,
        _volume_path: &str,
        _fs_type: &str,
    ) -> Result<(), AppError> {
        Err(AppError::Unavailable(
            "mount backend does not support LVM logical volumes".into(),
        ))
    }
}

pub struct LinuxMountBackend;

impl LinuxMountBackend {
    pub fn new() -> Self {
        Self
    }
}

impl Default for LinuxMountBackend {
    fn default() -> Self {
        Self::new()
    }
}

fn is_mounted_now(path: &str) -> bool {
    MountInfoScanner::scan()
        .map(|mounts| mounts.iter().any(|mount| mount.mount_point == path))
        .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ImageState {
    Blank,
    HasFilesystem,
    UnknownData,
}

/// Classifies the first block of a logical volume or exported device.
fn classify_header(header: &[u8]) -> ImageState {
    if header.iter().all(|byte| *byte == 0) {
        return ImageState::Blank;
    }
    if header.len() >= 1082 && header[1080] == 0x53 && header[1081] == 0xEF {
        return ImageState::HasFilesystem;
    }
    if header.len() >= 4 && &header[0..4] == b"XFSB" {
        return ImageState::HasFilesystem;
    }
    ImageState::UnknownData
}

fn inspect_device(device_path: &str) -> Result<ImageState, AppError> {
    use std::io::Read;
    let mut file = fs::File::open(device_path).map_err(|error| {
        AppError::Engine(format!("cannot open block device {device_path}: {error}"))
    })?;
    let mut header = vec![0u8; 4096];
    let read = file.read(&mut header).map_err(|error| {
        AppError::Engine(format!("cannot read block device {device_path}: {error}"))
    })?;
    header.truncate(read);
    Ok(classify_header(&header))
}

/// Only LVM logical volume device paths are accepted: `/dev/<vg>/<lv>` or
/// `/dev/mapper/<name>`. Raw disks and partitions are rejected.
fn validate_lvm_device(device_path: &str) -> Result<(), AppError> {
    let path = Path::new(device_path);
    if !device_path.starts_with("/dev/") || device_path.contains("..") {
        return Err(AppError::InvalidArgument(format!(
            "refusing to operate on non-LVM device {device_path}"
        )));
    }
    let components: Vec<&str> = path
        .strip_prefix("/dev")
        .map(|rest| rest.iter().filter_map(|part| part.to_str()).collect())
        .unwrap_or_default();
    let valid = match components.as_slice() {
        ["mapper", name] => {
            !name.is_empty()
                && !name.starts_with("control")
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        }
        [vg, lv] => {
            !vg.is_empty()
                && !lv.is_empty()
                && *vg != "mapper"
                && vg.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'+' | b'.')
                })
                && lv.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'+' | b'.')
                })
        }
        _ => false,
    };
    if !valid {
        return Err(AppError::InvalidArgument(format!(
            "refusing to operate on non-LVM device {device_path}"
        )));
    }
    Ok(())
}

/// Only devices created by the node plugin are accepted here. In particular
/// this rejects raw disks (`/dev/sda`) and partition/control nodes.
fn validate_nbd_device(device_path: &str) -> Result<(), AppError> {
    let device = DevPath::new(device_path)?;
    let name = Path::new(device.as_str())
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let Some(index) = name.strip_prefix("nbd") else {
        return Err(AppError::InvalidArgument(format!(
            "refusing to operate on non-NBD device {device_path}"
        )));
    };
    if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(AppError::InvalidArgument(format!(
            "refusing to operate on non-NBD device {device_path}"
        )));
    }
    Ok(())
}

fn run_command(program: &str, args: &[&str]) -> Result<(), AppError> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|error| AppError::Engine(format!("cannot run {program}: {error}")))?;
    if !output.status.success() {
        return Err(AppError::Engine(format!(
            "{program} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}

fn format_filesystem(device: &str, fs_type: &str) -> Result<(), AppError> {
    match fs_type {
        "ext4" => run_command("mkfs.ext4", &["-F", "-q", device]),
        "xfs" => run_command("mkfs.xfs", &["-f", "-q", device]),
        other => Err(AppError::InvalidArgument(format!(
            "unsupported filesystem type {other}"
        ))),
    }
}

impl MountBackend for LinuxMountBackend {
    fn is_mounted(&self, path: &str) -> bool {
        is_mounted_now(path)
    }

    fn publish(
        &self,
        staging_path: &str,
        target_path: &str,
        readonly: bool,
    ) -> Result<(), AppError> {
        if is_mounted_now(target_path) {
            return Ok(());
        }
        fs::create_dir_all(target_path).map_err(|error| {
            AppError::Engine(format!("cannot create target path {target_path}: {error}"))
        })?;
        nix::mount::mount(
            Some(staging_path),
            target_path,
            None::<&str>,
            nix::mount::MsFlags::MS_BIND | nix::mount::MsFlags::MS_REC,
            None::<&str>,
        )
        .map_err(|error| {
            AppError::Engine(format!(
                "bind mount {staging_path} on {target_path} failed: {error}"
            ))
        })?;
        if readonly {
            use nix::mount::{MsFlags, mount};
            mount(
                Some(staging_path),
                target_path,
                None::<&str>,
                MsFlags::MS_BIND | MsFlags::MS_REMOUNT | MsFlags::MS_RDONLY,
                None::<&str>,
            )
            .map_err(|error| {
                AppError::Engine(format!(
                    "read-only remount of {target_path} failed: {error}"
                ))
            })?;
        }
        Ok(())
    }

    fn unpublish(&self, target_path: &str) -> Result<(), AppError> {
        if is_mounted_now(target_path) {
            nix::mount::umount2(target_path, nix::mount::MntFlags::MNT_DETACH).map_err(
                |error| AppError::Engine(format!("umount {target_path} failed: {error}")),
            )?;
        }
        let _ = fs::remove_dir(target_path);
        Ok(())
    }

    fn stats(&self, volume_path: &str) -> Result<VolumeStats, AppError> {
        let stats = nix::sys::statvfs::statvfs(volume_path)
            .map_err(|error| AppError::Engine(format!("statvfs {volume_path} failed: {error}")))?;
        let fragment = stats.fragment_size();
        let total_bytes = stats.blocks().saturating_mul(fragment);
        let free_bytes = stats.blocks_free().saturating_mul(fragment);
        let available_bytes = stats.blocks_available().saturating_mul(fragment);
        Ok(VolumeStats {
            total_bytes,
            available_bytes,
            used_bytes: total_bytes.saturating_sub(free_bytes),
            total_inodes: stats.files(),
            free_inodes: stats.files_free(),
        })
    }

    fn stage_device(
        &self,
        device_path: &str,
        staging_path: &str,
        fs_type: &str,
    ) -> Result<(), AppError> {
        validate_nbd_device(device_path)?;
        if is_mounted_now(staging_path) {
            return Ok(());
        }
        if !matches!(fs_type, "ext4" | "xfs") {
            return Err(AppError::InvalidArgument(format!(
                "unsupported filesystem type {fs_type}"
            )));
        }
        fs::create_dir_all(staging_path).map_err(|error| {
            AppError::Engine(format!(
                "cannot create staging path {staging_path}: {error}"
            ))
        })?;

        let state = inspect_device(device_path)?;
        let result = (|| {
            match state {
                ImageState::Blank => format_filesystem(device_path, fs_type)?,
                ImageState::HasFilesystem => {}
                ImageState::UnknownData => {
                    return Err(AppError::FailedPrecondition(format!(
                        "exported device {device_path} contains unknown data; refusing to format"
                    )));
                }
            }
            nix::mount::mount(
                Some(device_path),
                staging_path,
                Some(fs_type),
                nix::mount::MsFlags::empty(),
                None::<&str>,
            )
            .map_err(|error| {
                AppError::Engine(format!(
                    "mount {device_path} on {staging_path} failed: {error}"
                ))
            })
        })();
        if result.is_err() && is_mounted_now(staging_path) {
            let _ = nix::mount::umount2(staging_path, nix::mount::MntFlags::MNT_DETACH);
        }
        result
    }

    fn unstage_device(&self, device_path: &str, staging_path: &str) -> Result<(), AppError> {
        validate_nbd_device(device_path)?;
        // Flush filesystem dirty pages before the replicated device is
        // disconnected. Acknowledged NBD writes are already durable on a
        // quorum; this covers page cache held by the mounted filesystem.
        unsafe {
            nix::libc::sync();
        }
        if is_mounted_now(staging_path) {
            nix::mount::umount2(staging_path, nix::mount::MntFlags::MNT_DETACH).map_err(
                |error| AppError::Engine(format!("umount {staging_path} failed: {error}")),
            )?;
        }
        let _ = fs::remove_dir(staging_path);
        Ok(())
    }

    fn expand_device(
        &self,
        device_path: &str,
        volume_path: &str,
        fs_type: &str,
    ) -> Result<(), AppError> {
        validate_nbd_device(device_path)?;
        match fs_type {
            "ext4" => run_command("resize2fs", &[device_path]),
            "xfs" => run_command("xfs_growfs", &[volume_path]),
            other => Err(AppError::InvalidArgument(format!(
                "unsupported filesystem type {other}"
            ))),
        }
    }

    fn stage_lv(
        &self,
        device_path: &str,
        staging_path: &str,
        fs_type: &str,
    ) -> Result<(), AppError> {
        validate_lvm_device(device_path)?;
        if is_mounted_now(staging_path) {
            return Ok(());
        }
        if !matches!(fs_type, "ext4" | "xfs") {
            return Err(AppError::InvalidArgument(format!(
                "unsupported filesystem type {fs_type}"
            )));
        }
        if !Path::new(device_path).exists() {
            return Err(AppError::NotFound(format!(
                "LVM device {device_path} not found"
            )));
        }
        fs::create_dir_all(staging_path).map_err(|error| {
            AppError::Engine(format!(
                "cannot create staging path {staging_path}: {error}"
            ))
        })?;
        let state = inspect_device(device_path)?;
        let result = (|| {
            match state {
                ImageState::Blank => format_filesystem(device_path, fs_type)?,
                ImageState::HasFilesystem => {}
                ImageState::UnknownData => {
                    return Err(AppError::FailedPrecondition(format!(
                        "LVM device {device_path} contains unknown data; refusing to format"
                    )));
                }
            }
            nix::mount::mount(
                Some(device_path),
                staging_path,
                Some(fs_type),
                nix::mount::MsFlags::empty(),
                None::<&str>,
            )
            .map_err(|error| {
                AppError::Engine(format!(
                    "mount {device_path} on {staging_path} failed: {error}"
                ))
            })
        })();
        if result.is_err() && is_mounted_now(staging_path) {
            let _ = nix::mount::umount2(staging_path, nix::mount::MntFlags::MNT_DETACH);
        }
        result
    }

    fn unstage_lv(&self, device_path: &str, staging_path: &str) -> Result<(), AppError> {
        validate_lvm_device(device_path)?;
        if is_mounted_now(staging_path) {
            nix::mount::umount2(staging_path, nix::mount::MntFlags::MNT_DETACH).map_err(
                |error| AppError::Engine(format!("umount {staging_path} failed: {error}")),
            )?;
        }
        let _ = fs::remove_dir(staging_path);
        Ok(())
    }

    fn expand_lv(
        &self,
        device_path: &str,
        volume_path: &str,
        fs_type: &str,
    ) -> Result<(), AppError> {
        validate_lvm_device(device_path)?;
        match fs_type {
            "ext4" => run_command("resize2fs", &[device_path]),
            "xfs" => run_command("xfs_growfs", &[volume_path]),
            other => Err(AppError::InvalidArgument(format!(
                "unsupported filesystem type {other}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nbd_device_validation_is_strict() {
        for path in ["/dev/nbd0", "/dev/nbd12"] {
            assert!(validate_nbd_device(path).is_ok(), "{path} should be valid");
        }
        for path in [
            "/dev/sda",
            "/dev/nbd-control",
            "/dev/nbd0p1",
            "/dev/nbd",
            "/etc/passwd",
            "/dev/../etc/passwd",
        ] {
            assert!(
                validate_nbd_device(path).is_err(),
                "{path} must be rejected"
            );
        }
    }

    #[test]
    fn header_classification_detects_known_formats() {
        assert_eq!(classify_header(&vec![0u8; 4096]), ImageState::Blank);

        let mut ext4 = vec![0u8; 4096];
        ext4[1080] = 0x53;
        ext4[1081] = 0xEF;
        assert_eq!(classify_header(&ext4), ImageState::HasFilesystem);

        let mut xfs = b"XFSB".to_vec();
        xfs.resize(4096, 0);
        assert_eq!(classify_header(&xfs), ImageState::HasFilesystem);

        assert_eq!(classify_header(&vec![7u8; 4096]), ImageState::UnknownData);
    }

    #[test]
    fn lvm_device_validation_is_strict() {
        for path in ["/dev/ksp/ksp-v-vol-1", "/dev/mapper/ksp-ksp--v--vol--1"] {
            assert!(validate_lvm_device(path).is_ok(), "{path} should be valid");
        }
        for path in [
            "/dev/sda",
            "/dev/sda1",
            "/dev/nvme0n1",
            "/dev/mapper/control",
            "/dev/loop0",
            "/etc/passwd",
            "/dev/../etc/passwd",
            "/dev/ksp",
        ] {
            assert!(
                validate_lvm_device(path).is_err(),
                "{path} must be rejected"
            );
        }
    }

    #[test]
    fn device_staging_rejects_non_nbd_before_touching_the_filesystem() {
        let backend = LinuxMountBackend::new();
        let staging = "/tmp/ksp-nbd-test-staging-should-not-exist";
        let error = backend
            .stage_device("/dev/sda", staging, "ext4")
            .unwrap_err();
        assert!(matches!(error, AppError::InvalidArgument(_)));
        assert!(!Path::new(staging).exists());
    }
}
