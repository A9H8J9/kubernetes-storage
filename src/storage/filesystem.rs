use std::fs;

use nix::sys::statvfs::statvfs;

use crate::core::error::AppError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilesystemKind {
    LocalCandidate,
    Shared,
    Virtual,
    ReadOnlyImage,
    Other,
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MountInfo {
    pub mount_id: u64,
    pub parent_mount_id: u64,
    pub major_minor: String,
    pub root: String,
    pub mount_point: String,
    pub filesystem_type: String,
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct FilesystemInfo {
    pub device: String,
    pub mount_point: String,
    pub filesystem_type: String,
    pub kind: FilesystemKind,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub available_bytes: u64,
}

impl FilesystemKind {
    pub fn from_filesystem_type(filesystem_type: &str) -> Self {
        match filesystem_type {
            "ext2" | "ext3" | "ext4" | "xfs" | "btrfs" => Self::LocalCandidate,

            "nfs" | "nfs4" | "cifs" | "smb3" | "9p" => Self::Shared,

            "tmpfs" | "devtmpfs" | "proc" | "sysfs" | "cgroup" | "cgroup2" | "overlay"
            | "squashfs" | "fusectl" | "debugfs" | "tracefs" | "configfs" | "devpts" | "mqueue"
            | "hugetlbfs" | "securityfs" | "pstore" | "autofs" | "binfmt_misc" => Self::Virtual,

            "iso9660" => Self::ReadOnlyImage,

            _ => Self::Other,
        }
    }
}

impl MountInfo {
    pub fn parse(line: &str) -> Option<Self> {
        let separator_index = line.find(" - ")?;
        let (mount_fields, filesystem_fields) = line.split_at(separator_index);

        let mount_fields: Vec<&str> = mount_fields.split_whitespace().collect();
        let filesystem_fields: Vec<&str> = filesystem_fields[3..].split_whitespace().collect();

        if mount_fields.len() < 6 || filesystem_fields.len() < 2 {
            return None;
        }

        let mount_id = mount_fields[0].parse().ok()?;
        let parent_mount_id = mount_fields[1].parse().ok()?;

        Some(Self {
            mount_id,
            parent_mount_id,
            major_minor: mount_fields[2].to_string(),
            root: decode_mount_field(mount_fields[3]),
            mount_point: decode_mount_field(mount_fields[4]),
            filesystem_type: filesystem_fields[0].to_string(),
            source: decode_mount_field(filesystem_fields[1]),
        })
    }
}

pub struct MountInfoScanner;

impl MountInfoScanner {
    pub fn scan() -> Result<Vec<MountInfo>, AppError> {
        let contents = fs::read_to_string("/proc/self/mountinfo")
            .map_err(|error| AppError::Storage(format!("Failed to read mountinfo: {error}")))?;

        let mounts = contents.lines().filter_map(MountInfo::parse).collect();

        Ok(mounts)
    }
}

pub struct FilesystemScanner;

impl FilesystemScanner {
    pub fn scan() -> Result<Vec<FilesystemInfo>, AppError> {
        let mounts = fs::read_to_string("/proc/self/mounts").map_err(|error| {
            AppError::Storage(format!("Failed to read mount information: {error}"))
        })?;

        let mut filesystems = Vec::new();

        for line in mounts.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();

            if fields.len() < 3 {
                continue;
            }

            let device = decode_mount_field(fields[0]);
            let mount_point = decode_mount_field(fields[1]);
            let filesystem_type = decode_mount_field(fields[2]);

            let stats = match statvfs(mount_point.as_str()) {
                Ok(stats) => stats,
                Err(_) => continue,
            };

            let block_size = stats.fragment_size();

            let total_bytes = stats.blocks().saturating_mul(block_size);
            let free_bytes = stats.blocks_free().saturating_mul(block_size);
            let available_bytes = stats.blocks_available().saturating_mul(block_size);
            let kind = FilesystemKind::from_filesystem_type(&filesystem_type);

            filesystems.push(FilesystemInfo {
                device,
                mount_point,
                filesystem_type,
                kind,
                total_bytes,
                free_bytes,
                available_bytes,
            });
        }

        Ok(filesystems)
    }
}

fn decode_mount_field(value: &str) -> String {
    value
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

#[cfg(test)]
mod tests {
    use super::{FilesystemKind, decode_mount_field};

    #[test]
    fn ext4_is_local_candidate() {
        assert_eq!(
            FilesystemKind::from_filesystem_type("ext4"),
            FilesystemKind::LocalCandidate
        );
    }

    #[test]
    fn nfs_is_shared() {
        assert_eq!(
            FilesystemKind::from_filesystem_type("nfs"),
            FilesystemKind::Shared
        );
    }

    #[test]
    fn tmpfs_is_virtual() {
        assert_eq!(
            FilesystemKind::from_filesystem_type("tmpfs"),
            FilesystemKind::Virtual
        );
    }

    #[test]
    fn iso9660_is_read_only_image() {
        assert_eq!(
            FilesystemKind::from_filesystem_type("iso9660"),
            FilesystemKind::ReadOnlyImage
        );
    }

    #[test]
    fn unknown_filesystem_is_other() {
        assert_eq!(
            FilesystemKind::from_filesystem_type("unknown_fs"),
            FilesystemKind::Other
        );
    }
    #[test]
    fn decodes_spaces_in_mount_paths() {
        assert_eq!(decode_mount_field("/mnt/my\\040disk"), "/mnt/my disk");
    }

    #[test]
    fn decodes_backslashes() {
        assert_eq!(decode_mount_field("path\\134name"), "path\\name");
    }

    #[test]
    fn parses_mountinfo_correctly() {
        let line = "819 806 8:48 / / rw,relatime - ext4 /dev/sdd rw";

        let mount = super::MountInfo::parse(line).unwrap();

        assert_eq!(mount.mount_id, 819);
        assert_eq!(mount.parent_mount_id, 806);
        assert_eq!(mount.major_minor, "8:48");
        assert_eq!(mount.root, "/");
        assert_eq!(mount.mount_point, "/");
        assert_eq!(mount.filesystem_type, "ext4");
        assert_eq!(mount.source, "/dev/sdd");
    }

    #[test]
    fn parses_mountinfo_with_escaped_mount_point() {
        let line = "900 819 8:48 / /mnt/my\\040disk rw,relatime - ext4 /dev/sdd rw";

        let mount = super::MountInfo::parse(line).unwrap();

        assert_eq!(mount.mount_point, "/mnt/my disk");
    }

    #[test]
    fn rejects_invalid_mountinfo() {
        assert!(super::MountInfo::parse("invalid mount information").is_none());
    }
}
