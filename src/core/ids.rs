//! Validated identifier and path newtypes.
//!
//! Domain identifiers are parsed once at the boundary and then passed as
//! typed values. This prevents unvalidated strings from reaching storage
//! paths or Kubernetes API calls.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;

macro_rules! string_id {
    ($name:ident, $label:literal, $validate:expr) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, AppError> {
                let value = value.into();
                let validator: fn(&str) -> bool = $validate;
                if validator(&value) {
                    Ok(Self(value))
                } else {
                    Err(AppError::InvalidArgument(format!(
                        "invalid {}: {value:?}",
                        $label
                    )))
                }
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl TryFrom<&str> for $name {
            type Error = AppError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl TryFrom<String> for $name {
            type Error = AppError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }
    };
}

fn is_plain_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && !value.contains("..")
}

fn is_dns_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 253
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
        && !value.starts_with('.')
        && !value.ends_with('.')
        && !value.contains("..")
        && value.split('.').all(|label| !label.is_empty())
}

fn is_device_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && !value.contains('/')
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'!'))
}

string_id!(VolumeId, "volume id", is_plain_token);
string_id!(ReplicaId, "replica id", is_plain_token);
string_id!(PoolId, "pool id", is_plain_token);
string_id!(NodeId, "node id", is_dns_label);
string_id!(DeviceName, "device name", is_device_name);
string_id!(PoolName, "pool name", is_plain_token);

impl VolumeId {
    /// Generates a fresh, collision-resistant identifier for a CSI volume.
    pub fn generate() -> Self {
        Self(format!("vol-{}", uuid::Uuid::new_v4()))
    }
}

impl ReplicaId {
    pub fn generate() -> Self {
        Self(format!("rep-{}", uuid::Uuid::new_v4()))
    }
}

impl PoolId {
    pub fn generate() -> Self {
        Self(format!("pool-{}", uuid::Uuid::new_v4()))
    }
}

/// A validated `/dev/...` path. Rejects path traversal and non-device paths.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DevPath(String);

impl DevPath {
    pub fn new(value: impl Into<String>) -> Result<Self, AppError> {
        let value = value.into();
        let valid = value.starts_with("/dev/")
            && value.len() > 5
            && value.len() <= 512
            && !value.contains('\0')
            && value
                .split('/')
                .all(|part| part.is_empty() || (part != "." && part != ".."))
            && !value.contains("//");
        if valid {
            Ok(Self(value))
        } else {
            Err(AppError::InvalidArgument(format!(
                "invalid device path: {value:?}"
            )))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DevPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A validated relative path component that is safe to join to a data dir.
pub fn validate_path_component(value: &str, label: &str) -> Result<(), AppError> {
    if !is_plain_token(value) {
        return Err(AppError::InvalidArgument(format!(
            "invalid {label} path component: {value:?}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_volume_id() {
        let id = VolumeId::new("vol-abc_123.4").unwrap();
        assert_eq!(id.as_str(), "vol-abc_123.4");
    }

    #[test]
    fn rejects_path_traversal_in_volume_id() {
        assert!(VolumeId::new("../etc/shadow").is_err());
        assert!(VolumeId::new("a/b").is_err());
        assert!(VolumeId::new("").is_err());
    }

    #[test]
    fn rejects_invalid_node_id() {
        assert!(NodeId::new("worker-1").is_ok());
        assert!(NodeId::new("Worker_1").is_err());
        assert!(NodeId::new("worker..1").is_err());
    }

    #[test]
    fn dev_path_rejects_traversal_and_non_dev_paths() {
        assert!(DevPath::new("/dev/sdb").is_ok());
        assert!(DevPath::new("/dev/../etc/passwd").is_err());
        assert!(DevPath::new("/etc/passwd").is_err());
        assert!(DevPath::new("/dev/").is_err());
        assert!(DevPath::new("/dev//sdb").is_err());
    }

    #[test]
    fn device_name_rejects_separators() {
        assert!(DeviceName::new("nvme0n1p1").is_ok());
        assert!(DeviceName::new("sda").is_ok());
        assert!(DeviceName::new("../sda").is_err());
        assert!(DeviceName::new("a/b").is_err());
    }

    #[test]
    fn generated_volume_ids_are_valid_and_unique() {
        let a = VolumeId::generate();
        let b = VolumeId::generate();
        assert_ne!(a, b);
        assert!(is_plain_token(a.as_str()));
    }
}
