//! Authorization for privileged storage operations.
//!
//! Discovery is read-only and always allowed. Every operation that creates,
//! expands or deletes data, or writes blocks, goes through `Authorizer`.
//! Operations are limited to the agent's own pool directory: raw block
//! devices are never accepted as targets.

use std::path::{Path, PathBuf};

use crate::core::error::AppError;
use crate::observability::audit_event;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    CreateReplica,
    DeleteReplica,
    ExpandReplica,
    WriteBlocks,
    MountReplica,
    DiscoverInventory,
    SetLease,
}

impl Operation {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CreateReplica => "create_replica",
            Self::DeleteReplica => "delete_replica",
            Self::ExpandReplica => "expand_replica",
            Self::WriteBlocks => "write_blocks",
            Self::MountReplica => "mount_replica",
            Self::DiscoverInventory => "discover_inventory",
            Self::SetLease => "set_lease",
        }
    }

    pub fn is_destructive(&self) -> bool {
        !matches!(self, Self::DiscoverInventory)
    }
}

/// Policy for the agent.
#[derive(Debug, Clone)]
pub struct Authorizer {
    service: String,
    auth_token: Option<String>,
    /// Root under which all replica data must live.
    pool_root: PathBuf,
    allow_mount_operations: bool,
    /// LVM volume group whose logical volume devices are accepted targets.
    lvm_vg: Option<String>,
}

impl Authorizer {
    pub fn new(service: impl Into<String>, pool_root: impl Into<PathBuf>) -> Self {
        Self {
            service: service.into(),
            auth_token: None,
            pool_root: pool_root.into(),
            allow_mount_operations: false,
            lvm_vg: None,
        }
    }

    /// Allows logical volume device targets `/dev/<vg>/<lv>` for one VG.
    pub fn with_lvm_vg(mut self, vg: impl Into<String>) -> Self {
        let vg = vg.into();
        self.lvm_vg = if vg.is_empty() { None } else { Some(vg) };
        self
    }

    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.auth_token = token.filter(|t| !t.is_empty());
        self
    }

    pub fn with_mount_operations(mut self, allowed: bool) -> Self {
        self.allow_mount_operations = allowed;
        self
    }

    /// Checks the shared secret carried in gRPC metadata.
    pub fn check_token(&self, presented: Option<&str>) -> Result<(), AppError> {
        match &self.auth_token {
            None => Ok(()),
            Some(expected) => {
                let Some(presented) = presented else {
                    return Err(AppError::PermissionDenied(
                        "missing authentication token".into(),
                    ));
                };
                // Constant-time-ish comparison to avoid trivial timing leaks.
                if presented.len() != expected.len()
                    || !presented
                        .bytes()
                        .zip(expected.bytes())
                        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                        .eq(&0)
                {
                    return Err(AppError::PermissionDenied(
                        "invalid authentication token".into(),
                    ));
                }
                Ok(())
            }
        }
    }

    /// Authorizes an operation on a pool-scoped target path.
    pub fn authorize(&self, operation: Operation, target: &str) -> Result<(), AppError> {
        let result = self.authorize_inner(operation, target);
        audit_event(
            &self.service,
            operation.as_str(),
            target,
            if result.is_ok() { "allowed" } else { "denied" },
        );
        result
    }

    fn authorize_inner(&self, operation: Operation, target: &str) -> Result<(), AppError> {
        if operation == Operation::MountReplica && !self.allow_mount_operations {
            return Err(AppError::PermissionDenied(
                "mount operations are disabled by agent policy".into(),
            ));
        }
        // Targets must not look like raw block device paths or escape the pool.
        // The only accepted device targets are logical volumes in the
        // configured LVM volume group: /dev/<vg>/<lv>.
        if target.starts_with("/dev/") {
            let allowed = self.lvm_vg.as_deref().is_some_and(|vg| {
                let path = Path::new(target);
                let Some(rest) = path.strip_prefix("/dev").ok().map(|rest| {
                    let parts: Vec<&str> = rest
                        .components()
                        .filter_map(|part| part.as_os_str().to_str())
                        .collect();
                    parts
                }) else {
                    return false;
                };
                rest.len() == 2
                    && rest[0] == vg
                    && !rest[1].is_empty()
                    && !rest[1].contains("..")
                    && rest[1].bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'_' | b'.' | b'-')
                    })
            });
            if !allowed {
                return Err(AppError::PermissionDenied(format!(
                    "raw device target {target} is never accepted for {}",
                    operation.as_str()
                )));
            }
            return Ok(());
        }
        if target.contains("..") || target.contains('\0') {
            return Err(AppError::PermissionDenied(
                "target path contains forbidden components".into(),
            ));
        }
        let candidate = Path::new(target);
        if candidate.is_absolute() && !candidate.starts_with(&self.pool_root) {
            return Err(AppError::PermissionDenied(format!(
                "target {target} is outside the pool root {}",
                self.pool_root.display()
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn authorizer() -> Authorizer {
        Authorizer::new("agent", "/var/lib/ksp/pools")
    }

    #[test]
    fn allows_pool_scoped_targets() {
        assert!(
            authorizer()
                .authorize(Operation::WriteBlocks, "/var/lib/ksp/pools/vol-1.img")
                .is_ok()
        );
        assert!(
            authorizer()
                .authorize(Operation::CreateReplica, "vol-1")
                .is_ok()
        );
    }

    #[test]
    fn rejects_raw_device_targets() {
        let error = authorizer()
            .authorize(Operation::WriteBlocks, "/dev/sda")
            .unwrap_err();
        assert!(matches!(error, AppError::PermissionDenied(_)));
        assert!(
            authorizer()
                .authorize(Operation::CreateReplica, "/dev/loop0")
                .is_err()
        );
    }

    #[test]
    fn rejects_paths_outside_pool_root_and_traversal() {
        assert!(
            authorizer()
                .authorize(Operation::DeleteReplica, "/etc/passwd")
                .is_err()
        );
        assert!(
            authorizer()
                .authorize(Operation::DeleteReplica, "/var/lib/ksp/pools/../x")
                .is_err()
        );
    }

    #[test]
    fn allows_only_logical_volume_devices_of_the_configured_vg() {
        let lvm = authorizer().with_lvm_vg("ksp");
        assert!(
            lvm.authorize(Operation::CreateReplica, "/dev/ksp/ksp-v-vol-1")
                .is_ok()
        );
        for bad in [
            "/dev/sda",
            "/dev/ksp/../x",
            "/dev/other/ksp-v-vol-1",
            "/dev/ksp",
        ] {
            assert!(
                lvm.authorize(Operation::CreateReplica, bad).is_err(),
                "{bad} must be rejected"
            );
        }
        assert!(
            authorizer()
                .authorize(Operation::CreateReplica, "/dev/ksp/ksp-v-vol-1")
                .is_err()
        );
    }

    #[test]
    fn mount_operations_require_explicit_policy() {
        assert!(
            authorizer()
                .authorize(Operation::MountReplica, "/var/lib/ksp/pools/vol-1.img")
                .is_err()
        );
        let permissive = authorizer().with_mount_operations(true);
        assert!(
            permissive
                .authorize(Operation::MountReplica, "/var/lib/ksp/pools/vol-1.img")
                .is_ok()
        );
    }

    #[test]
    fn token_authentication_is_enforced() {
        let secured = authorizer().with_token(Some("s3cret".into()));
        assert!(secured.check_token(Some("s3cret")).is_ok());
        assert!(secured.check_token(Some("other")).is_err());
        assert!(secured.check_token(None).is_err());

        let open = authorizer();
        assert!(open.check_token(None).is_ok());
    }

    #[test]
    fn destructive_classification() {
        assert!(Operation::DeleteReplica.is_destructive());
        assert!(Operation::WriteBlocks.is_destructive());
        assert!(!Operation::DiscoverInventory.is_destructive());
    }
}
