//! LVM storage layer.
//!
//! The local storage layer is an LVM volume group with a thin pool. Every
//! Kubernetes volume is a thin logical volume (LV), snapshots and clones are
//! LVM thin snapshots, and resize is `lvextend`/`lvreduce`. KSP does not keep
//! its own extent allocator for production storage; it coordinates CSI,
//! replication and placement across hosts on top of LVM.
//!
//! Safety rules:
//! - Every command is executed directly with fixed arguments (never a shell).
//! - Volume group, thin pool and LV names are validated before use.
//! - Device paths are always `/dev/<vg>/<lv>` with validated components.
//! - Only `dm` thin volumes managed by this pool are ever touched.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;

/// LVM geometry used by one KSP pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LvmConfig {
    /// Volume group that holds the thin pool.
    pub vg: String,
    /// Thin pool logical volume inside the volume group.
    pub thin_pool: String,
    /// Prefix for volume and snapshot logical volume names.
    pub prefix: String,
    /// Optional block devices used to create the volume group on first start.
    #[serde(default)]
    pub devices: Vec<String>,
    /// Thin pool size in bytes. Zero means "use all free extents in the VG".
    #[serde(default)]
    pub thin_pool_size_bytes: u64,
}

impl Default for LvmConfig {
    fn default() -> Self {
        Self {
            vg: "ksp".to_string(),
            thin_pool: "thin".to_string(),
            prefix: "ksp".to_string(),
            devices: Vec::new(),
            thin_pool_size_bytes: 0,
        }
    }
}

impl LvmConfig {
    /// Validates every configured name and device path.
    pub fn validate(&self) -> Result<(), AppError> {
        validate_lvm_name(&self.vg, "volume group")?;
        validate_lvm_name(&self.thin_pool, "thin pool")?;
        validate_lvm_name(&self.prefix, "LV prefix")?;
        for device in &self.devices {
            validate_device_argument(device)?;
        }
        Ok(())
    }

    /// Logical volume name for a volume id.
    pub fn volume_lv(&self, volume_id: &str) -> Result<String, AppError> {
        validate_id(volume_id, "volume")?;
        self.component_lv("v", volume_id)
    }

    /// Logical volume name for a snapshot id.
    pub fn snapshot_lv(&self, snapshot_id: &str) -> Result<String, AppError> {
        validate_id(snapshot_id, "snapshot")?;
        self.component_lv("s", snapshot_id)
    }

    fn component_lv(&self, kind: &str, id: &str) -> Result<String, AppError> {
        let name = format!("{}-{kind}-{id}", self.prefix);
        if name.len() > 127 {
            return Err(AppError::InvalidArgument(format!(
                "logical volume name {name:?} exceeds the LVM 127 character limit"
            )));
        }
        validate_lvm_name(&name, "logical volume")?;
        Ok(name)
    }

    /// Volume group qualified path, e.g. `ksp/ksp-v-vol-1`.
    pub fn lv_path(&self, lv: &str) -> String {
        format!("{}/{}", self.vg, lv)
    }

    /// Device node for a logical volume.
    pub fn device_path(&self, lv: &str) -> PathBuf {
        Path::new("/dev").join(&self.vg).join(lv)
    }

    /// Device node for a volume id.
    pub fn volume_device_path(&self, volume_id: &str) -> Result<PathBuf, AppError> {
        Ok(self.device_path(&self.volume_lv(volume_id)?))
    }

    /// Device node for a snapshot id.
    pub fn snapshot_device_path(&self, snapshot_id: &str) -> Result<PathBuf, AppError> {
        Ok(self.device_path(&self.snapshot_lv(snapshot_id)?))
    }
}

/// Pool capacity and usage reported by LVM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LvmPoolStats {
    pub capacity_bytes: u64,
    pub used_bytes: u64,
}

/// Storage operations backed by LVM. Implemented by [`LvmManager`] for real
/// hosts and by [`FileLvmOps`] for tests without LVM.
pub trait LvmVolumeOps: Send + Sync {
    fn config(&self) -> &LvmConfig;

    /// Ensures the thin pool exists (and creates the VG when devices are set).
    fn ensure_pool(&self) -> Result<(), AppError>;

    fn create_volume(&self, name: &str, size_bytes: u64) -> Result<(), AppError>;

    /// Deletes a volume or snapshot LV. Idempotent: returns `false` when absent.
    fn delete_volume(&self, name: &str) -> Result<bool, AppError>;

    /// Resizes an LV to an absolute size. `shrink` uses `lvreduce`.
    fn resize_volume(&self, name: &str, size_bytes: u64, shrink: bool) -> Result<(), AppError>;

    /// Creates a thin snapshot `snapshot` of the LV `source`.
    fn create_snapshot(&self, snapshot: &str, source: &str) -> Result<(), AppError>;

    /// Creates a writable thin clone `volume` from a snapshot or volume LV.
    fn create_clone(&self, volume: &str, source: &str) -> Result<(), AppError>;

    /// Deletes a snapshot LV. Idempotent: returns `false` when absent.
    fn delete_snapshot(&self, snapshot: &str) -> Result<bool, AppError>;

    fn write(&self, name: &str, offset: u64, data: &[u8]) -> Result<(), AppError>;

    fn read(&self, name: &str, offset: u64, length: usize) -> Result<Vec<u8>, AppError>;

    fn device_path(&self, name: &str) -> PathBuf;

    /// Returns whether a managed volume or snapshot LV currently exists.
    fn volume_exists(&self, name: &str) -> Result<bool, AppError>;

    /// Returns the current virtual size in bytes, or `None` if the LV is absent.
    fn volume_size(&self, name: &str) -> Result<Option<u64>, AppError>;

    /// Lists all logical volume names in the configured volume group.
    fn list_volumes(&self) -> Result<Vec<String>, AppError>;

    fn pool_stats(&self) -> Result<LvmPoolStats, AppError>;
}

/// Runs an external program and returns stdout. Injected so command
/// construction is testable without touching the host.
pub trait CommandRunner: Send + Sync {
    fn run(&self, program: &str, args: &[String]) -> Result<String, AppError>;
}

/// Real command runner using `std::process::Command` with no shell.
pub struct SystemCommandRunner;

impl CommandRunner for SystemCommandRunner {
    fn run(&self, program: &str, args: &[String]) -> Result<String, AppError> {
        let output = Command::new(program)
            .args(args)
            .output()
            .map_err(|error| AppError::Storage(format!("cannot run {program}: {error}")))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let message = stderr.trim();
            return Err(AppError::Storage(format!(
                "{program} failed ({}): {}",
                output.status,
                if message.is_empty() {
                    "no error output"
                } else {
                    message
                }
            )));
        }
        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    }
}

/// Real LVM manager that shells out to `lvs`, `vgs`, `lvcreate`, `lvextend`,
/// `lvreduce`, `lvremove`, `pvcreate` and `vgcreate`, and does block I/O on
/// `/dev/<vg>/<lv>`.
pub struct LvmManager {
    config: LvmConfig,
    runner: Arc<dyn CommandRunner>,
}

impl LvmManager {
    pub fn new(config: LvmConfig, runner: Arc<dyn CommandRunner>) -> Result<Self, AppError> {
        config.validate()?;
        Ok(Self { config, runner })
    }

    pub fn system(config: LvmConfig) -> Result<Self, AppError> {
        Self::new(config, Arc::new(SystemCommandRunner))
    }

    fn run(&self, program: &str, args: &[&str]) -> Result<String, AppError> {
        let owned: Vec<String> = args.iter().map(|value| value.to_string()).collect();
        self.runner.run(program, &owned)
    }

    /// Lists all logical volume names in the configured volume group.
    fn volume_names(&self) -> Result<Vec<String>, AppError> {
        let output = self.run("lvs", &["--noheadings", "-o", "lv_name", &self.config.vg])?;
        Ok(output
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect())
    }

    fn lv_exists(&self, lv: &str) -> Result<bool, AppError> {
        Ok(self.volume_names()?.iter().any(|name| name == lv))
    }
}

impl LvmVolumeOps for LvmManager {
    fn config(&self) -> &LvmConfig {
        &self.config
    }

    fn ensure_pool(&self) -> Result<(), AppError> {
        let vg = &self.config.vg;
        // List all volume groups instead of querying the target VG: absent
        // VGs are simply not in the output, without parsing lvm2's
        // locale-dependent "not found" diagnostics.
        let groups = self.run("vgs", &["--noheadings", "-o", "vg_name"])?;
        if !groups.lines().any(|line| line.trim() == vg) {
            if self.config.devices.is_empty() {
                return Err(AppError::Storage(format!(
                    "LVM volume group {vg} does not exist and no lvm_devices are configured"
                )));
            }
            for device in &self.config.devices {
                self.run("pvcreate", &[device])?;
            }
            let mut args: Vec<&str> = vec![vg];
            for device in &self.config.devices {
                args.push(device);
            }
            self.run("vgcreate", &args)?;
        }
        let pool = self.config.thin_pool.as_str();
        if !self.volume_names()?.iter().any(|name| name == pool) {
            if self.config.thin_pool_size_bytes == 0 {
                // Percentages are only accepted by --extents, not --size.
                self.run(
                    "lvcreate",
                    &[
                        "--type",
                        "thin-pool",
                        "--name",
                        pool,
                        "--extents",
                        "100%FREE",
                        vg,
                    ],
                )?;
            } else {
                let size = format!("{}b", self.config.thin_pool_size_bytes);
                self.run(
                    "lvcreate",
                    &["--type", "thin-pool", "--name", pool, "--size", &size, vg],
                )?;
            }
        }
        Ok(())
    }

    fn create_volume(&self, name: &str, size_bytes: u64) -> Result<(), AppError> {
        validate_lvm_name(name, "logical volume")?;
        if size_bytes == 0 {
            return Err(AppError::InvalidArgument(
                "logical volume size must be positive".into(),
            ));
        }
        let virtual_size = format!("{size_bytes}b");
        self.run(
            "lvcreate",
            &[
                "--type",
                "thin",
                "--virtualsize",
                &virtual_size,
                "--thinpool",
                &self.config.thin_pool,
                "--name",
                name,
                &self.config.vg,
            ],
        )?;
        Ok(())
    }

    fn delete_volume(&self, name: &str) -> Result<bool, AppError> {
        validate_lvm_name(name, "logical volume")?;
        if !self.lv_exists(name)? {
            return Ok(false);
        }
        let path = self.config.lv_path(name);
        self.run("lvremove", &["--force", &path])?;
        Ok(true)
    }

    fn resize_volume(&self, name: &str, size_bytes: u64, shrink: bool) -> Result<(), AppError> {
        validate_lvm_name(name, "logical volume")?;
        let size = format!("{size_bytes}b");
        let path = self.config.lv_path(name);
        if shrink {
            // Shrinking an active thin LV is refused or unsafe. Deactivate
            // first; this also fails safely when the LV is still mounted.
            self.run("lvchange", &["--activate", "n", &path])?;
            let reduced = self.run("lvreduce", &["--force", "--size", &size, &path]);
            let activated = self.run("lvchange", &["--activate", "y", &path]);
            reduced?;
            activated?;
        } else {
            self.run("lvextend", &["--size", &size, &path])?;
        }
        Ok(())
    }

    fn create_snapshot(&self, snapshot: &str, source: &str) -> Result<(), AppError> {
        validate_lvm_name(snapshot, "logical volume")?;
        validate_lvm_name(source, "logical volume")?;
        let source_path = self.config.lv_path(source);
        self.run(
            "lvcreate",
            &[
                "--snapshot",
                "--setactivationskip",
                "n",
                "--name",
                snapshot,
                &source_path,
            ],
        )?;
        Ok(())
    }

    fn create_clone(&self, volume: &str, source: &str) -> Result<(), AppError> {
        validate_lvm_name(volume, "logical volume")?;
        validate_lvm_name(source, "logical volume")?;
        let source_path = self.config.lv_path(source);
        self.run(
            "lvcreate",
            &[
                "--snapshot",
                "--setactivationskip",
                "n",
                "--name",
                volume,
                &source_path,
            ],
        )?;
        Ok(())
    }

    fn delete_snapshot(&self, snapshot: &str) -> Result<bool, AppError> {
        self.delete_volume(snapshot)
    }

    fn write(&self, name: &str, offset: u64, data: &[u8]) -> Result<(), AppError> {
        validate_lvm_name(name, "logical volume")?;
        let path = self.config.device_path(name);
        let device = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|error| {
                AppError::Storage(format!(
                    "cannot open LVM device {}: {error}",
                    path.display()
                ))
            })?;
        device
            .write_all_at(data, offset)
            .map_err(|error| AppError::Storage(format!("LVM device write failed: {error}")))?;
        device
            .sync_data()
            .map_err(|error| AppError::Storage(format!("LVM device fsync failed: {error}")))?;
        Ok(())
    }

    fn read(&self, name: &str, offset: u64, length: usize) -> Result<Vec<u8>, AppError> {
        validate_lvm_name(name, "logical volume")?;
        let path = self.config.device_path(name);
        let device = File::open(&path).map_err(|error| {
            AppError::Storage(format!(
                "cannot open LVM device {}: {error}",
                path.display()
            ))
        })?;
        let mut buffer = vec![0u8; length];
        device
            .read_exact_at(&mut buffer, offset)
            .map_err(|error| AppError::Storage(format!("LVM device read failed: {error}")))?;
        Ok(buffer)
    }

    fn device_path(&self, name: &str) -> PathBuf {
        self.config.device_path(name)
    }

    fn volume_exists(&self, name: &str) -> Result<bool, AppError> {
        validate_lvm_name(name, "logical volume")?;
        self.lv_exists(name)
    }

    fn volume_size(&self, name: &str) -> Result<Option<u64>, AppError> {
        validate_lvm_name(name, "logical volume")?;
        if !self.lv_exists(name)? {
            return Ok(None);
        }
        let path = self.config.lv_path(name);
        let output = self.run(
            "lvs",
            &[
                "--noheadings",
                "--nosuffix",
                "--units",
                "b",
                "-o",
                "lv_size",
                &path,
            ],
        )?;
        let size = output
            .split_whitespace()
            .next()
            .ok_or_else(|| AppError::Storage("lvs returned no size".into()))?
            .parse()
            .map_err(|_| AppError::Storage("lvs returned an invalid size".into()))?;
        Ok(Some(size))
    }

    fn list_volumes(&self) -> Result<Vec<String>, AppError> {
        self.volume_names()
    }

    fn pool_stats(&self) -> Result<LvmPoolStats, AppError> {
        let pool = self.config.lv_path(&self.config.thin_pool);
        let output = self.run(
            "lvs",
            &[
                "--noheadings",
                "--nosuffix",
                "--units",
                "b",
                "-o",
                "lv_size,data_percent",
                &pool,
            ],
        )?;
        let line = output
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .ok_or_else(|| AppError::Storage("lvs returned no thin pool line".into()))?;
        let mut fields = line.split_whitespace();
        let capacity_bytes: u64 = fields
            .next()
            .ok_or_else(|| AppError::Storage("lvs returned no size".into()))?
            .parse()
            .map_err(|_| AppError::Storage("lvs returned an invalid size".into()))?;
        let data_percent: f64 = fields.next().unwrap_or("0").parse().unwrap_or(0.0);
        let used_bytes = ((capacity_bytes as f64) * (data_percent / 100.0)) as u64;
        Ok(LvmPoolStats {
            capacity_bytes,
            used_bytes: used_bytes.min(capacity_bytes),
        })
    }
}

/// File-backed stand-in for LVM used by tests without LVM. It keeps the same
/// LV naming and semantics: each LV is a file under `root`, snapshots and
/// clones copy the source file, and resize changes the file length.
pub struct FileLvmOps {
    config: LvmConfig,
    root: PathBuf,
    capacity_bytes: u64,
}

impl FileLvmOps {
    pub fn new(
        config: LvmConfig,
        root: impl Into<PathBuf>,
        capacity_bytes: u64,
    ) -> Result<Self, AppError> {
        config.validate()?;
        let root = root.into();
        std::fs::create_dir_all(&root)
            .map_err(|error| AppError::Storage(format!("cannot create LVM fake root: {error}")))?;
        Ok(Self {
            config,
            root,
            capacity_bytes,
        })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.join(format!("{name}.lv"))
    }

    fn used_bytes(&self) -> u64 {
        let mut total: u64 = 0;
        if let Ok(entries) = std::fs::read_dir(&self.root) {
            for entry in entries.flatten() {
                if entry.path().extension().and_then(|ext| ext.to_str()) == Some("lv")
                    && let Ok(metadata) = entry.metadata()
                {
                    total = total.saturating_add(metadata.len());
                }
            }
        }
        total
    }
}

impl LvmVolumeOps for FileLvmOps {
    fn config(&self) -> &LvmConfig {
        &self.config
    }

    fn ensure_pool(&self) -> Result<(), AppError> {
        std::fs::create_dir_all(&self.root)
            .map_err(|error| AppError::Storage(format!("cannot create LVM fake root: {error}")))
    }

    fn create_volume(&self, name: &str, size_bytes: u64) -> Result<(), AppError> {
        validate_lvm_name(name, "logical volume")?;
        let path = self.path(name);
        if path.exists() {
            return Err(AppError::AlreadyExists(format!(
                "logical volume {name} already exists"
            )));
        }
        let file = File::create(&path)
            .map_err(|error| AppError::Storage(format!("cannot create LV: {error}")))?;
        file.set_len(size_bytes)
            .and_then(|_| file.sync_all())
            .map_err(|error| AppError::Storage(format!("cannot size LV: {error}")))?;
        Ok(())
    }

    fn delete_volume(&self, name: &str) -> Result<bool, AppError> {
        validate_lvm_name(name, "logical volume")?;
        let path = self.path(name);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(AppError::Storage(format!("cannot remove LV: {error}"))),
        }
    }

    fn resize_volume(&self, name: &str, size_bytes: u64, _shrink: bool) -> Result<(), AppError> {
        validate_lvm_name(name, "logical volume")?;
        let file = OpenOptions::new()
            .write(true)
            .open(self.path(name))
            .map_err(|error| AppError::Storage(format!("cannot open LV: {error}")))?;
        file.set_len(size_bytes)
            .and_then(|_| file.sync_all())
            .map_err(|error| AppError::Storage(format!("cannot resize LV: {error}")))?;
        Ok(())
    }

    fn create_snapshot(&self, snapshot: &str, source: &str) -> Result<(), AppError> {
        validate_lvm_name(snapshot, "logical volume")?;
        validate_lvm_name(source, "logical volume")?;
        std::fs::copy(self.path(source), self.path(snapshot))
            .map_err(|error| AppError::Storage(format!("cannot create snapshot LV: {error}")))?;
        Ok(())
    }

    fn create_clone(&self, volume: &str, source: &str) -> Result<(), AppError> {
        self.create_snapshot(volume, source)
    }

    fn delete_snapshot(&self, snapshot: &str) -> Result<bool, AppError> {
        self.delete_volume(snapshot)
    }

    fn write(&self, name: &str, offset: u64, data: &[u8]) -> Result<(), AppError> {
        validate_lvm_name(name, "logical volume")?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.path(name))
            .map_err(|error| AppError::Storage(format!("cannot open LV: {error}")))?;
        file.write_all_at(data, offset)
            .and_then(|_| file.sync_data())
            .map_err(|error| AppError::Storage(format!("LV write failed: {error}")))
    }

    fn read(&self, name: &str, offset: u64, length: usize) -> Result<Vec<u8>, AppError> {
        validate_lvm_name(name, "logical volume")?;
        let file = File::open(self.path(name))
            .map_err(|error| AppError::Storage(format!("cannot open LV: {error}")))?;
        let mut buffer = vec![0u8; length];
        file.read_exact_at(&mut buffer, offset)
            .map_err(|error| AppError::Storage(format!("LV read failed: {error}")))?;
        Ok(buffer)
    }

    fn device_path(&self, name: &str) -> PathBuf {
        self.path(name)
    }

    fn volume_exists(&self, name: &str) -> Result<bool, AppError> {
        validate_lvm_name(name, "logical volume")?;
        Ok(self.path(name).exists())
    }

    fn volume_size(&self, name: &str) -> Result<Option<u64>, AppError> {
        validate_lvm_name(name, "logical volume")?;
        match std::fs::metadata(self.path(name)) {
            Ok(metadata) => Ok(Some(metadata.len())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(AppError::Storage(format!(
                "cannot inspect LV metadata: {error}"
            ))),
        }
    }

    fn list_volumes(&self) -> Result<Vec<String>, AppError> {
        let mut names = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.root) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("lv") {
                    continue;
                }
                if let Some(name) = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_suffix(".lv"))
                {
                    names.push(name.to_string());
                }
            }
        }
        names.sort();
        Ok(names)
    }

    fn pool_stats(&self) -> Result<LvmPoolStats, AppError> {
        Ok(LvmPoolStats {
            capacity_bytes: self.capacity_bytes,
            used_bytes: self.used_bytes().min(self.capacity_bytes),
        })
    }
}

fn validate_lvm_name(name: &str, kind: &str) -> Result<(), AppError> {
    if name.is_empty() || name.len() > 127 {
        return Err(AppError::InvalidArgument(format!(
            "invalid LVM {kind} name {name:?}"
        )));
    }
    if name.starts_with('-') || name == "." || name == ".." || name.contains("..") {
        return Err(AppError::InvalidArgument(format!(
            "invalid LVM {kind} name {name:?}"
        )));
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'_' | b'.' | b'-'))
    {
        return Err(AppError::InvalidArgument(format!(
            "invalid LVM {kind} name {name:?}"
        )));
    }
    Ok(())
}

fn validate_id(id: &str, kind: &str) -> Result<(), AppError> {
    if id.is_empty() || id.contains('/') || id.contains("..") {
        return Err(AppError::InvalidArgument(format!(
            "invalid {kind} id {id:?}"
        )));
    }
    crate::core::ids::validate_path_component(id, kind)
}

fn validate_device_argument(device: &str) -> Result<(), AppError> {
    if !device.starts_with("/dev/")
        || device.contains("..")
        || device.contains('\0')
        || device.len() <= "/dev/".len()
    {
        return Err(AppError::InvalidArgument(format!(
            "lvm device must be a /dev path, got {device:?}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    struct RecordingRunner {
        outputs: Mutex<BTreeMap<String, String>>,
        arg_outputs: Mutex<BTreeMap<String, String>>,
        calls: Mutex<Vec<(String, Vec<String>)>>,
    }

    impl RecordingRunner {
        fn new() -> Self {
            Self {
                outputs: Mutex::new(BTreeMap::new()),
                arg_outputs: Mutex::new(BTreeMap::new()),
                calls: Mutex::new(Vec::new()),
            }
        }
        fn output(&self, program: &str, value: &str) {
            self.outputs
                .lock()
                .unwrap()
                .insert(program.to_string(), value.to_string());
        }
        fn output_for(&self, program: &str, args: &[&str], value: &str) {
            let key = format!("{program} {}", args.join(" "));
            self.arg_outputs
                .lock()
                .unwrap()
                .insert(key, value.to_string());
        }
        fn calls(&self) -> Vec<(String, Vec<String>)> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl CommandRunner for RecordingRunner {
        fn run(&self, program: &str, args: &[String]) -> Result<String, AppError> {
            self.calls
                .lock()
                .unwrap()
                .push((program.to_string(), args.to_vec()));
            let key = format!("{program} {}", args.join(" "));
            if let Some(output) = self.arg_outputs.lock().unwrap().get(&key) {
                return Ok(output.clone());
            }
            Ok(self
                .outputs
                .lock()
                .unwrap()
                .get(program)
                .cloned()
                .unwrap_or_default())
        }
    }

    fn config() -> LvmConfig {
        LvmConfig {
            vg: "vg0".into(),
            thin_pool: "pool".into(),
            prefix: "ksp".into(),
            devices: vec!["/dev/sdb".into()],
            thin_pool_size_bytes: 0,
        }
    }

    #[test]
    fn validates_config_names_and_devices() {
        assert!(config().validate().is_ok());
        for bad in ["", "-x", "a/b", "a b", "..", "vg;rm"] {
            let mut cfg = config();
            cfg.vg = bad.into();
            assert!(cfg.validate().is_err(), "{bad:?} must be rejected");
        }
        let mut cfg = config();
        cfg.devices = vec!["/etc/passwd".into()];
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn builds_volume_snapshot_and_device_names() {
        let cfg = config();
        assert_eq!(cfg.volume_lv("vol-1").unwrap(), "ksp-v-vol-1");
        assert_eq!(cfg.snapshot_lv("snap-1").unwrap(), "ksp-s-snap-1");
        assert_eq!(
            cfg.device_path("ksp-v-vol-1"),
            PathBuf::from("/dev/vg0/ksp-v-vol-1")
        );
        assert!(cfg.volume_lv("../etc").is_err());
        assert!(cfg.volume_lv("a/b").is_err());
    }

    #[test]
    fn ensure_pool_creates_vg_and_thin_pool_when_missing() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        manager.ensure_pool().unwrap();
        let calls = runner.calls();
        assert_eq!(calls[0].0, "vgs");
        assert_eq!(calls[1].0, "pvcreate");
        assert_eq!(calls[1].1, vec!["/dev/sdb"]);
        assert_eq!(calls[2].0, "vgcreate");
        assert_eq!(calls[2].1, vec!["vg0", "/dev/sdb"]);
        assert_eq!(calls[3].0, "lvs");
        assert_eq!(calls[4].0, "lvcreate");
        assert_eq!(
            calls[4].1,
            vec![
                "--type",
                "thin-pool",
                "--name",
                "pool",
                "--extents",
                "100%FREE",
                "vg0"
            ]
        );
    }

    #[test]
    fn ensure_pool_reuses_existing_vg_and_pool() {
        let runner = Arc::new(RecordingRunner::new());
        runner.output("vgs", "vg0\n");
        runner.output("lvs", "pool\n");
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        manager.ensure_pool().unwrap();
        let programs: Vec<String> = runner.calls().into_iter().map(|(p, _)| p).collect();
        assert_eq!(programs, vec!["vgs", "lvs"]);
    }

    #[test]
    fn ensure_pool_requires_devices_for_a_new_vg() {
        let runner = Arc::new(RecordingRunner::new());
        let mut cfg = config();
        cfg.devices.clear();
        let manager = LvmManager::new(cfg, runner).unwrap();
        assert!(manager.ensure_pool().is_err());
    }

    #[test]
    fn volume_commands_use_thin_pool_and_fixed_arguments() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        manager.create_volume("ksp-v-vol-1", 1024 * 1024).unwrap();
        let calls = runner.calls();
        assert_eq!(calls[0].0, "lvcreate");
        assert_eq!(
            calls[0].1,
            vec![
                "--type",
                "thin",
                "--virtualsize",
                "1048576b",
                "--thinpool",
                "pool",
                "--name",
                "ksp-v-vol-1",
                "vg0"
            ]
        );
    }

    #[test]
    fn delete_volume_is_idempotent() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        assert!(!manager.delete_volume("ksp-v-missing").unwrap());
        assert_eq!(runner.calls().len(), 1);

        let runner = Arc::new(RecordingRunner::new());
        runner.output("lvs", "ksp-v-vol-1\n");
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        assert!(manager.delete_volume("ksp-v-vol-1").unwrap());
        let calls = runner.calls();
        assert_eq!(calls[1].0, "lvremove");
        assert_eq!(calls[1].1, vec!["--force", "vg0/ksp-v-vol-1"]);
    }

    #[test]
    fn resize_uses_extend_and_reduce() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        manager
            .resize_volume("ksp-v-vol-1", 2 * 1024 * 1024, false)
            .unwrap();
        manager
            .resize_volume("ksp-v-vol-1", 1024 * 1024, true)
            .unwrap();
        let calls = runner.calls();
        assert_eq!(calls[0].0, "lvextend");
        assert_eq!(calls[0].1, vec!["--size", "2097152b", "vg0/ksp-v-vol-1"]);
        assert_eq!(calls[1].0, "lvchange");
        assert_eq!(calls[1].1, vec!["--activate", "n", "vg0/ksp-v-vol-1"]);
        assert_eq!(calls[2].0, "lvreduce");
        assert_eq!(
            calls[2].1,
            vec!["--force", "--size", "1048576b", "vg0/ksp-v-vol-1"]
        );
        assert_eq!(calls[3].0, "lvchange");
        assert_eq!(calls[3].1, vec!["--activate", "y", "vg0/ksp-v-vol-1"]);
    }

    #[test]
    fn snapshot_and_clone_are_thin_snapshots() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        manager
            .create_snapshot("ksp-s-snap-1", "ksp-v-vol-1")
            .unwrap();
        manager
            .create_clone("ksp-v-clone-1", "ksp-s-snap-1")
            .unwrap();
        let calls = runner.calls();
        assert_eq!(calls[0].0, "lvcreate");
        assert_eq!(
            calls[0].1,
            vec![
                "--snapshot",
                "--setactivationskip",
                "n",
                "--name",
                "ksp-s-snap-1",
                "vg0/ksp-v-vol-1"
            ]
        );
        assert_eq!(
            calls[1].1,
            vec![
                "--snapshot",
                "--setactivationskip",
                "n",
                "--name",
                "ksp-v-clone-1",
                "vg0/ksp-s-snap-1"
            ]
        );
    }

    #[test]
    fn lv_queries_parse_names_sizes_and_missing_volumes() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        runner.output_for(
            "lvs",
            &["--noheadings", "-o", "lv_name", "vg0"],
            " pool\n ksp-v-vol-1\n",
        );
        assert_eq!(
            manager.list_volumes().unwrap(),
            vec!["pool".to_string(), "ksp-v-vol-1".to_string()]
        );
        assert!(manager.volume_exists("ksp-v-vol-1").unwrap());
        assert!(!manager.volume_exists("ksp-v-missing").unwrap());

        runner.output_for(
            "lvs",
            &[
                "--noheadings",
                "--nosuffix",
                "--units",
                "b",
                "-o",
                "lv_size",
                "vg0/ksp-v-vol-1",
            ],
            " 1048576 \n",
        );
        assert_eq!(manager.volume_size("ksp-v-vol-1").unwrap(), Some(1_048_576));
        assert_eq!(manager.volume_size("ksp-v-missing").unwrap(), None);
    }

    #[test]
    fn pool_stats_parse_lvs_output() {
        let runner = Arc::new(RecordingRunner::new());
        runner.output("lvs", "1000000 25.00\n");
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        let stats = manager.pool_stats().unwrap();
        assert_eq!(stats.capacity_bytes, 1_000_000);
        assert_eq!(stats.used_bytes, 250_000);
    }

    #[test]
    fn rejects_invalid_lv_names_before_running_commands() {
        let runner = Arc::new(RecordingRunner::new());
        let manager = LvmManager::new(config(), runner.clone()).unwrap();
        assert!(manager.create_volume("../bad", 4096).is_err());
        assert!(manager.delete_volume("bad;name").is_err());
        assert!(runner.calls().is_empty());
    }

    #[test]
    fn file_backend_simulates_snapshot_clone_and_resize() {
        let dir = tempfile::tempdir().unwrap();
        let ops = FileLvmOps::new(config(), dir.path().join("lvs"), 1024 * 1024).unwrap();
        ops.ensure_pool().unwrap();
        ops.create_volume("ksp-v-vol-1", 8192).unwrap();
        ops.write("ksp-v-vol-1", 0, b"original").unwrap();
        ops.create_snapshot("ksp-s-snap-1", "ksp-v-vol-1").unwrap();
        ops.write("ksp-v-vol-1", 0, b"modified").unwrap();
        assert_eq!(ops.read("ksp-s-snap-1", 0, 8).unwrap(), b"original");
        assert_eq!(ops.read("ksp-v-vol-1", 0, 8).unwrap(), b"modified");
        ops.create_clone("ksp-v-clone-1", "ksp-s-snap-1").unwrap();
        ops.delete_snapshot("ksp-s-snap-1").unwrap();
        assert_eq!(ops.read("ksp-v-clone-1", 0, 8).unwrap(), b"original");
        ops.resize_volume("ksp-v-clone-1", 16384, false).unwrap();
        assert_eq!(ops.read("ksp-v-clone-1", 0, 8).unwrap(), b"original");
        assert_eq!(ops.pool_stats().unwrap().used_bytes, 8192 + 16384);
    }
}
