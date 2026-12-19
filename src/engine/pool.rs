//! Local storage pool engine.
//!
//! A pool is a directory that owns a fixed number of fixed-size extents over a
//! set of sparse volume files. Allocation is thin: physical extents are
//! assigned when a volume is first written.
//!
//! Data path
//! ---------
//! * `<pool>/volumes/<volume_id>.img` – sparse file containing volume data.
//! * `<pool>/volumes/<volume_id>.crc` – CRC32 (u32 LE) for every 4096-byte
//!   block. A zero entry means "never written" (the block reads as zeros).
//!
//! Ordering on write: capacity is checked first, then data and checksums are
//! written and fsynced, then metadata records that allocate new extents are
//! appended and fsynced. A crash before the metadata record only leaves an
//! extent unallocated; a crash after it leaves valid data and checksums.
//!
//! I/O requires 4096-byte alignment for offsets and lengths.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
#[cfg(test)]
use std::io::Write;

use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;
use crate::core::ids::validate_path_component;
use crate::engine::metadata::{
    BLOCK_SIZE_BYTES, DEFAULT_EXTENT_SIZE_BYTES, JournalRecord, LeaseMeta, METADATA_FORMAT_VERSION,
    PoolConfig, PoolMetadata, SnapshotMeta, VolumeMeta, append_record, compact, config_path, crc32,
    journal_path, read_snapshot, replay_journal, sync_dir, write_snapshot,
};
use crate::storage::lvm::{LvmConfig, LvmManager, LvmVolumeOps};

/// A versioned write from the current lease holder.
#[derive(Debug, Clone)]
pub struct VersionedWrite<'a> {
    pub volume_id: &'a str,
    pub epoch: u64,
    pub seq: u64,
    pub request_id: &'a str,
    pub owner_node: &'a str,
    pub lease_id: &'a str,
    pub fencing_token: &'a str,
    pub offset: u64,
    pub data: &'a [u8],
}

/// A versioned read from the current lease holder.
#[derive(Debug, Clone)]
pub struct VersionedRead<'a> {
    pub volume_id: &'a str,
    pub epoch: u64,
    pub min_seq: u64,
    pub owner_node: &'a str,
    pub lease_id: &'a str,
    pub fencing_token: &'a str,
    pub offset: u64,
    pub length: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedWriteStats {
    pub write: WriteStats,
    pub applied_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedReadResult {
    pub data: Vec<u8>,
    pub applied_seq: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone)]
pub struct PoolOptions {
    pub pool_id: String,
    pub node_name: String,
    pub capacity_bytes: u64,
    pub extent_size_bytes: u64,
}

impl PoolOptions {
    pub fn new(
        pool_id: impl Into<String>,
        node_name: impl Into<String>,
        capacity_bytes: u64,
    ) -> Self {
        Self {
            pool_id: pool_id.into(),
            node_name: node_name.into(),
            capacity_bytes,
            extent_size_bytes: DEFAULT_EXTENT_SIZE_BYTES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolStats {
    pub pool_id: String,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub free_bytes: u64,
    pub extent_size_bytes: u64,
    pub total_extents: u64,
    pub used_extents: u64,
    pub volume_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteStats {
    pub bytes_written: u64,
    pub newly_allocated_extents: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ScrubReport {
    pub checked_blocks: u64,
    pub mismatched_blocks: u64,
    pub first_bad_offset: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineVolumeInfo {
    pub volume_id: String,
    pub size_bytes: u64,
    pub allocated_bytes: u64,
    pub allocated_extents: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineSnapshotInfo {
    pub snapshot_id: String,
    pub volume_id: String,
    pub created_at_ms: i64,
    pub size_bytes: u64,
    pub committed_seq: u64,
    pub committed: bool,
    pub copied_extents: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RefcountScrubReport {
    pub checked_extents: u64,
    pub mismatched_extents: u64,
    pub missing_refcounts: Vec<u64>,
    pub unreferenced_nonzero: Vec<u64>,
    pub stored_total: u64,
    pub expected_total: u64,
}

#[derive(Default)]
struct VolumeSnapshotState {
    /// Snapshot ids that reference this volume.
    ids: Vec<String>,
    /// Logical extents where all of the volume's snapshots have already been
    /// copied and the volume extent is relocated. Cleared when a new snapshot
    /// is created for the volume.
    safe_extents: BTreeSet<u64>,
}

struct PoolInner {
    metadata: PoolMetadata,
    journal: File,
    /// Runtime index from volume id to snapshot state. Rebuilt on open.
    /// A small vector is faster than a tree/hash map for the common case of
    /// zero or one volumes with snapshots on the write path.
    snapshot_states: Vec<(String, VolumeSnapshotState)>,
}

impl PoolInner {
    fn new(metadata: PoolMetadata, journal: File) -> Self {
        let mut snapshot_states: Vec<(String, VolumeSnapshotState)> = Vec::new();
        for snapshot in metadata.snapshots.values() {
            let state = match snapshot_states
                .iter_mut()
                .find(|(volume_id, _)| *volume_id == snapshot.volume_id)
            {
                Some((_, state)) => state,
                None => {
                    snapshot_states
                        .push((snapshot.volume_id.clone(), VolumeSnapshotState::default()));
                    &mut snapshot_states.last_mut().expect("just pushed").1
                }
            };
            if !state.ids.contains(&snapshot.snapshot_id) {
                state.ids.push(snapshot.snapshot_id.clone());
            }
        }
        Self {
            metadata,
            journal,
            snapshot_states,
        }
    }

    fn snapshot_state(&self, volume_id: &str) -> Option<&VolumeSnapshotState> {
        self.snapshot_states
            .iter()
            .find(|(id, _)| id == volume_id)
            .map(|(_, state)| state)
    }

    fn snapshot_state_mut(&mut self, volume_id: &str) -> Option<&mut VolumeSnapshotState> {
        self.snapshot_states
            .iter_mut()
            .find(|(id, _)| id == volume_id)
            .map(|(_, state)| state)
    }
}

pub struct PoolEngine {
    pool_dir: PathBuf,
    config: PoolConfig,
    inner: Mutex<PoolInner>,
    /// Shared for normal I/O, exclusive for online resize. Resize waits for
    /// in-flight writes to finish before it extends the volume.
    resize_lock: std::sync::RwLock<()>,
    /// Present when the pool storage layer is LVM instead of pool files.
    lvm: Option<Arc<dyn LvmVolumeOps>>,
}

impl std::fmt::Debug for PoolEngine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PoolEngine")
            .field("pool_dir", &self.pool_dir)
            .field("pool_id", &self.config.pool_id)
            .finish()
    }
}

impl PoolEngine {
    /// Creates a new pool directory backed by the legacy sparse-file engine.
    ///
    /// The `ksp` binary always creates LVM pools through [`Self::create_lvm`];
    /// this helper is retained for the existing engine test suites. It is not
    /// selected by any configuration or CLI option.
    pub fn create(pool_dir: impl AsRef<Path>, options: PoolOptions) -> Result<Self, AppError> {
        Self::create_inner(pool_dir.as_ref(), options, None, None)
    }

    /// Creates a new pool on LVM: ensures the volume group and thin pool
    /// exist, then records the LVM geometry in `<pool_dir>/lvm.json`.
    pub fn create_lvm(
        pool_dir: impl AsRef<Path>,
        options: PoolOptions,
        lvm_config: LvmConfig,
    ) -> Result<Self, AppError> {
        let manager: Arc<dyn LvmVolumeOps> = Arc::new(LvmManager::system(lvm_config.clone())?);
        manager.ensure_pool()?;
        Self::create_inner(pool_dir.as_ref(), options, Some(manager), Some(&lvm_config))
    }

    /// Creates an LVM pool with an injected storage implementation, used by
    /// tests with [`crate::storage::lvm::FileLvmOps`].
    pub fn create_lvm_with_ops(
        pool_dir: impl AsRef<Path>,
        options: PoolOptions,
        ops: Arc<dyn LvmVolumeOps>,
    ) -> Result<Self, AppError> {
        ops.ensure_pool()?;
        let config = ops.config().clone();
        Self::create_inner(pool_dir.as_ref(), options, Some(ops), Some(&config))
    }

    fn create_inner(
        pool_dir: &Path,
        options: PoolOptions,
        lvm: Option<Arc<dyn LvmVolumeOps>>,
        lvm_config: Option<&LvmConfig>,
    ) -> Result<Self, AppError> {
        let pool_dir = pool_dir.to_path_buf();
        if options.capacity_bytes == 0 {
            return Err(AppError::Engine("pool capacity must be positive".into()));
        }
        if options.extent_size_bytes < BLOCK_SIZE_BYTES as u64
            || !options.extent_size_bytes.is_power_of_two()
        {
            return Err(AppError::Engine(
                "extent size must be a power of two of at least 4096 bytes".into(),
            ));
        }
        if config_path(&pool_dir).exists() {
            return Err(AppError::AlreadyExists(format!(
                "pool already exists at {}",
                pool_dir.display()
            )));
        }
        fs::create_dir_all(pool_dir.join("volumes")).map_err(|error| {
            AppError::Engine(format!("failed to create pool directory: {error}"))
        })?;
        fs::create_dir_all(pool_dir.join("snapshots")).map_err(|error| {
            AppError::Engine(format!("failed to create snapshots directory: {error}"))
        })?;

        let config = PoolConfig {
            format_version: METADATA_FORMAT_VERSION,
            pool_id: options.pool_id,
            node_name: options.node_name,
            extent_size_bytes: options.extent_size_bytes,
            capacity_bytes: options.capacity_bytes,
        };
        let config_json = serde_json::to_vec_pretty(&config)
            .map_err(|error| AppError::Engine(format!("cannot serialize pool config: {error}")))?;
        fs::write(config_path(&pool_dir), config_json)
            .and_then(|_| File::open(config_path(&pool_dir))?.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to write pool config: {error}")))?;

        let metadata = PoolMetadata::default();
        write_snapshot(&pool_dir, &metadata)?;
        let journal = OpenOptions::new()
            .create(true)
            .append(true)
            .open(journal_path(&pool_dir))
            .map_err(|error| AppError::Engine(format!("failed to create journal: {error}")))?;
        sync_dir(&pool_dir)?;
        if let Some(lvm_config) = lvm_config {
            let json = serde_json::to_vec_pretty(lvm_config).map_err(|error| {
                AppError::Engine(format!("cannot serialize LVM config: {error}"))
            })?;
            let path = pool_dir.join("lvm.json");
            fs::write(&path, json)
                .and_then(|_| File::open(&path)?.sync_all())
                .map_err(|error| {
                    AppError::Engine(format!("failed to write LVM config: {error}"))
                })?;
            sync_dir(&pool_dir)?;
        }

        Ok(Self {
            pool_dir,
            config,
            inner: Mutex::new(PoolInner::new(metadata, journal)),
            resize_lock: std::sync::RwLock::new(()),
            lvm,
        })
    }

    /// Opens an existing pool and recovers metadata from snapshot + journal.
    /// If `<pool_dir>/lvm.json` exists the pool uses the LVM storage layer.
    /// Without `lvm.json` this opens the legacy sparse-file engine used by
    /// the existing test suites.
    pub fn open(pool_dir: impl AsRef<Path>) -> Result<Self, AppError> {
        let pool_dir = pool_dir.as_ref().to_path_buf();
        let lvm = match Self::read_lvm_config(&pool_dir)? {
            Some(config) => {
                let manager = LvmManager::system(config)?;
                manager.ensure_pool()?;
                Some(Arc::new(manager) as Arc<dyn LvmVolumeOps>)
            }
            None => None,
        };
        Self::open_inner(pool_dir, lvm)
    }

    /// Opens an existing LVM pool. Fails loudly when the pool was not created
    /// with LVM metadata, so the `ksp` binary never falls back to the legacy
    /// sparse-file engine.
    pub fn open_lvm(pool_dir: impl AsRef<Path>) -> Result<Self, AppError> {
        let pool_dir = pool_dir.as_ref().to_path_buf();
        let config = Self::read_lvm_config(&pool_dir)?.ok_or_else(|| {
            AppError::Configuration(format!(
                "pool at {} has no lvm.json; legacy non-LVM pools are not supported",
                pool_dir.display()
            ))
        })?;
        let manager = LvmManager::system(config)?;
        manager.ensure_pool()?;
        Self::open_inner(pool_dir, Some(Arc::new(manager) as Arc<dyn LvmVolumeOps>))
    }

    /// Opens an LVM pool with an injected storage implementation.
    pub fn open_with_lvm_ops(
        pool_dir: impl AsRef<Path>,
        ops: Arc<dyn LvmVolumeOps>,
    ) -> Result<Self, AppError> {
        Self::open_inner(pool_dir.as_ref().to_path_buf(), Some(ops))
    }

    /// Reconciles metadata with the logical volumes that actually exist in
    /// the volume group after a crash.
    ///
    /// - A metadata volume or snapshot whose LV is missing (or smaller than
    ///   recorded) is a fatal inconsistency; storing data into it would be
    ///   unsafe, so startup fails loudly for operator inspection.
    /// - LVs with this pool's managed naming prefix that are not referenced by
    ///   metadata are leftovers from a crash between `lvcreate`/`lvremove`
    ///   and the journal record. They are removed only after all expected LVs
    ///   have been verified.
    fn reconcile_lvm(lvm: &dyn LvmVolumeOps, metadata: &PoolMetadata) -> Result<(), AppError> {
        let config = lvm.config();
        let mut expected = BTreeSet::new();
        for (volume_id, volume) in &metadata.volumes {
            let name = config.volume_lv(volume_id)?;
            expected.insert(name.clone());
            match lvm.volume_size(&name)? {
                Some(actual) if actual >= volume.size_bytes => {}
                Some(actual) => {
                    return Err(AppError::Storage(format!(
                        "LVM logical volume {name} is {actual} bytes, smaller than metadata size {} for volume {volume_id}",
                        volume.size_bytes
                    )));
                }
                None => {
                    return Err(AppError::Storage(format!(
                        "volume {volume_id} metadata exists but LVM logical volume {name} is missing"
                    )));
                }
            }
        }
        for (snapshot_id, snapshot) in &metadata.snapshots {
            let name = config.snapshot_lv(snapshot_id)?;
            expected.insert(name.clone());
            match lvm.volume_size(&name)? {
                Some(actual) if actual >= snapshot.size_bytes => {}
                Some(actual) => {
                    return Err(AppError::Storage(format!(
                        "LVM logical volume {name} is {actual} bytes, smaller than metadata size {} for snapshot {snapshot_id}",
                        snapshot.size_bytes
                    )));
                }
                None => {
                    return Err(AppError::Storage(format!(
                        "snapshot {snapshot_id} metadata exists but LVM logical volume {name} is missing"
                    )));
                }
            }
        }

        let volume_prefix = format!("{}-v-", config.prefix);
        let snapshot_prefix = format!("{}-s-", config.prefix);
        for name in lvm.list_volumes()? {
            if name == config.thin_pool || expected.contains(&name) {
                continue;
            }
            if name.starts_with(&volume_prefix) || name.starts_with(&snapshot_prefix) {
                lvm.delete_volume(&name)?;
                tracing::warn!(
                    lv = %name,
                    vg = %config.vg,
                    "removed orphaned LVM logical volume during pool recovery"
                );
            }
        }
        Ok(())
    }

    fn read_lvm_config(pool_dir: &Path) -> Result<Option<LvmConfig>, AppError> {
        let path = pool_dir.join("lvm.json");
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(&path)
            .map_err(|error| AppError::Engine(format!("failed to read LVM config: {error}")))?;
        let config: LvmConfig = serde_json::from_slice(&bytes)
            .map_err(|error| AppError::Engine(format!("invalid LVM config: {error}")))?;
        config.validate()?;
        Ok(Some(config))
    }

    fn open_inner(pool_dir: PathBuf, lvm: Option<Arc<dyn LvmVolumeOps>>) -> Result<Self, AppError> {
        let config_bytes = fs::read(config_path(&pool_dir)).map_err(|error| {
            AppError::Engine(format!(
                "failed to read pool config at {}: {error}",
                pool_dir.display()
            ))
        })?;
        let config: PoolConfig = serde_json::from_slice(&config_bytes)
            .map_err(|error| AppError::Engine(format!("invalid pool config: {error}")))?;
        if config.format_version != METADATA_FORMAT_VERSION {
            return Err(AppError::Engine(format!(
                "unsupported pool format version {}",
                config.format_version
            )));
        }
        if config.extent_size_bytes == 0 || config.capacity_bytes == 0 {
            return Err(AppError::Engine("pool geometry is invalid".into()));
        }

        let mut metadata = read_snapshot(&pool_dir)?.unwrap_or_default();
        replay_journal(&pool_dir, &mut metadata, &config)?;
        metadata.rebuild_refcounts();

        if let Some(lvm) = &lvm {
            Self::reconcile_lvm(lvm.as_ref(), &metadata)?;
        }

        fs::create_dir_all(pool_dir.join("volumes")).map_err(|error| {
            AppError::Engine(format!("failed to create volumes directory: {error}"))
        })?;
        fs::create_dir_all(pool_dir.join("snapshots")).map_err(|error| {
            AppError::Engine(format!("failed to create snapshots directory: {error}"))
        })?;

        // Integrity checks on volume files + cleanup of orphaned files left by
        // a crash between journal append and file removal / creation. LVM
        // pools keep their data in logical volumes, not in these directories.
        if lvm.is_none() {
            let volumes_dir = pool_dir.join("volumes");
            let known: std::collections::BTreeSet<String> = metadata
                .volumes
                .keys()
                .map(|id| format!("{id}.img"))
                .chain(metadata.volumes.keys().map(|id| format!("{id}.crc")))
                .collect();
            if let Ok(entries) = fs::read_dir(&volumes_dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if !known.contains(&name) && entry.path().is_file() {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
            // Remove orphaned snapshot files.
            let snapshots_dir = pool_dir.join("snapshots");
            let known_snapshots: std::collections::BTreeSet<String> = metadata
                .snapshots
                .keys()
                .flat_map(|id| [format!("{id}.img"), format!("{id}.crc")])
                .collect();
            if let Ok(entries) = fs::read_dir(&snapshots_dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if !known_snapshots.contains(&name) && entry.path().is_file() {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }

            for (volume_id, volume) in &metadata.volumes {
                let data_path = volume_data_path(&pool_dir, volume_id);
                let crc_path = volume_crc_path(&pool_dir, volume_id);
                if !data_path.exists() {
                    return Err(AppError::Engine(format!(
                        "volume {volume_id} metadata exists but data file is missing"
                    )));
                }
                let file = OpenOptions::new()
                    .write(true)
                    .open(&data_path)
                    .map_err(|error| {
                        AppError::Engine(format!(
                            "failed to open data file for {volume_id}: {error}"
                        ))
                    })?;
                let current = file
                    .metadata()
                    .map_err(|error| AppError::Engine(format!("metadata error: {error}")))?
                    .len();
                if current < volume.size_bytes {
                    file.set_len(volume.size_bytes).map_err(|error| {
                        AppError::Engine(format!("failed to recover volume size: {error}"))
                    })?;
                }
                if !crc_path.exists() {
                    let crc = File::create(&crc_path).map_err(|error| {
                        AppError::Engine(format!("failed to recreate checksum file: {error}"))
                    })?;
                    crc.set_len(volume.size_bytes / BLOCK_SIZE_BYTES as u64 * 4)
                        .map_err(|error| {
                            AppError::Engine(format!("failed to size checksum file: {error}"))
                        })?;
                }
            }
        }

        let journal = OpenOptions::new()
            .create(true)
            .append(true)
            .open(journal_path(&pool_dir))
            .map_err(|error| AppError::Engine(format!("failed to open journal: {error}")))?;

        Ok(Self {
            pool_dir,
            config,
            inner: Mutex::new(PoolInner::new(metadata, journal)),
            resize_lock: std::sync::RwLock::new(()),
            lvm,
        })
    }

    pub fn pool_dir(&self) -> &Path {
        &self.pool_dir
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    pub fn is_lvm(&self) -> bool {
        self.lvm.is_some()
    }

    pub fn lvm_config(&self) -> Option<&LvmConfig> {
        self.lvm.as_ref().map(|ops| ops.config())
    }

    /// Local data path for a replica: the LVM device node when the pool uses
    /// LVM, or the sparse image file for the legacy test engine.
    pub fn replica_path(&self, volume_id: &str) -> PathBuf {
        if let Some(lvm) = &self.lvm
            && let Ok(lv) = lvm.config().volume_lv(volume_id)
        {
            return lvm.device_path(&lv);
        }
        volume_data_path(&self.pool_dir, volume_id)
    }

    pub fn stats(&self) -> Result<PoolStats, AppError> {
        let inner = self.lock()?;
        self.stats_locked(&inner)
    }

    fn stats_locked(&self, inner: &PoolInner) -> Result<PoolStats, AppError> {
        if let Some(lvm) = &self.lvm {
            let lvm_stats = lvm.pool_stats()?;
            let extent_size = self.config.extent_size_bytes.max(1);
            let used_bytes = lvm_stats.used_bytes.min(lvm_stats.capacity_bytes);
            return Ok(PoolStats {
                pool_id: self.config.pool_id.clone(),
                capacity_bytes: lvm_stats.capacity_bytes,
                used_bytes,
                free_bytes: lvm_stats.capacity_bytes.saturating_sub(used_bytes),
                extent_size_bytes: self.config.extent_size_bytes,
                total_extents: lvm_stats.capacity_bytes / extent_size,
                used_extents: used_bytes / extent_size,
                volume_count: inner.metadata.volumes.len(),
            });
        }
        let used_extents = inner.metadata.used_extents();
        let used_bytes = used_extents.saturating_mul(self.config.extent_size_bytes);
        Ok(PoolStats {
            pool_id: self.config.pool_id.clone(),
            capacity_bytes: self.config.capacity_bytes,
            used_bytes: used_bytes.min(self.config.capacity_bytes),
            free_bytes: self.config.capacity_bytes.saturating_sub(used_bytes),
            extent_size_bytes: self.config.extent_size_bytes,
            total_extents: inner.metadata.total_extents(&self.config),
            used_extents,
            volume_count: inner.metadata.volumes.len(),
        })
    }

    pub fn get_volume(&self, volume_id: &str) -> Result<Option<EngineVolumeInfo>, AppError> {
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        Ok(inner
            .metadata
            .volumes
            .get(volume_id)
            .map(|volume| self.volume_info(volume)))
    }

    pub fn list_volumes(&self) -> Result<Vec<EngineVolumeInfo>, AppError> {
        let inner = self.lock()?;
        Ok(inner
            .metadata
            .volumes
            .values()
            .map(|volume| self.volume_info(volume))
            .collect())
    }

    fn volume_info(&self, volume: &VolumeMeta) -> EngineVolumeInfo {
        EngineVolumeInfo {
            volume_id: volume.volume_id.clone(),
            size_bytes: volume.size_bytes,
            allocated_bytes: volume
                .allocated_extents()
                .saturating_mul(self.config.extent_size_bytes),
            allocated_extents: volume.allocated_extents(),
            epoch: volume.epoch,
        }
    }

    /// Creates a volume. Idempotent when the volume already exists with the
    /// same size; returns `AlreadyExists` when the size differs.
    pub fn create_volume(
        &self,
        volume_id: &str,
        size_bytes: u64,
        epoch: u64,
    ) -> Result<EngineVolumeInfo, AppError> {
        validate_path_component(volume_id, "volume")?;
        if size_bytes == 0 || !size_bytes.is_multiple_of(BLOCK_SIZE_BYTES as u64) {
            return Err(AppError::InvalidArgument(
                "volume size must be a positive multiple of 4096 bytes".into(),
            ));
        }
        if size_bytes > self.config.capacity_bytes {
            return Err(AppError::Engine(format!(
                "volume size {size_bytes} exceeds pool capacity {}",
                self.config.capacity_bytes
            )));
        }
        let mut inner = self.lock()?;
        if let Some(existing) = inner.metadata.volumes.get(volume_id) {
            if existing.size_bytes == size_bytes {
                return Ok(self.volume_info(existing));
            }
            return Err(AppError::AlreadyExists(format!(
                "volume {volume_id} exists with size {}",
                existing.size_bytes
            )));
        }

        if let Some(lvm) = &self.lvm {
            lvm.create_volume(&lvm.config().volume_lv(volume_id)?, size_bytes)?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::CreateVolume {
                tx,
                volume_id: volume_id.to_string(),
                size_bytes,
                epoch,
                created_at_ms: crate::core::health::now_ms(),
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            let volume = inner
                .metadata
                .volumes
                .get(volume_id)
                .ok_or_else(|| AppError::Internal("volume missing after create".into()))?;
            return Ok(self.volume_info(volume));
        }

        let data_path = volume_data_path(&self.pool_dir, volume_id);
        let crc_path = volume_crc_path(&self.pool_dir, volume_id);
        {
            let data = File::create(&data_path).map_err(|error| {
                AppError::Engine(format!("failed to create volume data file: {error}"))
            })?;
            data.set_len(size_bytes).map_err(|error| {
                AppError::Engine(format!("failed to size volume data file: {error}"))
            })?;
            data.sync_all()
                .map_err(|error| AppError::Engine(format!("failed to sync data file: {error}")))?;
            let blocks = size_bytes / BLOCK_SIZE_BYTES as u64;
            let crc = File::create(&crc_path).map_err(|error| {
                AppError::Engine(format!("failed to create checksum file: {error}"))
            })?;
            crc.set_len(blocks * 4)
                .and_then(|_| crc.sync_all())
                .map_err(|error| {
                    AppError::Engine(format!("failed to size checksum file: {error}"))
                })?;
        }
        sync_dir(&self.pool_dir.join("volumes"))?;

        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::CreateVolume {
            tx,
            volume_id: volume_id.to_string(),
            size_bytes,
            epoch,
            created_at_ms: crate::core::health::now_ms(),
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);

        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::Internal("volume missing after create".into()))?;
        Ok(self.volume_info(volume))
    }

    /// Deletes a volume and releases its extents. Idempotent: returns `false`
    /// when the volume did not exist.
    pub fn delete_volume(&self, volume_id: &str) -> Result<bool, AppError> {
        validate_path_component(volume_id, "volume")?;
        let mut inner = self.lock()?;
        if !inner.metadata.volumes.contains_key(volume_id) {
            // Remove any straggler files just in case.
            let _ = fs::remove_file(volume_data_path(&self.pool_dir, volume_id));
            let _ = fs::remove_file(volume_crc_path(&self.pool_dir, volume_id));
            return Ok(false);
        }
        if let Some(lvm) = &self.lvm {
            // LVM thin snapshots remain valid after the origin LV is removed,
            // because the thin pool keeps shared blocks referenced.
            lvm.delete_volume(&lvm.config().volume_lv(volume_id)?)?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::DeleteVolume {
                tx,
                volume_id: volume_id.to_string(),
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            return Ok(true);
        }
        // Snapshots of this volume must become self-contained before the
        // volume files are removed.
        let snapshot_ids: Vec<String> = inner
            .metadata
            .snapshots
            .values()
            .filter(|snapshot| snapshot.volume_id == volume_id)
            .map(|snapshot| snapshot.snapshot_id.clone())
            .collect();
        for snapshot_id in snapshot_ids {
            self.materialize_snapshot_locked(&mut inner, &snapshot_id)?;
        }
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::DeleteVolume {
            tx,
            volume_id: volume_id.to_string(),
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);

        if let Some(state) = inner.snapshot_state_mut(volume_id) {
            state.safe_extents.clear();
        }
        let _ = fs::remove_file(volume_data_path(&self.pool_dir, volume_id));
        let _ = fs::remove_file(volume_crc_path(&self.pool_dir, volume_id));
        Ok(true)
    }

    /// Expands a volume. Idempotent when the new size is not larger.
    pub fn expand_volume(
        &self,
        volume_id: &str,
        new_size_bytes: u64,
        epoch: u64,
    ) -> Result<EngineVolumeInfo, AppError> {
        validate_path_component(volume_id, "volume")?;
        if new_size_bytes == 0 || !new_size_bytes.is_multiple_of(BLOCK_SIZE_BYTES as u64) {
            return Err(AppError::InvalidArgument(
                "volume size must be a positive multiple of 4096 bytes".into(),
            ));
        }
        if new_size_bytes > self.config.capacity_bytes {
            return Err(AppError::Engine(format!(
                "volume size {new_size_bytes} exceeds pool capacity {}",
                self.config.capacity_bytes
            )));
        }
        let _resize = self
            .resize_lock
            .write()
            .map_err(|_| AppError::Engine("resize lock poisoned".into()))?;
        let mut inner = self.lock()?;
        let current_size = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
            .size_bytes;
        if new_size_bytes <= current_size {
            let volume = &inner.metadata.volumes[volume_id];
            return Ok(self.volume_info(volume));
        }

        if let Some(lvm) = &self.lvm {
            lvm.resize_volume(&lvm.config().volume_lv(volume_id)?, new_size_bytes, false)?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::ExpandVolume {
                tx,
                volume_id: volume_id.to_string(),
                size_bytes: new_size_bytes,
                epoch,
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            let volume = &inner.metadata.volumes[volume_id];
            return Ok(self.volume_info(volume));
        }
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::ExpandVolume {
            tx,
            volume_id: volume_id.to_string(),
            size_bytes: new_size_bytes,
            epoch,
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);

        let data_path = volume_data_path(&self.pool_dir, volume_id);
        let data = OpenOptions::new()
            .write(true)
            .open(&data_path)
            .map_err(|error| AppError::Engine(format!("failed to open volume data: {error}")))?;
        data.set_len(new_size_bytes)
            .and_then(|_| data.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to expand data file: {error}")))?;

        let crc_path = volume_crc_path(&self.pool_dir, volume_id);
        let crc = OpenOptions::new()
            .write(true)
            .open(&crc_path)
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;
        let blocks = new_size_bytes / BLOCK_SIZE_BYTES as u64;
        crc.set_len(blocks * 4)
            .and_then(|_| crc.sync_all())
            .map_err(|error| {
                AppError::Engine(format!("failed to expand checksum file: {error}"))
            })?;

        let volume = &inner.metadata.volumes[volume_id];
        Ok(self.volume_info(volume))
    }

    /// Rolls back an online expansion to the original size. Used by the
    /// coordinator when another replica failed to expand.
    pub fn rollback_expand_volume(
        &self,
        volume_id: &str,
        original_size: u64,
    ) -> Result<EngineVolumeInfo, AppError> {
        validate_path_component(volume_id, "volume")?;
        let _resize = self
            .resize_lock
            .write()
            .map_err(|_| AppError::Engine("resize lock poisoned".into()))?;
        let mut inner = self.lock()?;
        let current_size = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
            .size_bytes;
        if original_size >= current_size {
            let volume = &inner.metadata.volumes[volume_id];
            return Ok(self.volume_info(volume));
        }
        if let Some(lvm) = &self.lvm {
            lvm.resize_volume(&lvm.config().volume_lv(volume_id)?, original_size, true)?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::RollbackExpand {
                tx,
                volume_id: volume_id.to_string(),
                size_bytes: original_size,
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            let volume = &inner.metadata.volumes[volume_id];
            return Ok(self.volume_info(volume));
        }
        let data = OpenOptions::new()
            .write(true)
            .open(volume_data_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open volume data: {error}")))?;
        data.set_len(original_size)
            .and_then(|_| data.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to rollback data file: {error}")))?;
        let crc = OpenOptions::new()
            .write(true)
            .open(volume_crc_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;
        crc.set_len(original_size / BLOCK_SIZE_BYTES as u64 * 4)
            .and_then(|_| crc.sync_all())
            .map_err(|error| {
                AppError::Engine(format!("failed to rollback checksum file: {error}"))
            })?;
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::RollbackExpand {
            tx,
            volume_id: volume_id.to_string(),
            size_bytes: original_size,
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);
        let volume = &inner.metadata.volumes[volume_id];
        Ok(self.volume_info(volume))
    }

    /// Updates the fencing epoch. Returns `false` when `epoch` is older than
    /// the stored epoch, meaning the caller is stale and must not write.
    pub fn set_epoch(&self, volume_id: &str, epoch: u64) -> Result<bool, AppError> {
        validate_path_component(volume_id, "volume")?;
        let mut inner = self.lock()?;
        let current = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
            .epoch;
        if epoch < current {
            return Ok(false);
        }
        if epoch > current {
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::UpdateEpoch {
                tx,
                volume_id: volume_id.to_string(),
                epoch,
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
        }
        Ok(true)
    }

    pub fn write(&self, volume_id: &str, offset: u64, data: &[u8]) -> Result<WriteStats, AppError> {
        validate_path_component(volume_id, "volume")?;
        let _resize = self
            .resize_lock
            .read()
            .map_err(|_| AppError::Engine("resize lock poisoned".into()))?;
        let mut inner = self.lock()?;
        self.write_locked(&mut inner, volume_id, offset, data)
    }

    /// Writes at a specific `(epoch, seq)` after validating the lease and
    /// sequence order. The `WriteCommitted` journal record is appended after
    /// data, CRC and allocation records are durable.
    pub fn write_versioned(
        &self,
        request: &VersionedWrite<'_>,
    ) -> Result<VersionedWriteStats, AppError> {
        validate_path_component(request.volume_id, "volume")?;
        if request.request_id.is_empty() {
            return Err(AppError::InvalidArgument(
                "versioned write requires a request_id".into(),
            ));
        }
        if request.data.is_empty() {
            return Err(AppError::InvalidArgument(
                "versioned write requires data".into(),
            ));
        }
        let _resize = self
            .resize_lock
            .read()
            .map_err(|_| AppError::Engine("resize lock poisoned".into()))?;
        let mut inner = self.lock()?;
        let (current_epoch, lease) = {
            let volume = inner
                .metadata
                .volumes
                .get(request.volume_id)
                .ok_or_else(|| {
                    AppError::NotFound(format!("volume {} not found", request.volume_id))
                })?;
            (
                volume.epoch,
                inner.metadata.leases.get(request.volume_id).cloned(),
            )
        };
        if request.epoch < current_epoch {
            return Err(AppError::FailedPrecondition(format!(
                "stale epoch {} for volume {} (current {current_epoch})",
                request.epoch, request.volume_id
            )));
        }
        if request.epoch > current_epoch {
            return Err(AppError::FailedPrecondition(format!(
                "epoch {} is not installed for volume {} (current {current_epoch})",
                request.epoch, request.volume_id
            )));
        }
        let lease = lease.ok_or_else(|| {
            AppError::FailedPrecondition(format!(
                "volume {} has no lease; writes require a lease holder",
                request.volume_id
            ))
        })?;
        if lease.epoch != request.epoch
            || lease.owner_node != request.owner_node
            || lease.lease_id != request.lease_id
            || lease.fencing_token != request.fencing_token
        {
            return Err(AppError::PermissionDenied(
                "invalid lease identity or fencing token".into(),
            ));
        }

        let sequence = inner
            .metadata
            .sequences
            .get(request.volume_id)
            .cloned()
            .unwrap_or_default();
        let request_crc = crc32(request.data);
        if request.seq == sequence.applied_seq {
            let same_request = sequence.last_request_id == request.request_id
                && sequence.last_write_offset == request.offset
                && sequence.last_write_length == request.data.len() as u32
                && sequence.last_write_crc == request_crc;
            if same_request {
                return Ok(VersionedWriteStats {
                    write: WriteStats {
                        bytes_written: 0,
                        newly_allocated_extents: 0,
                    },
                    applied_seq: sequence.applied_seq,
                });
            }
            return Err(AppError::FailedPrecondition(format!(
                "duplicate sequence {} with a different request identity",
                request.seq
            )));
        }
        if request.seq <= sequence.applied_seq {
            return Err(AppError::InvalidArgument(format!(
                "stale sequence {} for volume {} (applied {})",
                request.seq, request.volume_id, sequence.applied_seq
            )));
        }
        if request.seq != sequence.applied_seq + 1 {
            return Err(AppError::FailedPrecondition(format!(
                "out-of-order sequence {} for volume {} (expected {})",
                request.seq,
                request.volume_id,
                sequence.applied_seq + 1
            )));
        }

        let stats =
            self.write_locked(&mut inner, request.volume_id, request.offset, request.data)?;
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::WriteCommitted {
            tx,
            volume_id: request.volume_id.to_string(),
            epoch: request.epoch,
            seq: request.seq,
            request_id: request.request_id.to_string(),
            offset: request.offset,
            length: request.data.len() as u32,
            crc: request_crc,
        };
        append_record(&mut inner.journal, &record)?;
        if !record.apply(&mut inner.metadata, &self.config) {
            return Err(AppError::Engine(format!(
                "could not apply committed sequence {} for volume {}",
                request.seq, request.volume_id
            )));
        }
        Ok(VersionedWriteStats {
            write: stats,
            applied_seq: request.seq,
        })
    }

    fn write_locked(
        &self,
        inner: &mut PoolInner,
        volume_id: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<WriteStats, AppError> {
        if data.is_empty() {
            return Ok(WriteStats {
                bytes_written: 0,
                newly_allocated_extents: 0,
            });
        }
        if !offset.is_multiple_of(BLOCK_SIZE_BYTES as u64)
            || !data.len().is_multiple_of(BLOCK_SIZE_BYTES)
        {
            return Err(AppError::InvalidArgument(
                "offset and length must be 4096-byte aligned".into(),
            ));
        }
        if let Some(lvm) = &self.lvm {
            let volume = inner
                .metadata
                .volumes
                .get(volume_id)
                .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
            let end = offset
                .checked_add(data.len() as u64)
                .ok_or_else(|| AppError::InvalidArgument("write range overflow".into()))?;
            if end > volume.size_bytes {
                return Err(AppError::InvalidArgument(format!(
                    "write [{offset}, {end}) exceeds volume size {}",
                    volume.size_bytes
                )));
            }
            lvm.write(&lvm.config().volume_lv(volume_id)?, offset, data)?;
            return Ok(WriteStats {
                bytes_written: data.len() as u64,
                newly_allocated_extents: 0,
            });
        }
        let (needed_extents, snapshot_copies, cow_relocations) =
            {
                let volume =
                    inner.metadata.volumes.get(volume_id).ok_or_else(|| {
                        AppError::NotFound(format!("volume {volume_id} not found"))
                    })?;
                let end = offset
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| AppError::InvalidArgument("write range overflow".into()))?;
                if end > volume.size_bytes {
                    return Err(AppError::InvalidArgument(format!(
                        "write [{offset}, {end}) exceeds volume size {}",
                        volume.size_bytes
                    )));
                }
                let first_extent = offset / self.config.extent_size_bytes;
                let last_extent = (end - 1) / self.config.extent_size_bytes;
                let needed: Vec<u64> = (first_extent..=last_extent)
                    .filter(|logical| !volume.extents.contains_key(logical))
                    .collect();
                let mut copies: Vec<(String, u64)> = Vec::new();
                let mut relocations: Vec<(u64, u64)> = Vec::new();
                // Fast path: when the volume has no snapshots, skip all CoW
                // scanning and allocate the same extents as Phase 2.
                if let Some(state) = inner
                    .snapshot_state(volume_id)
                    .filter(|state| !state.ids.is_empty())
                {
                    // Fast path: every allocated extent of the volume is already
                    // safe and this write needs no new extents, so no snapshot
                    // lookup or extent set scan is needed.
                    let all_safe =
                        needed.is_empty() && state.safe_extents.len() == volume.extents.len();
                    if !all_safe {
                        for logical in first_extent..=last_extent {
                            if state.safe_extents.contains(&logical) {
                                continue;
                            }
                            let mut needs_copy = false;
                            for snapshot_id in &state.ids {
                                if let Some(snapshot) = inner.metadata.snapshots.get(snapshot_id)
                                    && !snapshot.copied_extents.contains(&logical)
                                {
                                    copies.push((snapshot_id.clone(), logical));
                                    needs_copy = true;
                                }
                            }
                            if needs_copy
                                && let Some(old_physical) = volume.extents.get(&logical)
                                && state.ids.iter().any(|snapshot_id| {
                                    inner.metadata.snapshots.get(snapshot_id).is_some_and(
                                        |snapshot| {
                                            snapshot.extents.get(&logical) == Some(old_physical)
                                        },
                                    )
                                })
                            {
                                relocations.push((logical, *old_physical));
                            }
                        }
                    }
                }
                (needed, copies, relocations)
            };
        let first_extent = offset / self.config.extent_size_bytes;
        let last_extent = (offset + data.len() as u64 - 1) / self.config.extent_size_bytes;

        // Plan allocation before touching data so ENOSPC is atomic.
        let required_new = needed_extents.len() + cow_relocations.len();
        let free = if required_new == 0 {
            Vec::new()
        } else {
            let free = inner.metadata.free_extents(&self.config);
            if free.len() < required_new {
                return Err(AppError::Engine(format!(
                    "pool out of space: need {required_new} extents, {} free",
                    free.len()
                )));
            }
            free
        };
        let mut free_iter = free.into_iter();
        let relocation_allocations: Vec<(u64, u64)> = cow_relocations
            .iter()
            .map(|(logical, _)| (*logical, free_iter.next().expect("free extents checked")))
            .collect();
        let allocations: Vec<(u64, u64)> = needed_extents
            .iter()
            .map(|logical| (*logical, free_iter.next().expect("free extents checked")))
            .collect();

        // Materialize cloned extents before any write to a clone. Non-clone
        // volumes skip this without cloning their metadata.
        let clone_extents: Vec<u64> = match inner.metadata.volumes.get(volume_id) {
            Some(volume)
                if volume.source_snapshot.is_some()
                    && (first_extent..=last_extent)
                        .any(|logical| !volume.materialized_extents.contains(&logical)) =>
            {
                (first_extent..=last_extent)
                    .filter(|logical| !volume.materialized_extents.contains(logical))
                    .collect()
            }
            _ => Vec::new(),
        };
        for logical in clone_extents {
            self.materialize_clone_extent_locked(inner, volume_id, logical)?;
        }

        // Snapshot copies happen before the volume data is overwritten.
        for (snapshot_id, logical) in &snapshot_copies {
            self.copy_snapshot_extent_locked(inner, snapshot_id, *logical)?;
        }

        // 1. Data and checksums first, fsynced.
        self.write_data_and_crc(volume_id, offset, data)?;

        // 2. Then record CoW reallocation and new allocations in the journal.
        for (logical, physical) in relocation_allocations.iter().chain(allocations.iter()) {
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::AllocateExtent {
                tx,
                volume_id: volume_id.to_string(),
                logical: *logical,
                physical: *physical,
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
        }
        // Every snapshot of this volume has now been copied for these extents,
        // so future writes to them can skip the CoW planning scan.
        if let Some(state) = inner.snapshot_state_mut(volume_id)
            && !state.ids.is_empty()
        {
            state.safe_extents.extend(first_extent..=last_extent);
        }

        Ok(WriteStats {
            bytes_written: data.len() as u64,
            newly_allocated_extents: (relocation_allocations.len() + allocations.len()) as u64,
        })
    }

    /// Installs a lease at `epoch`. A higher epoch fences the old writer and
    /// resets the sequence space. Returns false if the epoch is stale or the
    /// existing lease at the same epoch is different.
    pub fn set_lease(
        &self,
        volume_id: &str,
        epoch: u64,
        owner_node: &str,
        lease_id: &str,
        fencing_token: &str,
    ) -> Result<bool, AppError> {
        validate_path_component(volume_id, "volume")?;
        if owner_node.is_empty() || lease_id.is_empty() || fencing_token.is_empty() {
            return Err(AppError::InvalidArgument(
                "lease owner, id and fencing token are required".into(),
            ));
        }
        let mut inner = self.lock()?;
        let current_epoch = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
            .epoch;
        if epoch < current_epoch {
            return Ok(false);
        }
        if epoch == current_epoch
            && let Some(existing) = inner.metadata.leases.get(volume_id)
            && (existing.lease_id != lease_id
                || existing.owner_node != owner_node
                || existing.fencing_token != fencing_token)
        {
            return Ok(false);
        }
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::SetLease {
            tx,
            volume_id: volume_id.to_string(),
            epoch,
            owner_node: owner_node.to_string(),
            lease_id: lease_id.to_string(),
            fencing_token: fencing_token.to_string(),
        };
        append_record(&mut inner.journal, &record)?;
        Ok(record.apply(&mut inner.metadata, &self.config))
    }

    pub fn lease_state(&self, volume_id: &str) -> Result<Option<LeaseMeta>, AppError> {
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        Ok(inner.metadata.leases.get(volume_id).cloned())
    }

    /// Returns `(epoch, applied_seq)` for status and rebuild decisions.
    pub fn commit_state(&self, volume_id: &str) -> Result<(u64, u64), AppError> {
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        let seq = inner
            .metadata
            .sequences
            .get(volume_id)
            .map(|sequence| sequence.applied_seq)
            .unwrap_or(0);
        Ok((volume.epoch, seq))
    }

    fn write_data_and_crc(
        &self,
        volume_id: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<(), AppError> {
        let data_path = volume_data_path(&self.pool_dir, volume_id);
        let data_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&data_path)
            .map_err(|error| AppError::Engine(format!("failed to open volume data: {error}")))?;
        data_file
            .write_all_at(data, offset)
            .map_err(|error| AppError::Engine(format!("data write failed: {error}")))?;
        data_file
            .sync_data()
            .map_err(|error| AppError::Engine(format!("data fsync failed: {error}")))?;

        let crc_path = volume_crc_path(&self.pool_dir, volume_id);
        let crc_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&crc_path)
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;
        let first_block = offset / BLOCK_SIZE_BYTES as u64;
        let blocks = data.len() / BLOCK_SIZE_BYTES;
        let mut crc_bytes = Vec::with_capacity(blocks * 4);
        for chunk in data.chunks(BLOCK_SIZE_BYTES) {
            crc_bytes.extend_from_slice(&crc32(chunk).to_le_bytes());
        }
        crc_file
            .write_all_at(&crc_bytes, first_block * 4)
            .map_err(|error| AppError::Engine(format!("checksum write failed: {error}")))?;
        crc_file
            .sync_data()
            .map_err(|error| AppError::Engine(format!("checksum fsync failed: {error}")))?;
        Ok(())
    }

    /// Reads data and verifies checksums. Corrupt blocks return an error.
    pub fn read(&self, volume_id: &str, offset: u64, length: usize) -> Result<Vec<u8>, AppError> {
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        self.read_locked(&inner, volume_id, offset, length)
    }

    /// Versioned read that also validates the epoch and, when a lease exists,
    /// the owner lease identity and fencing token.
    pub fn read_versioned(
        &self,
        request: &VersionedRead<'_>,
    ) -> Result<VersionedReadResult, AppError> {
        let VersionedRead {
            volume_id,
            epoch,
            min_seq: _,
            owner_node,
            lease_id,
            fencing_token,
            offset,
            length,
        } = *request;
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        let (current_epoch, lease, applied_seq) = {
            let volume = inner
                .metadata
                .volumes
                .get(volume_id)
                .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
            (
                volume.epoch,
                inner.metadata.leases.get(volume_id).cloned(),
                inner
                    .metadata
                    .sequences
                    .get(volume_id)
                    .map(|sequence| sequence.applied_seq)
                    .unwrap_or(0),
            )
        };
        if epoch < current_epoch {
            return Err(AppError::FailedPrecondition(format!(
                "stale read epoch {epoch} for volume {volume_id} (current {current_epoch})"
            )));
        }
        if epoch > current_epoch {
            return Err(AppError::FailedPrecondition(format!(
                "read epoch {epoch} is not installed for volume {volume_id} (current {current_epoch})"
            )));
        }
        if let Some(lease) = lease
            && (lease.owner_node != owner_node
                || lease.lease_id != lease_id
                || lease.fencing_token != fencing_token)
        {
            return Err(AppError::PermissionDenied(
                "invalid lease identity or fencing token for read".into(),
            ));
        }
        let data = self.read_locked(&inner, volume_id, offset, length)?;
        Ok(VersionedReadResult {
            data,
            applied_seq,
            epoch,
        })
    }

    fn read_locked(
        &self,
        inner: &PoolInner,
        volume_id: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, AppError> {
        if length == 0 {
            return Ok(Vec::new());
        }
        if !offset.is_multiple_of(BLOCK_SIZE_BYTES as u64)
            || !length.is_multiple_of(BLOCK_SIZE_BYTES)
        {
            return Err(AppError::InvalidArgument(
                "offset and length must be 4096-byte aligned".into(),
            ));
        }
        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        let end = offset
            .checked_add(length as u64)
            .ok_or_else(|| AppError::InvalidArgument("read range overflow".into()))?;
        if end > volume.size_bytes {
            return Err(AppError::InvalidArgument(format!(
                "read [{offset}, {end}) exceeds volume size {}",
                volume.size_bytes
            )));
        }
        if let Some(lvm) = &self.lvm {
            return lvm.read(&lvm.config().volume_lv(volume_id)?, offset, length);
        }
        if let Some(snapshot_id) = &volume.source_snapshot
            && inner.metadata.snapshots.contains_key(snapshot_id)
        {
            let first_extent = offset / self.config.extent_size_bytes;
            let last_extent = (end - 1) / self.config.extent_size_bytes;
            let unmaterialized = (first_extent..=last_extent)
                .any(|logical| !volume.materialized_extents.contains(&logical));
            if unmaterialized {
                return self.read_volume_effective_range_locked(inner, volume_id, offset, length);
            }
        }

        let mut buffer = vec![0u8; length];
        let data_file = File::open(volume_data_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open volume data: {error}")))?;
        data_file
            .read_exact_at(&mut buffer, offset)
            .map_err(|error| AppError::Engine(format!("data read failed: {error}")))?;

        let crc_file = File::open(volume_crc_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;
        let first_block = offset / BLOCK_SIZE_BYTES as u64;
        let blocks = length / BLOCK_SIZE_BYTES;
        let mut crc_bytes = vec![0u8; blocks * 4];
        crc_file
            .read_exact_at(&mut crc_bytes, first_block * 4)
            .map_err(|error| AppError::Engine(format!("checksum read failed: {error}")))?;

        for (index, chunk) in buffer.chunks(BLOCK_SIZE_BYTES).enumerate() {
            let stored = u32::from_le_bytes(
                crc_bytes[index * 4..index * 4 + 4]
                    .try_into()
                    .unwrap_or([0; 4]),
            );
            if stored == 0 {
                // Unwritten block: must read as zeros.
                if chunk.iter().any(|byte| *byte != 0) {
                    return Err(AppError::Engine(format!(
                        "integrity error: unwritten block at offset {} is not zero",
                        offset + (index * BLOCK_SIZE_BYTES) as u64
                    )));
                }
                continue;
            }
            let actual = crc32(chunk);
            if actual != stored {
                return Err(AppError::Engine(format!(
                    "checksum mismatch at offset {} (expected {stored:08x}, got {actual:08x})",
                    offset + (index * BLOCK_SIZE_BYTES) as u64
                )));
            }
        }
        Ok(buffer)
    }

    // -----------------------------------------------------------------------
    // Snapshots and clones (copy-on-write)
    // -----------------------------------------------------------------------

    fn snapshot_info(&self, snapshot: &SnapshotMeta) -> EngineSnapshotInfo {
        EngineSnapshotInfo {
            snapshot_id: snapshot.snapshot_id.clone(),
            volume_id: snapshot.volume_id.clone(),
            created_at_ms: snapshot.created_at_ms,
            size_bytes: snapshot.size_bytes,
            committed_seq: snapshot.committed_seq,
            committed: snapshot.committed,
            copied_extents: snapshot.copied_extents.len(),
        }
    }

    pub fn get_snapshot(&self, snapshot_id: &str) -> Result<Option<EngineSnapshotInfo>, AppError> {
        validate_path_component(snapshot_id, "snapshot")?;
        let inner = self.lock()?;
        Ok(inner
            .metadata
            .snapshots
            .get(snapshot_id)
            .map(|snapshot| self.snapshot_info(snapshot)))
    }

    pub fn list_snapshots(&self) -> Result<Vec<EngineSnapshotInfo>, AppError> {
        let inner = self.lock()?;
        Ok(inner
            .metadata
            .snapshots
            .values()
            .map(|snapshot| self.snapshot_info(snapshot))
            .collect())
    }

    /// Creates an immediately committed snapshot (metadata-only CoW).
    pub fn create_snapshot(
        &self,
        snapshot_id: &str,
        volume_id: &str,
        committed_seq: u64,
    ) -> Result<EngineSnapshotInfo, AppError> {
        self.create_snapshot_internal(snapshot_id, volume_id, committed_seq, true)
    }

    /// Phase 1 of the replicate snapshot protocol: records the snapshot so it
    /// can be committed or aborted. It is not readable until committed.
    pub fn prepare_snapshot(
        &self,
        snapshot_id: &str,
        volume_id: &str,
        committed_seq: u64,
    ) -> Result<EngineSnapshotInfo, AppError> {
        self.create_snapshot_internal(snapshot_id, volume_id, committed_seq, false)
    }

    fn create_snapshot_internal(
        &self,
        snapshot_id: &str,
        volume_id: &str,
        committed_seq: u64,
        committed: bool,
    ) -> Result<EngineSnapshotInfo, AppError> {
        validate_path_component(snapshot_id, "snapshot")?;
        validate_path_component(volume_id, "volume")?;
        let mut inner = self.lock()?;
        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
            .clone();
        if let Some(existing) = inner.metadata.snapshots.get(snapshot_id).cloned() {
            if existing.volume_id == volume_id
                && existing.size_bytes == volume.size_bytes
                && existing.committed_seq == committed_seq
            {
                if committed && !existing.committed {
                    let tx = inner.metadata.applied_tx + 1;
                    let record = JournalRecord::CommitSnapshot {
                        tx,
                        snapshot_id: snapshot_id.to_string(),
                    };
                    append_record(&mut inner.journal, &record)?;
                    record.apply(&mut inner.metadata, &self.config);
                }
                let updated = &inner.metadata.snapshots[snapshot_id];
                return Ok(self.snapshot_info(updated));
            }
            return Err(AppError::AlreadyExists(format!(
                "snapshot {snapshot_id} already exists for volume {}",
                existing.volume_id
            )));
        }
        if let Some(lvm) = &self.lvm {
            lvm.create_snapshot(
                &lvm.config().snapshot_lv(snapshot_id)?,
                &lvm.config().volume_lv(volume_id)?,
            )?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::CreateSnapshot {
                tx,
                snapshot_id: snapshot_id.to_string(),
                volume_id: volume_id.to_string(),
                size_bytes: volume.size_bytes,
                committed_seq,
                epoch: volume.epoch,
                created_at_ms: crate::core::health::now_ms(),
                committed,
                extents: Vec::new(),
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            let snapshot = &inner.metadata.snapshots[snapshot_id];
            return Ok(self.snapshot_info(snapshot));
        }
        fs::create_dir_all(self.pool_dir.join("snapshots")).map_err(|error| {
            AppError::Engine(format!("failed to create snapshots directory: {error}"))
        })?;
        let data_path = snapshot_data_path(&self.pool_dir, snapshot_id);
        let crc_path = snapshot_crc_path(&self.pool_dir, snapshot_id);
        let data = File::create(&data_path).map_err(|error| {
            AppError::Engine(format!("failed to create snapshot data: {error}"))
        })?;
        data.set_len(volume.size_bytes)
            .and_then(|_| data.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to size snapshot data: {error}")))?;
        let crc = File::create(&crc_path)
            .map_err(|error| AppError::Engine(format!("failed to create snapshot crc: {error}")))?;
        crc.set_len(volume.size_bytes / BLOCK_SIZE_BYTES as u64 * 4)
            .and_then(|_| crc.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to size snapshot crc: {error}")))?;
        sync_dir(&self.pool_dir.join("snapshots"))?;
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::CreateSnapshot {
            tx,
            snapshot_id: snapshot_id.to_string(),
            volume_id: volume_id.to_string(),
            size_bytes: volume.size_bytes,
            committed_seq,
            epoch: volume.epoch,
            created_at_ms: crate::core::health::now_ms(),
            committed,
            extents: volume.extents.iter().map(|(k, v)| (*k, *v)).collect(),
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);
        if inner.snapshot_state(volume_id).is_none() {
            inner
                .snapshot_states
                .push((volume_id.to_string(), VolumeSnapshotState::default()));
        }
        let state = inner.snapshot_state_mut(volume_id).expect("state exists");
        if !state.ids.iter().any(|id| id == snapshot_id) {
            state.ids.push(snapshot_id.to_string());
        }
        state.safe_extents.clear();
        let snapshot = &inner.metadata.snapshots[snapshot_id];
        Ok(self.snapshot_info(snapshot))
    }

    pub fn commit_snapshot(&self, snapshot_id: &str) -> Result<EngineSnapshotInfo, AppError> {
        validate_path_component(snapshot_id, "snapshot")?;
        let mut inner = self.lock()?;
        let exists = inner.metadata.snapshots.get(snapshot_id);
        let Some(snapshot) = exists else {
            return Err(AppError::NotFound(format!(
                "snapshot {snapshot_id} not found"
            )));
        };
        if !snapshot.committed {
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::CommitSnapshot {
                tx,
                snapshot_id: snapshot_id.to_string(),
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
        }
        let snapshot = &inner.metadata.snapshots[snapshot_id];
        Ok(self.snapshot_info(snapshot))
    }

    /// Deletes a snapshot after making its clones self-contained.
    pub fn delete_snapshot(&self, snapshot_id: &str) -> Result<bool, AppError> {
        validate_path_component(snapshot_id, "snapshot")?;
        let mut inner = self.lock()?;
        let Some(snapshot) = inner.metadata.snapshots.get(snapshot_id).cloned() else {
            let _ = fs::remove_file(snapshot_data_path(&self.pool_dir, snapshot_id));
            let _ = fs::remove_file(snapshot_crc_path(&self.pool_dir, snapshot_id));
            return Ok(false);
        };
        if let Some(lvm) = &self.lvm {
            lvm.delete_snapshot(&lvm.config().snapshot_lv(snapshot_id)?)?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::DeleteSnapshot {
                tx,
                snapshot_id: snapshot_id.to_string(),
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            return Ok(true);
        }
        let clone_ids: Vec<String> = inner
            .metadata
            .volumes
            .values()
            .filter(|volume| volume.source_snapshot.as_deref() == Some(snapshot_id))
            .map(|volume| volume.volume_id.clone())
            .collect();
        for clone_id in clone_ids {
            let mut logicals: Vec<u64> = inner
                .metadata
                .snapshots
                .get(snapshot_id)
                .map(|snapshot| snapshot.extents.keys().copied().collect())
                .unwrap_or_default();
            logicals.sort_unstable();
            logicals.dedup();
            for logical in logicals {
                let materialized = inner
                    .metadata
                    .volumes
                    .get(&clone_id)
                    .is_some_and(|volume| volume.materialized_extents.contains(&logical));
                if !materialized {
                    self.materialize_clone_extent_locked(&mut inner, &clone_id, logical)?;
                }
            }
        }
        let _ = snapshot;
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::DeleteSnapshot {
            tx,
            snapshot_id: snapshot_id.to_string(),
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);
        if let Some(state) = inner.snapshot_state_mut(&snapshot.volume_id) {
            state.ids.retain(|id| id != snapshot_id);
            state.safe_extents.clear();
        }
        if inner
            .snapshot_state(&snapshot.volume_id)
            .is_some_and(|state| state.ids.is_empty())
        {
            inner
                .snapshot_states
                .retain(|(id, _)| id != &snapshot.volume_id);
        }
        let _ = fs::remove_file(snapshot_data_path(&self.pool_dir, snapshot_id));
        let _ = fs::remove_file(snapshot_crc_path(&self.pool_dir, snapshot_id));
        Ok(true)
    }

    /// Creates a writable clone that initially shares all extents with a
    /// committed snapshot. Reads and writes materialize extents lazily.
    pub fn create_clone(
        &self,
        volume_id: &str,
        snapshot_id: &str,
        epoch: u64,
    ) -> Result<EngineVolumeInfo, AppError> {
        validate_path_component(volume_id, "volume")?;
        validate_path_component(snapshot_id, "snapshot")?;
        let mut inner = self.lock()?;
        let snapshot = inner
            .metadata
            .snapshots
            .get(snapshot_id)
            .cloned()
            .ok_or_else(|| AppError::NotFound(format!("snapshot {snapshot_id} not found")))?;
        if !snapshot.committed {
            return Err(AppError::FailedPrecondition(format!(
                "snapshot {snapshot_id} is not committed"
            )));
        }
        if let Some(existing) = inner.metadata.volumes.get(volume_id) {
            if existing.size_bytes == snapshot.size_bytes
                && existing.source_snapshot.as_deref() == Some(snapshot_id)
            {
                return Ok(self.volume_info(existing));
            }
            return Err(AppError::AlreadyExists(format!(
                "volume {volume_id} already exists"
            )));
        }
        if let Some(lvm) = &self.lvm {
            lvm.create_clone(
                &lvm.config().volume_lv(volume_id)?,
                &lvm.config().snapshot_lv(snapshot_id)?,
            )?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::CreateClone {
                tx,
                volume_id: volume_id.to_string(),
                source_snapshot: snapshot_id.to_string(),
                size_bytes: snapshot.size_bytes,
                epoch,
                created_at_ms: crate::core::health::now_ms(),
                extents: Vec::new(),
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
            let volume = &inner.metadata.volumes[volume_id];
            return Ok(self.volume_info(volume));
        }
        let data_path = volume_data_path(&self.pool_dir, volume_id);
        let crc_path = volume_crc_path(&self.pool_dir, volume_id);
        let data = File::create(&data_path)
            .map_err(|error| AppError::Engine(format!("failed to create clone data: {error}")))?;
        data.set_len(snapshot.size_bytes)
            .and_then(|_| data.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to size clone data: {error}")))?;
        let crc = File::create(&crc_path)
            .map_err(|error| AppError::Engine(format!("failed to create clone crc: {error}")))?;
        crc.set_len(snapshot.size_bytes / BLOCK_SIZE_BYTES as u64 * 4)
            .and_then(|_| crc.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to size clone crc: {error}")))?;
        sync_dir(&self.pool_dir.join("volumes"))?;
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::CreateClone {
            tx,
            volume_id: volume_id.to_string(),
            source_snapshot: snapshot_id.to_string(),
            size_bytes: snapshot.size_bytes,
            epoch,
            created_at_ms: crate::core::health::now_ms(),
            extents: snapshot.extents.iter().map(|(k, v)| (*k, *v)).collect(),
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);
        let volume = &inner.metadata.volumes[volume_id];
        Ok(self.volume_info(volume))
    }

    /// Reads from a committed snapshot at its point-in-time state.
    pub fn read_from_snapshot(
        &self,
        snapshot_id: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, AppError> {
        validate_path_component(snapshot_id, "snapshot")?;
        if length == 0 {
            return Ok(Vec::new());
        }
        if !offset.is_multiple_of(BLOCK_SIZE_BYTES as u64)
            || !length.is_multiple_of(BLOCK_SIZE_BYTES)
        {
            return Err(AppError::InvalidArgument(
                "offset and length must be 4096-byte aligned".into(),
            ));
        }
        let inner = self.lock()?;
        let snapshot = inner
            .metadata
            .snapshots
            .get(snapshot_id)
            .ok_or_else(|| AppError::NotFound(format!("snapshot {snapshot_id} not found")))?;
        if !snapshot.committed {
            return Err(AppError::FailedPrecondition(format!(
                "snapshot {snapshot_id} is not committed"
            )));
        }
        let end = offset
            .checked_add(length as u64)
            .ok_or_else(|| AppError::InvalidArgument("read range overflow".into()))?;
        if end > snapshot.size_bytes {
            return Err(AppError::InvalidArgument(format!(
                "snapshot read [{offset}, {end}) exceeds size {}",
                snapshot.size_bytes
            )));
        }
        if let Some(lvm) = &self.lvm {
            return lvm.read(&lvm.config().snapshot_lv(snapshot_id)?, offset, length);
        }
        self.read_snapshot_effective_range_locked(&inner, snapshot_id, offset, length)
    }

    fn read_file_block(
        data_path: &Path,
        crc_path: &Path,
        offset: u64,
    ) -> Result<Vec<u8>, AppError> {
        let data = File::open(data_path)
            .map_err(|error| AppError::Engine(format!("failed to open data file: {error}")))?;
        let crc = File::open(crc_path)
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;
        let mut buffer = vec![0u8; BLOCK_SIZE_BYTES];
        data.read_exact_at(&mut buffer, offset)
            .map_err(|error| AppError::Engine(format!("data read failed: {error}")))?;
        let block = offset / BLOCK_SIZE_BYTES as u64;
        let mut crc_bytes = [0u8; 4];
        crc.read_exact_at(&mut crc_bytes, block * 4)
            .map_err(|error| AppError::Engine(format!("checksum read failed: {error}")))?;
        let stored = u32::from_le_bytes(crc_bytes);
        if stored == 0 {
            if buffer.iter().any(|byte| *byte != 0) {
                return Err(AppError::Engine(format!(
                    "integrity error: unwritten block at offset {offset} is not zero"
                )));
            }
            return Ok(buffer);
        }
        let actual = crc32(&buffer);
        if actual != stored {
            return Err(AppError::Engine(format!(
                "checksum mismatch at offset {offset} (expected {stored:08x}, got {actual:08x})"
            )));
        }
        Ok(buffer)
    }

    fn read_snapshot_effective_block_locked(
        &self,
        inner: &PoolInner,
        snapshot_id: &str,
        offset: u64,
    ) -> Result<Vec<u8>, AppError> {
        let snapshot = inner
            .metadata
            .snapshots
            .get(snapshot_id)
            .ok_or_else(|| AppError::NotFound(format!("snapshot {snapshot_id} not found")))?;
        let logical = offset / self.config.extent_size_bytes;
        if snapshot.copied_extents.contains(&logical) {
            return Self::read_file_block(
                &snapshot_data_path(&self.pool_dir, snapshot_id),
                &snapshot_crc_path(&self.pool_dir, snapshot_id),
                offset,
            );
        }
        let source_volume = snapshot.volume_id.clone();
        if !inner.metadata.volumes.contains_key(&source_volume) {
            return Err(AppError::Engine(format!(
                "snapshot {snapshot_id} source volume {source_volume} is missing"
            )));
        }
        self.read_volume_effective_block_locked(inner, &source_volume, offset)
    }

    fn read_volume_effective_block_locked(
        &self,
        inner: &PoolInner,
        volume_id: &str,
        offset: u64,
    ) -> Result<Vec<u8>, AppError> {
        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        let logical = offset / self.config.extent_size_bytes;
        if let Some(snapshot_id) = &volume.source_snapshot
            && inner.metadata.snapshots.contains_key(snapshot_id)
            && !volume.materialized_extents.contains(&logical)
        {
            return self.read_snapshot_effective_block_locked(inner, snapshot_id, offset);
        }
        Self::read_file_block(
            &volume_data_path(&self.pool_dir, volume_id),
            &volume_crc_path(&self.pool_dir, volume_id),
            offset,
        )
    }

    fn read_snapshot_effective_range_locked(
        &self,
        inner: &PoolInner,
        snapshot_id: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, AppError> {
        let mut buffer = vec![0u8; length];
        for (index, chunk) in buffer.chunks_mut(BLOCK_SIZE_BYTES).enumerate() {
            let block_offset = offset + (index * BLOCK_SIZE_BYTES) as u64;
            let block =
                self.read_snapshot_effective_block_locked(inner, snapshot_id, block_offset)?;
            chunk.copy_from_slice(&block);
        }
        Ok(buffer)
    }

    fn read_volume_effective_range_locked(
        &self,
        inner: &PoolInner,
        volume_id: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, AppError> {
        let mut buffer = vec![0u8; length];
        for (index, chunk) in buffer.chunks_mut(BLOCK_SIZE_BYTES).enumerate() {
            let block_offset = offset + (index * BLOCK_SIZE_BYTES) as u64;
            let block = self.read_volume_effective_block_locked(inner, volume_id, block_offset)?;
            chunk.copy_from_slice(&block);
        }
        Ok(buffer)
    }

    fn write_extent_to_files(
        data_path: &Path,
        crc_path: &Path,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), AppError> {
        let data = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(data_path)
            .map_err(|error| AppError::Engine(format!("failed to open data file: {error}")))?;
        data.write_all_at(bytes, offset)
            .and_then(|_| data.sync_data())
            .map_err(|error| AppError::Engine(format!("data copy failed: {error}")))?;
        let crc = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(crc_path)
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;
        let first_block = offset / BLOCK_SIZE_BYTES as u64;
        let mut crc_bytes = Vec::with_capacity(bytes.len() / BLOCK_SIZE_BYTES * 4);
        for chunk in bytes.chunks(BLOCK_SIZE_BYTES) {
            crc_bytes.extend_from_slice(&crc32(chunk).to_le_bytes());
        }
        crc.write_all_at(&crc_bytes, first_block * 4)
            .and_then(|_| crc.sync_data())
            .map_err(|error| AppError::Engine(format!("checksum copy failed: {error}")))?;
        Ok(())
    }

    fn copy_snapshot_extent_locked(
        &self,
        inner: &mut PoolInner,
        snapshot_id: &str,
        logical: u64,
    ) -> Result<(), AppError> {
        let Some(snapshot) = inner.metadata.snapshots.get(snapshot_id).cloned() else {
            return Ok(());
        };
        if snapshot.copied_extents.contains(&logical) {
            return Ok(());
        }
        let extent = self.config.extent_size_bytes;
        let start = logical * extent;
        if start >= snapshot.size_bytes {
            return Ok(());
        }
        let length = ((snapshot.size_bytes - start).min(extent)) as usize;
        let bytes =
            self.read_volume_effective_range_locked(inner, &snapshot.volume_id, start, length)?;
        Self::write_extent_to_files(
            &snapshot_data_path(&self.pool_dir, snapshot_id),
            &snapshot_crc_path(&self.pool_dir, snapshot_id),
            start,
            &bytes,
        )?;
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::CopySnapshotExtent {
            tx,
            snapshot_id: snapshot_id.to_string(),
            logical,
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);
        Ok(())
    }

    fn materialize_clone_extent_locked(
        &self,
        inner: &mut PoolInner,
        volume_id: &str,
        logical: u64,
    ) -> Result<(), AppError> {
        let Some(volume) = inner.metadata.volumes.get(volume_id).cloned() else {
            return Ok(());
        };
        if volume.materialized_extents.contains(&logical) {
            return Ok(());
        }
        let extent = self.config.extent_size_bytes;
        let start = logical * extent;
        if start >= volume.size_bytes {
            return Ok(());
        }
        let length = ((volume.size_bytes - start).min(extent)) as usize;
        if let Some(snapshot_id) = &volume.source_snapshot
            && inner.metadata.snapshots.contains_key(snapshot_id)
        {
            let bytes =
                self.read_snapshot_effective_range_locked(inner, snapshot_id, start, length)?;
            Self::write_extent_to_files(
                &volume_data_path(&self.pool_dir, volume_id),
                &volume_crc_path(&self.pool_dir, volume_id),
                start,
                &bytes,
            )?;
        }
        let tx = inner.metadata.applied_tx + 1;
        let record = JournalRecord::MaterializeCloneExtent {
            tx,
            volume_id: volume_id.to_string(),
            logical,
        };
        append_record(&mut inner.journal, &record)?;
        record.apply(&mut inner.metadata, &self.config);
        Ok(())
    }

    /// Makes every extent of a snapshot self-contained in the snapshot files.
    fn materialize_snapshot_locked(
        &self,
        inner: &mut PoolInner,
        snapshot_id: &str,
    ) -> Result<(), AppError> {
        let Some(snapshot) = inner.metadata.snapshots.get(snapshot_id).cloned() else {
            return Ok(());
        };
        let extent = self.config.extent_size_bytes;
        let extent_count = snapshot.size_bytes.div_ceil(extent);
        for logical in 0..extent_count {
            if snapshot.copied_extents.contains(&logical) {
                continue;
            }
            let start = logical * extent;
            let length = ((snapshot.size_bytes - start).min(extent)) as usize;
            let bytes =
                self.read_volume_effective_range_locked(inner, &snapshot.volume_id, start, length)?;
            Self::write_extent_to_files(
                &snapshot_data_path(&self.pool_dir, snapshot_id),
                &snapshot_crc_path(&self.pool_dir, snapshot_id),
                start,
                &bytes,
            )?;
            let tx = inner.metadata.applied_tx + 1;
            let record = JournalRecord::CopySnapshotExtent {
                tx,
                snapshot_id: snapshot_id.to_string(),
                logical,
            };
            append_record(&mut inner.journal, &record)?;
            record.apply(&mut inner.metadata, &self.config);
        }
        Ok(())
    }

    /// Compares stored reference counts with the counts derived from volume
    /// and snapshot extent maps. Reports anomalies without mutating metadata.
    pub fn scrub_refcounts(&self) -> Result<RefcountScrubReport, AppError> {
        if self.lvm.is_some() {
            // The LVM thin pool owns block reference counts.
            return Ok(RefcountScrubReport::default());
        }
        let inner = self.lock()?;
        let mut expected: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
        for volume in inner.metadata.volumes.values() {
            for physical in volume.extents.values() {
                *expected.entry(*physical).or_insert(0) += 1;
            }
        }
        for snapshot in inner.metadata.snapshots.values() {
            for physical in snapshot.extents.values() {
                *expected.entry(*physical).or_insert(0) += 1;
            }
        }
        let mut report = RefcountScrubReport::default();
        let mut keys: std::collections::BTreeSet<u64> = expected.keys().copied().collect();
        keys.extend(inner.metadata.refcounts.keys().copied());
        report.checked_extents = keys.len() as u64;
        report.stored_total = inner.metadata.refcounts.values().sum();
        report.expected_total = expected.values().sum();
        for key in keys {
            let stored = inner.metadata.refcounts.get(&key).copied().unwrap_or(0);
            let want = expected.get(&key).copied().unwrap_or(0);
            if stored != want {
                report.mismatched_extents += 1;
                if want > 0 && stored < want {
                    report.missing_refcounts.push(key);
                }
                if want == 0 && stored > 0 {
                    report.unreferenced_nonzero.push(key);
                }
            }
        }
        Ok(report)
    }

    /// Test hook: overwrites one stored reference count without touching
    /// volume or snapshot extent maps. Used to test scrub detection.
    pub fn debug_set_extent_refcount(&self, physical: u64, count: u64) -> Result<(), AppError> {
        let mut inner = self.lock()?;
        if count == 0 {
            inner.metadata.refcounts.remove(&physical);
        } else {
            inner.metadata.refcounts.insert(physical, count);
        }
        Ok(())
    }

    /// Reads all blocks and reports checksum mismatches without failing.
    pub fn scrub(&self, volume_id: &str) -> Result<ScrubReport, AppError> {
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        if self.lvm.is_some() {
            return Ok(ScrubReport::default());
        }
        let blocks = volume.size_bytes / BLOCK_SIZE_BYTES as u64;
        let data = File::open(volume_data_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open volume data: {error}")))?;
        let crc_file = File::open(volume_crc_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open checksum file: {error}")))?;

        let mut report = ScrubReport::default();
        let mut buffer = vec![0u8; BLOCK_SIZE_BYTES];
        let mut crc_bytes = [0u8; 4];
        for block in 0..blocks {
            crc_file
                .read_exact_at(&mut crc_bytes, block * 4)
                .map_err(|error| AppError::Engine(format!("checksum read failed: {error}")))?;
            let stored = u32::from_le_bytes(crc_bytes);
            if stored == 0 {
                continue;
            }
            data.read_exact_at(&mut buffer, block * BLOCK_SIZE_BYTES as u64)
                .map_err(|error| AppError::Engine(format!("data read failed: {error}")))?;
            report.checked_blocks += 1;
            if crc32(&buffer) != stored {
                report.mismatched_blocks += 1;
                if report.first_bad_offset.is_none() {
                    report.first_bad_offset = Some(block * BLOCK_SIZE_BYTES as u64);
                }
            }
        }
        Ok(report)
    }

    /// Content checksum over all allocated extents, used to compare replicas.
    pub fn content_checksum(&self, volume_id: &str) -> Result<u32, AppError> {
        validate_path_component(volume_id, "volume")?;
        let inner = self.lock()?;
        let volume = inner
            .metadata
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        if let Some(lvm) = &self.lvm {
            let name = lvm.config().volume_lv(volume_id)?;
            let mut hasher = crc32fast::Hasher::new();
            let chunk = 64 * 1024u64;
            let mut offset = 0u64;
            while offset < volume.size_bytes {
                let length = ((volume.size_bytes - offset).min(chunk)) as usize;
                let data = lvm.read(&name, offset, length)?;
                hasher.update(&data);
                offset += length as u64;
            }
            return Ok(hasher.finalize());
        }
        let data = File::open(volume_data_path(&self.pool_dir, volume_id))
            .map_err(|error| AppError::Engine(format!("failed to open volume data: {error}")))?;
        let mut hasher = crc32fast::Hasher::new();
        let chunk = 64 * 1024usize;
        let mut buffer = vec![0u8; chunk];
        let mut offset = 0u64;
        while offset < volume.size_bytes {
            let length = ((volume.size_bytes - offset) as usize).min(chunk);
            data.read_exact_at(&mut buffer[..length], offset)
                .map_err(|error| AppError::Engine(format!("data read failed: {error}")))?;
            hasher.update(&buffer[..length]);
            offset += length as u64;
        }
        Ok(hasher.finalize())
    }

    /// Compacts the journal into a fresh snapshot.
    pub fn compact(&self) -> Result<(), AppError> {
        let inner = self.lock()?;
        compact(&self.pool_dir, &inner.metadata)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, PoolInner>, AppError> {
        self.inner
            .lock()
            .map_err(|_| AppError::Engine("pool state lock poisoned".into()))
    }
}

pub fn volume_data_path(pool_dir: &Path, volume_id: &str) -> PathBuf {
    pool_dir.join("volumes").join(format!("{volume_id}.img"))
}

pub fn volume_crc_path(pool_dir: &Path, volume_id: &str) -> PathBuf {
    pool_dir.join("volumes").join(format!("{volume_id}.crc"))
}

pub fn snapshot_data_path(pool_dir: &Path, snapshot_id: &str) -> PathBuf {
    pool_dir
        .join("snapshots")
        .join(format!("{snapshot_id}.img"))
}

pub fn snapshot_crc_path(pool_dir: &Path, snapshot_id: &str) -> PathBuf {
    pool_dir
        .join("snapshots")
        .join(format!("{snapshot_id}.crc"))
}

/// Ensures a pool directory exists, creating a pool if `create` is set.
pub fn open_or_create(
    pool_dir: impl AsRef<Path>,
    options: PoolOptions,
) -> Result<PoolEngine, AppError> {
    let pool_dir = pool_dir.as_ref();
    if config_path(pool_dir).exists() {
        PoolEngine::open(pool_dir)
    } else {
        PoolEngine::create(pool_dir, options)
    }
}

/// Flushes any buffered data by compacting metadata. Used during shutdown.
pub fn flush_engine(engine: &PoolEngine) -> Result<(), AppError> {
    engine.compact()
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXTENT: u64 = 4096 * 4; // 16 KiB extents in tests

    fn engine_in(dir: &Path) -> PoolEngine {
        PoolEngine::create(
            dir,
            PoolOptions {
                pool_id: "pool-1".into(),
                node_name: "node-a".into(),
                capacity_bytes: EXTENT * 16,
                extent_size_bytes: EXTENT,
            },
        )
        .unwrap()
    }

    fn pattern(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| seed.wrapping_add((i % 251) as u8))
            .collect()
    }

    #[test]
    fn create_write_read_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        let info = engine.create_volume("vol-1", 32 * 1024, 1).unwrap();
        assert_eq!(info.size_bytes, 32 * 1024);

        let data = pattern(7, 8192);
        let stats = engine.write("vol-1", 4096, &data).unwrap();
        assert_eq!(stats.bytes_written, 8192);
        // 4096..12288 spans two extents (0..16384 -> extent 0 only!)
        assert_eq!(stats.newly_allocated_extents, 1);

        let read = engine.read("vol-1", 4096, 8192).unwrap();
        assert_eq!(read, data);

        // Unwritten block reads as zeros.
        let zeros = engine.read("vol-1", 0, 4096).unwrap();
        assert!(zeros.iter().all(|byte| *byte == 0));

        let stats = engine.stats().unwrap();
        assert_eq!(stats.used_extents, 1);
        assert_eq!(stats.used_bytes, EXTENT);
        assert_eq!(stats.volume_count, 1);
    }

    #[test]
    fn rejects_unaligned_and_out_of_bounds_io() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", 8192, 1).unwrap();

        assert!(engine.write("vol-1", 1, &[0u8; 4096]).is_err());
        assert!(engine.write("vol-1", 0, &[0u8; 100]).is_err());
        assert!(engine.write("vol-1", 8192, &[0u8; 4096]).is_err());
        assert!(engine.read("vol-1", 8192, 4096).is_err());
        assert!(engine.read("vol-1", 0, 100).is_err());
        assert!(engine.write("missing", 0, &[0u8; 4096]).is_err());
    }

    #[test]
    fn rejects_invalid_volume_paths() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        assert!(engine.create_volume("../evil", 4096, 1).is_err());
        assert!(engine.write("../evil", 0, &[0u8; 4096]).is_err());
        assert!(engine.delete_volume("a/b").is_err());
    }

    #[test]
    fn create_volume_is_idempotent_for_same_size() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        let a = engine.create_volume("vol-1", 8192, 1).unwrap();
        let b = engine.create_volume("vol-1", 8192, 1).unwrap();
        assert_eq!(a, b);
        assert!(engine.create_volume("vol-1", 16384, 1).is_err());
    }

    #[test]
    fn rejects_volume_larger_than_pool() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        assert!(engine.create_volume("vol-big", EXTENT * 17, 1).is_err());
    }

    #[test]
    fn capacity_exhaustion_fails_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        // Pool has 16 extents.
        engine.create_volume("vol-1", EXTENT * 16, 1).unwrap();
        // Fill every extent.
        let data = pattern(1, EXTENT as usize);
        for i in 0..16 {
            engine.write("vol-1", i * EXTENT, &data).unwrap();
        }
        assert_eq!(engine.stats().unwrap().used_extents, 16);
        // Writing an already allocated extent still succeeds.
        engine.write("vol-1", EXTENT * 15, &data).unwrap();

        // A second volume cannot allocate any extent.
        engine.create_volume("vol-2", EXTENT, 1).unwrap();
        let error = engine.write("vol-2", 0, &data).unwrap_err();
        assert!(error.to_string().contains("out of space"));
        assert_eq!(engine.stats().unwrap().used_extents, 16);
    }

    #[test]
    fn partial_failure_does_not_leak_extents() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", EXTENT * 8, 1).unwrap();
        let data = pattern(3, EXTENT as usize);
        // Use 15 of 16 extents.
        for i in 0..7 {
            engine.write("vol-1", i * EXTENT, &data).unwrap();
        }
        engine.create_volume("vol-2", EXTENT * 8, 1).unwrap();
        for i in 0..8 {
            engine.write("vol-2", i * EXTENT, &data).unwrap();
        }
        assert_eq!(engine.stats().unwrap().used_extents, 15);

        // A 3-extent write on vol-1 needs 3 new extents but only 1 is free.
        // It must fail before writing anything or allocating anything.
        engine.create_volume("vol-1", EXTENT * 8, 1).unwrap();
        // vol-1 currently has 7 extents (0..7), logical extents 0..8 all allocated except 7.
        // Request 3 extents by expanding to 11 and writing at 7.
        engine.expand_volume("vol-1", EXTENT * 11, 2).unwrap();
        let error = engine
            .write("vol-1", EXTENT * 7, &pattern(5, (EXTENT * 3) as usize))
            .unwrap_err();
        assert!(error.to_string().contains("out of space"));
        assert_eq!(engine.stats().unwrap().used_extents, 15);
        // The failed write must not have written data into extent 7.
        let range = engine.read("vol-1", EXTENT * 7, EXTENT as usize).unwrap();
        assert!(range.iter().all(|byte| *byte == 0));
    }

    #[test]
    fn detects_corrupted_data_on_read_and_scrub() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", EXTENT, 1).unwrap();
        engine.write("vol-1", 0, &pattern(9, 8192)).unwrap();

        // Clean scrub passes.
        let report = engine.scrub("vol-1").unwrap();
        assert_eq!(report.mismatched_blocks, 0);
        assert_eq!(report.checked_blocks, 2);

        // Corrupt one byte in the middle of the data file.
        let data_path = volume_data_path(dir.path(), "vol-1");
        let mut bytes = fs::read(&data_path).unwrap();
        bytes[5000] ^= 0xff;
        fs::write(&data_path, &bytes).unwrap();

        let error = engine.read("vol-1", 0, 8192).unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));

        let report = engine.scrub("vol-1").unwrap();
        assert_eq!(report.mismatched_blocks, 1);
        assert_eq!(report.first_bad_offset, Some(4096));
        assert_eq!(report.checked_blocks, 2);
    }

    #[test]
    fn detects_non_zero_data_in_unwritten_block() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", 8192, 1).unwrap();
        // Write directly behind the engine's back.
        let path = volume_data_path(dir.path(), "vol-1");
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&[1u8; 4096], 0).unwrap();
        let error = engine.read("vol-1", 0, 4096).unwrap_err();
        assert!(error.to_string().contains("integrity error"));
    }

    #[test]
    fn expand_volume_grows_data_and_checksum_files() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", 8192, 1).unwrap();
        engine.write("vol-1", 0, &pattern(2, 4096)).unwrap();
        let expanded = engine.expand_volume("vol-1", 16384, 2).unwrap();
        assert_eq!(expanded.size_bytes, 16384);
        assert_eq!(engine.config().capacity_bytes, 16 * EXTENT);

        engine.write("vol-1", 8192, &pattern(4, 4096)).unwrap();
        assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(2, 4096));
        assert_eq!(engine.read("vol-1", 8192, 4096).unwrap(), pattern(4, 4096));

        // Idempotent expand (same or smaller size).
        assert_eq!(
            engine.expand_volume("vol-1", 8192, 3).unwrap().size_bytes,
            16384
        );
    }

    #[test]
    fn delete_releases_extents_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", EXTENT, 1).unwrap();
        engine
            .write("vol-1", 0, &pattern(1, EXTENT as usize))
            .unwrap();
        assert_eq!(engine.stats().unwrap().used_extents, 1);

        assert!(engine.delete_volume("vol-1").unwrap());
        assert!(!engine.delete_volume("vol-1").unwrap());
        assert_eq!(engine.stats().unwrap().used_extents, 0);
        assert!(!volume_data_path(dir.path(), "vol-1").exists());
        assert!(engine.read("vol-1", 0, 4096).is_err());
        // Extents can be reused after delete.
        engine.create_volume("vol-2", EXTENT, 1).unwrap();
        engine
            .write("vol-2", 0, &pattern(2, EXTENT as usize))
            .unwrap();
    }

    #[test]
    fn survives_reopen_without_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let data = pattern(6, EXTENT as usize);
        {
            let engine = engine_in(dir.path());
            engine.create_volume("vol-1", EXTENT, 1).unwrap();
            engine.write("vol-1", 0, &data).unwrap();
            engine.set_epoch("vol-1", 5).unwrap();
            // Dropped without compaction: state lives in journal only.
        }
        let engine = PoolEngine::open(dir.path()).unwrap();
        assert_eq!(engine.read("vol-1", 0, EXTENT as usize).unwrap(), data);
        assert_eq!(engine.get_volume("vol-1").unwrap().unwrap().epoch, 5);
        assert_eq!(engine.stats().unwrap().used_extents, 1);
    }

    #[test]
    fn survives_reopen_after_compaction_and_new_writes() {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = engine_in(dir.path());
            engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
            engine
                .write("vol-1", 0, &pattern(1, EXTENT as usize))
                .unwrap();
            engine.compact().unwrap();
            engine
                .write("vol-1", EXTENT, &pattern(2, EXTENT as usize))
                .unwrap();
        }
        let engine = PoolEngine::open(dir.path()).unwrap();
        assert_eq!(
            engine.read("vol-1", 0, EXTENT as usize).unwrap(),
            pattern(1, EXTENT as usize)
        );
        assert_eq!(
            engine.read("vol-1", EXTENT, EXTENT as usize).unwrap(),
            pattern(2, EXTENT as usize)
        );
    }

    #[test]
    fn recovers_from_torn_journal_tail() {
        let dir = tempfile::tempdir().unwrap();
        let data = pattern(8, 4096);
        {
            let engine = engine_in(dir.path());
            engine.create_volume("vol-1", 8192, 1).unwrap();
            engine.write("vol-1", 0, &data).unwrap();
        }
        // Append a partial record to the journal to simulate a crash mid-write.
        let mut journal = OpenOptions::new()
            .append(true)
            .open(journal_path(dir.path()))
            .unwrap();
        journal.write_all(b"KJRN\x99\x00\x00\x00broken").unwrap();

        let engine = PoolEngine::open(dir.path()).unwrap();
        assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), data);
        assert_eq!(engine.stats().unwrap().used_extents, 1);
    }

    #[test]
    fn cleans_orphan_files_on_open() {
        let dir = tempfile::tempdir().unwrap();
        {
            let _engine = engine_in(dir.path());
        }
        let orphan = dir.path().join("volumes").join("vol-orphan.img");
        fs::write(&orphan, b"junk").unwrap();
        let engine = PoolEngine::open(dir.path()).unwrap();
        assert!(!orphan.exists());
        assert!(engine.list_volumes().unwrap().is_empty());
    }

    #[test]
    fn open_fails_when_volume_data_file_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = engine_in(dir.path());
            engine.create_volume("vol-1", 4096, 1).unwrap();
        }
        fs::remove_file(volume_data_path(dir.path(), "vol-1")).unwrap();
        let error = PoolEngine::open(dir.path()).unwrap_err();
        assert!(error.to_string().contains("data file is missing"));
    }

    #[test]
    fn epoch_fencing_rejects_stale_writers() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", 4096, 1).unwrap();
        assert!(engine.set_epoch("vol-1", 5).unwrap());
        assert!(engine.set_epoch("vol-1", 5).unwrap());
        assert!(!engine.set_epoch("vol-1", 4).unwrap());
        assert_eq!(engine.get_volume("vol-1").unwrap().unwrap().epoch, 5);
    }

    #[test]
    fn content_checksum_tracks_allocated_data() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        engine.create_volume("vol-1", EXTENT, 1).unwrap();
        let empty = engine.content_checksum("vol-1").unwrap();
        engine.write("vol-1", 0, &pattern(1, 4096)).unwrap();
        let after = engine.content_checksum("vol-1").unwrap();
        assert_ne!(empty, after);
        engine.write("vol-1", 0, &pattern(2, 4096)).unwrap();
        assert_ne!(after, engine.content_checksum("vol-1").unwrap());
    }

    #[test]
    fn concurrent_writes_are_serialized_safely() {
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(engine_in(dir.path()));
        engine.create_volume("vol-1", EXTENT * 4, 1).unwrap();
        let mut handles = Vec::new();
        for i in 0..4u64 {
            let engine = Arc::clone(&engine);
            handles.push(std::thread::spawn(move || {
                let data = pattern(i as u8, 4096);
                engine.write("vol-1", i * 4096, &data).unwrap();
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        for i in 0..4u64 {
            let read = engine.read("vol-1", i * 4096, 4096).unwrap();
            assert_eq!(read, pattern(i as u8, 4096));
        }
    }

    #[test]
    fn opening_non_pool_directory_fails() {
        let dir = tempfile::tempdir().unwrap();
        assert!(PoolEngine::open(dir.path()).is_err());
    }

    #[test]
    fn create_rejects_invalid_geometry() {
        let dir = tempfile::tempdir().unwrap();
        let error = PoolEngine::create(
            dir.path(),
            PoolOptions {
                pool_id: "p".into(),
                node_name: "n".into(),
                capacity_bytes: 1000,
                extent_size_bytes: 1000,
            },
        );
        assert!(error.is_err());
    }
}
