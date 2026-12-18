//! Persistent pool metadata with a checksummed snapshot and redo journal.
//!
//! On-disk format
//! --------------
//! * `pool.json`   – immutable pool identity and geometry.
//! * `meta.snap`   – full metadata snapshot: magic `KSPS`, version, payload
//!   length, CRC32 of the payload, JSON payload.
//! * `meta.log`    – append-only journal of framed records: magic `KJRN`,
//!   payload length, CRC32, JSON payload.
//!
//! Every journal record carries a transaction number. On open, the snapshot is
//! loaded and journal records with `tx > snapshot.applied_tx` are replayed in
//! order. Replay stops at the first truncated or corrupt record, and the
//! journal is truncated to the last valid record. This gives crash
//! consistency: a metadata change is either fully applied or not applied.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::core::error::AppError;

pub const SNAPSHOT_MAGIC: &[u8; 4] = b"KSPS";
pub const JOURNAL_MAGIC: &[u8; 4] = b"KJRN";
pub const METADATA_FORMAT_VERSION: u32 = 1;
pub const DEFAULT_EXTENT_SIZE_BYTES: u64 = 4 * 1024 * 1024;
pub const BLOCK_SIZE_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolConfig {
    pub format_version: u32,
    pub pool_id: String,
    pub node_name: String,
    pub extent_size_bytes: u64,
    pub capacity_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeMeta {
    pub volume_id: String,
    pub size_bytes: u64,
    pub epoch: u64,
    pub created_at_ms: i64,
    /// Logical extent index -> physical extent index in the pool.
    #[serde(default)]
    pub extents: BTreeMap<u64, u64>,
    /// Set when this volume is a clone of a snapshot.
    #[serde(default)]
    pub source_snapshot: Option<String>,
    /// Logical extents already copied into the clone's own data file.
    #[serde(default)]
    pub materialized_extents: BTreeSet<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub snapshot_id: String,
    pub volume_id: String,
    pub created_at_ms: i64,
    pub size_bytes: u64,
    pub committed_seq: u64,
    #[serde(default)]
    pub epoch: u64,
    /// Logical extent index -> physical extent index captured at snapshot time.
    #[serde(default)]
    pub extents: BTreeMap<u64, u64>,
    /// Logical extents copied into the snapshot's own file by CoW.
    #[serde(default)]
    pub copied_extents: BTreeSet<u64>,
    /// Prepared snapshots are not readable until committed.
    #[serde(default)]
    pub committed: bool,
}

impl VolumeMeta {
    pub fn allocated_extents(&self) -> u64 {
        self.extents.len() as u64
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct VolumeSequence {
    pub applied_seq: u64,
    pub last_request_id: String,
    pub last_write_offset: u64,
    pub last_write_length: u32,
    pub last_write_crc: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseMeta {
    pub epoch: u64,
    pub owner_node: String,
    pub lease_id: String,
    pub fencing_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PoolMetadata {
    pub applied_tx: u64,
    pub volumes: BTreeMap<String, VolumeMeta>,
    /// Per-volume applied sequence and idempotency identity.
    #[serde(default)]
    pub sequences: BTreeMap<String, VolumeSequence>,
    /// Per-volume active lease/fencing identity.
    #[serde(default)]
    pub leases: BTreeMap<String, LeaseMeta>,
    /// Snapshots in this pool, keyed by snapshot id.
    #[serde(default)]
    pub snapshots: BTreeMap<String, SnapshotMeta>,
    /// Reference count per physical extent across volumes and snapshots.
    #[serde(default)]
    pub refcounts: BTreeMap<u64, u64>,
}

impl PoolMetadata {
    pub fn total_extents(&self, config: &PoolConfig) -> u64 {
        if config.extent_size_bytes == 0 {
            return 0;
        }
        config.capacity_bytes / config.extent_size_bytes
    }

    pub fn used_extents(&self) -> u64 {
        if !self.refcounts.is_empty() {
            return self.refcounts.keys().count() as u64;
        }
        self.volumes.values().map(|v| v.allocated_extents()).sum()
    }

    /// Recomputes reference counts from the authoritative extent maps.
    pub fn rebuild_refcounts(&mut self) {
        self.refcounts.clear();
        for volume in self.volumes.values() {
            for physical in volume.extents.values() {
                *self.refcounts.entry(*physical).or_insert(0) += 1;
            }
        }
        for snapshot in self.snapshots.values() {
            for physical in snapshot.extents.values() {
                *self.refcounts.entry(*physical).or_insert(0) += 1;
            }
        }
    }

    pub fn free_extents(&self, config: &PoolConfig) -> Vec<u64> {
        let total = self.total_extents(config);
        let mut used = std::collections::BTreeSet::new();
        for volume in self.volumes.values() {
            for physical in volume.extents.values() {
                used.insert(*physical);
            }
        }
        for snapshot in self.snapshots.values() {
            for physical in snapshot.extents.values() {
                used.insert(*physical);
            }
        }
        (0..total).filter(|index| !used.contains(index)).collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum JournalRecord {
    CreateVolume {
        tx: u64,
        volume_id: String,
        size_bytes: u64,
        epoch: u64,
        created_at_ms: i64,
    },
    DeleteVolume {
        tx: u64,
        volume_id: String,
    },
    ExpandVolume {
        tx: u64,
        volume_id: String,
        size_bytes: u64,
        epoch: u64,
    },
    RollbackExpand {
        tx: u64,
        volume_id: String,
        size_bytes: u64,
    },
    AllocateExtent {
        tx: u64,
        volume_id: String,
        logical: u64,
        physical: u64,
    },
    UpdateEpoch {
        tx: u64,
        volume_id: String,
        epoch: u64,
    },
    WriteCommitted {
        tx: u64,
        volume_id: String,
        epoch: u64,
        seq: u64,
        request_id: String,
        offset: u64,
        length: u32,
        crc: u32,
    },
    SetLease {
        tx: u64,
        volume_id: String,
        epoch: u64,
        owner_node: String,
        lease_id: String,
        fencing_token: String,
    },
    CreateSnapshot {
        tx: u64,
        snapshot_id: String,
        volume_id: String,
        size_bytes: u64,
        committed_seq: u64,
        epoch: u64,
        created_at_ms: i64,
        committed: bool,
        extents: Vec<(u64, u64)>,
    },
    CommitSnapshot {
        tx: u64,
        snapshot_id: String,
    },
    DeleteSnapshot {
        tx: u64,
        snapshot_id: String,
    },
    CopySnapshotExtent {
        tx: u64,
        snapshot_id: String,
        logical: u64,
    },
    CreateClone {
        tx: u64,
        volume_id: String,
        source_snapshot: String,
        size_bytes: u64,
        epoch: u64,
        created_at_ms: i64,
        extents: Vec<(u64, u64)>,
    },
    MaterializeCloneExtent {
        tx: u64,
        volume_id: String,
        logical: u64,
    },
}

impl JournalRecord {
    pub fn tx(&self) -> u64 {
        match self {
            Self::CreateVolume { tx, .. }
            | Self::DeleteVolume { tx, .. }
            | Self::ExpandVolume { tx, .. }
            | Self::RollbackExpand { tx, .. }
            | Self::AllocateExtent { tx, .. }
            | Self::UpdateEpoch { tx, .. }
            | Self::WriteCommitted { tx, .. }
            | Self::SetLease { tx, .. }
            | Self::CreateSnapshot { tx, .. }
            | Self::CommitSnapshot { tx, .. }
            | Self::DeleteSnapshot { tx, .. }
            | Self::CopySnapshotExtent { tx, .. }
            | Self::CreateClone { tx, .. }
            | Self::MaterializeCloneExtent { tx, .. } => *tx,
        }
    }

    /// Applies this record to metadata. Returns false if the record is stale
    /// or invalid and must be ignored.
    pub fn apply(&self, metadata: &mut PoolMetadata, config: &PoolConfig) -> bool {
        if self.tx() <= metadata.applied_tx {
            // Already included in the snapshot (crash between snapshot rename
            // and journal truncation).
            return false;
        }
        let applied = match self {
            Self::CreateVolume {
                volume_id,
                size_bytes,
                epoch,
                created_at_ms,
                ..
            } => {
                metadata
                    .volumes
                    .entry(volume_id.clone())
                    .or_insert_with(|| VolumeMeta {
                        volume_id: volume_id.clone(),
                        size_bytes: *size_bytes,
                        epoch: *epoch,
                        created_at_ms: *created_at_ms,
                        extents: BTreeMap::new(),
                        source_snapshot: None,
                        materialized_extents: BTreeSet::new(),
                    });
                metadata.sequences.entry(volume_id.clone()).or_default();
                metadata.leases.remove(volume_id);
                true
            }
            Self::DeleteVolume { volume_id, .. } => {
                metadata.volumes.remove(volume_id);
                metadata.sequences.remove(volume_id);
                metadata.leases.remove(volume_id);
                true
            }
            Self::ExpandVolume {
                volume_id,
                size_bytes,
                epoch,
                ..
            } => {
                let mut reset = false;
                if let Some(volume) = metadata.volumes.get_mut(volume_id) {
                    if *size_bytes > volume.size_bytes {
                        volume.size_bytes = *size_bytes;
                    }
                    if *epoch > volume.epoch {
                        volume.epoch = *epoch;
                        reset = true;
                    }
                }
                if reset {
                    metadata.sequences.remove(volume_id);
                    metadata.leases.remove(volume_id);
                }
                true
            }
            Self::RollbackExpand {
                volume_id,
                size_bytes,
                ..
            } => {
                if let Some(volume) = metadata.volumes.get_mut(volume_id)
                    && *size_bytes < volume.size_bytes
                {
                    volume.size_bytes = *size_bytes;
                }
                true
            }
            Self::AllocateExtent {
                volume_id,
                logical,
                physical,
                ..
            } => {
                let total = metadata.total_extents(config);
                if *physical >= total {
                    false
                } else if metadata.volumes.values().any(|volume| {
                    volume.volume_id != *volume_id && volume.extents.values().any(|p| p == physical)
                }) {
                    // Extent already owned by another volume: reject corrupt
                    // journal record instead of double-allocating data.
                    false
                } else if let Some(volume) = metadata.volumes.get_mut(volume_id) {
                    volume.extents.insert(*logical, *physical);
                    true
                } else {
                    false
                }
            }
            Self::UpdateEpoch {
                volume_id, epoch, ..
            } => {
                let mut reset = false;
                if let Some(volume) = metadata.volumes.get_mut(volume_id)
                    && *epoch > volume.epoch
                {
                    volume.epoch = *epoch;
                    reset = true;
                }
                if reset {
                    metadata.sequences.remove(volume_id);
                    metadata.leases.remove(volume_id);
                }
                true
            }
            Self::WriteCommitted {
                volume_id,
                epoch,
                seq,
                request_id,
                offset,
                length,
                crc,
                ..
            } => {
                let Some(volume) = metadata.volumes.get(volume_id) else {
                    return false;
                };
                if volume.epoch != *epoch {
                    return false;
                }
                let sequence = metadata.sequences.entry(volume_id.clone()).or_default();
                if *seq == sequence.applied_seq {
                    // Idempotent replay of an already committed write.
                    true
                } else if *seq == sequence.applied_seq + 1 {
                    sequence.applied_seq = *seq;
                    sequence.last_request_id = request_id.clone();
                    sequence.last_write_offset = *offset;
                    sequence.last_write_length = *length;
                    sequence.last_write_crc = *crc;
                    true
                } else {
                    // A gap is corrupt or out-of-order and must not be applied.
                    false
                }
            }
            Self::SetLease {
                volume_id,
                epoch,
                owner_node,
                lease_id,
                fencing_token,
                ..
            } => {
                let Some(volume) = metadata.volumes.get(volume_id) else {
                    return false;
                };
                if *epoch < volume.epoch {
                    return false;
                }
                let new_epoch = *epoch > volume.epoch;
                // A higher epoch replaces any previous lease (fencing). At
                // the same epoch only the exact same lease identity is
                // idempotent; a conflicting identity is rejected.
                if !new_epoch {
                    let compatible = metadata.leases.get(volume_id).is_none_or(|lease| {
                        lease.lease_id == *lease_id
                            && lease.owner_node == *owner_node
                            && lease.fencing_token == *fencing_token
                    });
                    if !compatible {
                        return false;
                    }
                }
                if new_epoch {
                    if let Some(volume) = metadata.volumes.get_mut(volume_id) {
                        volume.epoch = *epoch;
                    }
                    metadata.sequences.remove(volume_id);
                }
                metadata.leases.insert(
                    volume_id.clone(),
                    LeaseMeta {
                        epoch: *epoch,
                        owner_node: owner_node.clone(),
                        lease_id: lease_id.clone(),
                        fencing_token: fencing_token.clone(),
                    },
                );
                true
            }
            Self::CreateSnapshot {
                snapshot_id,
                volume_id,
                size_bytes,
                committed_seq,
                epoch,
                created_at_ms,
                committed,
                extents,
                ..
            } => {
                metadata
                    .snapshots
                    .entry(snapshot_id.clone())
                    .or_insert_with(|| SnapshotMeta {
                        snapshot_id: snapshot_id.clone(),
                        volume_id: volume_id.clone(),
                        created_at_ms: *created_at_ms,
                        size_bytes: *size_bytes,
                        committed_seq: *committed_seq,
                        epoch: *epoch,
                        extents: extents.iter().copied().collect(),
                        copied_extents: BTreeSet::new(),
                        committed: *committed,
                    });
                true
            }
            Self::CommitSnapshot { snapshot_id, .. } => {
                if let Some(snapshot) = metadata.snapshots.get_mut(snapshot_id) {
                    snapshot.committed = true;
                }
                true
            }
            Self::DeleteSnapshot { snapshot_id, .. } => {
                metadata.snapshots.remove(snapshot_id);
                true
            }
            Self::CopySnapshotExtent {
                snapshot_id,
                logical,
                ..
            } => {
                if let Some(snapshot) = metadata.snapshots.get_mut(snapshot_id) {
                    snapshot.copied_extents.insert(*logical);
                    true
                } else {
                    false
                }
            }
            Self::CreateClone {
                volume_id,
                source_snapshot,
                size_bytes,
                epoch,
                created_at_ms,
                extents,
                ..
            } => {
                metadata
                    .volumes
                    .entry(volume_id.clone())
                    .or_insert_with(|| VolumeMeta {
                        volume_id: volume_id.clone(),
                        size_bytes: *size_bytes,
                        epoch: *epoch,
                        created_at_ms: *created_at_ms,
                        extents: extents.iter().copied().collect(),
                        source_snapshot: Some(source_snapshot.clone()),
                        materialized_extents: BTreeSet::new(),
                    });
                metadata.sequences.entry(volume_id.clone()).or_default();
                metadata.leases.remove(volume_id);
                true
            }
            Self::MaterializeCloneExtent {
                volume_id, logical, ..
            } => {
                if let Some(volume) = metadata.volumes.get_mut(volume_id) {
                    volume.materialized_extents.insert(*logical);
                    true
                } else {
                    false
                }
            }
        };
        if applied {
            metadata.applied_tx = self.tx();
            metadata.rebuild_refcounts();
        }
        applied
    }
}

pub fn crc32(data: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

pub fn snapshot_path(pool_dir: &Path) -> PathBuf {
    pool_dir.join("meta.snap")
}

pub fn journal_path(pool_dir: &Path) -> PathBuf {
    pool_dir.join("meta.log")
}

pub fn config_path(pool_dir: &Path) -> PathBuf {
    pool_dir.join("pool.json")
}

/// Writes a snapshot atomically: temp file, fsync, rename, fsync directory.
pub fn write_snapshot(pool_dir: &Path, metadata: &PoolMetadata) -> Result<(), AppError> {
    let payload = serde_json::to_vec(metadata)
        .map_err(|error| AppError::Engine(format!("failed to serialize metadata: {error}")))?;
    let mut bytes = Vec::with_capacity(payload.len() + 12);
    bytes.extend_from_slice(SNAPSHOT_MAGIC);
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_le_bytes());
    bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
    bytes.extend_from_slice(&payload);

    let tmp = pool_dir.join("meta.snap.tmp");
    {
        let mut file = File::create(&tmp).map_err(|error| {
            AppError::Engine(format!("failed to create metadata snapshot: {error}"))
        })?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .map_err(|error| {
                AppError::Engine(format!("failed to write metadata snapshot: {error}"))
            })?;
    }
    fs::rename(&tmp, snapshot_path(pool_dir)).map_err(|error| {
        AppError::Engine(format!("failed to install metadata snapshot: {error}"))
    })?;
    sync_dir(pool_dir)?;
    Ok(())
}

pub fn read_snapshot(pool_dir: &Path) -> Result<Option<PoolMetadata>, AppError> {
    let path = snapshot_path(pool_dir);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(AppError::Engine(format!(
                "failed to open metadata snapshot: {error}"
            )));
        }
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| AppError::Engine(format!("failed to read metadata snapshot: {error}")))?;
    if bytes.len() < 12 || &bytes[0..4] != SNAPSHOT_MAGIC {
        return Err(AppError::Engine(
            "metadata snapshot has invalid magic or is truncated".to_string(),
        ));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if version != METADATA_FORMAT_VERSION {
        return Err(AppError::Engine(format!(
            "unsupported metadata snapshot version {version}"
        )));
    }
    let length = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(bytes[12..16].try_into().unwrap_or([0; 4]));
    if bytes.len() < 16 + length {
        return Err(AppError::Engine(
            "metadata snapshot payload is truncated".to_string(),
        ));
    }
    let payload = &bytes[16..16 + length];
    if crc32(payload) != expected_crc {
        return Err(AppError::Engine(
            "metadata snapshot checksum mismatch".to_string(),
        ));
    }
    let metadata: PoolMetadata = serde_json::from_slice(payload)
        .map_err(|error| AppError::Engine(format!("invalid metadata snapshot: {error}")))?;
    Ok(Some(metadata))
}

/// Appends one journal record and fsyncs it.
pub fn append_record(writer: &mut File, record: &JournalRecord) -> Result<(), AppError> {
    let payload = serde_json::to_vec(record)
        .map_err(|error| AppError::Engine(format!("failed to serialize journal: {error}")))?;
    let mut frame = Vec::with_capacity(payload.len() + 12);
    frame.extend_from_slice(JOURNAL_MAGIC);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    writer
        .write_all(&frame)
        .and_then(|_| writer.sync_data())
        .map_err(|error| AppError::Engine(format!("failed to append journal record: {error}")))?;
    Ok(())
}

/// Replays the journal, stopping at the first corrupt record.
///
/// Returns the number of applied records and the byte offset of the first
/// invalid record (the journal is truncated to that offset).
pub fn replay_journal(
    pool_dir: &Path,
    metadata: &mut PoolMetadata,
    config: &PoolConfig,
) -> Result<(usize, u64), AppError> {
    let path = journal_path(pool_dir);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(error) => {
            return Err(AppError::Engine(format!(
                "failed to open metadata journal: {error}"
            )));
        }
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| AppError::Engine(format!("failed to read journal: {error}")))?;

    // Records already covered by an on-disk snapshot must not be applied a
    // second time when a crash happened between snapshot rename and journal
    // truncation.
    if let Ok(Some(snapshot)) = read_snapshot(pool_dir)
        && snapshot.applied_tx > metadata.applied_tx
    {
        metadata.applied_tx = snapshot.applied_tx;
    }

    let mut offset = 0usize;
    let mut applied = 0usize;
    while offset < bytes.len() {
        if bytes.len() - offset < 12 {
            break;
        }
        if &bytes[offset..offset + 4] != JOURNAL_MAGIC {
            break;
        }
        let length = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(bytes[offset + 8..offset + 12].try_into().unwrap());
        if bytes.len() - offset - 12 < length {
            break;
        }
        let payload = &bytes[offset + 12..offset + 12 + length];
        if crc32(payload) != expected_crc {
            break;
        }
        let Ok(record) = serde_json::from_slice::<JournalRecord>(payload) else {
            break;
        };
        if record.apply(metadata, config) {
            applied += 1;
        }
        offset += 12 + length;
    }

    // Truncate torn tail so future appends start on a record boundary.
    if offset < bytes.len() {
        let writer = OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|error| AppError::Engine(format!("failed to open journal: {error}")))?;
        writer
            .set_len(offset as u64)
            .and_then(|_| writer.sync_all())
            .map_err(|error| AppError::Engine(format!("failed to truncate journal: {error}")))?;
    }
    Ok((applied, offset as u64))
}

pub fn sync_dir(dir: &Path) -> Result<(), AppError> {
    let handle = File::open(dir).map_err(|error| {
        AppError::Engine(format!(
            "failed to open directory {}: {error}",
            dir.display()
        ))
    })?;
    handle
        .sync_all()
        .map_err(|error| AppError::Engine(format!("failed to fsync directory: {error}")))
}

/// Compacts metadata into a snapshot and truncates the journal.
pub fn compact(pool_dir: &Path, metadata: &PoolMetadata) -> Result<(), AppError> {
    write_snapshot(pool_dir, metadata)?;
    let path = journal_path(pool_dir);
    if let Ok(mut file) = OpenOptions::new().write(true).open(&path) {
        file.set_len(0)
            .and_then(|_| file.sync_all())
            .and_then(|_| file.seek(SeekFrom::Start(0)).map(|_| ()))
            .map_err(|error| AppError::Engine(format!("failed to truncate journal: {error}")))?;
        file.sync_all()
            .map_err(|error| AppError::Engine(format!("failed to sync journal: {error}")))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> PoolConfig {
        PoolConfig {
            format_version: METADATA_FORMAT_VERSION,
            pool_id: "pool-test".into(),
            node_name: "node-a".into(),
            extent_size_bytes: 1024,
            capacity_bytes: 1024 * 8,
        }
    }

    #[test]
    fn snapshot_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let mut metadata = PoolMetadata::default();
        metadata.volumes.insert(
            "vol-1".into(),
            VolumeMeta {
                volume_id: "vol-1".into(),
                size_bytes: 4096,
                epoch: 3,
                created_at_ms: 1,
                extents: BTreeMap::from([(0, 2)]),
                source_snapshot: None,
                materialized_extents: BTreeSet::new(),
            },
        );
        write_snapshot(dir.path(), &metadata).unwrap();
        let loaded = read_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(loaded, metadata);
    }

    #[test]
    fn corrupt_snapshot_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let metadata = PoolMetadata::default();
        write_snapshot(dir.path(), &metadata).unwrap();
        let path = snapshot_path(dir.path());
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&path, bytes).unwrap();
        let error = read_snapshot(dir.path()).unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
    }

    #[test]
    fn truncated_snapshot_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        write_snapshot(dir.path(), &PoolMetadata::default()).unwrap();
        let path = snapshot_path(dir.path());
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, &bytes[..bytes.len() - 3]).unwrap();
        assert!(read_snapshot(dir.path()).is_err());
    }

    #[test]
    fn journal_replays_records_and_stops_at_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config();
        let mut writer = File::create(journal_path(dir.path())).unwrap();
        append_record(
            &mut writer,
            &JournalRecord::CreateVolume {
                tx: 1,
                volume_id: "vol-1".into(),
                size_bytes: 2048,
                epoch: 1,
                created_at_ms: 10,
            },
        )
        .unwrap();
        append_record(
            &mut writer,
            &JournalRecord::AllocateExtent {
                tx: 2,
                volume_id: "vol-1".into(),
                logical: 0,
                physical: 0,
            },
        )
        .unwrap();
        // Append garbage that looks like a torn write.
        let mut bytes = fs::read(journal_path(dir.path())).unwrap();
        let valid_len = bytes.len();
        bytes.extend_from_slice(b"KJRN\x20\x00\x00\x00de");
        fs::write(journal_path(dir.path()), &bytes).unwrap();

        let mut metadata = PoolMetadata::default();
        let (applied, offset) = replay_journal(dir.path(), &mut metadata, &config).unwrap();
        assert_eq!(applied, 2);
        assert_eq!(offset as usize, valid_len);
        assert_eq!(metadata.applied_tx, 2);
        assert_eq!(metadata.volumes["vol-1"].extents[&0], 0);
        // Torn tail must be truncated.
        assert_eq!(fs::read(journal_path(dir.path())).unwrap().len(), valid_len);
    }

    #[test]
    fn replayed_records_older_than_snapshot_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config();
        let mut metadata = PoolMetadata::default();
        let mut writer = File::create(journal_path(dir.path())).unwrap();
        append_record(
            &mut writer,
            &JournalRecord::CreateVolume {
                tx: 1,
                volume_id: "vol-1".into(),
                size_bytes: 2048,
                epoch: 1,
                created_at_ms: 10,
            },
        )
        .unwrap();
        replay_journal(dir.path(), &mut metadata, &config).unwrap();

        // Simulate crash after snapshot rename but before journal truncation.
        write_snapshot(dir.path(), &metadata).unwrap();
        let mut replayed = PoolMetadata::default();
        let (applied, _) = replay_journal(dir.path(), &mut replayed, &config).unwrap();
        assert_eq!(applied, 0);
        assert_eq!(replayed.volumes.len(), 0);

        // Loading snapshot + journal gives the correct state.
        let mut loaded = read_snapshot(dir.path()).unwrap().unwrap();
        replay_journal(dir.path(), &mut loaded, &config).unwrap();
        assert!(loaded.volumes.contains_key("vol-1"));
    }

    #[test]
    fn rejects_double_allocated_physical_extent() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config();
        let mut metadata = PoolMetadata::default();
        let mut writer = File::create(journal_path(dir.path())).unwrap();
        for (tx, volume) in [(1u64, "vol-1"), (2, "vol-2")] {
            append_record(
                &mut writer,
                &JournalRecord::CreateVolume {
                    tx,
                    volume_id: volume.into(),
                    size_bytes: 1024,
                    epoch: 1,
                    created_at_ms: 1,
                },
            )
            .unwrap();
        }
        for (tx, volume) in [(3u64, "vol-1"), (4, "vol-2")] {
            append_record(
                &mut writer,
                &JournalRecord::AllocateExtent {
                    tx,
                    volume_id: volume.into(),
                    logical: 0,
                    physical: 5,
                },
            )
            .unwrap();
        }
        let (_, _) = replay_journal(dir.path(), &mut metadata, &config).unwrap();
        assert!(metadata.volumes["vol-1"].extents.contains_key(&0));
        assert!(!metadata.volumes["vol-2"].extents.contains_key(&0));
        // The invalid record does not advance applied_tx.
        assert_eq!(metadata.applied_tx, 3);
    }

    #[test]
    fn rejects_out_of_range_physical_extent() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config();
        let mut metadata = PoolMetadata::default();
        let mut writer = File::create(journal_path(dir.path())).unwrap();
        append_record(
            &mut writer,
            &JournalRecord::CreateVolume {
                tx: 1,
                volume_id: "vol-1".into(),
                size_bytes: 1024,
                epoch: 1,
                created_at_ms: 1,
            },
        )
        .unwrap();
        append_record(
            &mut writer,
            &JournalRecord::AllocateExtent {
                tx: 2,
                volume_id: "vol-1".into(),
                logical: 0,
                physical: 99,
            },
        )
        .unwrap();
        replay_journal(dir.path(), &mut metadata, &config).unwrap();
        assert!(!metadata.volumes["vol-1"].extents.contains_key(&0));
    }

    #[test]
    fn compaction_truncates_journal() {
        let dir = tempfile::tempdir().unwrap();
        let metadata = PoolMetadata {
            applied_tx: 4,
            ..Default::default()
        };
        let mut writer = File::create(journal_path(dir.path())).unwrap();
        append_record(
            &mut writer,
            &JournalRecord::UpdateEpoch {
                tx: 4,
                volume_id: "vol-1".into(),
                epoch: 4,
            },
        )
        .unwrap();
        compact(dir.path(), &metadata).unwrap();
        assert_eq!(fs::read(journal_path(dir.path())).unwrap().len(), 0);
        assert_eq!(read_snapshot(dir.path()).unwrap().unwrap().applied_tx, 4);
    }
}
