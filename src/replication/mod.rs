//! Distributed replication.
//!
//! Consistency model
//! -----------------
//! The platform uses controller-mediated, single-writer replication with
//! fencing epochs:
//!
//! * The Control Plane is the only component that changes volume membership
//!   and assigns fencing epochs. It persists its state before acknowledging a
//!   membership change. In Kubernetes it runs as a single active instance
//!   guarded by a Lease; the state file is the durable source of truth.
//! * Every volume carries a monotonically increasing `epoch`. Each replica
//!   stores the highest epoch it has accepted and rejects writes with a lower
//!   epoch (fencing). A stale controller can therefore not overwrite data
//!   after a newer epoch reached the replica.
//! * A data write is sent to all healthy replicas in parallel and succeeds
//!   only after a majority of the configured replication factor acknowledged
//!   it (`rf / 2 + 1`). A write that fails below quorum returns an error; a
//!   replica that did acknowledge may already hold the new data. This is a
//!   quorum write, not an atomic distributed transaction: reads are served
//!   from a single healthy replica, so a failed write can be visible on some
//!   replicas. Rebuilding copies a full, checksum-verified image.
//! * Membership changes (create, delete, replace) bump the epoch and fence
//!   the remaining replicas before data is served to the new member.
//! * Replica rebuilds sync the full volume from a healthy source with
//!   epoch-fenced writes and compare content checksums before a replica is
//!   marked Healthy.
//!
//! Failure assumptions
//! -------------------
//! This design assumes one active Control Plane and a reliable local network.
//! It does not implement consensus for control-plane metadata (a Raft or
//! etcd-backed design would be the next step for HA metadata). Split brain is
//! prevented for data writes by epoch fencing, not by a distributed lease.

pub mod coordinator;
pub mod lease;

pub use coordinator::{
    ReplicaTarget, ReplicationCoordinator, SyncReport, WriteOutcome, quorum_for,
};
pub use lease::{
    DEFAULT_LEASE_RENEW_INTERVAL_MS, DEFAULT_LEASE_TTL_MS, GrpcLeaseProvider, GrpcLeaseReader,
    InProcessLeaseProvider, LeaseProvider, LeaseReader, VolumeLease,
};
