//! Storage subsystem: read-only discovery, mount parsing and inventory.
//!
//! Discovery is strictly read-only. Privileged operations live in the agent
//! and storage engine modules and require explicit authorization.

pub mod discovery;
pub mod filesystem;
pub mod lvm;
