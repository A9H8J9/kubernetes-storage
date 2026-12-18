pub mod agent;
pub mod autopilot;
pub mod cli;
pub mod controlplane;
pub mod core;
pub mod csi;
pub mod engine;
pub mod kubernetes;
pub mod nbd;
pub mod observability;
pub mod operator;
pub mod proto;
pub mod replication;
pub mod storage;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
