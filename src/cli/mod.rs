//! Operator-facing CLI commands for status, metrics and autopilot visibility.
//!
//! Every command is implemented against the `ControlApi` gRPC abstraction so
//! the same rendering code is used by the binary and by integration tests.

pub mod autopilot;
pub mod metrics;
pub mod status;

use std::collections::BTreeMap;

use crate::core::domain::GIB;
use crate::core::domain::MIB;
use crate::core::error::AppError;

/// Parses repeated `key=value` CLI parameters into an action parameter map.
pub fn parse_parameters(items: &[String]) -> Result<BTreeMap<String, String>, AppError> {
    let mut parameters = BTreeMap::new();
    for item in items {
        let Some((key, value)) = item.split_once('=') else {
            return Err(AppError::InvalidArgument(format!(
                "invalid parameter {item:?}; expected key=value"
            )));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err(AppError::InvalidArgument(format!(
                "invalid parameter {item:?}; key must not be empty"
            )));
        }
        parameters.insert(key.to_string(), value.trim().to_string());
    }
    Ok(parameters)
}

/// Formats a byte count using binary units.
pub fn format_bytes(bytes: u64) -> String {
    if bytes >= GIB {
        format!("{:.2} GiB", bytes as f64 / GIB as f64)
    } else if bytes >= MIB {
        format!("{:.2} MiB", bytes as f64 / MIB as f64)
    } else if bytes >= 1024 {
        format!("{:.2} KiB", bytes as f64 / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

/// Formats a millisecond timestamp for tables.
pub fn format_timestamp(timestamp_ms: i64) -> String {
    if timestamp_ms <= 0 {
        "-".to_string()
    } else {
        timestamp_ms.to_string()
    }
}
