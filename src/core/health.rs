use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    Unknown,
    Healthy,
    Degraded,
    Failed,
}

impl HealthState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Healthy => "Healthy",
            Self::Degraded => "Degraded",
            Self::Failed => "Failed",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "Healthy" => Self::Healthy,
            "Degraded" => Self::Degraded,
            "Failed" => Self::Failed,
            _ => Self::Unknown,
        }
    }
}

/// A health condition with a machine-readable reason and a human message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Condition {
    pub state: HealthState,
    pub reason: String,
    pub message: String,
    pub last_transition_ms: i64,
}

impl Condition {
    pub fn new(state: HealthState, reason: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            state,
            reason: reason.into(),
            message: message.into(),
            last_transition_ms: now_ms(),
        }
    }

    pub fn healthy(reason: impl Into<String>) -> Self {
        Self::new(HealthState::Healthy, reason, "")
    }

    pub fn failed(reason: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(HealthState::Failed, reason, message)
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_state_round_trips_through_string() {
        for state in [
            HealthState::Unknown,
            HealthState::Healthy,
            HealthState::Degraded,
            HealthState::Failed,
        ] {
            assert_eq!(HealthState::parse(state.as_str()), state);
        }
        assert_eq!(HealthState::parse("bogus"), HealthState::Unknown);
    }

    #[test]
    fn condition_is_stamped_with_time() {
        let condition = Condition::failed("DiskError", "read failure");
        assert!(condition.last_transition_ms > 0);
        assert_eq!(condition.reason, "DiskError");
    }
}
