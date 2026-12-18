//! Bounded in-memory autopilot audit log and action serialization.

use std::collections::VecDeque;
use std::sync::Mutex;

use crate::core::health::now_ms;
use crate::observability::audit_event;
use crate::proto::ksp::AutopilotAction;

pub const DEFAULT_HISTORY_LIMIT: usize = 1000;

#[derive(Debug)]
pub struct AuditLog {
    entries: Mutex<VecDeque<AutopilotAction>>,
    capacity: usize,
}

impl Default for AuditLog {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_HISTORY_LIMIT)
    }
}

impl AuditLog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(VecDeque::new()),
            capacity: capacity.max(1),
        }
    }

    pub fn record(&self, mut action: AutopilotAction) -> AutopilotAction {
        if action.action_id.is_empty() {
            action.action_id = format!("act-{}", uuid::Uuid::new_v4());
        }
        if action.timestamp_ms == 0 {
            action.timestamp_ms = now_ms();
        }
        audit_event(
            "autopilot",
            &format!(
                "{}:{}",
                if action.action_type.is_empty() {
                    "unknown"
                } else {
                    action.action_type.as_str()
                },
                action.status
            ),
            &format!("{}:{}", action.target_type, action.target_id),
            &action.status,
        );
        if let Ok(mut entries) = self.entries.lock() {
            entries.push_back(action.clone());
            while entries.len() > self.capacity {
                entries.pop_front();
            }
        }
        action
    }

    pub fn recent(&self, limit: usize, rule_filter: &str) -> Vec<AutopilotAction> {
        let Ok(entries) = self.entries.lock() else {
            return Vec::new();
        };
        let filtered: Vec<AutopilotAction> = entries
            .iter()
            .rev()
            .filter(|action| rule_filter.is_empty() || action.rule_name == rule_filter)
            .take(if limit == 0 { usize::MAX } else { limit })
            .cloned()
            .collect();
        filtered
    }

    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .map(|entries| entries.len())
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn clear(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.clear();
        }
    }

    pub fn get(&self, action_id: &str) -> Option<AutopilotAction> {
        self.entries.lock().ok().and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.action_id == action_id)
                .cloned()
        })
    }

    /// Inserts a new entry or replaces an existing entry with the same id.
    pub fn upsert(&self, mut action: AutopilotAction) -> AutopilotAction {
        if action.action_id.is_empty() {
            action.action_id = format!("act-{}", uuid::Uuid::new_v4());
        }
        if action.timestamp_ms == 0 {
            action.timestamp_ms = now_ms();
        }
        audit_event(
            "autopilot",
            &format!("{}:{}", action.action_type, action.status),
            &format!("{}:{}", action.target_type, action.target_id),
            &action.status,
        );
        if let Ok(mut entries) = self.entries.lock() {
            if let Some(existing) = entries
                .iter_mut()
                .find(|entry| entry.action_id == action.action_id)
            {
                *existing = action.clone();
            } else {
                entries.push_back(action.clone());
                while entries.len() > self.capacity {
                    entries.pop_front();
                }
            }
        }
        action
    }

    /// Updates an existing pending record in place, returning the new value.
    pub fn update_status(
        &self,
        action_id: &str,
        status: &str,
        message: &str,
        error: &str,
    ) -> Option<AutopilotAction> {
        let Ok(mut entries) = self.entries.lock() else {
            return None;
        };
        let action = entries
            .iter_mut()
            .find(|action| action.action_id == action_id)?;
        action.status = status.to_string();
        if !message.is_empty() {
            action.message = message.to_string();
        }
        if !error.is_empty() {
            action.error = error.to_string();
        }
        Some(action.clone())
    }
}

pub fn action_to_json(action: &AutopilotAction) -> serde_json::Value {
    serde_json::json!({
        "action_id": action.action_id,
        "rule_name": action.rule_name,
        "action_type": action.action_type,
        "target_type": action.target_type,
        "target_id": action.target_id,
        "status": action.status,
        "dry_run": action.dry_run,
        "approval_required": action.approval_required,
        "message": action.message,
        "parameters": action.parameters,
        "timestamp_ms": action.timestamp_ms,
        "error": action.error,
        "previous_state": action.previous_state,
        "new_state": action.new_state,
    })
}
