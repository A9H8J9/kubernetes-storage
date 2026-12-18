//! Per-rule and per-resource action cooldowns.

use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Debug, Default)]
pub struct CooldownTracker {
    last_executed_ms: Mutex<BTreeMap<String, i64>>,
}

impl CooldownTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn make_key(
        rule_name: &str,
        resource_type: &str,
        resource_id: &str,
        action_type: &str,
    ) -> String {
        format!("{rule_name}|{resource_type}|{resource_id}|{action_type}")
    }

    pub fn remaining_ms(&self, key: &str, now_ms: i64, cooldown_seconds: u64) -> u64 {
        if cooldown_seconds == 0 {
            return 0;
        }
        let cooldown_ms = cooldown_seconds.saturating_mul(1000);
        let Ok(map) = self.last_executed_ms.lock() else {
            return 0;
        };
        map.get(key)
            .map(|last| {
                let elapsed = now_ms.saturating_sub(*last).max(0) as u64;
                cooldown_ms.saturating_sub(elapsed)
            })
            .unwrap_or(0)
    }

    pub fn is_active(&self, key: &str, now_ms: i64, cooldown_seconds: u64) -> bool {
        self.remaining_ms(key, now_ms, cooldown_seconds) > 0
    }

    pub fn record(&self, key: &str, now_ms: i64) {
        if let Ok(mut map) = self.last_executed_ms.lock() {
            map.insert(key.to_string(), now_ms);
        }
    }

    pub fn clear(&self, key: &str) {
        if let Ok(mut map) = self.last_executed_ms.lock() {
            map.remove(key);
        }
    }

    pub fn clear_all(&self) {
        if let Ok(mut map) = self.last_executed_ms.lock() {
            map.clear();
        }
    }

    pub fn len(&self) -> usize {
        self.last_executed_ms
            .lock()
            .map(|map| map.len())
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
