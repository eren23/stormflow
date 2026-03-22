use serde::{Serialize, Deserialize};
use crate::time::TimeCharacteristic;

/// Engine configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    pub parallelism: usize,
    pub checkpoint_interval_ms: u64,
    pub time_characteristic: TimeCharacteristic,
    pub max_out_of_orderness_ms: u64,
    pub state_backend: String,
    pub metrics_enabled: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            parallelism: 1,
            checkpoint_interval_ms: 60_000,
            time_characteristic: TimeCharacteristic::EventTime,
            max_out_of_orderness_ms: 0,
            state_backend: "memory".to_string(),
            metrics_enabled: false,
        }
    }
}
