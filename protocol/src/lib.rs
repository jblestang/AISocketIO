//! Shared protocol and types for the socket benchmark and metrics viewer.
//!
//! Defines wire formats for metrics (latency, datarate, priority) sent from
//! the benchmark to the viewer.

use std::fmt;
use serde::{Deserialize, Serialize};

/// Priority level for a socket. Lower variant = higher priority (drained first).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    /// Highest priority (drained first).
    Critical,
    High,
    Medium,
    Low,
    /// Lowest priority (drained last).
    Background,
}

impl Priority {
    /// All priorities in order from highest to lowest.
    pub const fn all_ordered() -> [Priority; 5] {
        [
            Priority::Critical,
            Priority::High,
            Priority::Medium,
            Priority::Low,
            Priority::Background,
        ]
    }

    /// Index for wire/payload (0 = Critical, 4 = Background).
    pub fn index(self) -> u8 {
        match self {
            Priority::Critical => 0,
            Priority::High => 1,
            Priority::Medium => 2,
            Priority::Low => 3,
            Priority::Background => 4,
        }
    }

    /// Priority from payload index; returns None if index > 4.
    pub fn from_index(i: u8) -> Option<Priority> {
        match i {
            0 => Some(Priority::Critical),
            1 => Some(Priority::High),
            2 => Some(Priority::Medium),
            3 => Some(Priority::Low),
            4 => Some(Priority::Background),
            _ => None,
        }
    }
}

impl Default for Priority {
    fn default() -> Self {
        Priority::Critical
    }
}

impl fmt::Display for Priority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Priority::Critical => write!(f, "Critical"),
            Priority::High => write!(f, "High"),
            Priority::Medium => write!(f, "Medium"),
            Priority::Low => write!(f, "Low"),
            Priority::Background => write!(f, "Background"),
        }
    }
}

/// Identifier for a logical socket or stream in the benchmark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SocketId(pub u32);

/// Latency sample for a given priority (nanoseconds).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencySample {
    pub priority: Priority,
    pub latency_ns: u64,
    pub timestamp_ns: u64,
}

/// Aggregate latency stats per priority (e.g. P50, P99).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencyStats {
    pub priority: Priority,
    pub count: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub min_ns: u64,
    pub max_ns: u64,
}

/// Datarate (bytes per second) per priority.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatarateSample {
    pub priority: Priority,
    pub bytes_per_sec: f64,
    pub messages_per_sec: f64,
    pub window_sec: f64,
}

/// Strategy name as reported to the viewer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyId {
    Sync,
    Tokio,
    Recvmmsg,
    Epoll,
    Mio,
}

/// One metrics update frame sent from benchmark to viewer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsFrame {
    pub strategy: StrategyId,
    pub elapsed_sec: f64,
    pub latency_stats: Vec<LatencyStats>,
    pub datarates: Vec<DatarateSample>,
    pub total_messages: u64,
    pub total_bytes: u64,
}

/// Magic and version for the binary protocol (length-prefixed bincode).
pub const PROTOCOL_MAGIC: u32 = 0x5342_4D54; // "SBMT"
pub const PROTOCOL_VERSION: u8 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strategy_id_serialize_roundtrip() {
        let s = StrategyId::Recvmmsg;
        let bytes = bincode::serialize(&s).unwrap();
        let s2: StrategyId = bincode::deserialize(&bytes).unwrap();
        assert_eq!(s, s2);
    }

    #[test]
    fn priority_roundtrip() {
        for p in Priority::all_ordered() {
            let i = p.index();
            assert_eq!(Priority::from_index(i), Some(p));
        }
        assert!(Priority::from_index(5).is_none());
    }

    #[test]
    fn metrics_frame_serialize_roundtrip() {
        let f = MetricsFrame {
            strategy: StrategyId::Mio,
            elapsed_sec: 1.5,
            latency_stats: vec![LatencyStats {
                priority: Priority::Critical,
                count: 100,
                p50_ns: 1000,
                p95_ns: 2000,
                p99_ns: 5000,
                min_ns: 500,
                max_ns: 10000,
            }],
            datarates: vec![DatarateSample {
                priority: Priority::Critical,
                bytes_per_sec: 1e6,
                messages_per_sec: 1000.0,
                window_sec: 1.0,
            }],
            total_messages: 1000,
            total_bytes: 1_000_000,
        };
        let bytes = bincode::serialize(&f).unwrap();
        let f2: MetricsFrame = bincode::deserialize(&bytes).unwrap();
        assert_eq!(f2.strategy as u8, f.strategy as u8);
        assert_eq!(f2.elapsed_sec, f.elapsed_sec);
        assert_eq!(f2.latency_stats.len(), f.latency_stats.len());
        assert_eq!(f2.datarates.len(), f.datarates.len());
    }
}
