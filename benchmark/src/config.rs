//! Benchmark configuration.

use clap::ValueEnum;
use socket_bench_protocol::{Priority, StrategyId};
use std::net::SocketAddr;
use std::time::Duration;

/// Default viewer port for metrics.
pub const DEFAULT_VIEWER_PORT: u16 = 18482;

/// Default payload size (bytes) per UDP message.
pub const DEFAULT_PAYLOAD_SIZE: usize = 64;

/// Number of priority levels (0 = highest).
pub const DEFAULT_NUM_PRIORITIES: u8 = 3;

#[derive(Debug, Clone)]
pub struct Config {
    pub strategy: StrategyId,
    pub viewer_addr: SocketAddr,
    pub base_port: u16,
    pub num_priorities: u8,
    pub duration: Duration,
    /// Bytes per second per priority (index = priority).
    pub datarate_per_priority: Vec<f64>,
    pub payload_size: usize,
    /// Report interval to the viewer.
    pub report_interval: Duration,
}

impl Config {
    /// Datarate in bytes/sec for a given priority (default 0 if out of range).
    pub fn datarate_for_priority(&self, p: Priority) -> f64 {
        self.datarate_per_priority
            .get(p.index() as usize)
            .copied()
            .unwrap_or(0.0)
    }
}

#[derive(Clone, Copy, ValueEnum)]
pub enum StrategyArg {
    Sync,
    Tokio,
    Recvmmsg,
    Epoll,
    Mio,
}

impl From<StrategyArg> for StrategyId {
    fn from(s: StrategyArg) -> Self {
        match s {
            StrategyArg::Sync => StrategyId::Sync,
            StrategyArg::Tokio => StrategyId::Tokio,
            StrategyArg::Recvmmsg => StrategyId::Recvmmsg,
            StrategyArg::Epoll => StrategyId::Epoll,
            StrategyArg::Mio => StrategyId::Mio,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_datarate_for_priority() {
        let c = Config {
            strategy: StrategyId::Sync,
            viewer_addr: "127.0.0.1:18482".parse().unwrap(),
            base_port: 10000,
            num_priorities: 3,
            duration: Duration::from_secs(5),
            datarate_per_priority: vec![1e6, 10e6, 50e6],
            payload_size: 64,
            report_interval: Duration::from_millis(500),
        };
        assert_eq!(c.datarate_for_priority(Priority::Critical), 1e6);
        assert_eq!(c.datarate_for_priority(Priority::Medium), 50e6);
        assert_eq!(c.datarate_for_priority(Priority::Background), 0.0);
    }
}
