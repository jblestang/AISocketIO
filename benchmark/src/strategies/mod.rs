//! Socket reading strategies: sync, tokio, recvmmsg, epoll, mio.
//!
//! Each strategy implements priority-aware reading: when multiple sockets have
//! data ready, higher priority (lower index) is read first.

mod sync;
mod tokio_async;
mod mio_poll;

#[cfg(target_os = "linux")]
mod recvmmsg;

#[cfg(target_os = "linux")]
mod epoll;

use crate::config::Config;
use crate::metrics::MetricsAggregator;
use anyhow::Result;
use socket_bench_protocol::StrategyId;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

/// Runs the benchmark for the selected strategy and reports metrics to the viewer.
pub fn run(
    config: &Config,
    metrics: &mut MetricsAggregator,
    viewer_stream: Option<&mut std::net::TcpStream>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    match config.strategy {
        StrategyId::Sync => sync::run(config, metrics, viewer_stream, stop),
        StrategyId::Tokio => tokio_async::run(config, metrics, viewer_stream, stop),
        StrategyId::Recvmmsg => {
            #[cfg(target_os = "linux")]
            return recvmmsg::run(config, metrics, viewer_stream, stop);
            #[cfg(not(target_os = "linux"))]
            anyhow::bail!("recvmmsg strategy is only available on Linux");
        }
        StrategyId::Epoll => {
            #[cfg(target_os = "linux")]
            return epoll::run(config, metrics, viewer_stream, stop);
            #[cfg(not(target_os = "linux"))]
            anyhow::bail!("epoll strategy is only available on Linux");
        }
        StrategyId::Mio => mio_poll::run(config, metrics, viewer_stream, stop),
    }
}

/// Helper: compute receive timestamp (nanos since Unix epoch) for latency.
pub(super) fn recv_timestamp_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time")
        .as_nanos() as u64
}
