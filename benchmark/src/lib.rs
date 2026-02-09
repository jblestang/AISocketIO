//! Socket benchmark: compare reading strategies (sync, tokio, recvmmsg, epoll, mio)
//! with priority-aware latency and datarate metrics.
//!
//! See the workspace README and `docs/PERFORMANCE_REPORT.md` for usage and conclusions.

pub mod config;
pub mod metrics;
pub mod reporter;
pub mod sender;
pub mod strategies;
