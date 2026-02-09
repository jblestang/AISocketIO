//! CLI for socket benchmark: run a strategy and optionally stream metrics to the viewer.

use clap::Parser;
use socket_benchmark::config::{Config, StrategyArg, DEFAULT_VIEWER_PORT};
use socket_benchmark::metrics::MetricsAggregator;
use socket_benchmark::reporter;
use socket_benchmark::sender;
use socket_benchmark::strategies;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser)]
#[command(name = "socket-benchmark")]
#[command(about = "Benchmark socket reading strategies with priority-aware latency/datarate")]
struct Cli {
    /// Strategy: sync, tokio, recvmmsg, epoll, mio (recvmmsg/epoll Linux only)
    #[arg(long, short, value_enum, default_value = "sync")]
    strategy: StrategyArg,

    /// Viewer address (metrics receiver). Omit to run without viewer.
    #[arg(long, short, value_parser = parse_socket_addr)]
    viewer: Option<SocketAddr>,

    /// Base port for receiver sockets (one per priority)
    #[arg(long, default_value = "10000")]
    base_port: u16,

    /// Number of priority levels (0 = highest)
    #[arg(long, short, default_value = "3")]
    priorities: u8,

    /// Run duration in seconds
    #[arg(long, short, default_value = "10")]
    duration_secs: u64,

    /// Datarate per priority in bytes/sec (comma-separated, one per priority)
    #[arg(long, default_value = "1000000,10000000,50000000")]
    datarates: String,

    /// Payload size in bytes
    #[arg(long, default_value = "64")]
    payload_size: usize,

    /// Report interval in milliseconds
    #[arg(long, default_value = "500")]
    report_interval_ms: u64,
}

fn parse_socket_addr(s: &str) -> Result<SocketAddr, String> {
    s.parse().map_err(|e: std::net::AddrParseError| e.to_string())
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let datarates: Vec<f64> = cli
        .datarates
        .split(',')
        .map(|s| s.trim().parse::<f64>().unwrap_or(0.0))
        .collect();
    let viewer_addr = cli.viewer.unwrap_or_else(|| {
        SocketAddr::from(([127, 0, 0, 1], DEFAULT_VIEWER_PORT))
    });
    let config = Config {
        strategy: cli.strategy.into(),
        viewer_addr,
        base_port: cli.base_port,
        num_priorities: cli.priorities,
        duration: Duration::from_secs(cli.duration_secs),
        datarate_per_priority: if datarates.is_empty() {
            vec![1_000_000.0; cli.priorities as usize]
        } else {
            datarates
        },
        payload_size: cli.payload_size,
        report_interval: Duration::from_millis(cli.report_interval_ms),
    };

    let stop = Arc::new(AtomicBool::new(false));
    let sender_addrs: Vec<SocketAddr> = (0..config.num_priorities)
        .map(|p| format!("127.0.0.1:{}", config.base_port + p as u16).parse().unwrap())
        .collect();
    let datarates_clone = config.datarate_per_priority.clone();
    let stop_clone = stop.clone();
    let sender_handle = sender::spawn_sender(
        sender_addrs,
        datarates_clone,
        config.payload_size,
        stop_clone,
    );

    let mut metrics = MetricsAggregator::new();
    let mut viewer_stream = reporter::connect_viewer(&config.viewer_addr).ok().flatten();

    if viewer_stream.is_none() {
        eprintln!("Note: viewer not connected at {} (metrics will not be streamed)", config.viewer_addr);
    }

    eprintln!(
        "Running strategy {:?} for {:?} (priorities={}, base_port={})",
        config.strategy, config.duration, config.num_priorities, config.base_port
    );
    let run_result = if let Some(ref mut stream) = viewer_stream {
        strategies::run(&config, &mut metrics, Some(stream), &stop)
    } else {
        strategies::run(&config, &mut metrics, None, &stop)
    };

    stop.store(true, Ordering::Relaxed);
    let _ = sender_handle.join();

    run_result?;

    let frame = metrics.build_frame(config.strategy, false);
    eprintln!("Total messages: {}", frame.total_messages);
    eprintln!("Total bytes:   {}", frame.total_bytes);
    eprintln!("Elapsed:       {:.2}s", frame.elapsed_sec);
    for s in &frame.latency_stats {
        eprintln!(
            "  Priority {}: count={} P50={}µs P95={}µs P99={}µs",
            s.priority, s.count, s.p50_ns / 1000, s.p95_ns / 1000, s.p99_ns / 1000
        );
    }
    for d in &frame.datarates {
        eprintln!(
            "  Priority {}: {:.0} B/s {:.0} msg/s",
            d.priority, d.bytes_per_sec, d.messages_per_sec
        );
    }
    if let Some(ref mut s) = viewer_stream {
        let _ = reporter::send_frame(s, &frame);
    }
    Ok(())
}
