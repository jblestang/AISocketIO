//! Latency and datarate aggregation per priority.

use socket_bench_protocol::{DatarateSample, LatencyStats, MetricsFrame, Priority, StrategyId};
use std::collections::HashMap;
use std::time::Instant;

/// Max samples per priority for percentile computation (rolling window).
const MAX_LATENCY_SAMPLES: usize = 10_000;

/// Per-priority aggregator for latency samples and byte counts.
#[derive(Default)]
pub struct PriorityMetrics {
    /// Latency samples (ns), newest at end; capped at MAX_LATENCY_SAMPLES.
    latencies: Vec<u64>,
    /// Total bytes received in current window (reset each report for live datarate).
    bytes: u64,
    /// Total messages in current window.
    messages: u64,
    /// Cumulative bytes over the whole run (for final summary datarate).
    total_bytes: u64,
    /// Cumulative messages over the whole run.
    total_messages: u64,
    /// Window start for datarate.
    window_start: Option<Instant>,
}

impl PriorityMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one received message and its latency (ns).
    pub fn record(&mut self, latency_ns: u64, payload_len: usize) {
        self.messages += 1;
        self.bytes += payload_len as u64;
        self.total_messages += 1;
        self.total_bytes += payload_len as u64;
        self.latencies.push(latency_ns);
        if self.latencies.len() > MAX_LATENCY_SAMPLES {
            self.latencies.remove(0);
        }
        if self.window_start.is_none() {
            self.window_start = Some(Instant::now());
        }
    }

    /// Compute latency percentiles (P50, P95, P99) and min/max.
    fn latency_stats(&self, priority: Priority) -> LatencyStats {
        let count = self.latencies.len() as u64;
        if self.latencies.is_empty() {
            return LatencyStats {
                priority,
                count: 0,
                p50_ns: 0,
                p95_ns: 0,
                p99_ns: 0,
                min_ns: 0,
                max_ns: 0,
            };
        }
        let mut sorted = self.latencies.clone();
        sorted.sort_unstable();
        let p50 = percentile(&sorted, 0.50);
        let p95 = percentile(&sorted, 0.95);
        let p99 = percentile(&sorted, 0.99);
        LatencyStats {
            priority,
            count,
            p50_ns: p50,
            p95_ns: p95,
            p99_ns: p99,
            min_ns: *sorted.first().unwrap(),
            max_ns: *sorted.last().unwrap(),
        }
    }

    /// Datarate over the window since first sample; resets after call if you want sliding window.
    pub fn datarate_sample(&self, priority: Priority, now: Instant) -> Option<DatarateSample> {
        let start = self.window_start?;
        let window_sec = now.duration_since(start).as_secs_f64();
        if window_sec <= 0.0 {
            return None;
        }
        Some(DatarateSample {
            priority,
            bytes_per_sec: self.bytes as f64 / window_sec,
            messages_per_sec: self.messages as f64 / window_sec,
            window_sec,
        })
    }

    /// Reset byte/message counters and window (call periodically for sliding datarate).
    pub fn reset_window(&mut self) {
        self.bytes = 0;
        self.messages = 0;
        self.window_start = Some(Instant::now());
    }

    /// Datarate over the full run (uses cumulative totals). Use for final summary.
    pub fn datarate_over_run(&self, priority: Priority, elapsed_sec: f64) -> Option<DatarateSample> {
        if elapsed_sec <= 0.0 {
            return None;
        }
        Some(DatarateSample {
            priority,
            bytes_per_sec: self.total_bytes as f64 / elapsed_sec,
            messages_per_sec: self.total_messages as f64 / elapsed_sec,
            window_sec: elapsed_sec,
        })
    }
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (p * (sorted.len() as f64 - 1.0)).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Aggregates metrics for all priorities and builds MetricsFrame.
pub struct MetricsAggregator {
    per_priority: HashMap<Priority, PriorityMetrics>,
    total_messages: u64,
    total_bytes: u64,
    start: Instant,
}

impl MetricsAggregator {
    pub fn new() -> Self {
        Self {
            per_priority: HashMap::new(),
            total_messages: 0,
            total_bytes: 0,
            start: Instant::now(),
        }
    }

    pub fn record(&mut self, priority: Priority, latency_ns: u64, payload_len: usize) {
        self.total_messages += 1;
        self.total_bytes += payload_len as u64;
        self.per_priority
            .entry(priority)
            .or_insert_with(PriorityMetrics::new)
            .record(latency_ns, payload_len);
    }

    /// Build a MetricsFrame for the given strategy. Optionally reset per-priority windows.
    /// When reset_windows is false (e.g. final summary), datarates use run-average; otherwise sliding window.
    pub fn build_frame(&mut self, strategy: StrategyId, reset_windows: bool) -> MetricsFrame {
        let elapsed_sec = self.start.elapsed().as_secs_f64();
        let now = Instant::now();
        let mut latency_stats: Vec<LatencyStats> = self
            .per_priority
            .iter()
            .map(|(&p, m)| m.latency_stats(p))
            .collect();
        latency_stats.sort_by_key(|s| s.priority);
        let mut datarates: Vec<DatarateSample> = if reset_windows {
            self.per_priority
                .iter()
                .filter_map(|(&p, m)| m.datarate_sample(p, now))
                .collect()
        } else {
            self.per_priority
                .iter()
                .filter_map(|(&p, m)| m.datarate_over_run(p, elapsed_sec))
                .collect()
        };
        datarates.sort_by_key(|d| d.priority);
        if reset_windows {
            for m in self.per_priority.values_mut() {
                m.reset_window();
            }
        }
        MetricsFrame {
            strategy,
            elapsed_sec,
            latency_stats,
            datarates,
            total_messages: self.total_messages,
            total_bytes: self.total_bytes,
        }
    }
}

impl Default for MetricsAggregator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_empty() {
        let s: Vec<u64> = vec![];
        assert_eq!(percentile(&s, 0.5), 0);
    }

    #[test]
    fn percentile_single() {
        assert_eq!(percentile(&[100], 0.5), 100);
    }

    #[test]
    fn percentile_sorted() {
        let s = vec![10, 20, 30, 40, 50];
        assert_eq!(percentile(&s, 0.0), 10);
        assert_eq!(percentile(&s, 0.5), 30);
        assert_eq!(percentile(&s, 1.0), 50);
    }

    #[test]
    fn priority_metrics_latency_stats() {
        use socket_bench_protocol::Priority;
        let mut m = PriorityMetrics::new();
        m.record(100, 64);
        m.record(200, 64);
        m.record(300, 64);
        let s = m.latency_stats(Priority::Critical);
        assert_eq!(s.count, 3);
        assert_eq!(s.min_ns, 100);
        assert_eq!(s.max_ns, 300);
    }
}
