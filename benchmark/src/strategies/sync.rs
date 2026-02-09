//! Synchronous blocking strategy: one thread per socket, or single-threaded poll.
//! This implementation uses a single thread with std::net::UdpSocket::recv and
//! non-blocking poll in priority order (check high-priority sockets first).

use crate::config::Config;
use crate::metrics::MetricsAggregator;
use crate::reporter;
use crate::sender::{decode_payload, latency_ns, MIN_PAYLOAD_LEN};
use crate::strategies::recv_timestamp_ns;
use anyhow::Result;
use socket_bench_protocol::StrategyId;
use std::net::UdpSocket;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn run(
    config: &Config,
    metrics: &mut MetricsAggregator,
    mut viewer_stream: Option<&mut std::net::TcpStream>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    let mut sockets: Vec<UdpSocket> = (0..config.num_priorities)
        .map(|p| {
            let addr = format!("127.0.0.1:{}", config.base_port + p as u16);
            let s = UdpSocket::bind(addr).expect("bind");
            s.set_nonblocking(true).expect("nonblocking");
            s
        })
        .collect();

    let mut buf = vec![0u8; config.payload_size.max(MIN_PAYLOAD_LEN)];
    let report_interval = config.report_interval;
    let deadline = Instant::now() + config.duration;
    let mut last_report = Instant::now();

    while Instant::now() < deadline && !stop.load(std::sync::atomic::Ordering::Relaxed) {
        let mut received_any = false;
        for (_priority, sock) in sockets.iter_mut().enumerate() {
            loop {
                match sock.recv_from(&mut buf) {
                    Ok((n, _)) => {
                        received_any = true;
                        if n >= MIN_PAYLOAD_LEN {
                            if let Some((p, send_ts)) = decode_payload(&buf[..n]) {
                                let recv_ts = recv_timestamp_ns();
                                let lat = latency_ns(recv_ts, send_ts);
                                metrics.record(p, lat, n);
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e.into()),
                }
            }
        }
        if !received_any {
            std::thread::sleep(Duration::from_micros(10));
        }
        if last_report.elapsed() >= report_interval {
            let frame = metrics.build_frame(StrategyId::Sync, true);
            if let Some(ref mut s) = viewer_stream {
                let _ = reporter::send_frame(s, &frame);
            }
            last_report = Instant::now();
        }
    }
    Ok(())
}
