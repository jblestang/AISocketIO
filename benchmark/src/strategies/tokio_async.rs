//! Tokio async strategy: one UdpSocket per priority, poll in priority order.
//! Uses tokio::net::UdpSocket and a single task that checks readiness in priority order.

use crate::config::Config;
use crate::metrics::MetricsAggregator;
use crate::reporter;
use crate::sender::{decode_payload, latency_ns, MIN_PAYLOAD_LEN};
use crate::strategies::recv_timestamp_ns;
use anyhow::Result;
use socket_bench_protocol::StrategyId;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket as TokioUdpSocket;

pub fn run(
    config: &Config,
    metrics: &mut MetricsAggregator,
    viewer_stream: Option<&mut std::net::TcpStream>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        run_async(config, metrics, viewer_stream, stop).await
    })
}

async fn run_async(
    config: &Config,
    metrics: &mut MetricsAggregator,
    mut viewer_stream: Option<&mut std::net::TcpStream>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    let mut sockets: Vec<TokioUdpSocket> = Vec::with_capacity(config.num_priorities as usize);
    for p in 0..config.num_priorities {
        let addr = format!("127.0.0.1:{}", config.base_port + p as u16);
        let sock = TokioUdpSocket::bind(addr).await?;
        sockets.push(sock);
    }

    let mut buf = vec![0u8; config.payload_size.max(MIN_PAYLOAD_LEN)];
    let deadline = Instant::now() + config.duration;
    let mut last_report = Instant::now();

    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        let mut received_any = false;
        for sock in sockets.iter_mut() {
            loop {
                match sock.try_recv_from(&mut buf) {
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
            tokio::time::sleep(Duration::from_micros(10)).await;
        }
        if last_report.elapsed() >= config.report_interval {
            let frame = metrics.build_frame(StrategyId::Tokio, true);
            if let Some(ref mut s) = viewer_stream {
                let _ = reporter::send_frame(s, &frame);
            }
            last_report = Instant::now();
        }
    }
    Ok(())
}
