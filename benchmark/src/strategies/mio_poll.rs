//! Mio strategy: non-blocking sockets with mio::Poll, process events in priority order.

use crate::config::Config;
use crate::metrics::MetricsAggregator;
use crate::reporter;
use crate::sender::{decode_payload, latency_ns, MIN_PAYLOAD_LEN};
use crate::strategies::recv_timestamp_ns;
use anyhow::Result;
use mio::net::UdpSocket as MioUdpSocket;
use mio::{Events, Interest, Poll, Token};
use socket_bench_protocol::StrategyId;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_EVENTS: usize = 64;

pub fn run(
    config: &Config,
    metrics: &mut MetricsAggregator,
    mut viewer_stream: Option<&mut std::net::TcpStream>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(MAX_EVENTS);
    let mut sockets: Vec<MioUdpSocket> = Vec::with_capacity(config.num_priorities as usize);
    let mut token_to_priority: HashMap<Token, u8> = HashMap::new();

    for p in 0..config.num_priorities {
        let addr: SocketAddr = format!("127.0.0.1:{}", config.base_port + p as u16).parse()?;
        let mut sock = MioUdpSocket::bind(addr)?;
        let token = Token(p as usize);
        poll.registry()
            .register(&mut sock, token, Interest::READABLE)?;
        sockets.push(sock);
        token_to_priority.insert(token, p);
    }

    let mut buf = vec![0u8; config.payload_size.max(MIN_PAYLOAD_LEN)];
    let deadline = Instant::now() + config.duration;
    let mut last_report = Instant::now();

    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        poll.poll(&mut events, Some(Duration::from_micros(100)))?;
        let mut tokens_ready: Vec<Token> = events.iter().map(|e| e.token()).collect();
        tokens_ready.sort_by_key(|t| t.0);
        for token in tokens_ready {
            let priority = match token_to_priority.get(&token) {
                Some(&p) => p,
                None => continue,
            };
            let sock = &mut sockets[priority as usize];
            loop {
                match sock.recv_from(&mut buf) {
                    Ok((n, _)) => {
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
        if last_report.elapsed() >= config.report_interval {
            let frame = metrics.build_frame(StrategyId::Mio, true);
            if let Some(ref mut s) = viewer_stream {
                let _ = reporter::send_frame(s, &frame);
            }
            last_report = Instant::now();
        }
    }
    Ok(())
}
