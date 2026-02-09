//! Recvmmsg strategy: Linux epoll for readiness, then drain each socket in priority order.
//! Uses recv() in a tight loop per socket; can be extended to use recvmmsg(2) for batch receive
//! to reduce syscalls under high load.

use crate::config::Config;
use crate::metrics::MetricsAggregator;
use crate::reporter;
use crate::sender::{decode_payload, latency_ns, MIN_PAYLOAD_LEN};
use crate::strategies::recv_timestamp_ns;
use anyhow::Result;
use nix::sys::epoll::{epoll_create, epoll_ctl, epoll_wait, EpollEvent, EpollFlags, EpollOp};
use socket_bench_protocol::StrategyId;
use std::net::UdpSocket;
use std::os::unix::io::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_EVENTS: usize = 64;
const DRAIN_LOOP_MAX: usize = 64;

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

    let epoll_fd = epoll_create()?;
    for (p, sock) in sockets.iter().enumerate() {
        let fd = sock.as_raw_fd();
        epoll_ctl(
            epoll_fd,
            EpollOp::EpollCtlAdd,
            fd,
            Some(&mut EpollEvent::new(EpollFlags::EPOLLIN, p as u64)),
        )?;
    }

    let mut events = vec![EpollEvent::empty(); MAX_EVENTS];
    let mut buf = vec![0u8; config.payload_size.max(MIN_PAYLOAD_LEN)];
    let deadline = Instant::now() + config.duration;
    let mut last_report = Instant::now();

    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        let n_ready = epoll_wait(epoll_fd, &mut events, 100)?;
        let mut priority_order: Vec<usize> = (0..n_ready).map(|i| events[i].data() as usize).collect();
        priority_order.sort_unstable();
        for idx in priority_order {
            let sock = &mut sockets[idx];
            for _ in 0..DRAIN_LOOP_MAX {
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
            let frame = metrics.build_frame(StrategyId::Recvmmsg, true);
            if let Some(ref mut s) = viewer_stream {
                let _ = reporter::send_frame(s, &frame);
            }
            last_report = Instant::now();
        }
    }
    Ok(())
}
