//! Load generator: sends UDP packets with timestamps to each priority socket.
//! Payload: 1 byte priority index (see Priority::index()), 8 bytes send timestamp (nanos since Unix epoch), rest padding.

use socket_bench_protocol::Priority;
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const PRIORITY_OFFSET: usize = 0;
pub const TIMESTAMP_OFFSET: usize = 1;
pub const TIMESTAMP_BYTES: usize = 8;
pub const MIN_PAYLOAD_LEN: usize = PRIORITY_OFFSET + 1 + TIMESTAMP_BYTES; // 9

/// Builds a payload for the given priority. Caller provides buffer of at least MIN_PAYLOAD_LEN.
pub fn encode_payload(buf: &mut [u8], priority: Priority) {
    assert!(buf.len() >= MIN_PAYLOAD_LEN);
    buf[PRIORITY_OFFSET] = priority.index();
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos() as u64;
    buf[TIMESTAMP_OFFSET..TIMESTAMP_OFFSET + TIMESTAMP_BYTES].copy_from_slice(&ts.to_le_bytes());
}

/// Parses priority and send timestamp from payload. Returns (priority, send_ts_ns).
pub fn decode_payload(payload: &[u8]) -> Option<(Priority, u64)> {
    if payload.len() < MIN_PAYLOAD_LEN {
        return None;
    }
    let priority = Priority::from_index(payload[PRIORITY_OFFSET]).unwrap_or(Priority::Background);
    let ts = u64::from_le_bytes(
        payload[TIMESTAMP_OFFSET..TIMESTAMP_OFFSET + TIMESTAMP_BYTES]
            .try_into()
            .ok()?,
    );
    Some((priority, ts))
}

/// Compute latency in nanoseconds: receive_ts_ns - send_ts_ns (both since Unix epoch).
pub fn latency_ns(recv_ts_ns: u64, send_ts_ns: u64) -> u64 {
    recv_ts_ns.saturating_sub(send_ts_ns)
}

/// Spawns a sender thread that sends to `addrs` (one per priority) at given datarates (bytes/sec).
/// Stops when `stop` is set to true.
pub fn spawn_sender(
    addrs: Vec<std::net::SocketAddr>,
    datarate_per_priority: Vec<f64>,
    payload_size: usize,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    assert!(payload_size >= MIN_PAYLOAD_LEN);
    thread::spawn(move || {
        let sock = UdpSocket::bind("127.0.0.1:0").expect("sender bind");
        sock.set_nonblocking(false).expect("set_blocking");
        let mut buf = vec![0u8; payload_size];
        let mut next_send = vec![std::time::Instant::now(); addrs.len()];
        let mut bytes_sent = vec![0u64; addrs.len()];
        let interval = Duration::from_millis(1);
        while !stop.load(Ordering::Relaxed) {
            let now = std::time::Instant::now();
            for (p, (&addr, &target_bps)) in addrs.iter().zip(datarate_per_priority.iter()).enumerate() {
                if target_bps <= 0.0 {
                    continue;
                }
                let Some(priority) = socket_bench_protocol::Priority::from_index(p as u8) else {
                    continue;
                };
                let target_interval = (payload_size as f64 / target_bps) as f64;
                let target_duration = Duration::from_secs_f64(target_interval);
                while next_send[p] <= now {
                    encode_payload(&mut buf, priority);
                    let _ = sock.send_to(&buf, addr);
                    bytes_sent[p] += payload_size as u64;
                    next_send[p] += target_duration;
                }
            }
            thread::sleep(interval);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_payload() {
        use socket_bench_protocol::Priority;
        let mut buf = [0u8; 64];
        encode_payload(&mut buf, Priority::Medium);
        let (p, ts) = decode_payload(&buf).unwrap();
        assert_eq!(p, Priority::Medium);
        assert!(ts > 0);
    }

    #[test]
    fn decode_short_payload() {
        assert!(decode_payload(&[0, 1, 2]).is_none());
    }

    #[test]
    fn latency_ns_positive() {
        assert_eq!(latency_ns(1000, 500), 500);
    }
}
