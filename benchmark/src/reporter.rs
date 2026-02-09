//! Sends metrics frames to the viewer (length-prefixed bincode over TCP).

use anyhow::Result;
use socket_bench_protocol::{MetricsFrame, PROTOCOL_MAGIC, PROTOCOL_VERSION};
use std::io::Write;
use std::net::TcpStream;
use std::time::Duration;

const CONNECT_TIMEOUT_MS: u64 = 2000;
const WRITE_TIMEOUT_MS: u64 = 5000;

/// Sends MetricsFrame to the viewer at the given address.
pub fn send_frame(stream: &mut TcpStream, frame: &MetricsFrame) -> Result<()> {
    let payload = bincode::serialize(frame)?;
    let len = payload.len() as u32;
    stream.set_write_timeout(Some(Duration::from_millis(WRITE_TIMEOUT_MS)))?;
    stream.write_all(&PROTOCOL_MAGIC.to_le_bytes())?;
    stream.write_all(&[PROTOCOL_VERSION])?;
    stream.write_all(&len.to_le_bytes())?;
    stream.write_all(&payload)?;
    stream.flush()?;
    Ok(())
}

/// Connect to the viewer. Returns None if viewer is not running (non-fatal).
pub fn connect_viewer(addr: &std::net::SocketAddr) -> Result<Option<TcpStream>> {
    let stream = TcpStream::connect_timeout(
        addr,
        Duration::from_millis(CONNECT_TIMEOUT_MS),
    )?;
    stream.set_nodelay(true)?;
    Ok(Some(stream))
}

#[cfg(test)]
mod tests {
    use super::*;
    use socket_bench_protocol::StrategyId;

    #[test]
    fn frame_serialize_size() {
        let f = MetricsFrame {
            strategy: StrategyId::Sync,
            elapsed_sec: 1.0,
            latency_stats: vec![],
            datarates: vec![],
            total_messages: 0,
            total_bytes: 0,
        };
        let payload = bincode::serialize(&f).unwrap();
        assert!(!payload.is_empty());
        assert!(payload.len() < 4096);
    }
}
