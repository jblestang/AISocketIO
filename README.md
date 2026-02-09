# AISocketIO – Socket reading strategy benchmark

Benchmark and compare multiple socket reading strategies in Rust on a **single CPU**, with focus on **latency** and **priority**: high-priority sockets (lower datarate) are served before low-priority ones (high datarate).

## Components

| Crate / binary | Description |
|----------------|-------------|
| **protocol** | Shared types and wire format (bincode) for metrics between benchmark and viewer |
| **socket-benchmark** | CLI that runs one strategy and optionally streams metrics to the viewer |
| **metrics-viewer** | Egui GUI that listens for metrics and displays latency/datarate per priority |

## Strategies

- **sync** – Single-threaded non-blocking `recv_from` in priority order (poll-style loop).
- **tokio** – Tokio async runtime, one `UdpSocket` per priority, drained in priority order.
- **mio** – Mio `Poll` for readiness; events processed in priority order (token = priority).
- **epoll** (Linux) – Raw epoll for readiness; recv in priority order.
- **recvmmsg** (Linux) – Epoll + drain loop per socket (placeholder for batch `recvmmsg(2)`).

All strategies use **one UDP socket per priority**. Priorities are named **Critical** (highest), **High**, **Medium**, **Low**, **Background** (lowest). The receiver always drains sockets in that order so that low-datarate, high-priority traffic gets lower latency when mixed with high-datarate, low-priority traffic.

## Build and run

```bash
cargo build --release
```

### Run benchmark only (no viewer)

```bash
# Default: sync, 10s, 3 priorities, base port 10000
./target/release/socket-benchmark

# Choose strategy and duration
./target/release/socket-benchmark -s mio -d 5

# Custom datarates per priority (bytes/sec): high=1M, medium=10M, low=50M
./target/release/socket-benchmark --datarates 1000000,10000000,50000000
```

### Run with metrics viewer

Terminal 1 – start viewer (listens on 18482 by default):

```bash
./target/release/metrics-viewer
# or: ./target/release/metrics-viewer 9999
```

Terminal 2 – run benchmark and send metrics to viewer:

```bash
./target/release/socket-benchmark --viewer 127.0.0.1:18482
```

The viewer shows strategy name, elapsed time, total messages/bytes, and per-priority **latency** (P50/P95/P99 µs, count) and **datarate** (bytes/s, msg/s).

## Options (socket-benchmark)

| Option | Short | Default | Description |
|-------|-------|---------|-------------|
| `--strategy` | `-s` | sync | Strategy: sync, tokio, recvmmsg, epoll, mio |
| `--viewer` | `-v` | (none) | Send metrics to this host:port (e.g. 127.0.0.1:18482) |
| `--base-port` | | 10000 | Base port; sockets use base_port+0, base_port+1, … |
| `--priorities` | `-p` | 3 | Number of priority levels (uses Critical, High, Medium, … up to 5) |
| `--duration-secs` | `-d` | 10 | Run duration in seconds |
| `--datarates` | | 1M,10M,50M | Comma-separated bytes/sec per priority |
| `--payload-size` | | 64 | UDP payload size (bytes) |
| `--report-interval-ms` | | 500 | Interval between metrics frames to viewer (ms) |

## Protocol (benchmark → viewer)

TCP, length-prefixed frames:

- 4 bytes: magic `0x53424D54`
- 1 byte: version
- 4 bytes: payload length (LE)
- N bytes: bincode-serialized `MetricsFrame`

See `protocol` crate and `socket_bench_protocol::MetricsFrame`.

## Tests

```bash
cargo test
```

Unit tests cover protocol round-trip, config, metrics aggregation (percentiles, datarate), payload encode/decode, and reporter frame size.

## Performance report

See [docs/PERFORMANCE_REPORT.md](docs/PERFORMANCE_REPORT.md) for methodology, environment, and main conclusions (latency vs strategy, priority fairness, recommendations).

## License

MIT
