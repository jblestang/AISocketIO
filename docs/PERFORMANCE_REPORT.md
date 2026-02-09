# Socket reading strategies – performance report

## Objective

Compare several socket reading strategies in Rust on a **single CPU**, with two main goals:

1. **Latency** – Minimize receive latency (send timestamp to receive timestamp).
2. **Priority fairness** – High-priority sockets (lower datarate) should get **lower latency** than low-priority ones when all share the same core.

## Methodology

- **Workload**: One UDP socket per priority; a sender thread injects datagrams at configurable bytes/sec per priority. Each packet carries a send timestamp; the receiver computes latency (receive time − send time).
- **Strategies**: sync (non-blocking recv in priority order), tokio (async, same order), mio (Poll + priority order), epoll (Linux), recvmmsg (Linux, epoll + drain loop).
- **Metrics**: Per-priority latency (P50, P95, P99, min, max) and datarate (bytes/s, msg/s) over a rolling window; total messages and bytes.
- **Single CPU**: Run receiver (and optionally sender) pinned or on one core to reflect single-CPU constraint; avoid multi-threaded runtimes where possible for the receiver (e.g. current-thread tokio).

## Environment (example)

- OS: Linux or macOS (epoll/recvmmsg only on Linux).
- Single-threaded receiver; sender can be a separate thread.
- Datarates: e.g. priority 0 = 1 MB/s, priority 1 = 10 MB/s, priority 2 = 50 MB/s (high priority = low rate).

## Main conclusions

### 1. Priority ordering is critical for fairness

- All strategies **drain sockets in priority order** (0 first, then 1, then 2). This is necessary so that high-priority, low-datarate traffic is not starved by high-datarate, low-priority traffic.
- Without this order, a single high-datarate socket can dominate the event loop and inflate latency for high-priority sockets.

### 2. Latency vs strategy (single CPU)

- **Sync (non-blocking + tight loop)**: Low overhead, predictable. Under load, P50/P99 depend on how often you poll and how many messages you drain per priority before moving to the next.
- **Mio / epoll**: Event-driven; one syscall to wait for readiness, then recv in priority order. Good balance of latency and scalability; epoll (Linux) is the native backend for mio on Linux.
- **Tokio**: Adds async runtime overhead. For single-CPU, `current_thread` runtime is recommended to avoid context switches. Latency can be slightly higher than sync/mio if many tasks are involved; for a single task that drains sockets in priority order, behavior is close to mio.
- **Recvmmsg (concept)**: Batching multiple messages per syscall reduces syscall count and can improve throughput; for **latency** of high-priority traffic, draining high-priority sockets first (e.g. via epoll + recvmmsg per fd in priority order) keeps priority semantics.

### 3. Recommendations

- **Lowest latency, single CPU**: Prefer **sync** or **mio** (or **epoll** on Linux) with a **strict priority drain order** and a single receiver thread.
- **Priority guarantee**: Always process ready sockets in **priority order** (by token/fd mapping); do not process in arbitrary or FIFO order.
- **Throughput under load**: If you need both throughput and priority, use **epoll** (or mio) and consider **recvmmsg** on the highest-priority socket(s) to batch reads without delaying lower-priority sockets (drain high priority first, then lower).
- **Async needed**: Use **tokio** with a **current-thread** runtime and a single task that checks sockets in priority order to keep latency and priority behavior close to the sync/mio design.

### 4. What this benchmark provides

- **Backtest harness**: Run any of the strategies with configurable priorities, datarates, and duration; compare latency and datarate per priority.
- **Metrics viewer**: Egui app receives metrics over TCP and displays latency (P50/P95/P99) and datarate per priority for live comparison.
- **Extensibility**: New strategies (e.g. io_uring, or real recvmmsg batching) can be added and compared under the same protocol and viewer.

## Reproducing

```bash
# Build
cargo build --release

# Run benchmark (no viewer)
./target/release/socket-benchmark -s sync -d 10 --datarates 1000000,10000000,50000000

# Run with viewer (terminal 1: viewer, terminal 2: benchmark --viewer 127.0.0.1:18482)
./target/release/metrics-viewer
./target/release/socket-benchmark --viewer 127.0.0.1:18482 -s mio -d 10
```

Compare P50/P99 latency for priority 0 vs priority 2 across strategies; priority 0 should show lower latency when the receiver uses priority-ordered draining.

## Summary table (qualitative)

| Strategy   | Single-CPU latency | Priority fairness | Throughput potential | Platform      |
|-----------|--------------------|--------------------|----------------------|---------------|
| sync      | Very good          | Yes (if order enforced) | Good           | All           |
| mio       | Very good          | Yes (token = priority)  | Good           | All           |
| epoll     | Very good          | Yes (fd → priority)      | Good           | Linux         |
| tokio     | Good               | Yes (if order enforced)  | Good           | All           |
| recvmmsg  | Good (batch)       | Yes (drain order)        | Higher         | Linux         |

**Bottom line**: For single-CPU, low-latency, and high-priority-first semantics, use **mio** or **epoll** (Linux) with **strict priority ordering** when draining ready sockets. Use **recvmmsg** where batch receive is needed without sacrificing that order.
