//! Egui viewer for socket benchmark: listens for metrics frames and displays
//! latency and datarate per priority with a latency chart.

use eframe::egui;
use socket_bench_protocol::{
    DatarateSample, LatencyStats, MetricsFrame, Priority, PROTOCOL_MAGIC, PROTOCOL_VERSION,
};
use std::collections::VecDeque;
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const DEFAULT_PORT: u16 = 18482;
/// Keep up to this many frames (at ~2/s = 500ms report interval → 15 s of data).
const FRAME_HISTORY_LEN: usize = 30;
/// Aggregate over the last N frames for display (smoother, longer timeframe).
const AGGREGATION_WINDOW: usize = 20;

fn main() -> eframe::Result<()> {
    let port = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_PORT);
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).expect("bind viewer");
    listener.set_nonblocking(true).expect("nonblocking");
    eprintln!("Metrics viewer listening on port {}", port);
    eprintln!("Run socket-benchmark with --viewer 127.0.0.1:{}", port);

    let frame_history: Arc<Mutex<VecDeque<MetricsFrame>>> = Arc::new(Mutex::new(VecDeque::new()));
    let frame_history_clone = frame_history.clone();
    let running = Arc::new(AtomicBool::new(true));
    let running_clone = running.clone();
    let _receiver = thread::spawn(move || {
        let mut stream: Option<TcpStream> = None;
        while running_clone.load(Ordering::Relaxed) {
            if stream.is_none() {
                if let Ok((s, _)) = listener.accept() {
                    // Long timeout so we receive full frames (benchmark sends every ~500ms)
                    s.set_read_timeout(Some(Duration::from_secs(5))).ok();
                    s.set_nonblocking(false).ok();
                    stream = Some(s);
                }
                thread::sleep(Duration::from_millis(100));
                continue;
            }
            let s = stream.as_mut().unwrap();
            match read_frame(s) {
                Ok(Some(frame)) => {
                    if let Ok(mut guard) = frame_history_clone.lock() {
                        guard.push_back(frame);
                        while guard.len() > FRAME_HISTORY_LEN {
                            guard.pop_front();
                        }
                    }
                }
                Ok(None) => { /* bad magic/version, keep connection and try again */ }
                Err(e) => {
                    if e.kind() == std::io::ErrorKind::TimedOut {
                        // Benchmark likely stopped; drop so next run can connect
                        stream = None;
                    } else if e.kind() != std::io::ErrorKind::WouldBlock {
                        stream = None;
                    }
                }
            }
        }
    });

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Socket Benchmark Metrics",
        options,
        Box::new(move |_cc| Ok(Box::new(ViewerApp::new(frame_history, running)))),
    )
}

fn strong(ui: &mut egui::Ui, text: impl ToString) {
    ui.strong(egui::RichText::new(text.to_string()));
}

/// Merge the last `n` frames into one: latency stats aggregated per priority (count-weighted
/// percentiles, min/max), datarates averaged. Uses latest frame for strategy/totals.
fn aggregate_frames(frames: &[MetricsFrame], n: usize) -> Option<MetricsFrame> {
    let take = n.min(frames.len());
    if take == 0 {
        return None;
    }
    let start = frames.len().saturating_sub(take);
    let window = &frames[start..];

    use std::collections::HashMap;
    let mut latency_by_priority: HashMap<Priority, (u64, u64, u64, u64, u64, u64)> =
        HashMap::new();
    for f in window {
        for s in &f.latency_stats {
            let e = latency_by_priority.entry(s.priority).or_insert((0, 0, 0, u64::MAX, 0, 0));
            e.0 += s.count;
            e.1 += s.p50_ns * s.count;
            e.2 += s.p95_ns * s.count;
            e.3 = e.3.min(s.min_ns);
            e.4 = e.4.max(s.max_ns);
            e.5 += s.p99_ns * s.count;
        }
    }
    let mut latency_stats: Vec<LatencyStats> = latency_by_priority
        .into_iter()
        .map(|(priority, (count, sum50, sum95, min_ns, max_ns, sum99))| LatencyStats {
            priority,
            count,
            p50_ns: if count > 0 { sum50 / count } else { 0 },
            p95_ns: if count > 0 { sum95 / count } else { 0 },
            p99_ns: if count > 0 { sum99 / count } else { 0 },
            min_ns: if min_ns == u64::MAX { 0 } else { min_ns },
            max_ns,
        })
        .collect();
    latency_stats.sort_by_key(|s| s.priority);

    let mut datarate_by_priority: HashMap<Priority, (f64, f64, usize)> = HashMap::new();
    for f in window {
        for d in &f.datarates {
            let e = datarate_by_priority.entry(d.priority).or_insert((0.0, 0.0, 0));
            e.0 += d.bytes_per_sec;
            e.1 += d.messages_per_sec;
            e.2 += 1;
        }
    }
    let window_sec = window
        .last()
        .zip(window.first())
        .map(|(a, b)| (a.elapsed_sec - b.elapsed_sec).max(0.01))
        .unwrap_or(1.0);
    let mut datarates: Vec<DatarateSample> = datarate_by_priority
        .into_iter()
        .map(|(priority, (b, m, n))| DatarateSample {
            priority,
            bytes_per_sec: if n > 0 { b / n as f64 } else { 0.0 },
            messages_per_sec: if n > 0 { m / n as f64 } else { 0.0 },
            window_sec,
        })
        .collect();
    datarates.sort_by_key(|d| d.priority);

    let last = window.last().unwrap();
    Some(MetricsFrame {
        strategy: last.strategy,
        elapsed_sec: last.elapsed_sec,
        latency_stats,
        datarates,
        total_messages: last.total_messages,
        total_bytes: last.total_bytes,
    })
}

/// Box plot: latency distribution per priority (min, P50, P95, P99, max). Y in µs.
fn latency_chart(ui: &mut egui::Ui, stats: &[LatencyStats]) {
    if stats.is_empty() {
        return;
    }
    let chart_height = 200.0_f32;
    let box_width = 36.0_f32;
    let group_width = 80.0_f32;
    let total_width = stats.len() as f32 * group_width + 60.0;
    let (rect, _) = ui.allocate_exact_size(
        egui::vec2(total_width, chart_height + 50.0),
        egui::Sense::hover(),
    );
    let chart_rect = rect.shrink2(egui::vec2(40.0, 40.0));
    let max_ns = stats
        .iter()
        .map(|s| s.max_ns)
        .max()
        .unwrap_or(1) as f64;
    let max_y = (max_ns / 1000.0).max(1.0) as f32;

    let to_y = |ns: u64| {
        let us = (ns as f64 / 1000.0) as f32;
        chart_rect.bottom() - (us / max_y) * chart_rect.height()
    };

    let stroke = egui::Stroke::new(1.5, ui.visuals().text_color());
    let painter = ui.painter_at(rect);

    for (i, s) in stats.iter().enumerate() {
        let cx = chart_rect.left() + (i as f32 + 0.5) * group_width;
        let left = cx - box_width / 2.0;
        let right = cx + box_width / 2.0;

        let y_min = to_y(s.min_ns);
        let y_p50 = to_y(s.p50_ns);
        let y_max = to_y(s.max_ns);

        // Whiskers: min to Q1 (bottom), Q3 to max (top)
        let q1 = (s.min_ns + s.p50_ns) / 2;
        let q3 = (s.p95_ns + s.p99_ns) / 2;
        let y_q1 = to_y(q1);
        let y_q3 = to_y(q3);

        painter.line_segment([egui::pos2(cx, y_min), egui::pos2(cx, y_q1)], stroke);
        painter.line_segment([egui::pos2(cx, y_q3), egui::pos2(cx, y_max)], stroke);
        painter.line_segment([egui::pos2(left, y_min), egui::pos2(right, y_min)], stroke);
        painter.line_segment([egui::pos2(left, y_max), egui::pos2(right, y_max)], stroke);

        let box_fill = egui::Color32::from_rgb(0x44, 0x88, 0xcc).linear_multiply(0.25);
        let box_rect = egui::Rect::from_min_max(
            egui::pos2(left, y_q3),
            egui::pos2(right, y_q1),
        );
        painter.rect_filled(box_rect, 2.0, box_fill);
        painter.rect_stroke(box_rect, 2.0, stroke);

        let median_stroke = egui::Stroke::new(2.0, egui::Color32::from_rgb(0x22, 0x55, 0x88));
        painter.line_segment([egui::pos2(left, y_p50), egui::pos2(right, y_p50)], median_stroke);

        let label_pos = egui::pos2(cx, chart_rect.bottom() + 8.0);
        painter.text(
            label_pos,
            egui::Align2::CENTER_TOP,
            format!("{}", s.priority),
            egui::FontId::proportional(11.0),
            ui.visuals().text_color(),
        );
    }

    painter.line_segment(
        [chart_rect.left_bottom(), chart_rect.right_bottom()],
        ui.visuals().widgets.noninteractive.bg_stroke,
    );
    painter.line_segment(
        [chart_rect.left_bottom(), chart_rect.left_top()],
        ui.visuals().widgets.noninteractive.bg_stroke,
    );
    painter.text(
        egui::pos2(chart_rect.left() - 4.0, chart_rect.center().y),
        egui::Align2::RIGHT_CENTER,
        "latency (µs)",
        egui::FontId::proportional(10.0),
        ui.visuals().text_color(),
    );

    ui.add_space(4.0);
    ui.label("Box: Q1–Q3 (approx)  |  thick line: median (P50)  |  whiskers: min–max");
}

fn read_frame(stream: &mut TcpStream) -> std::io::Result<Option<MetricsFrame>> {
    let mut magic = [0u8; 4];
    stream.read_exact(&mut magic)?;
    if u32::from_le_bytes(magic) != PROTOCOL_MAGIC {
        return Ok(None);
    }
    let mut ver = [0u8; 1];
    stream.read_exact(&mut ver)?;
    if ver[0] != PROTOCOL_VERSION {
        return Ok(None);
    }
    let mut len_b = [0u8; 4];
    stream.read_exact(&mut len_b)?;
    let len = u32::from_le_bytes(len_b) as usize;
    if len > 1_000_000 {
        return Ok(None);
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    let frame: MetricsFrame = bincode::deserialize(&payload).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode decode")
    })?;
    Ok(Some(frame))
}

struct ViewerApp {
    frame_history: Arc<Mutex<VecDeque<MetricsFrame>>>,
    running: Arc<AtomicBool>,
}

impl ViewerApp {
    fn new(frame_history: Arc<Mutex<VecDeque<MetricsFrame>>>, running: Arc<AtomicBool>) -> Self {
        Self {
            frame_history,
            running,
        }
    }
}

impl eframe::App for ViewerApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Socket Benchmark Metrics");
            ui.add_space(8.0);
            let frames: Vec<MetricsFrame> = match self.frame_history.lock() {
                Ok(guard) => guard.iter().cloned().collect(),
                Err(_) => vec![],
            };
            let n = AGGREGATION_WINDOW.min(frames.len());
            let frame = aggregate_frames(&frames, n);
            match &frame {
                None => {
                    ui.label("Waiting for benchmark to connect...");
                    ui.add_space(4.0);
                    ui.label("1. Start this viewer first.");
                    ui.label("2. Run: socket-benchmark --viewer 127.0.0.1:18482");
                }
                Some(f) => {
                    let window_sec = if frames.len() >= 2 {
                        let first = frames.len().saturating_sub(n);
                        (f.elapsed_sec - frames.get(first).map(|x| x.elapsed_sec).unwrap_or(0.0)).max(0.01)
                    } else {
                        f.elapsed_sec
                    };
                    ui.horizontal(|ui| {
                        ui.label("Strategy:");
                        ui.monospace(format!("{:?}", f.strategy));
                        ui.label("Elapsed:");
                        ui.monospace(format!("{:.2}s", f.elapsed_sec));
                        ui.label("Messages:");
                        ui.monospace(format!("{}", f.total_messages));
                        ui.label("Bytes:");
                        ui.monospace(format!("{}", f.total_bytes));
                    });
                    ui.label(
                        egui::RichText::new(format!(
                            "Aggregated over last {:.1} s ({} frames) — smoother, longer timeframe",
                            window_sec, n
                        ))
                        .small(),
                    );
                    ui.add_space(8.0);
                    latency_chart(ui, &f.latency_stats);
                    ui.add_space(8.0);
                    egui::Grid::new("latency_grid").num_columns(5).show(ui, |ui| {
                        strong(ui, "Priority");
                        strong(ui, "P50 (µs)");
                        strong(ui, "P95 (µs)");
                        strong(ui, "P99 (µs)");
                        strong(ui, "Count");
                        ui.end_row();
                        for s in &f.latency_stats {
                            ui.label(format!("{}", s.priority));
                            ui.monospace(format!("{:.2}", s.p50_ns as f64 / 1000.0));
                            ui.monospace(format!("{:.2}", s.p95_ns as f64 / 1000.0));
                            ui.monospace(format!("{:.2}", s.p99_ns as f64 / 1000.0));
                            ui.monospace(format!("{}", s.count));
                            ui.end_row();
                        }
                    });
                    ui.add_space(8.0);
                    egui::Grid::new("datarate_grid").num_columns(3).show(ui, |ui| {
                        strong(ui, "Priority");
                        strong(ui, "Bytes/s");
                        strong(ui, "Msg/s");
                        ui.end_row();
                        for d in &f.datarates {
                            ui.label(format!("{}", d.priority));
                            ui.monospace(format!("{:.0}", d.bytes_per_sec));
                            ui.monospace(format!("{:.0}", d.messages_per_sec));
                            ui.end_row();
                        }
                    });
                }
            }
        });
        ctx.request_repaint_after(Duration::from_millis(500));
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.running.store(false, Ordering::Relaxed);
    }
}
