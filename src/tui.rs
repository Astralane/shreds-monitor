use crate::stats::{SourceKind, StatsRegistry};
use crossterm::{
    event::{self, Event, KeyCode, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Style},
    widgets::{Block, Borders, Cell, Row, Table},
};
use std::io::{self, Stdout};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

pub struct Tui {
    terminal: Terminal<CrosstermBackend<Stdout>>,
    stats: Arc<Mutex<StatsRegistry>>,
    settle_duration: std::time::Duration,
    started_at: Instant,
    started_wall: chrono::DateTime<chrono::Local>,
}

fn fmt_num(n: u64) -> String {
    let s = n.to_string();
    let mut result = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            result.push('\'');
        }
        result.push(c);
    }
    result
}

fn fmt_float_us(v: f64) -> String {
    fmt_num(v as u64)
}

fn fmt_ms(v: Option<f64>) -> String {
    match v {
        Some(x) => format!("{:.2}", x),
        None => "-".into(),
    }
}

fn fmt_duration(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{}h {:02}m {:02}s", h, m, s)
    } else if m > 0 {
        format!("{}m {:02}s", m, s)
    } else {
        format!("{}s", s)
    }
}

const SHRED_HEADERS: [&str; 15] = [
    "Source",
    "Probe Host",
    "Ping (ms)",
    "PPS",
    "Total",
    "Unique",
    "Data",
    "Broken",
    "Missed",
    "TXs",
    "First (%)",
    "Avg Lag (µs)",
    "Med Lag (µs)",
    "Avg Desh (µs)",
    "P99 Desh (µs)",
];

const SIG_HEADERS: [&str; 12] = [
    "Source",
    "Kind",
    "Probe Host",
    "Ping (ms)",
    "PPS",
    "Sigs Seen",
    "First (%)",
    "Avg Lag (µs)",
    "P50 Lag (µs)",
    "P99 Lag (µs)",
    "SrvLag P50 (ms)",
    "SrvLag P99 (ms)",
];

impl Tui {
    pub fn new(stats: Arc<Mutex<StatsRegistry>>, settle_duration: std::time::Duration) -> io::Result<Self> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide)?;
        let backend = CrosstermBackend::new(stdout);
        let mut terminal = Terminal::new(backend)?;
        terminal.clear()?;
        Ok(Self {
            terminal,
            stats,
            settle_duration,
            started_at: Instant::now(),
            started_wall: chrono::Local::now(),
        })
    }

    pub async fn run(mut self, cancel: CancellationToken) {
        loop {
            if cancel.is_cancelled() {
                break;
            }
            let _ = self.draw();

            let got_quit = tokio::task::block_in_place(|| {
                if event::poll(Duration::from_secs(1)).unwrap_or(false) {
                    if let Ok(Event::Key(key)) = event::read() {
                        return key.code == KeyCode::Char('c')
                            && key.modifiers.contains(KeyModifiers::CONTROL);
                    }
                }
                false
            });

            if got_quit {
                cancel.cancel();
                break;
            }
        }
        self.cleanup();
    }

    fn build_shred_rows(&self) -> Vec<Vec<String>> {
        let stats = self.stats.lock().unwrap();
        let first_counts = stats.shred_first_source_counts();
        let latencies = stats.shred_latency_vs_fastest();
        let total = stats.shred_events.len() as u64;

        stats
            .source_names
            .iter()
            .enumerate()
            .filter(|(i, _)| stats.source_kinds[*i] == SourceKind::Udp)
            .map(|(i, name)| {
                let s = &stats.per_source[i];
                let missed = stats.missed_data_shreds(i, self.settle_duration);
                let first_pct = if total > 0 {
                    (first_counts[i] as f64 / total as f64) * 100.0
                } else { 0.0 };
                let (avg, med) = latencies[i];
                let unique = s.data_shreds + s.coding_shreds + s.broken_shreds;
                let ping = stats.ping_summary(i);
                let desh = stats.deshred_summary(i);
                vec![
                    name.clone(),
                    ping.host.clone().unwrap_or_else(|| "-".into()),
                    fmt_ms(ping.avg_ms),
                    fmt_num(stats.current_pps(i)),
                    fmt_num(s.total_shreds_received),
                    fmt_num(unique),
                    fmt_num(s.data_shreds),
                    fmt_num(s.broken_shreds),
                    fmt_num(missed),
                    fmt_num(s.transactions_decoded),
                    format!("{:.1}%", first_pct),
                    avg.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                    med.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                    desh.avg_us.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                    desh.p99_us.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                ]
            })
            .collect()
    }

    fn build_sig_rows(&self) -> Vec<Vec<String>> {
        let stats = self.stats.lock().unwrap();
        let first_counts = stats.sig_first_source_counts();
        let lats = stats.sig_latency_vs_fastest();
        let total = stats.sig_event_count() as u64;

        stats
            .source_names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let kind = match stats.source_kinds[i] {
                    SourceKind::Udp => "shred",
                    SourceKind::Grpc => "grpc",
                };
                let s = &stats.per_source[i];
                let ping = stats.ping_summary(i);
                let first_pct = if total > 0 {
                    (first_counts[i] as f64 / total as f64) * 100.0
                } else { 0.0 };
                let l = lats[i];
                let srv = stats.grpc_server_lag_summary(i);
                vec![
                    name.clone(),
                    kind.to_string(),
                    ping.host.clone().unwrap_or_else(|| "-".into()),
                    fmt_ms(ping.avg_ms),
                    fmt_num(stats.current_pps(i)),
                    fmt_num(s.signatures_seen),
                    format!("{:.1}%", first_pct),
                    l.avg_us.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                    l.p50_us.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                    l.p99_us.map(fmt_float_us).unwrap_or_else(|| "-".into()),
                    fmt_ms(srv.p50_ms),
                    fmt_ms(srv.p99_ms),
                ]
            })
            .collect()
    }

    fn shred_widths() -> [Constraint; 15] {
        [
            Constraint::Length(20),
            Constraint::Length(18),
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(13),
            Constraint::Length(13),
        ]
    }

    fn sig_widths() -> [Constraint; 12] {
        [
            Constraint::Length(20),
            Constraint::Length(6),
            Constraint::Length(18),
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(12),
            Constraint::Length(10),
            Constraint::Length(13),
            Constraint::Length(13),
            Constraint::Length(13),
            Constraint::Length(15),
            Constraint::Length(15),
        ]
    }

    fn draw(&mut self) -> io::Result<()> {
        let shred_rows_data = self.build_shred_rows();
        let sig_rows_data = self.build_sig_rows();
        let uptime = fmt_duration(self.started_at.elapsed().as_secs());

        let shred_header = Row::new(SHRED_HEADERS.iter().copied().map(Cell::from))
            .style(Style::default().fg(Color::Yellow));
        let shred_rows: Vec<Row> = shred_rows_data
            .iter()
            .map(|cols| Row::new(cols.iter().map(|c| Cell::from(c.as_str()))))
            .collect();
        let shred_table = Table::new(shred_rows, Self::shred_widths())
            .header(shred_header)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!("Shred Sources (shred-index level) | uptime: {}", uptime)),
            );

        let sig_header = Row::new(SIG_HEADERS.iter().copied().map(Cell::from))
            .style(Style::default().fg(Color::Yellow));
        let sig_rows: Vec<Row> = sig_rows_data
            .iter()
            .map(|cols| Row::new(cols.iter().map(|c| Cell::from(c.as_str()))))
            .collect();
        let sig_table = Table::new(sig_rows, Self::sig_widths())
            .header(sig_header)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("All Sources (signature level — UDP vs gRPC)"),
            );

        let has_shred = !shred_rows_data.is_empty();
        let has_sig = !sig_rows_data.is_empty();

        self.terminal.draw(|f| {
            let area = f.area();
            let chunks = if has_shred && has_sig {
                Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
                    .split(area)
            } else {
                Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Percentage(100)])
                    .split(area)
            };
            if has_shred {
                f.render_widget(shred_table, chunks[0]);
                if has_sig {
                    f.render_widget(sig_table, chunks[1]);
                }
            } else if has_sig {
                f.render_widget(sig_table, chunks[0]);
            }
        })?;
        Ok(())
    }

    fn cleanup(self) {
        let _ = disable_raw_mode();
        let mut stdout = io::stdout();
        let _ = execute!(stdout, LeaveAlternateScreen, crossterm::cursor::Show);

        let end_wall = chrono::Local::now();
        let duration = self.started_at.elapsed();
        let time_fmt = "%Y-%m-%d %H:%M:%S";

        println!("Started:  {}", self.started_wall.format(time_fmt));
        println!("Stopped:  {}", end_wall.format(time_fmt));
        println!("Duration: {}", fmt_duration(duration.as_secs()));
        println!();

        let shred_rows = self.build_shred_rows();
        if !shred_rows.is_empty() {
            println!("== Shred Sources (shred-index level) ==");
            print_table(&SHRED_HEADERS, &shred_rows);
            println!();
        }
        let sig_rows = self.build_sig_rows();
        if !sig_rows.is_empty() {
            println!("== All Sources (signature level) ==");
            print_table(&SIG_HEADERS, &sig_rows);
            println!();
        }

        // Detailed ping summary.
        let stats = self.stats.lock().unwrap();
        println!("== Probe (ping) summary ==");
        for (i, name) in stats.source_names.iter().enumerate() {
            let p = stats.ping_summary(i);
            let host = p.host.unwrap_or_else(|| "(unknown)".to_string());
            match (p.last_ms, p.avg_ms, p.min_ms, p.max_ms, p.jitter_ms) {
                (Some(l), Some(a), Some(mi), Some(mx), Some(j)) => {
                    println!(
                        "  {name:>20}  host={host:<22}  last={l:>7.2}ms  avg={a:>7.2}  min={mi:>7.2}  max={mx:>7.2}  jitter={j:>6.2}  samples={s}  fails={f}",
                        s = p.samples, f = p.failures,
                    );
                }
                _ => {
                    println!(
                        "  {name:>20}  host={host:<22}  no samples  fails={}",
                        p.failures
                    );
                }
            }
        }
    }
}

fn print_table(headers: &[&str], rows: &[Vec<String>]) {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (j, cell) in row.iter().enumerate() {
            widths[j] = widths[j].max(cell.len());
        }
    }
    let header_line: String = headers
        .iter()
        .enumerate()
        .map(|(j, h)| format!("{:>width$}", h, width = widths[j]))
        .collect::<Vec<_>>()
        .join("  ");
    println!("{}", header_line);
    let sep: String = widths.iter().map(|w| "-".repeat(*w)).collect::<Vec<_>>().join("--");
    println!("{}", sep);
    for row in rows {
        let line: String = row
            .iter()
            .enumerate()
            .map(|(j, cell)| format!("{:>width$}", cell, width = widths[j]))
            .collect::<Vec<_>>()
            .join("  ");
        println!("{}", line);
    }
}
