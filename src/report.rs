use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde_json::{Map, Value, json};
use zip::write::SimpleFileOptions;
use zip::ZipWriter;

use crate::stats::{SourceKind, StatsRegistry};

pub fn write_zip_report(
    out_path: &Path,
    config_path: &Path,
    stats: Arc<Mutex<StatsRegistry>>,
    started_wall: chrono::DateTime<chrono::Local>,
    settle_duration: std::time::Duration,
) -> Result<()> {
    let file = std::fs::File::create(out_path)
        .with_context(|| format!("create {}", out_path.display()))?;
    let mut zip = ZipWriter::new(file);
    let opts = SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated)
        .unix_permissions(0o644);

    let s = stats.lock().unwrap();
    let now_wall = chrono::Local::now();
    let duration_s = (now_wall - started_wall).num_seconds().max(0) as u64;

    let mut put = |path: &str, body: &[u8]| -> Result<()> {
        zip.start_file(path, opts).context("start_file")?;
        zip.write_all(body).context("write zip entry")?;
        Ok(())
    };

    put(
        "README.txt",
        readme_text(&now_wall, &started_wall, duration_s, &s).as_bytes(),
    )?;
    put("config.sanitized.yaml", sanitize_config(config_path)?.as_bytes())?;
    put("system.txt", collect_system_info().as_bytes())?;
    put("shred_table.txt", render_shred_table(&s, settle_duration).as_bytes())?;
    put("sig_table.txt", render_sig_table(&s).as_bytes())?;
    put("ping_summary.txt", render_ping_summary(&s).as_bytes())?;
    put(
        "samples/shred_events.csv",
        shred_events_csv(&s).as_bytes(),
    )?;
    put("samples/sig_events.csv", sig_events_csv(&s).as_bytes())?;
    put("samples/ping_history.csv", ping_history_csv(&s).as_bytes())?;
    put(
        "samples/deshred_history.csv",
        deshred_history_csv(&s).as_bytes(),
    )?;
    put("samples/rate_history.csv", rate_history_csv(&s).as_bytes())?;
    put(
        "samples/grpc_server_lag.csv",
        grpc_server_lag_csv(&s).as_bytes(),
    )?;
    put("samples/mtr_history.csv", mtr_history_csv(&s).as_bytes())?;
    put("mtr_summary.txt", mtr_summary_text(&s).as_bytes())?;
    put("run.json", run_json(&s, &now_wall, &started_wall, duration_s)?.as_bytes())?;

    zip.finish().context("finalize zip")?;
    Ok(())
}

fn readme_text(
    end: &chrono::DateTime<chrono::Local>,
    start: &chrono::DateTime<chrono::Local>,
    duration_s: u64,
    s: &StatsRegistry,
) -> String {
    let fmt = "%Y-%m-%d %H:%M:%S %z";
    let mut srcs = String::new();
    for (i, name) in s.source_names.iter().enumerate() {
        let kind = match s.source_kinds[i] {
            SourceKind::Udp => "udp shred",
            SourceKind::Grpc => "yellowstone grpc",
        };
        let host = s.per_source[i]
            .probe_host
            .clone()
            .unwrap_or_else(|| "(unknown)".into());
        srcs.push_str(&format!("  - {name} [{kind}] probe={host}\n"));
    }
    format!(
        "shreds-monitor measurement bundle
================================

started:  {}
ended:    {}
duration: {}s

Sources:
{}

Files:
  config.sanitized.yaml     YAML config used for this run, x_token fields blanked.
  system.txt                Kernel / CPU / NIC info from the host.
  shred_table.txt           Final shred-index-level comparison table.
  sig_table.txt             Final signature-level comparison (UDP + gRPC).
  ping_summary.txt          Per-source ping RTT breakdown.
  run.json                  All aggregates + per-source ping/deshred stats, machine-readable.
  samples/shred_events.csv  Raw per-(slot,index) per-source first-seen timestamps (µs since t0).
  samples/sig_events.csv    Raw per-signature per-source first-seen timestamps (µs since t0).
  samples/ping_history.csv  Every ping sample (source, wallclock_ms, rtt_us).
  samples/deshred_history.csv  Every per-batch deshred-latency sample (UDP sources only).
  samples/rate_history.csv  1 Hz packets-per-second sample per source.
  samples/grpc_server_lag.csv  Per-tx delta between gRPC `created_at` and our recv (gRPC sources only).
  samples/mtr_history.csv   Every traceroute/mtr hop row (one row per hop per snapshot).
  mtr_summary.txt           Latest traceroute snapshot per source, pretty-printed.

t0 wallclock (ms since unix epoch): {t0}
",
        start.format(fmt),
        end.format(fmt),
        duration_s,
        srcs.trim_end(),
        t0 = s.t0_wallclock_ms,
    )
}

fn sanitize_config(path: &Path) -> Result<String> {
    let raw = std::fs::read_to_string(path).context("read config for sanitization")?;
    let mut v: serde_yaml::Value = serde_yaml::from_str(&raw).context("parse yaml")?;
    blank_token(&mut v);
    serde_yaml::to_string(&v).context("re-serialize yaml")
}

fn blank_token(v: &mut serde_yaml::Value) {
    match v {
        serde_yaml::Value::Mapping(m) => {
            for (k, val) in m.iter_mut() {
                if let serde_yaml::Value::String(name) = k {
                    if name == "x_token" || name == "auth_token" {
                        *val = serde_yaml::Value::String("REDACTED".to_string());
                        continue;
                    }
                }
                blank_token(val);
            }
        }
        serde_yaml::Value::Sequence(seq) => {
            for it in seq.iter_mut() {
                blank_token(it);
            }
        }
        _ => {}
    }
}

fn collect_system_info() -> String {
    let mut out = String::new();
    let cmds: &[(&str, &[&str])] = &[
        ("uname -a", &["uname", "-a"]),
        ("kernel cmdline", &["cat", "/proc/cmdline"]),
        ("cpu model", &["sh", "-c", "grep -m1 'model name' /proc/cpuinfo | sed 's/^.*: //'"]),
        ("cpu count", &["sh", "-c", "grep -c '^processor' /proc/cpuinfo"]),
        ("meminfo (head)", &["sh", "-c", "head -3 /proc/meminfo"]),
        ("ip addr", &["ip", "addr"]),
        ("ip route", &["ip", "route"]),
        ("ethtool", &["sh", "-c", "for d in $(ls /sys/class/net | grep -v ^lo$); do echo '--- '$d; ethtool $d 2>/dev/null | head -20; done"]),
        ("sysctl net", &["sh", "-c", "sysctl -a 2>/dev/null | egrep 'net\\.core\\.(r|w)mem|net\\.ipv4\\.udp_mem|net\\.ipv4\\.udp_rmem_min'"]),
        ("uptime", &["uptime"]),
        ("date", &["date", "-u"]),
    ];
    for (label, cmd) in cmds {
        out.push_str(&format!("=== {label} ===\n"));
        match Command::new(cmd[0]).args(&cmd[1..]).output() {
            Ok(o) => {
                out.push_str(&String::from_utf8_lossy(&o.stdout));
                let err = String::from_utf8_lossy(&o.stderr);
                if !err.trim().is_empty() {
                    out.push_str("(stderr) ");
                    out.push_str(&err);
                }
            }
            Err(e) => out.push_str(&format!("(failed: {e})\n")),
        }
        out.push('\n');
    }
    out
}

fn render_shred_table(s: &StatsRegistry, settle: std::time::Duration) -> String {
    let headers = [
        "Source",
        "Probe",
        "PingAvg(ms)",
        "PPS",
        "Total",
        "Data",
        "Coding",
        "Broken",
        "Missed",
        "TXs",
        "First(%)",
        "AvgLag(us)",
        "MedLag(us)",
        "AvgDesh(us)",
        "P99Desh(us)",
    ];
    let first_counts = s.shred_first_source_counts();
    let lats = s.shred_latency_vs_fastest();
    let total = s.shred_events.len() as u64;
    let mut rows: Vec<Vec<String>> = Vec::new();
    for (i, name) in s.source_names.iter().enumerate() {
        if s.source_kinds[i] != SourceKind::Udp {
            continue;
        }
        let st = &s.per_source[i];
        let ping = s.ping_summary(i);
        let desh = s.deshred_summary(i);
        let missed = s.missed_data_shreds(i, settle);
        let first_pct = if total > 0 {
            first_counts[i] as f64 / total as f64 * 100.0
        } else {
            0.0
        };
        let (avg, med) = lats[i];
        rows.push(vec![
            name.clone(),
            ping.host.clone().unwrap_or_else(|| "-".into()),
            ping.avg_ms
                .map(|v| format!("{v:.2}"))
                .unwrap_or_else(|| "-".into()),
            s.current_pps(i).to_string(),
            st.total_shreds_received.to_string(),
            st.data_shreds.to_string(),
            st.coding_shreds.to_string(),
            st.broken_shreds.to_string(),
            missed.to_string(),
            st.transactions_decoded.to_string(),
            format!("{:.1}%", first_pct),
            avg.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            med.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            desh.avg_us.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            desh.p99_us.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
        ]);
    }
    format_table(&headers, &rows)
}

fn render_sig_table(s: &StatsRegistry) -> String {
    let headers = [
        "Source",
        "Kind",
        "Probe",
        "PingAvg(ms)",
        "PPS",
        "SigsSeen",
        "First(%)",
        "AvgLag(us)",
        "P50Lag(us)",
        "P90Lag(us)",
        "P99Lag(us)",
        "SrvLagP50(ms)",
        "SrvLagP99(ms)",
    ];
    let first_counts = s.sig_first_source_counts();
    let lats = s.sig_latency_vs_fastest();
    let total = s.sig_event_count() as u64;
    let mut rows: Vec<Vec<String>> = Vec::new();
    for (i, name) in s.source_names.iter().enumerate() {
        let kind = match s.source_kinds[i] {
            SourceKind::Udp => "shred",
            SourceKind::Grpc => "grpc",
        };
        let st = &s.per_source[i];
        let ping = s.ping_summary(i);
        let l = lats[i];
        let srv = s.grpc_server_lag_summary(i);
        let first_pct = if total > 0 {
            first_counts[i] as f64 / total as f64 * 100.0
        } else {
            0.0
        };
        rows.push(vec![
            name.clone(),
            kind.to_string(),
            ping.host.clone().unwrap_or_else(|| "-".into()),
            ping.avg_ms.map(|v| format!("{v:.2}")).unwrap_or_else(|| "-".into()),
            s.current_pps(i).to_string(),
            st.signatures_seen.to_string(),
            format!("{:.1}%", first_pct),
            l.avg_us.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            l.p50_us.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            l.p90_us.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            l.p99_us.map(|v| format!("{v:.0}")).unwrap_or_else(|| "-".into()),
            srv.p50_ms.map(|v| format!("{v:.2}")).unwrap_or_else(|| "-".into()),
            srv.p99_ms.map(|v| format!("{v:.2}")).unwrap_or_else(|| "-".into()),
        ]);
    }
    format_table(&headers, &rows)
}

fn render_ping_summary(s: &StatsRegistry) -> String {
    let mut out = String::new();
    for (i, name) in s.source_names.iter().enumerate() {
        let p = s.ping_summary(i);
        let host = p.host.unwrap_or_else(|| "(unknown)".into());
        if let (Some(l), Some(a), Some(mi), Some(mx), Some(j)) =
            (p.last_ms, p.avg_ms, p.min_ms, p.max_ms, p.jitter_ms)
        {
            out.push_str(&format!(
                "{name:>20}  host={host:<22}  last={l:>7.2}ms  avg={a:>7.2}  min={mi:>7.2}  max={mx:>7.2}  jitter={j:>6.2}  samples={s}  fails={f}\n",
                s = p.samples,
                f = p.failures,
            ));
        } else {
            out.push_str(&format!(
                "{name:>20}  host={host:<22}  no samples  fails={}\n",
                p.failures
            ));
        }
    }
    out
}

fn shred_events_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("slot,index");
    for name in &s.source_names {
        out.push_str(&format!(",{name}_us"));
    }
    out.push('\n');
    let mut keys: Vec<_> = s.shred_events.keys().copied().collect();
    keys.sort_unstable();
    for k in keys {
        let v = &s.shred_events[&k];
        out.push_str(&format!("{},{}", k.0, k.1));
        for ts in v {
            match ts {
                Some(t) => out.push_str(&format!(
                    ",{}",
                    t.saturating_duration_since(s.t0_instant).as_micros()
                )),
                None => out.push_str(","),
            }
        }
        out.push('\n');
    }
    out
}

fn sig_events_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("signature");
    for name in &s.source_names {
        out.push_str(&format!(",{name}_us"));
    }
    out.push('\n');
    // Stable order by base58 signature.
    let mut entries: Vec<(&[u8; 64], &Vec<Option<std::time::Instant>>)> =
        s.sig_events.iter().collect();
    entries.sort_unstable_by_key(|(sig, _)| **sig);
    for (sig, v) in entries {
        let sig_b58 = bs58::encode(sig.as_ref()).into_string();
        out.push_str(&sig_b58);
        for ts in v {
            match ts {
                Some(t) => out.push_str(&format!(
                    ",{}",
                    t.saturating_duration_since(s.t0_instant).as_micros()
                )),
                None => out.push_str(","),
            }
        }
        out.push('\n');
    }
    out
}

fn ping_history_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("source,wallclock_ms,rtt_us\n");
    for (i, name) in s.source_names.iter().enumerate() {
        for &(ms, us) in &s.per_source[i].ping_history {
            out.push_str(&format!("{name},{ms},{us}\n"));
        }
    }
    out
}

fn deshred_history_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("source,wallclock_ms,dur_us\n");
    for (i, name) in s.source_names.iter().enumerate() {
        for &(ms, us) in &s.per_source[i].deshred_history {
            out.push_str(&format!("{name},{ms},{us}\n"));
        }
    }
    out
}

fn rate_history_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("source,wallclock_ms,pps\n");
    for (i, name) in s.source_names.iter().enumerate() {
        for &(ms, pps) in &s.per_source[i].rate_history {
            out.push_str(&format!("{name},{ms},{pps}\n"));
        }
    }
    out
}

fn grpc_server_lag_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("source,wallclock_ms,lag_us\n");
    for (i, name) in s.source_names.iter().enumerate() {
        if s.source_kinds[i] != SourceKind::Grpc {
            continue;
        }
        for &(ms, lag) in &s.per_source[i].grpc_server_lag_history {
            out.push_str(&format!("{name},{ms},{lag}\n"));
        }
    }
    out
}

fn fmt_opt_f(v: Option<f64>) -> String {
    match v {
        Some(x) => format!("{x:.3}"),
        None => "".into(),
    }
}

fn mtr_history_csv(s: &StatsRegistry) -> String {
    let mut out = String::new();
    out.push_str("source,wallclock_ms,backend,target,hop_idx,hop_host,sent,loss_pct,avg_ms,best_ms,worst_ms,stddev_ms\n");
    for (i, name) in s.source_names.iter().enumerate() {
        for snap in &s.per_source[i].mtr_history {
            for hop in &snap.hops {
                out.push_str(&format!(
                    "{name},{ms},{backend},{target},{idx},{host},{sent},{loss:.2},{avg},{best},{worst},{stddev}\n",
                    ms = snap.wallclock_ms,
                    backend = snap.backend,
                    target = snap.target_host,
                    idx = hop.idx,
                    host = hop.host,
                    sent = hop.sent,
                    loss = hop.loss_pct,
                    avg = fmt_opt_f(hop.avg_ms),
                    best = fmt_opt_f(hop.best_ms),
                    worst = fmt_opt_f(hop.worst_ms),
                    stddev = fmt_opt_f(hop.stddev_ms),
                ));
            }
        }
    }
    out
}

fn mtr_summary_text(s: &StatsRegistry) -> String {
    let mut out = String::new();
    for (i, name) in s.source_names.iter().enumerate() {
        let history = &s.per_source[i].mtr_history;
        let Some(latest) = history.last() else {
            continue;
        };
        out.push_str(&format!(
            "== {name} (backend={}, target={}, runs={}, latest at wallclock_ms={}) ==\n",
            latest.backend,
            latest.target_host,
            history.len(),
            latest.wallclock_ms,
        ));
        out.push_str(
            "  hop  host                                       sent   loss%      avg(ms)     best(ms)    worst(ms)   stddev(ms)\n",
        );
        for hop in &latest.hops {
            out.push_str(&format!(
                "  {idx:>3}  {host:<40}  {sent:>4}  {loss:>5.1}%  {avg:>10}  {best:>10}  {worst:>10}  {stddev:>10}\n",
                idx = hop.idx,
                host = hop.host,
                sent = hop.sent,
                loss = hop.loss_pct,
                avg = fmt_opt_f(hop.avg_ms),
                best = fmt_opt_f(hop.best_ms),
                worst = fmt_opt_f(hop.worst_ms),
                stddev = fmt_opt_f(hop.stddev_ms),
            ));
        }
        out.push('\n');
    }
    if out.is_empty() {
        out.push_str("(no traceroute snapshots collected — backend missing or first interval has not elapsed)\n");
    }
    out
}

fn run_json(
    s: &StatsRegistry,
    end: &chrono::DateTime<chrono::Local>,
    start: &chrono::DateTime<chrono::Local>,
    duration_s: u64,
) -> Result<String> {
    let first_shred_counts = s.shred_first_source_counts();
    let shred_lats = s.shred_latency_vs_fastest();
    let total_shred = s.shred_events.len() as u64;

    let first_sig_counts = s.sig_first_source_counts();
    let sig_lats = s.sig_latency_vs_fastest();
    let total_sig = s.sig_event_count() as u64;

    let mut sources = Vec::new();
    for (i, name) in s.source_names.iter().enumerate() {
        let st = &s.per_source[i];
        let ping = s.ping_summary(i);
        let desh = s.deshred_summary(i);
        let kind = match s.source_kinds[i] {
            SourceKind::Udp => "udp",
            SourceKind::Grpc => "grpc",
        };
        let mut m = Map::new();
        m.insert("name".into(), json!(name));
        m.insert("kind".into(), json!(kind));
        m.insert("probe_host".into(), json!(st.probe_host));
        m.insert("total_shreds_received".into(), json!(st.total_shreds_received));
        m.insert("data_shreds".into(), json!(st.data_shreds));
        m.insert("coding_shreds".into(), json!(st.coding_shreds));
        m.insert("broken_shreds".into(), json!(st.broken_shreds));
        m.insert("transactions_decoded".into(), json!(st.transactions_decoded));
        m.insert("signatures_seen".into(), json!(st.signatures_seen));
        m.insert(
            "shred_first_pct".into(),
            json!(pct(first_shred_counts[i], total_shred)),
        );
        let (avg_lag, med_lag) = shred_lats[i];
        m.insert("shred_avg_lag_us".into(), json!(avg_lag));
        m.insert("shred_med_lag_us".into(), json!(med_lag));
        m.insert(
            "sig_first_pct".into(),
            json!(pct(first_sig_counts[i], total_sig)),
        );
        let l = sig_lats[i];
        m.insert("sig_avg_lag_us".into(), json!(l.avg_us));
        m.insert("sig_p50_lag_us".into(), json!(l.p50_us));
        m.insert("sig_p90_lag_us".into(), json!(l.p90_us));
        m.insert("sig_p99_lag_us".into(), json!(l.p99_us));
        m.insert(
            "ping".into(),
            json!({
                "last_ms": ping.last_ms,
                "avg_ms": ping.avg_ms,
                "min_ms": ping.min_ms,
                "max_ms": ping.max_ms,
                "jitter_ms": ping.jitter_ms,
                "samples": ping.samples,
                "failures": ping.failures,
            }),
        );
        m.insert(
            "deshred".into(),
            json!({
                "samples": desh.samples,
                "avg_us": desh.avg_us,
                "p50_us": desh.p50_us,
                "p90_us": desh.p90_us,
                "p99_us": desh.p99_us,
            }),
        );
        m.insert("current_pps".into(), json!(s.current_pps(i)));
        let mtr_hist = &s.per_source[i].mtr_history;
        let latest_hop_count = mtr_hist.last().map(|s| s.hops.len()).unwrap_or(0);
        let latest_target_rtt = mtr_hist
            .last()
            .and_then(|snap| snap.hops.last())
            .and_then(|h| h.avg_ms);
        m.insert(
            "traceroute".into(),
            json!({
                "snapshots": mtr_hist.len(),
                "latest_backend": mtr_hist.last().map(|s| s.backend.clone()),
                "latest_target_host": mtr_hist.last().map(|s| s.target_host.clone()),
                "latest_hop_count": latest_hop_count,
                "latest_target_rtt_ms": latest_target_rtt,
            }),
        );
        let srv = s.grpc_server_lag_summary(i);
        m.insert(
            "grpc_server_lag".into(),
            json!({
                "samples": srv.samples,
                "avg_ms": srv.avg_ms,
                "p50_ms": srv.p50_ms,
                "p90_ms": srv.p90_ms,
                "p99_ms": srv.p99_ms,
            }),
        );
        sources.push(Value::Object(m));
    }

    let out = json!({
        "started_local": start.to_rfc3339(),
        "ended_local": end.to_rfc3339(),
        "duration_secs": duration_s,
        "t0_wallclock_ms": s.t0_wallclock_ms,
        "total_unique_shred_events": total_shred,
        "total_unique_signatures": total_sig,
        "sources": sources,
        "hostname": gethostname(),
        "exe_version": env!("CARGO_PKG_VERSION"),
        "tool": "shreds-monitor",
    });
    Ok(serde_json::to_string_pretty(&out)?)
}

fn pct(num: u64, denom: u64) -> Option<f64> {
    if denom == 0 {
        None
    } else {
        Some(num as f64 / denom as f64 * 100.0)
    }
}

fn gethostname() -> String {
    Command::new("hostname")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "unknown".into())
}

fn format_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (j, cell) in row.iter().enumerate() {
            widths[j] = widths[j].max(cell.len());
        }
    }
    let mut out = String::new();
    out.push_str(
        &headers
            .iter()
            .enumerate()
            .map(|(j, h)| format!("{:>w$}", h, w = widths[j]))
            .collect::<Vec<_>>()
            .join("  "),
    );
    out.push('\n');
    out.push_str(
        &widths
            .iter()
            .map(|w| "-".repeat(*w))
            .collect::<Vec<_>>()
            .join("--"),
    );
    out.push('\n');
    for row in rows {
        out.push_str(
            &row.iter()
                .enumerate()
                .map(|(j, c)| format!("{:>w$}", c, w = widths[j]))
                .collect::<Vec<_>>()
                .join("  "),
        );
        out.push('\n');
    }
    out
}

pub fn default_output_path() -> String {
    let now = chrono::Local::now();
    format!(
        "shreds-monitor-{}.zip",
        now.format("%Y-%m-%dT%H-%M-%S")
    )
}

