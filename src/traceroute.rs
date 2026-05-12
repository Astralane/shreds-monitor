//! Continuous traceroute via the system `mtr` binary.
//!
//! Every `interval_secs`, for each source whose probe_host is known, runs:
//!
//!   mtr --report --report-cycles N --json --max-ttl M -- HOST
//!
//! Parses the JSON output and stores one snapshot per source in
//! `StatsRegistry::per_source[i].mtr_history`. Used at zip-write time to
//! produce `mtr_summary.txt` and `samples/mtr_history.csv`.
//!
//! Requires `mtr` to be installed (Debian/Ubuntu: `apt install mtr-tiny`,
//! Fedora/RHEL: `dnf install mtr`). If `mtr` is missing the loop logs a
//! warning at startup and exits — all other metrics still work.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::config::TracerouteConfig;
use crate::stats::{MtrHop, MtrSnapshot, StatsRegistry};

const BACKEND_NAME: &str = "mtr";

pub async fn run_traceroute_loop(
    stats: Arc<Mutex<StatsRegistry>>,
    cfg: TracerouteConfig,
    cancel: CancellationToken,
) {
    if !mtr_available().await {
        tracing::warn!(
            "system `mtr` binary not found on PATH; traceroute capture disabled. \
             Install it (Debian/Ubuntu: `apt install mtr-tiny`, Fedora/RHEL: `dnf install mtr`) \
             and re-run to enable per-hop network metrics."
        );
        return;
    }

    let interval = Duration::from_secs(cfg.interval_secs.max(10));
    loop {
        if cancel.is_cancelled() {
            break;
        }

        let targets: Vec<(usize, String)> = {
            let s = stats.lock().unwrap();
            s.per_source
                .iter()
                .enumerate()
                .filter_map(|(i, ps)| ps.probe_host.clone().map(|h| (i, h)))
                .collect()
        };

        for (sid, host) in targets {
            if cancel.is_cancelled() {
                return;
            }
            let cycles = cfg.cycles.min(64).max(1);
            let max_hops = cfg.max_hops.min(64).max(1);
            match run_mtr(&host, cycles, max_hops).await {
                Some(hops) => {
                    let snap = MtrSnapshot {
                        wallclock_ms: SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0),
                        backend: BACKEND_NAME.to_string(),
                        target_host: host.clone(),
                        hops,
                    };
                    stats.lock().unwrap().record_mtr_snapshot(sid, snap);
                }
                None => {
                    tracing::debug!(host, "mtr produced no snapshot");
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = cancel.cancelled() => break,
        }
    }
}

async fn mtr_available() -> bool {
    Command::new("mtr")
        .arg("--version")
        .output()
        .await
        .map(|o| o.status.code().is_some())
        .unwrap_or(false)
}

async fn run_mtr(host: &str, cycles: u32, max_hops: u32) -> Option<Vec<MtrHop>> {
    let out = Command::new("mtr")
        .args([
            "--report",
            "--report-cycles",
            &cycles.to_string(),
            "--max-ttl",
            &max_hops.to_string(),
            "--json",
            "--",
            host,
        ])
        .output()
        .await
        .ok()?;
    if out.stdout.is_empty() {
        tracing::debug!(host, status = ?out.status, stderr = %String::from_utf8_lossy(&out.stderr), "mtr empty stdout");
        return None;
    }
    let parsed: MtrJsonReport = match serde_json::from_slice(&out.stdout) {
        Ok(p) => p,
        Err(e) => {
            tracing::debug!(host, error = %e, "mtr JSON parse failed");
            return None;
        }
    };
    Some(
        parsed
            .report
            .hubs
            .into_iter()
            .map(|h| MtrHop {
                idx: h.count,
                host: h.host,
                sent: h.sent,
                loss_pct: h.loss_pct,
                avg_ms: h.avg,
                best_ms: h.best,
                worst_ms: h.worst,
                stddev_ms: h.stddev,
            })
            .collect(),
    )
}

#[derive(Deserialize)]
struct MtrJsonReport {
    report: MtrJsonInner,
}

#[derive(Deserialize)]
struct MtrJsonInner {
    hubs: Vec<MtrJsonHub>,
}

#[derive(Deserialize)]
struct MtrJsonHub {
    count: u32,
    host: String,
    #[serde(rename = "Loss%")]
    loss_pct: f64,
    #[serde(rename = "Snt")]
    sent: u32,
    #[serde(default, rename = "Avg")]
    avg: Option<f64>,
    #[serde(default, rename = "Best")]
    best: Option<f64>,
    #[serde(default, rename = "Wrst")]
    worst: Option<f64>,
    #[serde(default, rename = "StDev")]
    stddev: Option<f64>,
}
