use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::stats::StatsRegistry;

/// One-shot OS ping (`ping -c 1 -W 1 <host>`), parses microseconds from the
/// `time=X.Y ms` field. Returns None on any failure.
pub async fn ping_once(host: &str) -> Option<u64> {
    let out = Command::new("ping")
        .args(["-n", "-c", "1", "-W", "1", host])
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout);
    let pos = s.find("time=")?;
    let tail = &s[pos + 5..];
    let end = tail.find(" ms").unwrap_or(tail.len());
    let val: f64 = tail[..end].trim().parse().ok()?;
    Some((val * 1000.0).round() as u64)
}

/// Background prober: every `interval` seconds, for each source whose
/// probe_host is known, fires a single ping in parallel and records the RTT.
pub async fn run_prober(
    stats: Arc<Mutex<StatsRegistry>>,
    interval: Duration,
    cancel: CancellationToken,
) {
    loop {
        if cancel.is_cancelled() {
            break;
        }

        // Snapshot (source_id, host) pairs under lock, then release before pinging.
        let targets: Vec<(usize, String)> = {
            let s = stats.lock().unwrap();
            s.per_source
                .iter()
                .enumerate()
                .filter_map(|(i, ps)| ps.probe_host.clone().map(|h| (i, h)))
                .collect()
        };

        let futs: Vec<_> = targets
            .into_iter()
            .map(|(sid, host)| {
                let stats = Arc::clone(&stats);
                tokio::spawn(async move {
                    let rtt = ping_once(&host).await;
                    stats.lock().unwrap().record_ping(sid, rtt);
                })
            })
            .collect();
        for f in futs {
            let _ = f.await;
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = cancel.cancelled() => break,
        }
    }
}
