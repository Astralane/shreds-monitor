mod config;
mod grpc_receiver;
mod processor;
mod prober;
mod proto;
mod receiver;
mod report;
mod stats;
mod traceroute;
mod tui;
mod yellowstone_client;

use anyhow::Result;
use clap::Parser;
use config::host_from_url;
use processor::ShredProcessor;
use receiver::UdpReceiver;
use stats::{SourceKind, StatsRegistry};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(name = "shreds-monitor")]
struct Cli {
    #[arg(long)]
    config_path: PathBuf,
    /// Path of the measurement zip written on exit.
    /// Default: shreds-monitor-YYYY-MM-DDTHH-MM-SS.zip in the cwd.
    /// Pass an empty string to disable: --output-zip ''
    #[arg(long)]
    output_zip: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = config::Config::load(&cli.config_path)?;

    let mut names: Vec<String> = Vec::new();
    let mut kinds: Vec<SourceKind> = Vec::new();
    for s in &cfg.shred_sources {
        names.push(s.name.clone());
        kinds.push(SourceKind::Udp);
    }
    let grpc_offset = names.len();
    for s in &cfg.grpc_sources {
        names.push(s.name.clone());
        kinds.push(SourceKind::Grpc);
    }
    let stats = Arc::new(Mutex::new(StatsRegistry::new_with_windows(
        names,
        kinds,
        cfg.probe.window.max(1),
        500,
    )));

    // Pre-populate probe hosts from config / URL hostname.
    {
        let mut s = stats.lock().unwrap();
        for (i, src) in cfg.shred_sources.iter().enumerate() {
            if let Some(h) = src.probe_host.clone() {
                s.set_probe_host(i, h);
            }
        }
        for (j, src) in cfg.grpc_sources.iter().enumerate() {
            let sid = grpc_offset + j;
            if let Some(h) = src.probe_host.clone() {
                s.set_probe_host(sid, h);
            } else if let Some(h) = host_from_url(&src.url) {
                s.set_probe_host(sid, h);
            }
        }
    }

    let cancel = CancellationToken::new();
    let mut handles = Vec::new();

    for (i, source) in cfg.shred_sources.iter().enumerate() {
        let (tx, rx) = mpsc::unbounded_channel();
        let recv = UdpReceiver {
            source_name: source.name.clone(),
            udp_port: source.udp_port,
            rcvbuf_bytes: source.rcvbuf_bytes,
        };
        let cancel_clone = cancel.clone();
        let recv_handle = tokio::task::spawn_blocking(move || {
            recv.run(tx, cancel_clone);
        });
        handles.push(recv_handle);

        let settle = std::time::Duration::from_secs(cfg.slot_settle_secs);
        let proc = ShredProcessor::new(i, Arc::clone(&stats), settle);
        let proc_handle = tokio::spawn(proc.run(rx));
        handles.push(proc_handle);
    }

    for (j, source) in cfg.grpc_sources.iter().enumerate() {
        let source_id = grpc_offset + j;
        let stats = Arc::clone(&stats);
        let cfg = source.clone();
        let cancel_clone = cancel.clone();
        let h = tokio::spawn(async move {
            if let Err(e) = grpc_receiver::run_grpc_receiver(source_id, cfg, stats, cancel_clone).await {
                eprintln!("grpc receiver {} exited: {}", source_id, e);
            }
        });
        handles.push(h);
    }

    if !cfg.probe.disabled {
        let stats = Arc::clone(&stats);
        let cancel_clone = cancel.clone();
        let interval = std::time::Duration::from_secs(cfg.probe.interval_secs.max(1));
        let h = tokio::spawn(prober::run_prober(stats, interval, cancel_clone));
        handles.push(h);
    }

    if !cfg.traceroute.disabled {
        let stats = Arc::clone(&stats);
        let cancel_clone = cancel.clone();
        let trcfg = cfg.traceroute.clone();
        let h = tokio::spawn(traceroute::run_traceroute_loop(stats, trcfg, cancel_clone));
        handles.push(h);
    }

    // Always-on PPS sampler — 1 Hz.
    {
        let stats = Arc::clone(&stats);
        let cancel_clone = cancel.clone();
        let h = tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = tick.tick() => stats.lock().unwrap().tick_rate(),
                    _ = cancel_clone.cancelled() => break,
                }
            }
        });
        handles.push(h);
    }

    let started_wall = chrono::Local::now();
    let settle = std::time::Duration::from_secs(cfg.slot_settle_secs);
    let tui = tui::Tui::new(Arc::clone(&stats), settle)?;
    let cancel_clone = cancel.clone();
    let tui_handle = tokio::spawn(tui.run(cancel_clone));

    let cancel_clone = cancel.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        cancel_clone.cancel();
    });

    cancel.cancelled().await;

    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        for h in handles {
            let _ = h.await;
        }
        let _ = tui_handle.await;
    })
    .await;

    // Write the measurement bundle.
    let zip_path = cli
        .output_zip
        .clone()
        .unwrap_or_else(report::default_output_path);
    if zip_path.is_empty() {
        eprintln!("--output-zip='' provided; skipping zip dump.");
    } else {
        match report::write_zip_report(
            std::path::Path::new(&zip_path),
            &cli.config_path,
            Arc::clone(&stats),
            started_wall,
            std::time::Duration::from_secs(cfg.slot_settle_secs),
        ) {
            Ok(()) => eprintln!("\nMeasurement bundle written to: {zip_path}"),
            Err(e) => eprintln!("\nWARNING: failed to write zip ({e}). Run data is in stdout above."),
        }
    }

    Ok(())
}
