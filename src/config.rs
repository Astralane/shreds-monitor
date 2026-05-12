use anyhow::{bail, Result};
use serde::Deserialize;
use std::collections::HashSet;
use std::path::Path;

fn default_slot_settle_secs() -> u64 {
    1
}
fn default_commitment() -> String {
    "processed".to_string()
}
fn default_probe_interval_secs() -> u64 {
    2
}
fn default_probe_window() -> usize {
    50
}
fn default_traceroute_interval_secs() -> u64 {
    120
}
fn default_traceroute_cycles() -> u32 {
    5
}
fn default_traceroute_max_hops() -> u32 {
    30
}

#[derive(Deserialize)]
pub struct Config {
    #[serde(default)]
    pub shred_sources: Vec<ShredSourceConfig>,
    #[serde(default)]
    pub grpc_sources: Vec<GrpcSourceConfig>,
    /// Seconds to wait after the last shred before considering a slot settled.
    #[serde(default = "default_slot_settle_secs")]
    pub slot_settle_secs: u64,
    #[serde(default)]
    pub probe: ProbeConfig,
    #[serde(default)]
    pub traceroute: TracerouteConfig,
}

fn default_rcvbuf_bytes() -> usize {
    64 * 1024 * 1024
}

#[derive(Deserialize)]
pub struct ShredSourceConfig {
    pub name: String,
    pub udp_port: u16,
    /// Optional IP/hostname to ICMP/UDP-ping. If unset, auto-detect from src IP
    /// of the first UDP packet received for this source.
    #[serde(default)]
    pub probe_host: Option<String>,
    /// `SO_RCVBUF` size in bytes. Kernel silently clamps to `net.core.rmem_max`.
    /// Default: 64 MiB.
    #[serde(default = "default_rcvbuf_bytes")]
    pub rcvbuf_bytes: usize,
}

#[derive(Deserialize, Clone)]
pub struct GrpcSourceConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub x_token: Option<String>,
    #[serde(default = "default_commitment")]
    pub commitment: String,
    /// Optional explicit probe host. If unset, parsed from `url`.
    #[serde(default)]
    pub probe_host: Option<String>,
}

#[derive(Deserialize, Default)]
pub struct ProbeConfig {
    /// Disable probing entirely.
    #[serde(default)]
    pub disabled: bool,
    /// Seconds between probes per host.
    #[serde(default = "default_probe_interval_secs")]
    pub interval_secs: u64,
    /// Probe sample window for rolling stats (latest N samples kept per host).
    #[serde(default = "default_probe_window")]
    pub window: usize,
}

/// Continuous traceroute (MTR-like). Per-source background task that periodically
/// performs an unprivileged UDP+IP_RECVERR traceroute, recording per-hop avg/best/
/// worst RTT and packet loss. Linux-only; on other targets the task is a no-op.
/// Results are dumped to `samples/mtr_history.csv` and `mtr_summary.txt` in the
/// run zip.
#[derive(Deserialize, Clone)]
pub struct TracerouteConfig {
    /// Disable traceroute probing entirely. Default: false (on).
    #[serde(default)]
    pub disabled: bool,
    /// Seconds between traceroute runs per source. Default: 120.
    #[serde(default = "default_traceroute_interval_secs")]
    pub interval_secs: u64,
    /// Number of probes per hop per run. Default: 5.
    #[serde(default = "default_traceroute_cycles")]
    pub cycles: u32,
    /// Maximum hop count. Default: 30.
    #[serde(default = "default_traceroute_max_hops")]
    pub max_hops: u32,
}

impl Default for TracerouteConfig {
    fn default() -> Self {
        Self {
            disabled: false,
            interval_secs: default_traceroute_interval_secs(),
            cycles: default_traceroute_cycles(),
            max_hops: default_traceroute_max_hops(),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        let config: Config = serde_yaml::from_str(&contents)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.shred_sources.is_empty() && self.grpc_sources.is_empty() {
            bail!("config must have at least 1 source (shred or grpc)");
        }
        let mut names = HashSet::new();
        let mut ports = HashSet::new();
        for source in &self.shred_sources {
            if !names.insert(source.name.clone()) {
                bail!("duplicate source name: {}", source.name);
            }
            if !ports.insert(source.udp_port) {
                bail!("duplicate udp port: {}", source.udp_port);
            }
        }
        for source in &self.grpc_sources {
            if !names.insert(source.name.clone()) {
                bail!("duplicate source name: {}", source.name);
            }
            match source.commitment.to_lowercase().as_str() {
                "processed" | "confirmed" | "finalized" => {}
                other => bail!("invalid commitment for {}: {}", source.name, other),
            }
        }
        Ok(())
    }
}

/// Extract host portion of a gRPC URL ("https://host:port/..." → "host").
pub fn host_from_url(url: &str) -> Option<String> {
    let s = url.trim();
    let no_scheme = s.split_once("://").map(|(_, r)| r).unwrap_or(s);
    let host_port = no_scheme.split(['/', '?']).next().unwrap_or(no_scheme);
    let host = host_port.rsplit_once(':').map(|(h, _)| h).unwrap_or(host_port);
    if host.is_empty() {
        None
    } else {
        Some(host.to_string())
    }
}
