use std::collections::HashMap;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SourceKind {
    Udp,
    Grpc,
}

pub struct StatsRegistry {
    pub source_names: Vec<String>,
    pub source_kinds: Vec<SourceKind>,

    /// Anchor for translating Instants into wallclock timestamps for the dump.
    pub t0_instant: Instant,
    pub t0_wallclock_ms: u64,

    /// (slot, shred_index) → per-source received_at timestamps (indexed by source_id).
    /// Populated only by UDP sources. Used for shred-index-level latency comparison.
    pub shred_events: HashMap<(u64, u32), Vec<Option<Instant>>>,

    /// Primary tx signature → per-source first-seen timestamps (indexed by source_id).
    /// UDP sources populate after deshred; gRPC sources populate on transaction arrival.
    pub sig_events: HashMap<[u8; 64], Vec<Option<Instant>>>,

    pub per_source: Vec<SourceStats>,
    /// Per-source, per-slot state (UDP only). gRPC sources keep an empty map.
    pub slot_data: Vec<HashMap<u64, SlotDataState>>,
    pub seen_coding: Vec<std::collections::HashSet<(u64, u32)>>,
    pub first_slot: Vec<Option<u64>>,
}

pub struct SlotDataState {
    pub received_indices: std::collections::HashSet<u32>,
    pub complete_indices: Vec<u32>,
    pub last_in_slot_index: Option<u32>,
    pub last_received_at: Instant,
}

#[derive(Default)]
pub struct SourceStats {
    pub total_shreds_received: u64,
    pub data_shreds: u64,
    pub coding_shreds: u64,
    pub broken_shreds: u64,
    pub transactions_decoded: u64,
    /// Distinct signatures observed via this source (used by both UDP after deshred and gRPC).
    pub signatures_seen: u64,
    /// Ping RTT samples in microseconds (rolling, for TUI).
    pub ping_us: std::collections::VecDeque<u64>,
    pub ping_max_samples: usize,
    pub ping_failures: u64,
    /// Auto-detected probe host (src IP of last UDP packet, or hostname from gRPC URL).
    pub probe_host: Option<String>,
    /// Per-batch deshred latency in microseconds (rolling, for TUI). UDP sources only.
    pub deshred_us: std::collections::VecDeque<u64>,
    pub deshred_max_samples: usize,
    /// Full unbounded history of ping samples: (wallclock_ms, rtt_us).
    pub ping_history: Vec<(u64, u64)>,
    /// Full unbounded history of deshred-latency samples: (wallclock_ms, dur_us).
    pub deshred_history: Vec<(u64, u64)>,
    /// PPS rate snapshots (wallclock_ms, packets_in_last_window). Updated by `tick_rate`.
    pub rate_history: Vec<(u64, u64)>,
    rate_last_count: u64,
    rate_last_at_ms: u64,
    /// Per-source delay between gRPC server-stamped `created_at` and our recv time, µs.
    /// Only populated for gRPC sources.
    pub grpc_server_lag_history: Vec<(u64, i64)>,
    /// Traceroute snapshots; one entry per `mtr`/`traceroute` run.
    pub mtr_history: Vec<MtrSnapshot>,
}

#[derive(Clone, Debug)]
pub struct MtrSnapshot {
    pub wallclock_ms: u64,
    pub backend: String,
    pub target_host: String,
    pub hops: Vec<MtrHop>,
}

#[derive(Clone, Debug, Default)]
pub struct MtrHop {
    pub idx: u32,
    pub host: String,
    pub sent: u32,
    pub loss_pct: f64,
    pub avg_ms: Option<f64>,
    pub best_ms: Option<f64>,
    pub worst_ms: Option<f64>,
    pub stddev_ms: Option<f64>,
}

impl StatsRegistry {
    pub fn new_with_windows(
        source_names: Vec<String>,
        source_kinds: Vec<SourceKind>,
        ping_window: usize,
        deshred_window: usize,
    ) -> Self {
        let n = source_names.len();
        assert_eq!(n, source_kinds.len());
        let per_source = (0..n)
            .map(|_| {
                let mut s = SourceStats::default();
                s.ping_max_samples = ping_window;
                s.deshred_max_samples = deshred_window;
                s
            })
            .collect();
        let t0_wallclock_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            source_names,
            source_kinds,
            t0_instant: Instant::now(),
            t0_wallclock_ms,
            shred_events: HashMap::new(),
            sig_events: HashMap::new(),
            per_source,
            slot_data: (0..n).map(|_| HashMap::new()).collect(),
            seen_coding: (0..n).map(|_| std::collections::HashSet::new()).collect(),
            first_slot: vec![None; n],
        }
    }

    pub fn instant_to_wallclock_ms(&self, t: Instant) -> u64 {
        let elapsed_ms = t.saturating_duration_since(self.t0_instant).as_millis() as u64;
        self.t0_wallclock_ms + elapsed_ms
    }

    pub fn record_data_shred(
        &mut self,
        source_id: usize,
        slot: u64,
        index: u32,
        data_complete: bool,
        last_in_slot: bool,
        received_at: Instant,
    ) {
        if self.first_slot[source_id].is_none() {
            self.first_slot[source_id] = Some(slot);
        }
        let n = self.source_names.len();
        let entry = self
            .shred_events
            .entry((slot, index))
            .or_insert_with(|| vec![None; n]);
        if entry[source_id].is_none() {
            entry[source_id] = Some(received_at);
        }
        self.per_source[source_id].total_shreds_received += 1;

        let slot_state = self.slot_data[source_id]
            .entry(slot)
            .or_insert_with(|| SlotDataState {
                received_indices: std::collections::HashSet::new(),
                complete_indices: Vec::new(),
                last_in_slot_index: None,
                last_received_at: received_at,
            });
        slot_state.last_received_at = received_at;
        if slot_state.received_indices.insert(index) {
            self.per_source[source_id].data_shreds += 1;
        }
        if data_complete && !slot_state.complete_indices.contains(&index) {
            slot_state.complete_indices.push(index);
        }
        if last_in_slot {
            slot_state.last_in_slot_index = Some(index);
        }
    }

    pub fn record_coding_shred(&mut self, source_id: usize, slot: u64, index: u32) {
        self.per_source[source_id].total_shreds_received += 1;
        if self.seen_coding[source_id].insert((slot, index)) {
            self.per_source[source_id].coding_shreds += 1;
        }
    }

    pub fn record_broken(&mut self, source_id: usize) {
        self.per_source[source_id].total_shreds_received += 1;
        self.per_source[source_id].broken_shreds += 1;
    }

    pub fn record_transactions(&mut self, source_id: usize, count: u64) {
        self.per_source[source_id].transactions_decoded += count;
    }

    pub fn record_ping(&mut self, source_id: usize, rtt_us: Option<u64>) {
        let now_ms = self.instant_to_wallclock_ms(Instant::now());
        let s = &mut self.per_source[source_id];
        match rtt_us {
            Some(v) => {
                let max = s.ping_max_samples.max(1);
                if s.ping_us.len() >= max {
                    s.ping_us.pop_front();
                }
                s.ping_us.push_back(v);
                s.ping_history.push((now_ms, v));
            }
            None => s.ping_failures += 1,
        }
    }

    pub fn record_deshred_latency(&mut self, source_id: usize, dur_us: u64) {
        let now_ms = self.instant_to_wallclock_ms(Instant::now());
        let s = &mut self.per_source[source_id];
        let max = s.deshred_max_samples.max(1);
        if s.deshred_us.len() >= max {
            s.deshred_us.pop_front();
        }
        s.deshred_us.push_back(dur_us);
        s.deshred_history.push((now_ms, dur_us));
    }

    pub fn set_probe_host(&mut self, source_id: usize, host: String) {
        if self.per_source[source_id].probe_host.is_none() {
            self.per_source[source_id].probe_host = Some(host);
        }
    }

    pub fn record_mtr_snapshot(&mut self, source_id: usize, snap: MtrSnapshot) {
        self.per_source[source_id].mtr_history.push(snap);
    }

    /// Sample current packet counter; produces a rolling PPS row. Call ~1/s from the prober.
    pub fn tick_rate(&mut self) {
        let now_ms = self.instant_to_wallclock_ms(Instant::now());
        for s in self.per_source.iter_mut() {
            let total = s.total_shreds_received + s.signatures_seen;
            let dt_ms = now_ms.saturating_sub(s.rate_last_at_ms);
            if s.rate_last_at_ms != 0 && dt_ms >= 500 {
                let delta = total.saturating_sub(s.rate_last_count);
                let pps = (delta as f64 / (dt_ms as f64 / 1000.0)) as u64;
                s.rate_history.push((now_ms, pps));
            }
            s.rate_last_count = total;
            s.rate_last_at_ms = now_ms;
        }
    }

    /// Record gRPC server-stamped `created_at` lag (server wallclock_ms → our wallclock_ms).
    /// Positive = update reached us after server emitted it; negative = clock skew.
    pub fn record_grpc_server_lag(&mut self, source_id: usize, server_ms: u64, recv: Instant) {
        let recv_ms = self.instant_to_wallclock_ms(recv);
        let lag_us = (recv_ms as i64 - server_ms as i64) * 1000;
        self.per_source[source_id]
            .grpc_server_lag_history
            .push((recv_ms, lag_us));
    }

    pub fn record_signature(&mut self, source_id: usize, sig: [u8; 64], received_at: Instant) {
        let n = self.source_names.len();
        let entry = self
            .sig_events
            .entry(sig)
            .or_insert_with(|| vec![None; n]);
        if entry[source_id].is_none() {
            entry[source_id] = Some(received_at);
            self.per_source[source_id].signatures_seen += 1;
        }
    }

    pub fn missed_data_shreds(&self, source_id: usize, settle: std::time::Duration) -> u64 {
        if self.source_kinds[source_id] != SourceKind::Udp {
            return 0;
        }
        let first_slot = self.first_slot[source_id];
        let now = Instant::now();
        let mut total_missed: u64 = 0;
        for (&slot, slot_state) in &self.slot_data[source_id] {
            if first_slot == Some(slot) {
                continue;
            }
            if let Some(last_idx) = slot_state.last_in_slot_index {
                if now.duration_since(slot_state.last_received_at) >= settle {
                    let expected = (last_idx + 1) as u64;
                    let received = slot_state
                        .received_indices
                        .iter()
                        .filter(|&&idx| idx <= last_idx)
                        .count() as u64;
                    total_missed += expected - received;
                }
            }
        }
        total_missed
    }

    /// Average and median lag (microseconds) of each source vs the fastest source per shred index.
    /// Only meaningful for UDP sources; gRPC entries are always None.
    pub fn shred_latency_vs_fastest(&self) -> Vec<(Option<f64>, Option<f64>)> {
        latency_stats_from(&self.shred_events, self.source_names.len())
            .into_iter()
            .map(|s| (s.avg_us, s.p50_us))
            .collect()
    }

    pub fn shred_first_source_counts(&self) -> Vec<u64> {
        first_counts_from(&self.shred_events, self.source_names.len())
    }

    /// Per-source full latency stats vs the fastest source for each signature.
    pub fn sig_latency_vs_fastest(&self) -> Vec<LatStats> {
        latency_stats_from(&self.sig_events, self.source_names.len())
    }

    pub fn sig_first_source_counts(&self) -> Vec<u64> {
        first_counts_from(&self.sig_events, self.source_names.len())
    }

    pub fn sig_event_count(&self) -> usize {
        self.sig_events.len()
    }

    pub fn ping_summary(&self, source_id: usize) -> PingSummary {
        let s = &self.per_source[source_id];
        if s.ping_us.is_empty() {
            return PingSummary {
                last_ms: None,
                avg_ms: None,
                min_ms: None,
                max_ms: None,
                jitter_ms: None,
                samples: 0,
                failures: s.ping_failures,
                host: s.probe_host.clone(),
            };
        }
        let mut v: Vec<u64> = s.ping_us.iter().copied().collect();
        let last = *v.last().unwrap();
        let avg = v.iter().sum::<u64>() as f64 / v.len() as f64;
        v.sort_unstable();
        let min = *v.first().unwrap();
        let max = *v.last().unwrap();
        let p50 = v[v.len() / 2];
        let jitter = v
            .iter()
            .map(|x| ((*x as i64) - p50 as i64).unsigned_abs())
            .sum::<u64>() as f64
            / v.len() as f64;
        PingSummary {
            last_ms: Some(last as f64 / 1000.0),
            avg_ms: Some(avg / 1000.0),
            min_ms: Some(min as f64 / 1000.0),
            max_ms: Some(max as f64 / 1000.0),
            jitter_ms: Some(jitter / 1000.0),
            samples: v.len() as u64,
            failures: s.ping_failures,
            host: s.probe_host.clone(),
        }
    }

    /// Most-recent PPS sample (last entry of rate_history). 0 if no samples yet.
    pub fn current_pps(&self, source_id: usize) -> u64 {
        self.per_source[source_id]
            .rate_history
            .last()
            .map(|&(_, v)| v)
            .unwrap_or(0)
    }

    /// Summary of gRPC server-time lag in milliseconds for a source.
    pub fn grpc_server_lag_summary(&self, source_id: usize) -> ServerLagSummary {
        let v: Vec<i64> = self.per_source[source_id]
            .grpc_server_lag_history
            .iter()
            .map(|&(_, l)| l)
            .collect();
        if v.is_empty() {
            return ServerLagSummary::default();
        }
        let mut sorted = v.clone();
        sorted.sort_unstable();
        let pick = |p: f64| sorted[((sorted.len() as f64 - 1.0) * p) as usize] as f64 / 1000.0;
        let avg = (v.iter().sum::<i64>() as f64 / v.len() as f64) / 1000.0;
        ServerLagSummary {
            samples: v.len() as u64,
            avg_ms: Some(avg),
            p50_ms: Some(pick(0.5)),
            p90_ms: Some(pick(0.9)),
            p99_ms: Some(pick(0.99)),
        }
    }

    pub fn deshred_summary(&self, source_id: usize) -> DeshredSummary {
        let s = &self.per_source[source_id];
        if s.deshred_us.is_empty() {
            return DeshredSummary::default();
        }
        let mut v: Vec<u64> = s.deshred_us.iter().copied().collect();
        let avg = v.iter().sum::<u64>() as f64 / v.len() as f64;
        v.sort_unstable();
        let pick = |p: f64| v[((v.len() as f64 - 1.0) * p) as usize] as f64;
        DeshredSummary {
            samples: v.len() as u64,
            avg_us: Some(avg),
            p50_us: Some(pick(0.5)),
            p90_us: Some(pick(0.9)),
            p99_us: Some(pick(0.99)),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PingSummary {
    pub last_ms: Option<f64>,
    pub avg_ms: Option<f64>,
    pub min_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub jitter_ms: Option<f64>,
    pub samples: u64,
    pub failures: u64,
    pub host: Option<String>,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct DeshredSummary {
    pub samples: u64,
    pub avg_us: Option<f64>,
    pub p50_us: Option<f64>,
    pub p90_us: Option<f64>,
    pub p99_us: Option<f64>,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct ServerLagSummary {
    pub samples: u64,
    pub avg_ms: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p90_ms: Option<f64>,
    pub p99_ms: Option<f64>,
}

#[derive(Clone, Copy, Default)]
pub struct LatStats {
    pub avg_us: Option<f64>,
    pub p50_us: Option<f64>,
    pub p90_us: Option<f64>,
    pub p99_us: Option<f64>,
}

fn first_counts_from<K: std::hash::Hash + Eq>(
    events: &HashMap<K, Vec<Option<Instant>>>,
    n_sources: usize,
) -> Vec<u64> {
    let mut counts = vec![0u64; n_sources];
    for timestamps in events.values() {
        let mut earliest: Option<(usize, Instant)> = None;
        for (sid, ts) in timestamps.iter().enumerate() {
            if let Some(t) = ts {
                match earliest {
                    None => earliest = Some((sid, *t)),
                    Some((_, et)) if *t < et => earliest = Some((sid, *t)),
                    _ => {}
                }
            }
        }
        if let Some((sid, _)) = earliest {
            counts[sid] += 1;
        }
    }
    counts
}

fn latency_stats_from<K: std::hash::Hash + Eq>(
    events: &HashMap<K, Vec<Option<Instant>>>,
    n_sources: usize,
) -> Vec<LatStats> {
    let mut deltas: Vec<Vec<f64>> = (0..n_sources).map(|_| Vec::new()).collect();
    for timestamps in events.values() {
        let earliest = timestamps.iter().filter_map(|t| *t).min();
        let earliest = match earliest {
            Some(e) => e,
            None => continue,
        };
        for (sid, ts) in timestamps.iter().enumerate() {
            if let Some(t) = ts {
                let delta = t.duration_since(earliest).as_micros() as f64;
                deltas[sid].push(delta);
            }
        }
    }
    deltas
        .into_iter()
        .map(|mut d| {
            if d.is_empty() {
                return LatStats::default();
            }
            let n = d.len();
            let avg = d.iter().sum::<f64>() / n as f64;
            d.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let pick = |p: f64| -> f64 {
                let idx = ((n as f64 - 1.0) * p) as usize;
                d[idx]
            };
            LatStats {
                avg_us: Some(avg),
                p50_us: Some(pick(0.5)),
                p90_us: Some(pick(0.9)),
                p99_us: Some(pick(0.99)),
            }
        })
        .collect()
}
