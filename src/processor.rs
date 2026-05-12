use crate::receiver::ShredPacket;
use crate::stats::StatsRegistry;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_ledger::shred::{Shred, Shredder};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use wincode::{containers::Vec as WincodeVec, Deserialize};

struct ShredEntry {
    shred: Shred,
    received_at: Instant,
}

struct SlotState {
    /// data shred index → (Shred, when we received it)
    data_shreds: HashMap<u32, ShredEntry>,
    /// All data_complete boundary indices seen
    complete_indices: Vec<u32>,
    /// Last time a shred arrived for this slot
    last_received_at: Instant,
    /// Whether we've already deshredded this slot
    deshredded: bool,
}

pub struct ShredProcessor {
    source_id: usize,
    stats: Arc<Mutex<StatsRegistry>>,
    slot_state: HashMap<u64, SlotState>,
    settle_duration: Duration,
}

impl ShredProcessor {
    pub fn new(source_id: usize, stats: Arc<Mutex<StatsRegistry>>, settle_duration: Duration) -> Self {
        Self {
            source_id,
            stats,
            slot_state: HashMap::new(),
            settle_duration,
        }
    }

    pub async fn run(mut self, mut rx: mpsc::UnboundedReceiver<ShredPacket>) {
        let mut last_sweep = Instant::now();
        loop {
            // Use recv with timeout to periodically check settled slots
            match tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
                Ok(Some(packet)) => self.process_packet(packet),
                Ok(None) => break, // channel closed
                Err(_) => {}       // timeout, just sweep
            }

            // Sweep for settled slots every second
            if last_sweep.elapsed() >= Duration::from_secs(1) {
                self.sweep_settled_slots();
                last_sweep = Instant::now();
            }
        }
        // Final sweep on shutdown
        self.sweep_settled_slots();
    }

    fn process_packet(&mut self, packet: ShredPacket) {
        let src_ip = packet.src_ip;
        self.stats
            .lock()
            .unwrap()
            .set_probe_host(self.source_id, src_ip.to_string());
        let shred = match Shred::new_from_serialized_shred(packet.data) {
            Ok(s) => s,
            Err(_) => {
                self.stats.lock().unwrap().record_broken(self.source_id);
                return;
            }
        };

        let slot = shred.slot();
        let index = shred.index();

        if !shred.is_data() {
            self.stats
                .lock()
                .unwrap()
                .record_coding_shred(self.source_id, slot, index);
            return;
        }

        let is_complete = shred.data_complete();
        let is_last = shred.last_in_slot();

        self.stats.lock().unwrap().record_data_shred(
            self.source_id,
            slot,
            index,
            is_complete,
            is_last,
            packet.received_at,
        );

        let slot_state = self.slot_state.entry(slot).or_insert_with(|| SlotState {
            data_shreds: HashMap::new(),
            complete_indices: Vec::new(),
            last_received_at: packet.received_at,
            deshredded: false,
        });

        slot_state.last_received_at = packet.received_at;
        slot_state
            .data_shreds
            .entry(index)
            .or_insert(ShredEntry { shred, received_at: packet.received_at });
        if is_complete && !slot_state.complete_indices.contains(&index) {
            slot_state.complete_indices.push(index);
        }
    }

    fn sweep_settled_slots(&mut self) {
        let now = Instant::now();
        let settled: Vec<u64> = self
            .slot_state
            .iter()
            .filter(|(_, s)| !s.deshredded && now.duration_since(s.last_received_at) >= self.settle_duration)
            .map(|(&slot, _)| slot)
            .collect();

        for slot in settled {
            self.deshred_slot(slot);
        }
    }

    fn deshred_slot(&mut self, slot: u64) {
        let slot_state = match self.slot_state.get_mut(&slot) {
            Some(s) => s,
            None => return,
        };
        slot_state.deshredded = true;

        let mut boundaries = slot_state.complete_indices.clone();
        boundaries.sort();

        for end_idx in boundaries {
            // Find start: either 0 or one past the previous data_complete boundary
            let start = slot_state
                .complete_indices
                .iter()
                .filter(|&&idx| idx < end_idx)
                .max()
                .map(|&idx| idx + 1)
                .unwrap_or(0);

            // Collect consecutive shreds in range
            let mut shreds: Vec<&Shred> = Vec::new();
            let mut batch_received_at = Instant::now() - Duration::from_secs(3600);
            let mut batch_first_at = Instant::now();
            let mut has_gap = false;
            for idx in start..=end_idx {
                match slot_state.data_shreds.get(&idx) {
                    Some(entry) => {
                        shreds.push(&entry.shred);
                        if entry.received_at > batch_received_at {
                            batch_received_at = entry.received_at;
                        }
                        if entry.received_at < batch_first_at {
                            batch_first_at = entry.received_at;
                        }
                    }
                    None => {
                        has_gap = true;
                        break;
                    }
                }
            }
            if has_gap || shreds.is_empty() {
                continue;
            }

            let payloads: Vec<&[u8]> = shreds.iter().map(|s| s.payload().as_ref()).collect();
            if let Ok(payload) = Shredder::deshred(payloads) {
                if let Ok(entries) =
                    <WincodeVec<Entry, MaxDataShredsLen> as Deserialize>::deserialize(&payload)
                {
                    let tx_count: u64 =
                        entries.iter().map(|e| e.transactions.len() as u64).sum();
                    let deshred_done = Instant::now();
                    let deshred_us = deshred_done
                        .saturating_duration_since(batch_first_at)
                        .as_micros() as u64;
                    let mut stats = self.stats.lock().unwrap();
                    stats.record_transactions(self.source_id, tx_count);
                    stats.record_deshred_latency(self.source_id, deshred_us);
                    for entry in entries.iter() {
                        for tx in entry.transactions.iter() {
                            if let Some(sig0) = tx.signatures.first() {
                                let r: &[u8] = sig0.as_ref();
                                if r.len() >= 64 {
                                    let mut arr = [0u8; 64];
                                    arr.copy_from_slice(&r[..64]);
                                    stats.record_signature(
                                        self.source_id,
                                        arr,
                                        batch_received_at,
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
