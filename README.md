# shreds-monitor

Live latency / loss comparison tool for Solana data feeds:

- **UDP shred sources** — any provider that forwards raw Solana shreds over UDP (Astralane, jito-shredstream, validator turbine, your own shred-hub).
- **gRPC sources** — any [yellowstone-grpc](https://github.com/rpcpool/yellowstone-grpc)–compatible endpoint (Triton, Helius LaserStream, a self-hosted yellowstone plugin on agave/firedancer).

The tool decodes shreds in-process, subscribes to `SubscribeUpdate::Transaction` from each gRPC endpoint, matches them by Solana primary signature, and reports who saw each transaction first and by how much.

On exit it writes a single `.zip` measurement bundle (sanitized config, system info, summary tables, full raw CSV sample data, and a `run.json`). Share this zip for off-line analysis — no auth tokens are leaked.

## What it measures

| Metric | Where | What it tells you |
|---|---|---|
| `Total / Data / Coding / Broken` | shred table | UDP packet counters, breakdown by shred kind, decode errors |
| `Missed` | shred table | Data shreds missing in slots whose `LAST_SHRED_IN_SLOT` we saw — truly lost shreds |
| `PPS` | both | Instantaneous packets-per-second per source, 1 Hz |
| `Probe Host` / `Ping (ms)` | both | OS ping RTT to each source's edge IP (auto-detected from src IP for UDP, parsed from URL for gRPC) |
| `Avg / Med Lag (µs)` | shred table | For each (slot, shred_index) seen by ≥2 sources, how far behind the fastest this source ran (only useful when comparing ≥2 UDP feeds) |
| `Avg / P99 Desh (µs)` | shred table | Per-batch deshred latency: first-shred-recv → `Shredder::deshred` returns. Bounded by CPU/scheduling, not network |
| `First (%)` | sig table | Per signature, what % of the time this source's first-seen timestamp was the earliest across all sources |
| `Avg / P50 / P90 / P99 Lag (µs)` | sig table | Distribution of `recv_at − fastest_source_recv_at` per signature |
| `SrvLag P50 / P99 (ms)` | sig table | For gRPC sources only: `recv_at − server.created_at`. Isolates server-to-client network delay from validator-side processing |

## Build

```bash
cargo build --release
```

The compiled binary is `./target/release/shreds-monitor`.

### Prerequisites

Standard Rust toolchain (stable, 1.80+) plus a C/C++ toolchain for the transitive `solana-ledger` build. On Ubuntu/Debian:

```bash
sudo apt install -y build-essential pkg-config libssl-dev zlib1g-dev \
                    llvm-dev libclang-dev clang cmake libstdc++-13-dev
```

On Fedora/RHEL:

```bash
sudo dnf install -y gcc gcc-c++ make pkgconfig openssl-devel zlib-devel \
                    llvm-devel clang-devel cmake libstdc++-devel
```

No `sudo` is required at runtime — the monitor binds an unprivileged UDP socket and uses `ping(8)` for the probe.

## Run

1. Copy `config.example.yaml` to `config.yaml`.
2. Set `shred_sources[0].udp_port` to the local port your shred provider is forwarding to. Make sure that port is open on this host and the provider has whitelisted this host's egress IP.
3. Set `grpc_sources[0].url` and `x_token` for your yellowstone-grpc provider.

```bash
./target/release/shreds-monitor \
  --config-path config.yaml \
  --output-zip my-run.zip
```

A live TUI shows two tables, refreshed once per second. Press Ctrl-C to stop. On exit:

1. The final tables and a per-source ping breakdown are printed to stdout.
2. A measurement bundle is written to `--output-zip` (defaults to `shreds-monitor-YYYY-MM-DDTHH-MM-SS.zip` in the cwd).

To skip the zip, pass `--output-zip ''`.

## Quick sanity check (no real shred provider needed)

You can verify the gRPC side works in isolation by configuring only `grpc_sources` (commenting the entire `shred_sources` block) — the monitor will run with just the sig-level table populated. Useful for confirming `x_token` + URL + commitment before plumbing the UDP source.

## Output zip layout

```
my-run.zip
├── README.txt                  manifest, start/end times, source list, t0 anchor
├── config.sanitized.yaml       config used for the run (x_token fields blanked)
├── system.txt                  uname / cpu / NIC / sysctl-net / ip-addr / ethtool
├── shred_table.txt             final shred-index-level comparison table
├── sig_table.txt               final signature-level table (UDP + gRPC)
├── ping_summary.txt            per-source ping last/avg/min/max/jitter/samples/fails
├── run.json                    everything above + per-source aggregates, machine-readable
└── samples/
    ├── shred_events.csv        per-(slot,index): first-seen offset (µs from t0) per source
    ├── sig_events.csv          per primary-signature: same per source
    ├── ping_history.csv        every ping sample (source, wallclock_ms, rtt_us)
    ├── deshred_history.csv     every per-batch deshred-latency sample (UDP only)
    ├── rate_history.csv        1 Hz packets-per-second per source
    └── grpc_server_lag.csv     per-tx (recv_ms − server `created_at`) for gRPC sources
```

CSVs are unbounded — load them in pandas/duckdb/sqlite and recompute any cohort / percentile / time-of-day slice. `t0_wallclock_ms` in `run.json` is the anchor for converting `*_us` offsets in `shred_events.csv` / `sig_events.csv` back to wallclock.

## How to read the result for "is the shred slow or the RPC slow?"

Pattern that diagnoses a paying client's "my RPC is slower than Triton" complaint:

1. Put **the client's shred feed** (the UDP forwarder feeding their RPC) in `shred_sources`.
2. Put **Triton** (or Helius LaserStream — both are yellowstone-grpc) and **the client's own RPC yellowstone** in `grpc_sources`.
3. Run on a host **in the same datacenter as the client's RPC**, for at least 5 minutes.

Read the sig-level table:

- **Their shred feed's `First (%) ≈ 100%`** and gRPC sources show their typical `Lag` ⇒ shreds are arriving fine, the gap they see is downstream of shreds (i.e. inside their RPC stack — validator settings, yellowstone-plugin tuning, NIC, CPU affinity).
- **Their shred feed's `First (%) << 100%`** vs Triton ⇒ the shred path itself is losing the race. Push back on the shred provider.

Cross-check with `SrvLag` for gRPC rows — that's pure server-to-you delay, isolated from how long the validator took to process the slot.

Add a **second LaserStream region** as a control:

```yaml
grpc_sources:
  - name: "helius-fra"
    url: "https://laserstream-mainnet-fra.helius-rpc.com"
    x_token: "..."
    commitment: "processed"
  - name: "helius-ewr"
    url: "https://laserstream-mainnet-ewr.helius-rpc.com"
    x_token: "..."
    commitment: "processed"
```

Same provider, different geography. The lag between them tells you how much of the variance is just network distance vs server processing. Useful sanity for interpreting absolute numbers.

## Known limitations

- `shred_events` and `sig_events` HashMaps grow unboundedly during a run (≈ 100 bytes per signature, ≈ 80 bytes per shred). Plan for ~1 GB of RAM per hour at Solana mainnet rates. For long captures, run shorter sessions and concatenate the CSVs offline.
- Synthetic shred generators (e.g. `shreds-load-gen`) produce structurally-valid Merkle shreds with empty `Vec<Entry>` payloads — they pass the parser but produce 0 transactions and 0 signatures. Use real shred providers for end-to-end sig-level comparison.
- `SrvLag` resolution is bounded by the yellowstone server's `created_at` precision (milliseconds in current implementations).
- Probe uses one-shot `ping -c 1 -W 1` — single sample per interval. For richer RTT statistics, scrape the OS instead.

## License

MIT OR Apache-2.0.
