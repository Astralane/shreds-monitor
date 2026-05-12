# shreds-monitor

Live latency / loss comparison tool for Solana data feeds.

- **UDP shred sources** — any provider that forwards raw Solana shreds over UDP (Astralane, jito-shredstream, validator turbine, self-hosted shred-hub).
- **gRPC sources** — any [yellowstone-grpc](https://github.com/rpcpool/yellowstone-grpc)–compatible endpoint (Triton, Helius LaserStream, a self-hosted yellowstone plugin on agave / firedancer).

The tool decodes shreds in-process, subscribes to `SubscribeUpdate::Transaction` from each gRPC endpoint, matches them by Solana primary signature, and reports who saw each transaction first and by how much. A live TUI shows the running picture; on exit a single `.zip` measurement bundle is written with the full raw sample CSVs, summary tables, and machine-readable `run.json`. Share the zip for off-line analysis — `x_token` values are blanked out before writing.

Linux x86_64. Other targets are not supported.

---

## 1. Install build & runtime dependencies

Build-time deps (in [§ System packages](#system-packages)) are needed only when you run `cargo build`. The runtime tool also shells out to two small CLI utilities for the network-probe metrics:

- **`ping`** (`iputils-ping` on Debian/Ubuntu, `iputils` on Fedora/RHEL) — used by the per-source RTT prober.
- **`mtr`** (`mtr-tiny` on Debian/Ubuntu, `mtr` on Fedora/RHEL) — used by the continuous per-source traceroute / hop-loss tracker.

Both are unprivileged (no `sudo`, no `CAP_NET_RAW`) when invoked the way the monitor calls them. If either is missing, the monitor logs a warning and skips that metric — all other measurements still work.

Install on **Ubuntu / Debian**:

```bash
sudo apt install -y iputils-ping mtr-tiny
```

Install on **Fedora / RHEL / Rocky / Amazon Linux**:

```bash
sudo dnf install -y iputils mtr
```

<a id="system-packages"></a>
### Rust toolchain

If you don't already have a recent stable Rust:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
```

Minimum required version: **Rust 1.80**.

### System packages

**Ubuntu / Debian:**

```bash
sudo apt update
sudo apt install -y \
    build-essential pkg-config \
    libssl-dev zlib1g-dev \
    llvm-dev libclang-dev clang \
    cmake \
    libstdc++-13-dev \
    libibverbs-dev
```

If `libstdc++-13-dev` isn't available on your distro version, install the latest one apt offers (`apt-cache search '^libstdc\+\+-[0-9]+-dev$'` to list, then `sudo apt install -y libstdc++-12-dev` for example).

**Fedora / RHEL / Rocky / Amazon Linux:**

```bash
sudo dnf install -y \
    gcc gcc-c++ make pkgconfig \
    openssl-devel zlib-devel \
    llvm-devel clang-devel \
    cmake \
    libstdc++-devel \
    libibverbs-devel rdma-core-devel
```

What these are for:

| Package | Why it's needed |
|---|---|
| `build-essential` / `gcc` / `make` | Compile transitive C deps (rocksdb, openssl, blst, etc.) |
| `pkg-config` | Locate native libs at build time |
| `libssl-dev` / `openssl-devel` | TLS for `tonic` (gRPC over HTTPS) |
| `zlib1g-dev` / `zlib-devel` | Required by `protobuf-src` (proto compiler bootstrap) |
| `llvm-dev` + `libclang-dev` + `clang` | `bindgen` for `solana-perf` / `solana-ledger` |
| `cmake` | Builds `blst` and `ring` from source |
| `libstdc++-*-dev` | C++ stdlib headers for rocksdb |
| `libibverbs-dev` / `rdma-core-devel` | Linked transitively by `solana-perf` (XDP / RDMA support) |

If `cargo build` complains about a missing system library, the message will name the missing `lib*.so`; install the corresponding `-dev` package and retry.

## 2. Build

```bash
cargo build --release
```

The first build downloads and compiles ~600 crates including a Solana fork, expect ~5–15 minutes. The binary lands at `./target/release/shreds-monitor` (~80 MB).

Subsequent builds are incremental and finish in seconds.

## 3. Configure

Copy the example to a working config:

```bash
cp config.example.yaml config.yaml
```

Edit `config.yaml`:

1. **UDP shred source** — set `shred_sources[0].udp_port` to the local port your shred provider is forwarding to. Make sure:
   - That port is open on this host's firewall.
   - Your shred provider has whitelisted this host's egress IP (talk to your provider).
2. **gRPC source** — set `grpc_sources[0].url`, `x_token`, and `commitment` for your yellowstone-grpc provider.

The config supports any number of `shred_sources` and `grpc_sources` — add more entries to compare multiple providers in one run.

## 4. Run

```bash
./target/release/shreds-monitor \
  --config-path config.yaml \
  --output-zip my-run.zip
```

A live TUI appears with two tables refreshed once per second:

- **Top: Shred Sources (shred-index level)** — UDP source counters (Total / Unique / Data / Broken / Missed), instant PPS, ping RTT, per-batch deshred latency, plus per-shred-index lag comparisons when ≥ 2 UDP sources are configured. (Coding-shred counter is tracked under the hood and surfaces in the zip's `shred_table.txt` / `run.json`, but is omitted from the live table to keep it scannable.)
- **Bottom: All Sources (signature level)** — UDP + gRPC, compared by primary transaction signature. Shows `First (%)`, `Avg/P50/P99 Lag (µs)`, and `SrvLag P50/P99 (ms)` (server-to-client delay for gRPC, computed from `SubscribeUpdate.created_at`). The full distribution including P90 is in the zip's `samples/sig_events.csv` and `run.json`.

Press **Ctrl-C** to stop. On exit:

- Both tables and a per-source ping breakdown are printed to stdout.
- A measurement bundle is written to `--output-zip` (default: `shreds-monitor-YYYY-MM-DDTHH-MM-SS.zip` in cwd).

To skip the zip pass `--output-zip ''`.

### Recommended runtime

Run for at least **5 minutes** of real Solana mainnet traffic to get meaningful signature-level statistics. 10–15 minutes gives stable percentile estimates.

If you want long captures, watch memory: `shred_events` and `sig_events` HashMaps grow unboundedly during a run (≈ 100 B per signature, ≈ 80 B per shred). Plan for ~1 GB of RAM per hour at mainnet rates.

## 5. Output zip layout

```
my-run.zip
├── README.txt                  manifest, start/end times, source list, t0 anchor
├── config.sanitized.yaml       config used for the run (x_token fields blanked)
├── system.txt                  uname / cpu / NIC / sysctl-net / ip-addr / ethtool
├── shred_table.txt             final shred-index-level table
├── sig_table.txt               final signature-level table (UDP + gRPC)
├── ping_summary.txt            per-source ping last/avg/min/max/jitter/samples/fails
├── mtr_summary.txt             latest traceroute snapshot per source, pretty-printed
├── run.json                    everything above + per-source aggregates, machine-readable
└── samples/
    ├── shred_events.csv        per (slot, index): first-seen offset (µs from t0) per source
    ├── sig_events.csv          per primary signature: same per source
    ├── ping_history.csv        every ping sample (source, wallclock_ms, rtt_us)
    ├── deshred_history.csv     every per-batch deshred-latency sample (UDP only)
    ├── rate_history.csv        1 Hz packets-per-second per source
    ├── grpc_server_lag.csv     per-tx (recv_ms − server `created_at`) for gRPC sources
    └── mtr_history.csv         every traceroute hop row (source, snapshot ts, hop_idx, host, avg/best/worst/loss/stddev)
```

CSVs are unbounded — load them in pandas / duckdb / sqlite and recompute any cohort / percentile / time-of-day slice you want. `t0_wallclock_ms` in `run.json` is the anchor for converting `*_us` offsets in `shred_events.csv` / `sig_events.csv` back to wallclock time.

## What each metric measures

| Metric | Where | What it tells you |
|---|---|---|
| `Total / Data / Coding / Broken` | shred table | UDP packet counters, breakdown by shred kind, decode errors |
| `Missed` | shred table | Data shreds missing in slots whose `LAST_SHRED_IN_SLOT` we saw — truly lost shreds |
| `PPS` | both | Instantaneous packets-per-second per source, 1 Hz sampling |
| `Probe Host` / `Ping (ms)` | both | OS `ping -c 1 -W 1` RTT to each source's edge IP. Auto-detected from src IP for UDP, parsed from URL for gRPC |
| `Avg / Med Lag (µs)` | shred table | For each (slot, shred_index) seen by ≥ 2 sources, how far behind the fastest this source ran (useful when comparing ≥ 2 UDP feeds) |
| `Avg / P99 Desh (µs)` | shred table | Per-batch deshred latency: first-shred-recv → `Shredder::deshred` returns. CPU/scheduling bound, not network |
| `First (%)` | sig table | Per signature, share of cases where this source's first-seen timestamp was the earliest across all sources |
| `Avg / P50 / P99 Lag (µs)` | sig table (TUI), full P50/P90/P99 in zip | Distribution of `recv_at − fastest_source_recv_at` per signature |
| `SrvLag P50 / P99 (ms)` | sig table | gRPC sources only: `recv_at − server.created_at`. Isolates server-to-client network delay from validator-side processing |
| traceroute / MTR | zip only | Per-hop RTT and packet loss from this host to each source's edge, recomputed every `traceroute.interval_secs`. Shells out to `mtr --report --json` (must be on PATH) |

## Quick sanity check before sending a real run

Verify the gRPC side works in isolation — comment out the `shred_sources` block, run for 30 seconds, confirm `grpc_sources[*].Sigs Seen` is growing in the bottom table. If yes, your `url` + `x_token` + `commitment` are correct.

## How to read the result for "is the shred slow or the RPC slow?"

Pattern that diagnoses "my RPC is slower than Triton":

1. Put **the client's shred feed** (the UDP forwarder feeding their RPC) in `shred_sources`.
2. Put **Triton** or **Helius LaserStream** AND **the client's own RPC yellowstone** in `grpc_sources`.
3. Run on a host **in the same datacenter as the client's RPC**, for at least 5 minutes.

Read the sig-level table:

- **Shred feed `First (%) ≈ 100%`** ⇒ shreds arrive fine; the gap sits downstream (validator settings, yellowstone plugin tuning, NIC, CPU affinity).
- **Shred feed `First (%) ≪ 100%`** vs Triton ⇒ the shred path itself is losing the race; push back on the shred provider.

Cross-check `SrvLag` for gRPC rows — that's pure server-to-you delay, isolated from validator processing time.

Multi-region control: add a second LaserStream endpoint in a different geography (e.g. `helius-fra` + `helius-ewr`). The lag between them quantifies pure network distance, independent of server quality — a good anchor for interpreting absolute numbers.

## CLI reference

```
shreds-monitor --config-path PATH [--output-zip PATH]
```

- `--config-path PATH` *(required)* — path to the YAML config.
- `--output-zip PATH` *(optional)* — destination for the measurement bundle.
  Default: `shreds-monitor-YYYY-MM-DDTHH-MM-SS.zip` in cwd.
  Pass `--output-zip ''` to skip writing the zip.

Environment:

- `RUST_LOG=info` (or `debug` / `trace`) — enable structured logs. Logs go to stderr; the TUI lives on stdout / alt-screen, so log lines don't disrupt the table.

## License

MIT OR Apache-2.0.
