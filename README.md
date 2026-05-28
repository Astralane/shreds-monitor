# shreds-latency-probe

Measures end-to-end latency of Solana data feeds — UDP shred sources and yellowstone-gRPC endpoints — and reports who saw each transaction first.

Linux x86_64 only.

## 1. Install dependencies

```bash
sudo apt update
sudo apt install -y \
    build-essential pkg-config cmake \
    libssl-dev zlib1g-dev \
    llvm-dev libclang-dev clang \
    libstdc++-13-dev libibverbs-dev \
    iputils-ping mtr-tiny
```

Install Rust (1.80+) if missing:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
```

## 2. Build

```bash
cargo build --release
```

First build takes 5–15 minutes. Binary lands at `./target/release/shreds-monitor`.

## 3. Configure

```bash
cp config.example.yaml config.yaml
```

Edit `config.yaml`:

- **`shred_sources`** — local UDP port your shred provider forwards to. Open the port in your firewall and have the provider whitelist this host's egress IP.
- **`grpc_sources`** — `url`, `x_token`, and `commitment` for each yellowstone-gRPC endpoint.

Add as many of each as you want; they'll be compared side-by-side.

## 4. Run

```bash
./target/release/shreds-monitor \
  --config-path config.yaml \
  --output-zip my-run.zip
```

A live TUI shows per-source counters and lag. Press **Ctrl-C** to stop.

Run for at least **5 minutes** of mainnet traffic; 10–15 minutes gives stable percentiles.

On exit, a `.zip` bundle is written with raw CSVs, summary tables, and `run.json`. `x_token` values are stripped. Share the zip for offline analysis.

## 5. Reading the result

Bottom (signature) table:

- **`First (%)`** — share of transactions where this source was earliest.
- **`Lag (µs)`** — how far behind the fastest source, per transaction.
- **`SrvLag (ms)`** — gRPC only; server-to-client delay (`recv_at − server.created_at`). Isolates network from validator-side processing.

To diagnose "is the shred slow or the RPC slow?":

1. Put the client's shred feed in `shred_sources`.
2. Put a reference gRPC (Triton / Helius LaserStream) **and** the client's own gRPC in `grpc_sources`.
3. Run in the same datacenter as the client's RPC.

If the shred feed wins ≈100% but the client's gRPC lags, the gap is downstream of shred ingest. If the shred feed itself loses, push back on the shred provider.

## CLI

```
shreds-monitor --config-path PATH [--output-zip PATH]
```

- `--output-zip ''` skips writing the zip.
- `RUST_LOG=info` enables logs (stderr; doesn't disturb the TUI).

## License

MIT OR Apache-2.0.
