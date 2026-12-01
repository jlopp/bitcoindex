# bitcoindex

High-performance Bitcoin blockchain indexer, analytics warehouse, and API server (`bidx`).

`bitcoindex` reads raw `blk*.dat` and `rev*.dat` files directly from a synced Bitcoin Core node (zero RPC/JSON on the bulk hot path), resolves spent prevouts and fees, loads columnar data into ClickHouse, and serves Esplora REST, Electrum 1.4 (TCP/TLS/WebSocket + JSON-RPC), BIP-158 compact block filters, and live ZMQ mempool/reorg updates.

## Quickstart

Prerequisite: a synced Bitcoin Core node (`~/.bitcoin/blocks`) and a running ClickHouse instance (`localhost:9000` / `:8123`).

### 1. Install `bidx`

One command on Linux (`x86_64` / `aarch64`) — downloads the verified prebuilt binary and installs runtime dependencies (`libzmq5`, `liburing2`, `clickhouse-client`):

```bash
curl -fsSL https://raw.githubusercontent.com/jlopp/bitcoindex/master/scripts/install.sh | sh
```

Alternatives (see [`doc/INSTALL.md`](doc/INSTALL.md) for `.deb`/`.rpm`/`.apk`, Nix, source builds, and flags like `--dry-run` or `--no-deps`):

```bash
brew install jlopp/tap/bitcoindex                                                        # Homebrew
docker run --rm ghcr.io/jlopp/bitcoindex:latest --help                                   # Container
cargo install --git https://github.com/jlopp/bitcoindex --locked --bin bidx              # Cargo
```

### 2. Get running (pick your fastest path)

#### Option A: Turnkey all-in-one daemon (`bidx run`)
Initializes ClickHouse, bulk-syncs from `blk*.dat`, tracks live blocks + mempool over ZMQ/RPC, handles reorgs, and serves Esplora REST (`:8432`) + Electrum (`:50001`) + Prometheus metrics (`:9101`) in one command:

```bash
bidx run --utxo ./utxo-db --start-clickhouse
```

(`--start-clickhouse` launches a tuned local `clickhouse` server or Docker Compose if ClickHouse isn't already running; `--blocks-dir`, `--cookie`, `--rpc-url`, and ZMQ endpoints are auto-discovered from `~/.bitcoin/bitcoin.conf`.)

#### Option B: Maximum-speed bulk load into ClickHouse (`--use-rev-files --direct-clickhouse`)
Streams enriched blocks in parallel directly from `blk*.dat` + `rev*.dat` into ClickHouse over compressed `RowBinary` with zero RocksDB or Parquet disk I/O, then starts the API server:

```bash
bidx init-db
bidx parse --use-rev-files --direct-clickhouse
bidx serve
```

*(Want to follow with `bidx live` after a `--use-rev-files` bulk load? Run `bitcoin-cli dumptxoutset utxo.dat && bidx load-utxo-snapshot --snapshot utxo.dat --utxo ./utxo-db` to seed the live UTXO store in seconds.)*

#### Option C: Docker Compose (ClickHouse + `bidx` included)

```bash
mkdir -p data/{utxo,out,clickhouse}
BLOCKS_DIR=~/.bitcoin/blocks docker compose up -d clickhouse
BLOCKS_DIR=~/.bitcoin/blocks docker compose run --rm bidx init-db
BLOCKS_DIR=~/.bitcoin/blocks docker compose run --rm bidx parse --blocks-dir /data/blocks --use-rev-files --direct-clickhouse
BLOCKS_DIR=~/.bitcoin/blocks docker compose up -d bidx
```

#### Option D: Offline Parquet ETL (no ClickHouse required during parse)

```bash
bidx parse --utxo ./utxo-db --out ./parquet-out
```

## Querying & APIs

Once running, query the Esplora/Electrum HTTP API on `:8432` or run analytical SQL directly against ClickHouse:

```bash
curl -s http://127.0.0.1:8432/blocks/tip/height
```

```sql
-- Hashes are stored as raw 32-byte wire-order FixedString(32); reverse for display hex:
SELECT height, tx_index, lower(hex(reverse(txid))) AS txid_hex, fee
FROM bitcoin.transactions
WHERE height = 840000
ORDER BY fee DESC
LIMIT 5;
```

## Documentation

Start at **[`doc/README.md`](doc/README.md)** for a guided reading order.

| Guide | What it covers |
|-------|----------------|
| [`doc/INSTALL.md`](doc/INSTALL.md) | All 7 install channels, dependencies, release verification, and troubleshooting |
| [`doc/cli.md`](doc/cli.md) | Every `bidx` subcommand (`run`, `parse`, `live`, `serve`, `load`, `verify`, `bench`, …) and flag |
| [`doc/architecture.md`](doc/architecture.md) | End-to-end pipeline design, UTXO engines, live reorg undo log, and disk-space guard |
| [`doc/schema.md`](doc/schema.md) | Complete ClickHouse table, column, projection, and materialized-view reference |
| [`doc/query-cookbook.md`](doc/query-cookbook.md) | Ready-to-run ClickHouse SQL recipes for blocks, txs, spends, addresses, UTXOs, and miners |
| [`doc/serving-api.md`](doc/serving-api.md) | Esplora REST routes, Electrum JSON-RPC/TCP/TLS/WS methods, mempool overlay, and metrics |
| [`doc/deployment-ops.md`](doc/deployment-ops.md) | Docker Compose, systemd, readiness, backups, schema migrations, and day-two operations |
| [`doc/cloud-deployment.md`](doc/cloud-deployment.md) | Kubernetes (`deploy/kubernetes/`), ClickHouse Cloud, autoscaling, API keys, and load testing |
| [`doc/data-model-rationale.md`](doc/data-model-rationale.md) | Design rationale: binary hashes, `(height, tx_index)` identity, and precomputed `spends` |
| [`doc/contributing.md`](doc/contributing.md) | Workspace layout, building from source, the 100% changed-file coverage gate, and PR workflow |
| [`PERF.md`](PERF.md) | Pipeline throughput benchmarks and stage-isolation measurements |

## Build & Test from Source

Requires a C/C++ toolchain and `libclang` (plus `liburing-dev` on Linux for `--features io-uring`):

```bash
source scripts/dev-env.sh
cargo build --release -p bidx-cli --features io-uring
cargo test --release --workspace
```

See [`doc/contributing.md`](doc/contributing.md) for coverage checks (`cargo tarpaulin`) and development conventions.

## License

MIT
