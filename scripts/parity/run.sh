#!/usr/bin/env bash
# Self-contained deterministic regtest parity orchestrator.
#
# Builds & starts isolated containers for:
#   - bitcoind 28.1 (-regtest + ZMQ + RPC)
#   - ClickHouse 24.8
#   - Blockstream/electrs (HTTP Esplora + Electrum RPC + --address-search)
#   - spesmilo/electrumx (Electrum TCP JSON-RPC)
#
# Then builds `bidx` and runs the deterministic Rust parity integration suite
# (`cargo test -p bidx-cli --test parity_regtest -- --ignored --nocapture`),
# covering bulk load, live ZMQ/RPC sync, and a 3-block disconnect / 5-block
# connect chain reorganization.
#
# Usage:
#   ./scripts/parity/run.sh
#   KEEP_ENV=1 ./scripts/parity/run.sh   # leave containers & temp dir up on exit

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${HERE}/../.." && pwd)"

BITCOIND_IMAGE="${BITCOIND_IMAGE:-bitcoindex/parity-bitcoind:28.1}"
CLICKHOUSE_IMAGE="${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:24.8}"
ELECTRS_IMAGE="${ELECTRS_IMAGE:-bitcoindex/parity-electrs:6cad780}"
ELECTRUMX_IMAGE="${ELECTRUMX_IMAGE:-bitcoindex/parity-electrumx:cfbb36e}"

# Pick isolated ephemeral-friendly ports (overrideable via env).
export BITCOIND_RPC_PORT="${BITCOIND_RPC_PORT:-28443}"
export BITCOIND_ZMQ_BLOCK_PORT="${BITCOIND_ZMQ_BLOCK_PORT:-28432}"
export BITCOIND_ZMQ_TX_PORT="${BITCOIND_ZMQ_TX_PORT:-28433}"
export CLICKHOUSE_HTTP_PORT="${CLICKHOUSE_HTTP_PORT:-28123}"
export CLICKHOUSE_TCP_PORT="${CLICKHOUSE_TCP_PORT:-29000}"
export ELECTRS_HTTP_PORT="${ELECTRS_HTTP_PORT:-23002}"
export ELECTRS_TCP_PORT="${ELECTRS_TCP_PORT:-51001}"
export ELECTRUMX_TCP_PORT="${ELECTRUMX_TCP_PORT:-51002}"
export BIDX_SERVE_PORT="${BIDX_SERVE_PORT:-28480}"
export BIDX_METRICS_PORT="${BIDX_METRICS_PORT:-29101}"

RUN_ID="bidx-parity-$$"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/${RUN_ID}.XXXXXX")"
export PARITY_BITCOIN_DIR="${WORK_DIR}/bitcoin"
export PARITY_OUT_DIR="${WORK_DIR}/out"
export PARITY_UTXO_DIR="${WORK_DIR}/utxo"
mkdir -p "${PARITY_BITCOIN_DIR}" "${PARITY_OUT_DIR}" "${PARITY_UTXO_DIR}"
chmod 0777 "${PARITY_BITCOIN_DIR}" "${PARITY_OUT_DIR}" "${PARITY_UTXO_DIR}"

USE_COMPOSE=0
if docker compose version >/dev/null 2>&1; then
    USE_COMPOSE=1
fi

cleanup() {
    local code=$?
    if [[ "${KEEP_ENV:-0}" == "1" ]]; then
        printf 'KEEP_ENV=1: preserving containers (%s) and %s\n' "${RUN_ID}" "${WORK_DIR}" >&2
        exit "${code}"
    fi
    printf '==> Tearing down parity environment (%s)...\n' "${RUN_ID}" >&2
    if [[ "${USE_COMPOSE}" -eq 1 ]]; then
        docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" down -v --remove-orphans >/dev/null 2>&1 || true
    else
        docker rm -f \
            "${RUN_ID}-electrumx" \
            "${RUN_ID}-electrs" \
            "${RUN_ID}-clickhouse" \
            "${RUN_ID}-bitcoind" >/dev/null 2>&1 || true
        docker network rm "${RUN_ID}-net" >/dev/null 2>&1 || true
    fi
    # bitcoind / clickhouse inside containers may write root-owned files into bind mounts;
    # clean them via busybox/debian if direct rm lacks permission.
    if ! rm -rf "${WORK_DIR}" 2>/dev/null; then
        docker run --rm -v "${WORK_DIR}:/cleanup" debian:bookworm-slim \
            sh -c 'rm -rf /cleanup/* /cleanup/.[!.]* 2>/dev/null || true' >/dev/null 2>&1 || true
        rm -rf "${WORK_DIR}" 2>/dev/null || true
    fi
    exit "${code}"
}
trap cleanup EXIT INT TERM

echo "==> Building parity reference images (cached after first run)..."
docker build -f "${HERE}/Dockerfile.bitcoind" -t "${BITCOIND_IMAGE}" "${HERE}"
docker build -f "${HERE}/Dockerfile.electrs" -t "${ELECTRS_IMAGE}" "${HERE}"
docker build -f "${HERE}/Dockerfile.electrumx" -t "${ELECTRUMX_IMAGE}" "${HERE}"

echo "==> Starting parity containers (${RUN_ID})..."
if [[ "${USE_COMPOSE}" -eq 1 ]]; then
    docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" up -d bitcoind clickhouse
    BITCOIND_CONTAINER="$(docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" ps -q bitcoind)"
    CLICKHOUSE_CONTAINER="$(docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" ps -q clickhouse)"
else
    docker network create "${RUN_ID}-net" >/dev/null

    BITCOIND_CONTAINER="${RUN_ID}-bitcoind"
    docker run -d \
        --name "${BITCOIND_CONTAINER}" \
        --network "${RUN_ID}-net" \
        --network-alias bitcoind \
        -p "127.0.0.1:${BITCOIND_RPC_PORT}:18443" \
        -p "127.0.0.1:${BITCOIND_ZMQ_BLOCK_PORT}:28332" \
        -p "127.0.0.1:${BITCOIND_ZMQ_TX_PORT}:28333" \
        -v "${PARITY_BITCOIN_DIR}:/data/bitcoin" \
        "${BITCOIND_IMAGE}" \
        -regtest=1 \
        -server=1 \
        -txindex=1 \
        -datadir=/data/bitcoin \
        -rpcuser=parity \
        -rpcpassword=parity \
        -rpcallowip=0.0.0.0/0 \
        -rpcbind=0.0.0.0:18443 \
        -zmqpubhashblock=tcp://0.0.0.0:28332 \
        -zmqpubrawblock=tcp://0.0.0.0:28332 \
        -zmqpubrawtx=tcp://0.0.0.0:28332 \
        -zmqpubsequence=tcp://0.0.0.0:28332 \
        -zmqpubhashtx=tcp://0.0.0.0:28333 \
        -fallbackfee=0.00001 \
        -printtoconsole=1 >/dev/null

    CLICKHOUSE_CONTAINER="${RUN_ID}-clickhouse"
    docker run -d \
        --name "${CLICKHOUSE_CONTAINER}" \
        --network "${RUN_ID}-net" \
        --network-alias clickhouse \
        --ulimit nofile=262144:262144 \
        -e CLICKHOUSE_DB=bitcoin \
        -e CLICKHOUSE_USER=default \
        -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
        -p "127.0.0.1:${CLICKHOUSE_HTTP_PORT}:8123" \
        -p "127.0.0.1:${CLICKHOUSE_TCP_PORT}:9000" \
        -v "${PARITY_OUT_DIR}:/var/lib/clickhouse/user_files/parquet" \
        "${CLICKHOUSE_IMAGE}" >/dev/null
fi

echo "==> Waiting for bitcoind RPC and ClickHouse..."
for i in $(seq 1 60); do
    if docker exec "${BITCOIND_CONTAINER}" bitcoin-cli -regtest -datadir=/data/bitcoin -rpcuser=parity -rpcpassword=parity getblockchaininfo >/dev/null 2>&1; then
        break
    fi
    if [[ "${i}" -eq 60 ]]; then
        echo "bitcoind failed to become ready" >&2
        docker logs "${BITCOIND_CONTAINER}" >&2 || true
        exit 1
    fi
    sleep 1
done

# Mine 1 bootstrap block so bitcoind exits initialblockdownload=true (regtest
# genesis timestamp is 2011; Blockstream/electrs waits until IBD is false before
# binding its HTTP/Electrum listeners).
BOOT_ADDR="$(docker exec "${BITCOIND_CONTAINER}" bitcoin-cli -regtest -datadir=/data/bitcoin -rpcuser=parity -rpcpassword=parity getnewaddress 2>/dev/null || true)"
if [[ -z "${BOOT_ADDR}" ]]; then
    docker exec "${BITCOIND_CONTAINER}" bitcoin-cli -regtest -datadir=/data/bitcoin -rpcuser=parity -rpcpassword=parity createwallet parity_boot >/dev/null
    BOOT_ADDR="$(docker exec "${BITCOIND_CONTAINER}" bitcoin-cli -regtest -datadir=/data/bitcoin -rpcuser=parity -rpcpassword=parity -rpcwallet=parity_boot getnewaddress)"
fi
docker exec "${BITCOIND_CONTAINER}" bitcoin-cli -regtest -datadir=/data/bitcoin -rpcuser=parity -rpcpassword=parity generatetoaddress 1 "${BOOT_ADDR}" >/dev/null

# Ensure host test process can read bitcoind's blk*.dat files in PARITY_BITCOIN_DIR.
docker exec "${BITCOIND_CONTAINER}" chmod -R a+rX /data/bitcoin || true

for i in $(seq 1 60); do
    if docker exec "${CLICKHOUSE_CONTAINER}" clickhouse-client --query "SELECT 1" >/dev/null 2>&1; then
        break
    fi
    if [[ "${i}" -eq 60 ]]; then
        echo "ClickHouse failed to become ready" >&2
        docker logs "${CLICKHOUSE_CONTAINER}" >&2 || true
        exit 1
    fi
    sleep 1
done

if [[ "${USE_COMPOSE}" -eq 1 ]]; then
    docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" up -d electrs electrumx
else
    BITCOIND_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "${BITCOIND_CONTAINER}")"
    docker run -d \
        --name "${RUN_ID}-electrs" \
        --network "${RUN_ID}-net" \
        --network-alias electrs \
        -p "127.0.0.1:${ELECTRS_HTTP_PORT}:3002" \
        -p "127.0.0.1:${ELECTRS_TCP_PORT}:50001" \
        -v "${PARITY_BITCOIN_DIR}:/data/bitcoin:ro" \
        "${ELECTRS_IMAGE}" \
        -v \
        --network regtest \
        --db-dir /data/electrs \
        --daemon-dir /data/bitcoin \
        --daemon-rpc-addr "${BITCOIND_IP}:18443" \
        --cookie parity:parity \
        --http-addr 0.0.0.0:3002 \
        --electrum-rpc-addr 0.0.0.0:50001 \
        --zmq-addr "${BITCOIND_IP}:28332" \
        --jsonrpc-import \
        --address-search \
        --index-unspendables >/dev/null

    docker run -d \
        --name "${RUN_ID}-electrumx" \
        --network "${RUN_ID}-net" \
        --network-alias electrumx \
        -e COIN=Bitcoin \
        -e NET=regtest \
        -e DAEMON_URL="http://parity:parity@${BITCOIND_IP}:18443/" \
        -e SERVICES="tcp://0.0.0.0:50002" \
        -e DB_DIRECTORY=/data/electrumx \
        -e DB_ENGINE=leveldb \
        -e PEER_DISCOVERY=off \
        -e PEER_ANNOUNCE=0 \
        -e COST_SOFT_LIMIT=0 \
        -e COST_HARD_LIMIT=0 \
        -e DAEMON_POLL_INTERVAL_BLOCKS=200 \
        -e DAEMON_POLL_INTERVAL_MEMPOOL=500 \
        -p "127.0.0.1:${ELECTRUMX_TCP_PORT}:50002" \
        "${ELECTRUMX_IMAGE}" >/dev/null
fi

echo "==> Waiting for Blockstream/electrs and spesmilo/electrumx..."
for i in $(seq 1 90); do
    if curl -fsS "http://127.0.0.1:${ELECTRS_HTTP_PORT}/blocks/tip/height" >/dev/null 2>&1; then
        break
    fi
    if [[ "${i}" -eq 90 ]]; then
        echo "Blockstream/electrs failed to become ready" >&2
        if [[ "${USE_COMPOSE}" -eq 1 ]]; then
            docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" logs electrs >&2 || true
        else
            docker logs "${RUN_ID}-electrs" >&2 || true
        fi
        exit 1
    fi
    sleep 1
done

for i in $(seq 1 90); do
    if bash -c "exec 3<>/dev/tcp/127.0.0.1/${ELECTRUMX_TCP_PORT} && printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"server.ping\",\"params\":[]}\n' >&3 && head -n 1 <&3 | grep -q '\"jsonrpc\"'" 2>/dev/null; then
        break
    fi
    if [[ "${i}" -eq 90 ]]; then
        echo "spesmilo/electrumx failed to become ready" >&2
        if [[ "${USE_COMPOSE}" -eq 1 ]]; then
            docker compose -p "${RUN_ID}" -f "${HERE}/docker-compose.parity.yml" logs electrumx >&2 || true
        else
            docker logs "${RUN_ID}-electrumx" >&2 || true
        fi
        exit 1
    fi
    sleep 1
done

cd "${ROOT}"
# shellcheck disable=SC1091
source "${ROOT}/scripts/dev-env.sh"

echo "==> Building bidx binary..."
cargo build --bin bidx

export PARITY_BIDX_BIN="${ROOT}/target/debug/bidx"
export PARITY_BITCOIND_CONTAINER="${BITCOIND_CONTAINER}"
export PARITY_BITCOIND_RPC_URL="http://127.0.0.1:${BITCOIND_RPC_PORT}"
export PARITY_BITCOIND_RPC_USER="parity"
export PARITY_BITCOIND_RPC_PASS="parity"
export PARITY_BITCOIND_ZMQ_URL="tcp://127.0.0.1:${BITCOIND_ZMQ_BLOCK_PORT}"
export PARITY_BLOCKS_DIR="${PARITY_BITCOIN_DIR}/regtest/blocks"
export PARITY_CH_HOST="127.0.0.1"
export PARITY_CH_PORT="${CLICKHOUSE_TCP_PORT}"
export PARITY_CH_HTTP_PORT="${CLICKHOUSE_HTTP_PORT}"
export PARITY_CH_DB="bitcoin"
export PARITY_ELECTRS_HTTP_URL="http://127.0.0.1:${ELECTRS_HTTP_PORT}"
export PARITY_ELECTRS_TCP_ADDR="127.0.0.1:${ELECTRS_TCP_PORT}"
export PARITY_ELECTRUMX_TCP_ADDR="127.0.0.1:${ELECTRUMX_TCP_PORT}"
export PARITY_BIDX_API_ADDR="127.0.0.1:${BIDX_SERVE_PORT}"
export PARITY_BIDX_METRICS_ADDR="127.0.0.1:${BIDX_METRICS_PORT}"

echo "==> Running deterministic regtest parity test suite..."
cargo test -p bidx-cli --test parity_regtest -- --ignored --nocapture
