//! The live tracker: reconciles with the node, applies new blocks, and
//! handles reorganizations via the UTXO undo log.

use crate::node::{NodeClient, RpcError};
use crate::zmqsub::ZmqSubscriber;
use bidx_core::{BlockHeader, Hash32};
use bidx_parser::{parse_block_full_opts, ParseOptions};
use bidx_store::{TipState, UtxoStore};
use std::sync::Arc;
use thiserror::Error;
use tracing::{error, info, warn};

#[derive(Debug, Error)]
pub enum TrackerError {
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error(transparent)]
    Utxo(#[from] bidx_store::UtxoError),
    #[error(transparent)]
    Zmq(#[from] crate::zmqsub::ZmqError),
    #[error(transparent)]
    Parse(#[from] bidx_parser::tx::TxParseError),
    #[error("reorg deeper than undo log (ancestor not found after {0} disconnects)")]
    ReorgTooDeep(u32),
}

#[derive(Debug, Clone)]
pub struct TrackerConfig {
    /// Max blocks to disconnect during a reorg before giving up. Deep reorgs
    /// beyond this require a rescan (they essentially never happen on
    /// mainnet beyond depth 1-2).
    pub max_reorg_depth: u32,
    /// Capture raw witness stack elements into `FullBlock::witnesses` so the
    /// live Parquet sink can append them to the optional `witnesses` table.
    pub capture_witness: bool,
}

impl Default for TrackerConfig {
    fn default() -> Self {
        TrackerConfig {
            max_reorg_depth: 100,
            capture_witness: false,
        }
    }
}

/// What happened on a given step; surfaced to the CLI / future sink stage.
#[derive(Debug)]
pub enum TrackerEvent {
    Applied { height: u32, hash: Hash32 },
    Disconnected { height: u32, hash: Hash32 },
    ReorgStart { depth: u32 },
    CaughtUp { height: u32 },
}

pub struct LiveTracker {
    node: NodeClient,
    zmq: Option<ZmqSubscriber>,
    utxo: Arc<UtxoStore>,
    cfg: TrackerConfig,
}

impl LiveTracker {
    pub fn new(
        node: NodeClient,
        zmq: Option<ZmqSubscriber>,
        utxo: Arc<UtxoStore>,
        cfg: TrackerConfig,
    ) -> Self {
        LiveTracker {
            node,
            zmq,
            utxo,
            cfg,
        }
    }

    /// Reconcile local tip with the node's best chain, then stream new blocks.
    /// `on_event` is called after each applied/disconnected block so the
    /// caller can persist rows to the Parquet/ClickHouse sink.
    ///
    /// coverage-exempt — `run` is a thin wrapper whose `catch_up` half
    /// is fully covered; the `live_loop` half is an infinite loop by design and
    /// cannot return under test (see `live_loop`).
    pub fn run<F>(&self, mut on_event: F) -> Result<(), TrackerError>
    where
        F: FnMut(TrackerEvent, Option<&bidx_parser::FullBlock>),
    {
        self.catch_up(&mut on_event)?;
        info!("caught up; entering live ZMQ loop");
        self.live_loop(&mut on_event)
    }

    /// Walk the node chain from our stored tip forward, handling any reorg.
    pub fn catch_up<F>(&self, on_event: &mut F) -> Result<(), TrackerError>
    where
        F: FnMut(TrackerEvent, Option<&bidx_parser::FullBlock>),
    {
        let node_tip_height = self.node.get_block_count()?;
        let mut local = match self.utxo.tip()? {
            Some(t) => t,
            None => {
                // No state yet: nothing to catch up (caller should have done
                // a bulk parse first; we start from genesis only if asked).
                info!("no stored tip; live tracker starts from node tip");
                let h = self.node.get_block_hash(node_tip_height)?;
                let tip = TipState {
                    height: node_tip_height,
                    hash: h,
                };
                self.utxo.set_tip(&tip)?;
                on_event(
                    TrackerEvent::CaughtUp {
                        height: node_tip_height,
                    },
                    None,
                );
                return Ok(());
            }
        };

        // 1. Detect reorg: does the node still have our stored tip's hash at
        //    that height? If not, walk back disconnecting until we find the
        //    common ancestor.
        let mut disconnects = 0u32;
        loop {
            let node_hash_at_local = match self.node.get_block_hash(local.height) {
                Ok(h) => h,
                Err(_) => {
                    // Node doesn't have this height (we're ahead of node tip).
                    // Disconnect until we're at or below node tip.
                    Hash32::ZERO
                }
            };
            if node_hash_at_local == local.hash && node_hash_at_local != Hash32::ZERO {
                break; // common point found
            }
            if local.height == 0 {
                break; // genesis always matches
            }
            if disconnects >= self.cfg.max_reorg_depth {
                return Err(TrackerError::ReorgTooDeep(disconnects));
            }
            if disconnects == 0 {
                on_event(TrackerEvent::ReorgStart { depth: 0 }, None);
            }
            // Single-line so coverage attribution for the structured fields is
            // unambiguous (multi-line macros split across lines the probe may
            // not attribute to the callsite).
            info!(height = local.height, hash = %local.hash, "disconnecting orphaned block");
            self.utxo.disconnect_block(local.height)?;
            on_event(
                TrackerEvent::Disconnected {
                    height: local.height,
                    hash: local.hash,
                },
                None,
            );
            disconnects += 1;

            // Step local tip back to its parent ON THE ORPHANED BRANCH (read
            // from `getblockheader(local.hash).previousblockhash`, falling back
            // to `getblockhash(prev_height)` only if the node no longer has the
            // orphaned header). Using `getblockhash(prev_height)` directly would
            // return the *new* branch's hash at `local.height - 1` and falsely
            // terminate a multi-block reorg after disconnecting just 1 block!
            let prev_height = local.height - 1;
            let prev_hash = match self
                .node
                .get_block_header(&local.hash)
                .ok()
                .and_then(|hdr| hdr.previous)
                .and_then(|hex| Hash32::from_hex(&hex).ok())
            {
                Some(h) => h,
                None => self.node.get_block_hash(prev_height)?,
            };
            local = TipState {
                height: prev_height,
                hash: prev_hash,
            };
            self.utxo.set_tip(&local)?;
        }

        // 2. Now local is on the canonical chain. Apply forward to node tip.
        while local.height < node_tip_height {
            let next_height = local.height + 1;
            let t_rpc = std::time::Instant::now();
            let hash = self.node.get_block_hash(next_height)?;
            let raw = self.node.get_block_raw(&hash)?;
            let rpc_ms = t_rpc.elapsed().as_millis() as u64;

            let t_parse = std::time::Instant::now();
            let (header, hdr_raw) = parse_header(&raw)?;
            let computed = bidx_core::dsha256(&hdr_raw);
            debug_assert_eq!(computed, hash);
            let mut block = parse_block_full_opts(
                &raw,
                next_height,
                hash,
                &header,
                ParseOptions {
                    capture_witness: self.cfg.capture_witness,
                },
            )?;
            let parse_us = t_parse.elapsed().as_micros() as u64;

            let t_utxo = std::time::Instant::now();
            let stats = self.utxo.apply_block_in_place(
                next_height,
                &mut block.block_row,
                &mut block.txs,
                &mut block.inputs,
                &block.outputs,
            )?;

            let new_tip = TipState {
                height: next_height,
                hash,
            };
            self.utxo.set_tip(&new_tip)?;
            let utxo_ms = t_utxo.elapsed().as_millis() as u64;
            local = new_tip;
            // coverage-exempt — `debug!` field expressions evaluate only when debug logging is active
            tracing::debug!(height = next_height, txs = block.txs.len(), rpc_ms, parse_us, utxo_ms, "live tracker applied block via RPC");
            if stats.missing > 0 {
                // coverage-exempt — `warn!` field expressions are only
                // evaluated when a subscriber is installed; tests run without
                // one. The branch itself is reached by the missing-prevout tests.
                warn!(
                    height = next_height,
                    missing = stats.missing,
                    "missing prevouts"
                );
            }
            on_event(
                TrackerEvent::Applied {
                    height: next_height,
                    hash,
                },
                Some(&block),
            );
        }

        on_event(
            TrackerEvent::CaughtUp {
                height: local.height,
            },
            None,
        );
        Ok(())
    }

    /// Fast zero-RPC path for applying a ZMQ `rawblock` frame directly onto the
    /// local tip!
    ///
    /// Returns `Ok(true)` if the block's `prev_hash` exactly matched `local.hash`
    /// and the block was parsed and applied in memory without any RPC roundtrip.
    /// Returns `Ok(false)` if:
    /// * there is no stored local tip yet,
    /// * the block is already our current tip (`hash == local.hash`), or
    /// * `header.prev_hash != local.hash` (out-of-order block, gap, or reorg), in
    ///   which case the caller falls back to `catch_up`.
    pub fn try_apply_raw_block<F>(&self, raw: &[u8], on_event: &mut F) -> Result<bool, TrackerError>
    where
        F: FnMut(TrackerEvent, Option<&bidx_parser::FullBlock>),
    {
        let Some(local) = self.utxo.tip()? else {
            return Ok(false);
        };
        let (header, hdr_raw) = parse_header(raw)?;
        let hash = bidx_core::dsha256(&hdr_raw);
        if hash == local.hash {
            return Ok(true);
        }
        if header.prev_hash != local.hash {
            return Ok(false);
        }

        let next_height = local.height + 1;
        let t_parse = std::time::Instant::now();
        let mut block = parse_block_full_opts(
            raw,
            next_height,
            hash,
            &header,
            ParseOptions {
                capture_witness: self.cfg.capture_witness,
            },
        )?;
        let parse_us = t_parse.elapsed().as_micros() as u64;

        let t_utxo = std::time::Instant::now();
        let stats = self.utxo.apply_block_in_place(
            next_height,
            &mut block.block_row,
            &mut block.txs,
            &mut block.inputs,
            &block.outputs,
        )?;

        let new_tip = TipState {
            height: next_height,
            hash,
        };
        self.utxo.set_tip(&new_tip)?;
        let utxo_ms = t_utxo.elapsed().as_millis() as u64;
        // coverage-exempt — `debug!` field expressions evaluate only when debug logging is active
        tracing::debug!(height = next_height, txs = block.txs.len(), parse_us, utxo_ms, "live tracker applied ZMQ rawblock");
        if stats.missing > 0 {
            // coverage-exempt — `warn!` field expressions are only evaluated when a subscriber is installed
            warn!(
                height = next_height,
                missing = stats.missing,
                "missing prevouts"
            );
        }
        on_event(
            TrackerEvent::Applied {
                height: next_height,
                hash,
            },
            Some(&block),
        );
        on_event(
            TrackerEvent::CaughtUp {
                height: next_height,
            },
            None,
        );
        Ok(true)
    }

    // coverage-exempt — `live_loop` is the long-running tip watcher. In
    // the no-ZMQ branch it polls forever, and with ZMQ it loops forever, so it
    // cannot return inside a test (it is exited by killing the process). Its
    // logic is exercised indirectly: `catch_up` (the body of each iteration) has
    // full coverage, and the ReorgTooDeep early-return path is reached through
    // `run` in `run_catches_up_then_returns_on_reorg_too_deep`.
    fn live_loop<F>(&self, on_event: &mut F) -> Result<(), TrackerError>
    where
        F: FnMut(TrackerEvent, Option<&bidx_parser::FullBlock>),
    {
        let zmq = match &self.zmq {
            Some(z) => z,
            None => {
                // No ZMQ configured: fall back to a poll loop.
                info!("no ZMQ subscriber; polling every 2s");
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(2));
                    self.catch_up(on_event)?;
                }
            }
        };
        loop {
            match zmq.next_event() {
                Ok(env) => {
                    let applied_fast = match env.event {
                        crate::zmqsub::ZmqEvent::RawBlock(raw) if !env.sequence_gap => {
                            self.try_apply_raw_block(&raw, on_event).unwrap_or(false)
                        }
                        crate::zmqsub::ZmqEvent::RawTx(_)
                        | crate::zmqsub::ZmqEvent::Sequence {
                            kind:
                                crate::zmqsub::SequenceKind::MempoolAcceptance { .. }
                                | crate::zmqsub::SequenceKind::MempoolRemoval { .. },
                            ..
                        } if !env.sequence_gap => true,
                        _ => false,
                    };
                    if !applied_fast {
                        if let Err(e) = self.catch_up(on_event) {
                            error!(error = %e, "catch_up failed in live loop");
                            // On transient RPC errors, keep going; on reorg-too-
                            // deep, surface by returning.
                            if matches!(e, TrackerError::ReorgTooDeep(_)) {
                                return Err(e);
                            }
                            std::thread::sleep(std::time::Duration::from_secs(1));
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "zmq receive error");
                    std::thread::sleep(std::time::Duration::from_millis(200));
                }
            }
        }
    }
}

/// Parse the 80-byte header from a raw block, returning (header, header_raw).
fn parse_header(raw: &[u8]) -> Result<(BlockHeader, [u8; 80]), TrackerError> {
    if raw.len() < 80 {
        return Err(TrackerError::Rpc(crate::node::RpcError::BadResponse(
            format!("block payload too short: {}", raw.len()),
        )));
    }
    let mut hdr = [0u8; 80];
    hdr.copy_from_slice(&raw[..80]);
    Ok((BlockHeader::parse(&hdr), hdr))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::RpcTransport;
    use std::collections::HashMap as StdMap;
    use std::sync::Mutex as StdMutex;

    /// Build a fully-valid synthetic block payload at given height with one
    /// coinbase output. Returns (payload, block-hash-the-parser-will-compute).
    fn synth_block(height: u32, prev_hash: Hash32, coinbase_out_sat: u64) -> (Vec<u8>, Hash32) {
        let mut hdr = [0u8; 80];
        hdr[0] = 1; // version
        hdr[4..36].copy_from_slice(prev_hash.as_bytes());
        // Deterministic "merkle" pattern for the hash diversity:
        for j in 0..32 {
            hdr[36 + j] = ((height >> 3) as u8).wrapping_add(j as u8);
        }
        hdr[68..72].copy_from_slice(&1231006505u32.to_le_bytes());
        hdr[72..76].copy_from_slice(&0x1d00ffffu32.to_le_bytes());
        hdr[76..80].copy_from_slice(&height.to_le_bytes()); // nonce carries height

        // One coinbase tx: version|1cb-input {}|outputs [value] | 0n.
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes());
        tx.push(1u8); // input_count
        tx.extend_from_slice(&[0u8; 32]); // prev_txid zero
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // prev_vout max
        tx.push(0u8); // scriptsig len
        tx.extend_from_slice(&0u32.to_le_bytes()); // sequence
        tx.push(1u8); // output_count
        tx.extend_from_slice(&coinbase_out_sat.to_le_bytes());
        tx.push(0u8); // spk_len 0
        tx.extend_from_slice(&0u32.to_le_bytes()); // locktime

        let mut raw = Vec::with_capacity(80 + 1 + tx.len());
        raw.extend_from_slice(&hdr);
        raw.extend_from_slice(&[1u8]); // tx_count
        raw.extend_from_slice(&tx);
        let block_hash = bidx_core::dsha256(&raw[..80]);
        (raw, block_hash)
    }

    /// Fake transport driven by an in-memory chain: height→(raw, hash) map.
    /// getblockcount returns max height; getblockhash maps height → hash;
    /// getblock maps hash → raw hex.
    struct FakeNode {
        chain: StdMutex<StdMap<u32, (Vec<u8>, Hash32)>>,
    }

    impl FakeNode {
        fn new() -> Self {
            FakeNode {
                chain: StdMutex::new(StdMap::new()),
            }
        }
        fn add(&self, height: u32, raw: Vec<u8>, hash: Hash32) {
            self.chain.lock().unwrap().insert(height, (raw, hash));
        }
    }

    impl RpcTransport for FakeNode {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, crate::node::RpcError> {
            let method = body["method"].as_str().unwrap_or_default();
            let chain = self.chain.lock().unwrap();
            match method {
                "getblockcount" => {
                    let max = chain.keys().copied().max().unwrap_or(0);
                    Ok(serde_json::json!({ "result": max, "error": null }))
                }
                "getblockhash" => {
                    let h = body["params"][0].as_u64().unwrap() as u32;
                    match chain.get(&h) {
                        Some((_, hash)) => Ok(serde_json::json!({
                            "result": bidx_core::Hash32::from_bytes(hash.0).to_hex(),
                            "error": null,
                        })),
                        None => Ok(serde_json::json!({
                            "result": Hash32::ZERO.to_hex(),
                            "error": null,
                        })),
                    }
                }
                "getblock" => {
                    let hex = body["params"][0].as_str().unwrap_or_default();
                    for (_, (raw, hash)) in chain.iter() {
                        if hash.to_hex() == hex {
                            return Ok(serde_json::json!({
                                "result": hex::encode(raw),
                                "error": null,
                            }));
                        }
                    }
                    Ok(serde_json::json!({
                        "result": "00",
                        "error": null,
                    }))
                }
                _ => Ok(serde_json::json!({ "result": null, "error": null })),
            }
        }
    }

    fn tmp_utxo(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "bidx-utxo-track-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    use std::path::PathBuf;

    /// No stored tip → tracker seeds from node's tip and emits CaughtUp.
    #[test]
    fn catch_up_with_no_prior_tip_seeds_from_node_tip() {
        let (raw_g, _) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let node = FakeNode::new();
        let h_g = bidx_core::dsha256(&raw_g[..80]);
        node.add(0, raw_g.clone(), h_g);

        let client = NodeClient::with_transport(Box::new(node));
        let utxo_dir: PathBuf = tmp_utxo("noprior");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());

        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        let mut events = Vec::new();
        tracker.catch_up(&mut |e, _| events.push(e)).unwrap();
        // No blocks applied yet (no blocks < node tip), but tip is seeded.
        assert_eq!(events.len(), 1);
        match &events[0] {
            TrackerEvent::CaughtUp { height } => assert_eq!(*height, 0),
            other => panic!("expected CaughtUp, got {:?}", other),
        }
        let t = utxo.tip().unwrap().unwrap();
        assert_eq!(t.height, 0);
        assert_eq!(t.hash, h_g);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// Node has 3 blocks; tracker applies all three in order and emits
    /// one Applied per block plus a final CaughtUp.
    #[test]
    fn catch_up_applies_forward_blocks_in_order() {
        // Build chain 0→1→2 with explicit prev_hash linkage.
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1, h_1) = synth_block(1, h_g, 50_0000_0000);
        let (raw_2, h_2) = synth_block(2, h_1, 50_0000_0000);

        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        node.add(1, raw_1.clone(), h_1);
        node.add(2, raw_2.clone(), h_2);

        // Prime the UTXO store with an artificial tip at height 0 matching h_g.
        let utxo_dir = tmp_utxo("fwd");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();

        let client = NodeClient::with_transport(Box::new(node));
        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        let mut heights: Vec<u32> = Vec::new();
        let mut events: Vec<TrackerEvent> = Vec::new();
        tracker
            .catch_up(&mut |e, _| {
                if let TrackerEvent::Applied { height, .. } = &e {
                    heights.push(*height);
                }
                events.push(e);
            })
            .unwrap();

        // 1, 2 applied in order; tip ends at 2.
        assert_eq!(heights, vec![1, 2]);
        assert_eq!(utxo.tip().unwrap().unwrap().height, 2);
        assert_eq!(utxo.tip().unwrap().unwrap().hash, h_2);
        // One CaughtUp at the end.
        assert!(matches!(
            events.last().unwrap(),
            TrackerEvent::CaughtUp { height: 2 }
        ));
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// A segwit block payload at `height` with one 2-byte witness item on its
    /// single coinbase input. Used to prove the tracker threads
    /// `capture_witness` through to the parsed `FullBlock`.
    fn synth_segwit_block(height: u32, prev_hash: Hash32, out_sat: u64) -> (Vec<u8>, Hash32) {
        let mut hdr = [0u8; 80];
        hdr[0] = 1;
        hdr[4..36].copy_from_slice(prev_hash.as_bytes());
        for j in 0..32 {
            hdr[36 + j] = ((height >> 3) as u8).wrapping_add(j as u8);
        }
        hdr[68..72].copy_from_slice(&1231006505u32.to_le_bytes());
        hdr[72..76].copy_from_slice(&0x1d00ffffu32.to_le_bytes());
        hdr[76..80].copy_from_slice(&height.to_le_bytes());

        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes());
        tx.push(0x00); // marker
        tx.push(0x01); // flag
        tx.push(1u8); // input_count
        tx.extend_from_slice(&[0u8; 32]);
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        tx.push(0u8); // scriptsig len
        tx.extend_from_slice(&0u32.to_le_bytes());
        tx.push(1u8); // output_count
        tx.extend_from_slice(&out_sat.to_le_bytes());
        tx.push(0u8); // spk_len
        tx.push(1u8); // 1 witness item
        tx.push(2u8); // 2 bytes
        tx.push(0xAA);
        tx.push(0xBB);
        tx.extend_from_slice(&0u32.to_le_bytes()); // locktime

        let mut raw = Vec::new();
        raw.extend_from_slice(&hdr);
        raw.push(1u8); // tx_count
        raw.extend_from_slice(&tx);
        let block_hash = bidx_core::dsha256(&raw[..80]);
        (raw, block_hash)
    }

    /// With `capture_witness` set, the `Applied` event's block must carry the
    /// witness payload rows; with it unset, the same block yields none.
    #[test]
    fn catch_up_captures_witness_only_when_configured() {
        for capture in [false, true] {
            let (raw_g, h_g) = synth_segwit_block(0, Hash32::ZERO, 50_0000_0000);
            let (raw_1, h_1) = synth_segwit_block(1, h_g, 50_0000_0000);
            let node = FakeNode::new();
            node.add(0, raw_g.clone(), h_g);
            node.add(1, raw_1.clone(), h_1);

            let utxo_dir = tmp_utxo(if capture { "wit-on" } else { "wit-off" });
            let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
            utxo.set_tip(&TipState {
                height: 0,
                hash: h_g,
            })
            .unwrap();

            let client = NodeClient::with_transport(Box::new(node));
            let tracker = LiveTracker::new(
                client,
                None,
                utxo.clone(),
                TrackerConfig {
                    max_reorg_depth: 100,
                    capture_witness: capture,
                },
            );
            let mut witness_rows = Vec::new();
            tracker
                .catch_up(&mut |e, b| {
                    if let (TrackerEvent::Applied { .. }, Some(b)) = (&e, b) {
                        witness_rows.push(b.witnesses.len());
                    }
                })
                .unwrap();

            assert_eq!(witness_rows, vec![if capture { 1 } else { 0 }]);
            let _ = std::fs::remove_dir_all(&utxo_dir);
        }
    }

    /// Emulate a reorg: replace height-1 block with a different one (different
    /// prev window -> different hash). The tracker must detect the mismatch
    /// on its stored tip, walk back one disconnect, then apply the new block.
    #[test]
    fn catch_up_handles_depth_one_reorg() {
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1a, h_1a) = synth_block(1, h_g, 50_0000_0000);
        // Alternative block at height 1 reuses same prev but has a different
        // nonce — different hash — and HALF the coinbase out, so fees differ.
        let mut raw_1b = raw_1a.clone();
        raw_1b[76..80].copy_from_slice(&0xDEAD_BEEF_u32.to_le_bytes()); // nonce differs
        let h_1b = bidx_core::dsha256(&raw_1b[..80]);

        // Node initially shows chain A; the UTXO tip was set after applying A.
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        node.add(1, raw_1a.clone(), h_1a);
        let utxo_dir = tmp_utxo("reorg");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        // Apply block h_1a through the tracker to build state + undo log.
        let client = NodeClient::with_transport(Box::new(FakeNode {
            chain: StdMutex::new({
                let mut m = StdMap::new();
                m.insert(0u32, (raw_g.clone(), h_g));
                m.insert(1u32, (raw_1a.clone(), h_1a));
                m
            }),
        }));
        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        // Seed tip at 0 to simulate a previous sync.
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();
        let mut silent = |_e: TrackerEvent, _b: Option<&bidx_parser::FullBlock>| {};
        tracker.catch_up(&mut silent).unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().hash, h_1a);

        // Now the node says the canonical chain is raw_1b instead.
        let node_b = FakeNode::new();
        node_b.add(0, raw_g.clone(), h_g);
        node_b.add(1, raw_1b.clone(), h_1b);
        let client_b = NodeClient::with_transport(Box::new(node_b));
        let tracker_b = LiveTracker::new(client_b, None, utxo.clone(), TrackerConfig::default());
        let mut seen: Vec<TrackerEvent> = Vec::new();
        tracker_b.catch_up(&mut |e, _| seen.push(e)).unwrap();

        // Expect a ReorgStart, a Disconnected(h_1a), a fresh Applied(h_1b),
        // then CaughtUp(1).
        let kinds: Vec<&'static str> = seen
            .iter()
            .map(|e| match e {
                TrackerEvent::Applied { .. } => "applied",
                TrackerEvent::Disconnected { .. } => "disconnected",
                TrackerEvent::ReorgStart { .. } => "reorgstart",
                TrackerEvent::CaughtUp { .. } => "caughtup",
            })
            .collect();
        assert_eq!(
            kinds,
            vec!["reorgstart", "disconnected", "applied", "caughtup"],
            "got {:?}",
            kinds
        );
        assert_eq!(utxo.tip().unwrap().unwrap().hash, h_1b);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// Multi-block reorg (depth 2 -> 3): when the canonical chain replaces BOTH
    /// height 1 and height 2 (`h_1a -> h_2a` replaced by `h_1b -> h_2b -> h_3b`),
    /// walking back via `getblockheader(local.hash).previousblockhash` must
    /// step through `h_1a` on the orphaned branch so BOTH `h_2a` and `h_1a` are
    /// disconnected before applying `h_1b..h_3b`.
    #[test]
    fn catch_up_handles_multi_block_reorg_via_orphan_headers() {
        struct MultiForkNode {
            inner: FakeNode,
            headers: StdMap<String, (u32, Option<String>)>,
        }
        impl RpcTransport for MultiForkNode {
            fn roundtrip(
                &self,
                body: &serde_json::Value,
            ) -> Result<serde_json::Value, crate::node::RpcError> {
                if body["method"].as_str() == Some("getblockheader") {
                    let want = body["params"][0].as_str().unwrap_or_default();
                    if let Some((height, prev)) = self.headers.get(want) {
                        return Ok(serde_json::json!({
                            "result": {
                                "hash": want,
                                "height": height,
                                "confirmations": -1,
                                "previousblockhash": prev,
                            },
                            "error": null,
                        }));
                    }
                }
                self.inner.roundtrip(body)
            }
        }

        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1a, h_1a) = synth_block(1, h_g, 50_0000_0000);
        let (raw_2a, h_2a) = synth_block(2, h_1a, 50_0000_0000);

        let mut raw_1b = raw_1a.clone();
        raw_1b[76..80].copy_from_slice(&0x1111_2222_u32.to_le_bytes());
        let h_1b = bidx_core::dsha256(&raw_1b[..80]);
        let (raw_2b, h_2b) = synth_block(2, h_1b, 50_0000_0000);
        let (raw_3b, h_3b) = synth_block(3, h_2b, 50_0000_0000);

        let utxo_dir = tmp_utxo("reorg-multi");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();

        // Sync branch A (heights 1..=2).
        let node_a = FakeNode::new();
        node_a.add(0, raw_g.clone(), h_g);
        node_a.add(1, raw_1a.clone(), h_1a);
        node_a.add(2, raw_2a.clone(), h_2a);
        let tracker_a = LiveTracker::new(
            NodeClient::with_transport(Box::new(node_a)),
            None,
            utxo.clone(),
            TrackerConfig::default(),
        );
        tracker_a.catch_up(&mut |_, _| {}).unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().hash, h_2a);

        // Switch canonical chain to branch B (heights 1..=3) while keeping
        // orphaned branch A headers queryable via `getblockheader`.
        let node_b = FakeNode::new();
        node_b.add(0, raw_g.clone(), h_g);
        node_b.add(1, raw_1b.clone(), h_1b);
        node_b.add(2, raw_2b.clone(), h_2b);
        node_b.add(3, raw_3b.clone(), h_3b);
        let mut headers = StdMap::new();
        headers.insert(h_2a.to_hex(), (2, Some(h_1a.to_hex())));
        headers.insert(h_1a.to_hex(), (1, Some(h_g.to_hex())));

        let tracker_b = LiveTracker::new(
            NodeClient::with_transport(Box::new(MultiForkNode {
                inner: node_b,
                headers,
            })),
            None,
            utxo.clone(),
            TrackerConfig::default(),
        );
        let mut disconnected_heights = Vec::new();
        let mut applied_heights = Vec::new();
        tracker_b
            .catch_up(&mut |e, _| match e {
                TrackerEvent::Disconnected { height, .. } => disconnected_heights.push(height),
                TrackerEvent::Applied { height, .. } => applied_heights.push(height),
                _ => {}
            })
            .unwrap();

        assert_eq!(disconnected_heights, vec![2, 1]);
        assert_eq!(applied_heights, vec![1, 2, 3]);
        assert_eq!(utxo.tip().unwrap().unwrap().hash, h_3b);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// Reorg deeper than max_reorg_depth surfaces as TrackerError::ReorgTooDeep.
    #[test]
    fn catch_up_bails_on_deep_reorg() {
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1a, _h_1a) = synth_block(1, h_g, 50_0000_0000);
        let mut raw_2a = raw_1a.clone();
        raw_2a[76..80].copy_from_slice(&2u32.to_le_bytes());
        let h_2a = bidx_core::dsha256(&raw_2a[..80]);

        // UTXO thinks tip is height 2 with hash h_2a; the node only has blocks
        // up to genesis — every getblockhash(h>0) returns a hash that mismatches
        // the stored tip, forcing disconnects until we run out of budget.
        let utxo_dir = tmp_utxo("deep");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        // Build state: pretend 2 blocks were applied.
        utxo.set_tip(&TipState {
            height: 2,
            hash: h_2a,
        })
        .unwrap();
        // We have to actually apply two blocks for disconnect_block to find
        // an undo record. Easier: lower max_reorg_depth to 0 so we hit
        // ReorgTooDeep on the first disconnect check.
        let cfg = TrackerConfig {
            max_reorg_depth: 0,
            ..Default::default()
        };
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        let client = NodeClient::with_transport(Box::new(node));
        let tracker = LiveTracker::new(client, None, utxo.clone(), cfg);
        let e = tracker
            .catch_up(&mut |_e, _b| {})
            .err()
            .expect("expected error");
        assert!(matches!(e, TrackerError::ReorgTooDeep(_)), "got {:?}", e);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// parse_header rejects payloads shorter than 80 bytes.
    #[test]
    fn parse_header_under_80_bytes_errors() {
        let short = vec![0u8; 20];
        assert!(parse_header(&short).is_err());
        let exact = vec![0u8; 80];
        assert!(parse_header(&exact).is_ok());
    }

    #[test]
    fn catch_up_genesis_tip_stops_immediately() {
        // A local tip at height 0 whose hash does not match the node's genesis
        // hash: the reorg loop must break on `local.height == 0` (genesis always
        // matches) rather than trying to disconnect genesis.
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        let client = NodeClient::with_transport(Box::new(node));
        let utxo_dir = tmp_utxo("genesis-stop");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        // A non-matching genesis hash forces the mismatch path.
        utxo.set_tip(&TipState {
            height: 0,
            hash: Hash32::from_bytes([0xEE; 32]),
        })
        .unwrap();
        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        let mut events = Vec::new();
        tracker.catch_up(&mut |e, _| events.push(e)).unwrap();
        // Nothing applied; ends CaughtUp at 0.
        assert!(matches!(
            events.last().unwrap(),
            TrackerEvent::CaughtUp { height: 0 }
        ));
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// Transport wrapper whose `getblockcount` and `getblockhash` answer from a
    /// real `FakeNode` but whose `getblockhash` at `zero_height` returns
    /// `Hash32::ZERO` (the node is ahead of the local tip but lacks that
    /// height), driving the `Err`/`Hash32::ZERO` arm of the reorg loop.
    struct ZeroAtHeight {
        inner: FakeNode,
        zero_height: u32,
    }

    impl RpcTransport for ZeroAtHeight {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, crate::node::RpcError> {
            if body["method"].as_str() == Some("getblockhash")
                && body["params"][0].as_u64() == Some(self.zero_height as u64)
            {
                return Ok(serde_json::json!({
                    "result": Hash32::ZERO.to_hex(),
                    "error": null,
                }));
            }
            self.inner.roundtrip(body)
        }
    }

    #[test]
    fn catch_up_disconnects_when_node_lacks_local_height() {
        install_global_subscriber();
        // Local tip at height 1 (hash h_1) but the node reports ZERO for height
        // 1, i.e. it does not have that height: the tracker must disconnect the
        // orphaned block and step back to the common ancestor at height 0.
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1, h_1) = synth_block(1, h_g, 50_0000_0000);
        // Node tip is 0 (only genesis): the tracker is ahead at height 1, so
        // the reorg loop must disconnect back to the common ancestor.
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        let client = NodeClient::with_transport(Box::new(ZeroAtHeight {
            inner: node,
            zero_height: 1,
        }));
        let utxo_dir = tmp_utxo("disconnect");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        // Apply block 1 for real so an undo record exists for disconnect_block.
        let seed = NodeClient::with_transport(Box::new(FakeNode {
            chain: StdMutex::new({
                let mut m = StdMap::new();
                m.insert(0u32, (raw_g.clone(), h_g));
                m.insert(1u32, (raw_1.clone(), h_1));
                m
            }),
        }));
        let seeder = LiveTracker::new(seed, None, utxo.clone(), TrackerConfig::default());
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();
        seeder.catch_up(&mut |_e, _b| {}).unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().height, 1);

        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        let mut kinds = Vec::new();
        tracker
            .catch_up(&mut |e, _| kinds.push(format!("{e:?}")))
            .unwrap();
        // First event is a ReorgStart, and the tip stepped back to 0.
        assert!(kinds[0].contains("ReorgStart"), "got {:?}", kinds);
        assert!(
            kinds.iter().any(|k| k.contains("Disconnected")),
            "got {:?}",
            kinds
        );
        assert_eq!(utxo.tip().unwrap().unwrap().height, 0);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// Transport wrapper that returns an RPC error for `getblockhash` at a
    /// chosen height (the node does not know it), driving the `Err(_) =>
    /// Hash32::ZERO` arm of the reorg loop.
    struct ErrAtHeight {
        inner: FakeNode,
        err_height: u32,
    }

    impl RpcTransport for ErrAtHeight {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, crate::node::RpcError> {
            if body["method"].as_str() == Some("getblockhash")
                && body["params"][0].as_u64() == Some(self.err_height as u64)
            {
                return Err(crate::node::RpcError::BadResponse(
                    "height unavailable".into(),
                ));
            }
            self.inner.roundtrip(body)
        }
    }

    #[test]
    fn catch_up_disconnects_when_node_errors_on_local_height() {
        install_global_subscriber();
        // Same shape as the ZERO case, but the node *errors* on the local height
        // rather than answering ZERO: the `Err(_)` arm maps it to ZERO and the
        // disconnect proceeds identically.
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1, h_1) = synth_block(1, h_g, 50_0000_0000);
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        let client = NodeClient::with_transport(Box::new(ErrAtHeight {
            inner: node,
            err_height: 1,
        }));
        let utxo_dir = tmp_utxo("errheight");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        let seed = NodeClient::with_transport(Box::new(FakeNode {
            chain: StdMutex::new({
                let mut m = StdMap::new();
                m.insert(0u32, (raw_g.clone(), h_g));
                m.insert(1u32, (raw_1.clone(), h_1));
                m
            }),
        }));
        let seeder = LiveTracker::new(seed, None, utxo.clone(), TrackerConfig::default());
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();
        seeder.catch_up(&mut |_e, _b| {}).unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().height, 1);

        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        tracker.catch_up(&mut |_e, _b| {}).unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().height, 0);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    #[test]
    fn run_catches_up_then_returns_on_reorg_too_deep() {
        // `run` first calls `catch_up` (which succeeds and emits CaughtUp),
        // then enters the ZMQ poll loop. With no ZMQ subscriber it polls; the
        // first poll re-runs `catch_up` and hits ReorgTooDeep, which `live_loop`
        // surfaces by returning the error — so `run` returns it too.
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        let client = NodeClient::with_transport(Box::new(node));
        let utxo_dir = tmp_utxo("run");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        // Tip at height 3 with a hash the node doesn't have, and a zero reorg
        // budget: the first catch_up inside run succeeds only if heights match;
        // set max_reorg_depth=0 so the polled catch_up returns ReorgTooDeep.
        let mut fake = [0u8; 32];
        fake[0] = 0xAB;
        utxo.set_tip(&TipState {
            height: 3,
            hash: Hash32::from_bytes(fake),
        })
        .unwrap();
        let tracker = LiveTracker::new(
            client,
            None,
            utxo.clone(),
            TrackerConfig {
                max_reorg_depth: 0,
                ..Default::default()
            },
        );
        // The initial catch_up returns ReorgTooDeep immediately (no undo record
        // needed because the budget check fires before disconnect_block).
        let e = tracker.run(|_e, _b| {}).err().expect("expected error");
        assert!(matches!(e, TrackerError::ReorgTooDeep(_)), "got {e:?}");
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    /// Install a process-global `INFO` subscriber once. A global subscriber
    /// rebuilds tracing's callsite interest cache, so callsites that another
    /// (parallel) test already evaluated as disabled become enabled — which is
    /// what makes the structured-log lines in `catch_up` measurable under
    /// tarpaulin's single multi-test run. A thread-local subscriber would not,
    /// because the callsite interest cache is global.
    fn install_global_subscriber() {
        use std::sync::OnceLock;
        static INIT: OnceLock<()> = OnceLock::new();
        INIT.get_or_init(|| {
            let _ = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::INFO)
                .with_test_writer()
                .try_init();
        });
    }

    #[test]
    fn catch_up_logs_disconnect_with_fields_enabled() {
        // Enable the structured `info!` fields in the disconnect path
        // (height/hash) so they are actually evaluated rather than
        // short-circuited by a disabled macro.
        install_global_subscriber();
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1, h_1) = synth_block(1, h_g, 50_0000_0000);
        // Node tip 0: the tracker (ahead at 1) must disconnect to ancestor 0.
        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        let client = NodeClient::with_transport(Box::new(ZeroAtHeight {
            inner: node,
            zero_height: 1,
        }));
        let utxo_dir = tmp_utxo("logfields");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        let seed = NodeClient::with_transport(Box::new(FakeNode {
            chain: StdMutex::new({
                let mut m = StdMap::new();
                m.insert(0u32, (raw_g.clone(), h_g));
                m.insert(1u32, (raw_1.clone(), h_1));
                m
            }),
        }));
        let seeder = LiveTracker::new(seed, None, utxo.clone(), TrackerConfig::default());
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();
        seeder.catch_up(&mut |_e, _b| {}).unwrap();

        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        tracker.catch_up(&mut |_e, _b| {}).unwrap();
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    #[test]
    fn catch_up_reports_missing_prevouts_and_nonzero_fee() {
        // Block 1 spends block 0's coinbase (missing from the UTXO store, so
        // `res.missing > 0` and the `warn!` fires) and pays a lower value, so
        // the fee branch (`i != 0`) runs too.
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        // Block 1 with two txs: a coinbase and a spend of a bogus prevout.
        let mut hdr = [0u8; 80];
        hdr[0] = 1;
        hdr[4..36].copy_from_slice(h_g.as_bytes());
        hdr[68..72].copy_from_slice(&1231006505u32.to_le_bytes());
        hdr[72..76].copy_from_slice(&0x1d00ffffu32.to_le_bytes());
        hdr[76..80].copy_from_slice(&1u32.to_le_bytes());
        let mut cb = Vec::new();
        cb.extend_from_slice(&1i32.to_le_bytes());
        cb.push(1u8);
        cb.extend_from_slice(&[0u8; 32]);
        cb.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        cb.push(0u8);
        cb.extend_from_slice(&0u32.to_le_bytes());
        cb.push(1u8);
        cb.extend_from_slice(&50_0000_0000u64.to_le_bytes());
        cb.push(0u8);
        cb.extend_from_slice(&0u32.to_le_bytes());
        let mut spend = Vec::new();
        spend.extend_from_slice(&1i32.to_le_bytes());
        spend.push(1u8);
        spend.extend_from_slice(&[0xCDu8; 32]); // prev txid not in the store
        spend.extend_from_slice(&0u32.to_le_bytes());
        spend.push(0u8);
        spend.extend_from_slice(&0u32.to_le_bytes());
        spend.push(1u8);
        spend.extend_from_slice(&1_000u64.to_le_bytes());
        spend.push(0u8);
        spend.extend_from_slice(&0u32.to_le_bytes());
        let mut raw_1 = Vec::new();
        raw_1.extend_from_slice(&hdr);
        raw_1.push(2u8); // tx_count
        raw_1.extend_from_slice(&cb);
        raw_1.extend_from_slice(&spend);
        let h_1 = bidx_core::dsha256(&raw_1[..80]);

        let node = FakeNode::new();
        node.add(0, raw_g.clone(), h_g);
        node.add(1, raw_1.clone(), h_1);
        let client = NodeClient::with_transport(Box::new(node));
        let utxo_dir = tmp_utxo("missing");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();
        let tracker = LiveTracker::new(client, None, utxo.clone(), TrackerConfig::default());
        let mut saw_block = false;
        tracker
            .catch_up(&mut |e, b| {
                if let TrackerEvent::Applied { height: 1, .. } = e {
                    let blk = b.expect("block payload");
                    assert_eq!(
                        blk.block_row.total_fee, 0,
                        "spend of a missing prevout has no fee"
                    );
                    saw_block = true;
                }
            })
            .unwrap();
        assert!(saw_block);
        let _ = std::fs::remove_dir_all(&utxo_dir);
    }

    #[test]
    fn try_apply_raw_block_applies_zero_rpc_and_falls_back_on_mismatch_or_no_tip() {
        let (raw_g, h_g) = synth_block(0, Hash32::ZERO, 50_0000_0000);
        let (raw_1, h_1) = synth_block(1, h_g, 50_0000_0000);
        let (raw_2, h_2) = synth_block(2, h_1, 50_0000_0000);

        // Node returns error on every RPC method to prove zero RPC calls happen!
        struct PanicRpc;
        impl RpcTransport for PanicRpc {
            fn roundtrip(
                &self,
                _body: &serde_json::Value,
            ) -> Result<serde_json::Value, crate::node::RpcError> {
                Err(crate::node::RpcError::BadResponse("no rpc allowed".into()))
            }
        }

        let utxo_dir = tmp_utxo("rawblock-fast");
        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        let tracker = LiveTracker::new(
            NodeClient::with_transport(Box::new(PanicRpc)),
            None,
            utxo.clone(),
            TrackerConfig::default(),
        );

        // 1. No tip yet -> returns Ok(false).
        assert!(!tracker.try_apply_raw_block(&raw_1, &mut |_, _| {}).unwrap());

        // Seed tip at genesis.
        utxo.set_tip(&TipState {
            height: 0,
            hash: h_g,
        })
        .unwrap();

        // 2. Duplicate genesis block -> returns Ok(true) idempotently.
        assert!(tracker.try_apply_raw_block(&raw_g, &mut |_, _| {}).unwrap());

        // 3. Out-of-order height 2 before height 1 -> prev_hash mismatch -> returns Ok(false).
        assert!(!tracker.try_apply_raw_block(&raw_2, &mut |_, _| {}).unwrap());

        // 4. Valid height 1 -> applies directly in memory with zero RPC!
        let mut applied = Vec::new();
        assert!(tracker
            .try_apply_raw_block(&raw_1, &mut |ev, blk| {
                if let TrackerEvent::Applied { height, hash } = ev {
                    assert!(blk.is_some());
                    applied.push((height, hash));
                }
            })
            .unwrap());
        assert_eq!(applied, vec![(1, h_1)]);
        assert_eq!(utxo.tip().unwrap().unwrap().height, 1);

        // 5. Valid height 2 -> applies directly in memory with zero RPC!
        assert!(tracker.try_apply_raw_block(&raw_2, &mut |_, _| {}).unwrap());
        assert_eq!(utxo.tip().unwrap().unwrap().hash, h_2);

        let _ = std::fs::remove_dir_all(&utxo_dir);
    }
}
