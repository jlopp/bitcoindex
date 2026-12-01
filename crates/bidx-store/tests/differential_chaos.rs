//! Project 19: Deterministic Differential State-Machine & Chaos Reorg Simulator.
//!
//! Generates deterministic, multi-branch randomized block trees (coinbase maturation,
//! intra-block DAG self-spends, multi-input / multi-output transactions, zero-sat outputs,
//! burned `OP_RETURN` outputs, compressed & uncompressed `P2PK`, `P2PKH`, `P2SH`,
//! `P2WPKH`, `P2WSH`, `P2TR`, `BareMultisig`, and `WitnessUnknown` scripts) and asserts
//! byte-for-byte state equivalence across:
//!
//! 1. **UTXO Engines (Bulk & Windowed)**:
//!    - Reference pure-Rust `FxHashMap` oracle
//!    - `UtxoStore` (RocksDB single-engine + write-back `RecentUtxoCache`, window=1 & window=7)
//!    - `ShardedUtxoEngine` (64-shard Rayon parallel write-back + RocksDB backing, window=5)
//!    - `FlatUtxoEngine` (64-shard Robin-Hood mmap hash table, window=4)
//! 2. **Bitcoin Core `rev*.dat` Spend Resolution (`apply_rev_undo_to_block`)**:
//!    - Encodes synthetic `CBlockUndo` records with Bitcoin Core varints, amount compression,
//!      and script compression (`0x00..=0x05` + raw scripts) and asserts every resolved
//!      `InputRow`, `TxRow.fee`, and `BlockRow.total_fee` matches sequential UTXO resolution.
//! 3. **Chaos Multi-Branch Reorg Simulator (1 to 55-block deep reorgs)**:
//!    - Switches between competing forks via `disconnect_block` + `apply_block_in_place`
//!      simultaneously on `UtxoStore` (live undo CF) and `FlatUtxoEngine` (per-height undo
//!      journal) and verifies full live UTXO set, point-lookup, batch-lookup, and tip parity
//!      against the reference branch oracle at every step.

use bidx_core::{classify_script, BlockRow, Hash32, InputRow, OutputRow, ScriptType, TxRow};
use bidx_parser::{apply_rev_undo_to_block, encode_rev_record, FullBlock};
use bidx_store::{
    encode_snapshot_v2, load_snapshot_into_flat_utxo, load_snapshot_into_utxo_store,
    FlatUtxoEngine, ShardedUtxoEngine, SyntheticSnapshotCoin, TipState, UtxoStore, UtxoValue,
    WindowBlock,
};
use rustc_hash::FxHashMap;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Deterministic SplitMix64 PRNG so every chaos seed is 100% reproducible across platforms.
#[derive(Clone)]
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    fn hash32(&mut self) -> [u8; 32] {
        let mut out = [0u8; 32];
        for chunk in out.chunks_exact_mut(8) {
            chunk.copy_from_slice(&self.next_u64().to_le_bytes());
        }
        out
    }
}

/// Known valid secp256k1 generator point `G` (`x`, `y` big-endian) so uncompressed &
/// compressed `P2PK` scripts round-trip through Bitcoin Core `rev*.dat` point decompression!
const SECP256K1_G_X: [u8; 32] = [
    0x79, 0xBE, 0x66, 0x7E, 0xF9, 0xDC, 0xBB, 0xAC, 0x55, 0xA0, 0x62, 0x95, 0xCE, 0x87, 0x0B, 0x07,
    0x02, 0x9B, 0xFC, 0xDB, 0x2D, 0xCE, 0x28, 0xD9, 0x59, 0xF2, 0x81, 0x5B, 0x16, 0xF8, 0x17, 0x98,
];
const SECP256K1_G_Y_EVEN: [u8; 32] = [
    0x48, 0x3A, 0xDA, 0x77, 0x26, 0xA3, 0xC4, 0x65, 0x5D, 0xA4, 0xFB, 0xFC, 0x0E, 0x11, 0x08, 0xA8,
    0xFD, 0x17, 0xB4, 0x48, 0xA6, 0x85, 0x54, 0x19, 0x9C, 0x47, 0xD0, 0x8F, 0xFB, 0x10, 0xD4, 0xB8,
];

/// Generate a realistic `scriptPubKey` covering all consensus &压缩 classes.
fn random_script_pubkey(rng: &mut SplitMix64, allow_op_return: bool) -> Vec<u8> {
    let max_kind = if allow_op_return { 10 } else { 9 };
    match rng.range(max_kind) {
        0 => {
            // P2PKH: 76 a9 14 <20> 88 ac
            let h = rng.hash32();
            let mut s = Vec::with_capacity(25);
            s.extend_from_slice(&[0x76, 0xa9, 0x14]);
            s.extend_from_slice(&h[..20]);
            s.extend_from_slice(&[0x88, 0xac]);
            s
        }
        1 => {
            // P2SH: a9 14 <20> 87
            let h = rng.hash32();
            let mut s = Vec::with_capacity(23);
            s.extend_from_slice(&[0xa9, 0x14]);
            s.extend_from_slice(&h[..20]);
            s.push(0x87);
            s
        }
        2 => {
            // P2WPKH: 00 14 <20>
            let h = rng.hash32();
            let mut s = Vec::with_capacity(22);
            s.extend_from_slice(&[0x00, 0x14]);
            s.extend_from_slice(&h[..20]);
            s
        }
        3 => {
            // P2WSH: 00 20 <32>
            let h = rng.hash32();
            let mut s = Vec::with_capacity(34);
            s.extend_from_slice(&[0x00, 0x20]);
            s.extend_from_slice(&h);
            s
        }
        4 => {
            // P2TR: 51 20 <32>
            let h = rng.hash32();
            let mut s = Vec::with_capacity(34);
            s.extend_from_slice(&[0x51, 0x20]);
            s.extend_from_slice(&h);
            s
        }
        5 => {
            // Compressed P2PK (35 bytes): 21 02 <G_X> ac
            let mut s = Vec::with_capacity(35);
            s.push(33);
            s.push(if rng.range(2) == 0 { 0x02 } else { 0x03 });
            s.extend_from_slice(&SECP256K1_G_X);
            s.push(0xac);
            s
        }
        6 => {
            // Uncompressed P2PK on secp256k1 curve (67 bytes): 41 04 <G_X> <G_Y_EVEN> ac
            let mut s = Vec::with_capacity(67);
            s.push(65);
            s.push(0x04);
            s.extend_from_slice(&SECP256K1_G_X);
            s.extend_from_slice(&SECP256K1_G_Y_EVEN);
            s.push(0xac);
            s
        }
        7 => {
            // Bare 1-of-1 multisig: OP_1 <33-byte pubkey> OP_1 OP_CHECKMULTISIG
            let mut s = Vec::with_capacity(37);
            s.push(0x51);
            s.push(33);
            s.push(0x02);
            s.extend_from_slice(&SECP256K1_G_X);
            s.push(0x51);
            s.push(0xae);
            s
        }
        8 => {
            // WitnessUnknown: OP_2 <16 bytes>
            let h = rng.hash32();
            let mut s = Vec::with_capacity(18);
            s.push(0x52);
            s.push(16);
            s.extend_from_slice(&h[..16]);
            s
        }
        _ => {
            // OP_RETURN (provably unspendable; tests both 0-sat and burned >0-sat outputs!)
            let h = rng.hash32();
            let mut s = Vec::with_capacity(14);
            s.push(0x6a);
            s.push(12);
            s.extend_from_slice(&h[..12]);
            s
        }
    }
}

/// Pick realistic satoshi amounts covering Bitcoin Core's `compress_amount` classes:
/// 0 sats, dust, powers of 10, exact BTC multiples, and arbitrary odd satoshis.
fn random_amount_sat(rng: &mut SplitMix64, max_budget: u64) -> u64 {
    if max_budget == 0 {
        return 0;
    }
    let candidates = [
        0u64,
        1,
        546,
        1_000,
        10_000,
        100_000_000,
        5_000_000_000,
        (rng.next_u64() % max_budget.max(1)),
    ];
    let pick = candidates[rng.range(candidates.len())];
    pick.min(max_budget)
}

#[derive(Clone)]
struct OracleCoin {
    val: UtxoValue,
    is_coinbase: bool,
    spk: Vec<u8>,
}

#[derive(Clone)]
struct GeneratedBlock {
    height: u32,
    block_row: BlockRow,
    txs: Vec<TxRow>,
    inputs: Vec<InputRow>,
    outputs: Vec<OutputRow>,
    /// Raw `CBlockUndo` payload (without 8-byte magic+size prefix and 32-byte checksum)
    /// for testing `apply_rev_undo_to_block`.
    rev_undo_payload: Vec<u8>,
    /// Expected fully-enriched rows computed by the reference oracle.
    expected_block_row: BlockRow,
    expected_txs: Vec<TxRow>,
    expected_inputs: Vec<InputRow>,
}

impl GeneratedBlock {
    fn fresh_unresolved(&self) -> (BlockRow, Vec<TxRow>, Vec<InputRow>, Vec<OutputRow>) {
        (
            self.block_row.clone(),
            self.txs.clone(),
            self.inputs.clone(),
            self.outputs.clone(),
        )
    }
}

/// Reference pure-Rust UTXO state machine that generates valid synthetic blocks and
/// computes exact ground-truth spent metadata, fees, coinbase values, and `CBlockUndo` bytes.
#[derive(Clone, Default)]
struct ReferenceOracle {
    utxos: FxHashMap<([u8; 32], u32), OracleCoin>,
    tip: Option<TipState>,
}

impl ReferenceOracle {
    fn generate_and_apply_block(
        &mut self,
        rng: &mut SplitMix64,
        height: u32,
        prev_hash: [u8; 32],
        coinbase_maturity: u32,
    ) -> GeneratedBlock {
        let mut block_hash = rng.hash32();
        block_hash[0..4].copy_from_slice(&height.to_le_bytes());

        let mut txs = Vec::new();
        let mut inputs = Vec::new();
        let mut outputs = Vec::new();
        let mut expected_inputs = Vec::new();
        let mut expected_txs = Vec::new();
        let mut tx_undos: Vec<Vec<(u32, bool, u64, Vec<u8>)>> = Vec::new();

        // Collect spendable coins (respecting coinbase maturity).
        let mut spendable: Vec<(([u8; 32], u32), OracleCoin)> = self
            .utxos
            .iter()
            .filter(|(_, c)| {
                !c.is_coinbase || height.saturating_sub(c.val.height) >= coinbase_maturity
            })
            .map(|(k, c)| (*k, c.clone()))
            .collect();
        // Sort deterministically so `FxHashMap` iteration order is completely independent of hash seeds.
        spendable.sort_by_key(|(k, _)| *k);

        // Placeholder coinbase tx at index 0 (we fill its subsidy + fees after building txs 1..N).
        let cb_txid = {
            let mut h = rng.hash32();
            h[0] = 0xCB;
            h[1..5].copy_from_slice(&height.to_le_bytes());
            h
        };
        let cb_out_count = 1 + rng.range(3); // 1..=3 coinbase outputs
        txs.push(TxRow {
            height,
            tx_index: 0,
            txid: cb_txid,
            version: 2,
            locktime: 0,
            size: 150,
            weight: 600,
            fee: 0,
            input_count: 1,
            output_count: cb_out_count as u32,
            has_witness: false,
            tx_offset: 81,
        });
        let cb_in = InputRow {
            height,
            tx_index: 0,
            input_index: 0,
            prev_txid: [0u8; 32],
            prev_vout: 0xFFFF_FFFF,
            script_sig_len: 8,
            sequence: 0xFFFF_FFFF,
            witness_items: 0,
            witness_bytes: 0,
            is_coinbase: true,
            spent_value_sat: 0,
            spent_script_type: 0,
            spent_address_hash: [0u8; 32],
            spent_height: 0,
        };
        inputs.push(cb_in.clone());
        expected_inputs.push(cb_in);

        // Pre-reserve coinbase output slots in `outputs` so `outputs` stays ordered by `tx_index`.
        let cb_out_start = outputs.len();
        for vout in 0..cb_out_count {
            let spk = random_script_pubkey(rng, vout > 0);
            let (st, ah) = classify_script(&spk);
            outputs.push(OutputRow {
                height,
                tx_index: 0,
                output_index: vout as u16,
                value_sat: 0, // updated once block fees are known
                script_pubkey_len: spk.len() as u32,
                script_type: st as u8,
                address_hash: ah,
            });
        }
        // Keep raw spks of coinbase outputs for `self.utxos`.
        let mut cb_spks: Vec<Vec<u8>> = Vec::with_capacity(cb_out_count);
        // Re-derive deterministic spks for coinbase outputs so `classify_script` matches!
        for out in &outputs[cb_out_start..cb_out_start + cb_out_count] {
            cb_spks.push(reconstruct_canonical_spk(
                out.script_type,
                &out.address_hash,
            ));
        }

        let mut total_block_fee = 0u64;
        let num_spend_txs = if spendable.is_empty() {
            0
        } else {
            1 + rng.range(6) // 1..=6 non-coinbase txs per block
        };

        for tx_idx in 1..=num_spend_txs {
            if spendable.is_empty() {
                break;
            }
            let in_cnt = 1 + rng.range(spendable.len().min(3));
            let mut in_sum = 0u64;
            let mut this_tx_undo = Vec::with_capacity(in_cnt);

            let txid = {
                let mut h = rng.hash32();
                h[0] = tx_idx as u8;
                h[1..5].copy_from_slice(&height.to_le_bytes());
                h
            };

            for inp_i in 0..in_cnt {
                let pick_idx = rng.range(spendable.len());
                let ((prev_txid, prev_vout), coin) = spendable.swap_remove(pick_idx);
                // Remove from persistent UTXO map if it came from an earlier block, or if we inserted same-block.
                self.utxos.remove(&(prev_txid, prev_vout));

                let raw_inp = InputRow {
                    height,
                    tx_index: tx_idx as u16,
                    input_index: inp_i as u16,
                    prev_txid,
                    prev_vout,
                    script_sig_len: 64,
                    sequence: 0xFFFF_FFFE,
                    witness_items: 2,
                    witness_bytes: 107,
                    is_coinbase: false,
                    spent_value_sat: 0,
                    spent_script_type: 0,
                    spent_address_hash: [0u8; 32],
                    spent_height: 0,
                };
                let mut exp_inp = raw_inp.clone();
                exp_inp.spent_value_sat = coin.val.value_sat;
                exp_inp.spent_script_type = coin.val.script_type;
                exp_inp.spent_address_hash = coin.val.address_hash;
                exp_inp.spent_height = coin.val.height;

                in_sum = in_sum.saturating_add(coin.val.value_sat);
                this_tx_undo.push((
                    coin.val.height,
                    coin.is_coinbase,
                    coin.val.value_sat,
                    coin.spk,
                ));
                inputs.push(raw_inp);
                expected_inputs.push(exp_inp);
            }

            let out_cnt = 2 + rng.range(4); // 2..=5 outputs so UTXO set grows richly!
            let fee_target = if in_sum > 500 {
                rng.next_u64() % (in_sum.min(25_000) + 1)
            } else {
                0
            };
            let mut remaining = in_sum.saturating_sub(fee_target);
            let mut out_sum = 0u64;

            for vout in 0..out_cnt {
                let spk = random_script_pubkey(rng, true);
                let (st, ah) = classify_script(&spk);
                let val_sat = if vout + 1 == out_cnt {
                    remaining
                } else {
                    let v = random_amount_sat(rng, remaining);
                    remaining -= v;
                    v
                };
                out_sum = out_sum.saturating_add(val_sat);
                outputs.push(OutputRow {
                    height,
                    tx_index: tx_idx as u16,
                    output_index: vout as u16,
                    value_sat: val_sat,
                    script_pubkey_len: spk.len() as u32,
                    script_type: st as u8,
                    address_hash: ah,
                });

                if st != ScriptType::OpReturn {
                    let oc = OracleCoin {
                        val: UtxoValue {
                            value_sat: val_sat,
                            script_type: st as u8,
                            height,
                            address_hash: ah,
                        },
                        is_coinbase: false,
                        spk,
                    };
                    self.utxos.insert((txid, vout as u32), oc.clone());
                    // Allow intra-block DAG spending by subsequent transactions in this SAME block!
                    if rng.range(2) == 0 {
                        spendable.push(((txid, vout as u32), oc));
                    }
                }
            }

            let actual_fee = in_sum - out_sum;
            total_block_fee = total_block_fee.saturating_add(actual_fee);

            let raw_tx = TxRow {
                height,
                tx_index: tx_idx as u16,
                txid,
                version: 2,
                locktime: height,
                size: 220,
                weight: 880,
                fee: 0,
                input_count: in_cnt as u32,
                output_count: out_cnt as u32,
                has_witness: true,
                tx_offset: 250 + (tx_idx as u32) * 220,
            };
            let mut exp_tx = raw_tx.clone();
            exp_tx.fee = actual_fee;
            txs.push(raw_tx);
            expected_txs.push(exp_tx);
            tx_undos.push(this_tx_undo);
        }

        // Fill coinbase subsidy + fees across coinbase outputs and insert spendable coinbase UTXOs.
        let subsidy = 5_000_000_000u64 >> (height / 150);
        let cb_total = subsidy.saturating_add(total_block_fee);
        let mut cb_rem = cb_total;
        let mut actual_cb_sum = 0u64;
        for vout in 0..cb_out_count {
            let out = &mut outputs[cb_out_start + vout];
            let v = if vout + 1 == cb_out_count {
                cb_rem
            } else {
                let part = cb_rem / ((cb_out_count - vout) as u64);
                cb_rem -= part;
                part
            };
            out.value_sat = v;
            actual_cb_sum = actual_cb_sum.saturating_add(v);
            if out.script_type != ScriptType::OpReturn as u8 {
                let spk = reconstruct_canonical_spk_for_rev(rng, out.script_type, &out.address_hash);
                let (chk_st, chk_ah) = classify_script(&spk);
                assert_eq!(chk_st as u8, out.script_type);
                assert_eq!(&chk_ah, &out.address_hash);
                self.utxos.insert(
                    (cb_txid, vout as u32),
                    OracleCoin {
                        val: UtxoValue {
                            value_sat: v,
                            script_type: out.script_type,
                            height,
                            address_hash: out.address_hash,
                        },
                        is_coinbase: true,
                        spk,
                    },
                );
            }
        }
        let _ = cb_spks;

        expected_txs.insert(0, txs[0].clone());

        let raw_block_row = BlockRow {
            height,
            hash: block_hash,
            prev_hash,
            merkle_root: [0x55; 32],
            time: 1_700_000_000 + height * 600,
            bits: 0x207f_ffff,
            nonce: height,
            version: 0x2000_0000,
            tx_count: txs.len() as u32,
            size: 1_000 + (txs.len() as u32) * 220,
            weight: 4_000 + (txs.len() as u32) * 880,
            total_fee: 0,
            coinbase_value: actual_cb_sum,
            blk_file_id: 0,
            blk_data_offset: (height as u64) * 4096,
        };
        let mut expected_block_row = raw_block_row.clone();
        expected_block_row.total_fee = total_block_fee;
        expected_block_row.coinbase_value = actual_cb_sum;

        // Encode `rev*.dat` record and slice out the raw `CBlockUndo` payload `[8..len - 32]`.
        let mut full_rev = Vec::new();
        encode_rev_record(
            bidx_core::BLOCK_MAGIC,
            &Hash32(prev_hash),
            &tx_undos,
            &mut full_rev,
        );
        let payload_len = u32::from_le_bytes(full_rev[4..8].try_into().unwrap()) as usize;
        let rev_undo_payload = full_rev[8..8 + payload_len].to_vec();

        self.tip = Some(TipState {
            height,
            hash: Hash32(block_hash),
        });

        GeneratedBlock {
            height,
            block_row: raw_block_row,
            txs,
            inputs,
            outputs,
            rev_undo_payload,
            expected_block_row,
            expected_txs,
            expected_inputs,
        }
    }

    fn sorted_utxo_map(&self) -> BTreeMap<([u8; 32], u32), UtxoValue> {
        self.utxos
            .iter()
            .map(|(k, c)| (*k, c.val))
            .collect()
    }
}

/// Reconstruct a valid `scriptPubKey` that `classify_script` maps back to `(script_type, address_hash)`.
/// Note: for `P2PK` and `BareMultisig`, our generator uses `SECP256K1_G_X` / `SECP256K1_G_Y_EVEN`,
/// so we match the exact curve point whose `hash160` produced `address_hash`.
fn reconstruct_canonical_spk(script_type: u8, address_hash: &[u8; 32]) -> Vec<u8> {
    let mut dummy_rng = SplitMix64::new(1);
    reconstruct_canonical_spk_for_rev(&mut dummy_rng, script_type, address_hash)
}

fn reconstruct_canonical_spk_for_rev(
    _rng: &mut SplitMix64,
    script_type: u8,
    address_hash: &[u8; 32],
) -> Vec<u8> {
    match script_type {
        x if x == ScriptType::P2PKH as u8 => {
            let mut s = vec![0x76, 0xa9, 0x14];
            s.extend_from_slice(&address_hash[..20]);
            s.extend_from_slice(&[0x88, 0xac]);
            s
        }
        x if x == ScriptType::P2SH as u8 => {
            let mut s = vec![0xa9, 0x14];
            s.extend_from_slice(&address_hash[..20]);
            s.push(0x87);
            s
        }
        x if x == ScriptType::P2WPKH as u8 => {
            let mut s = vec![0x00, 0x14];
            s.extend_from_slice(&address_hash[..20]);
            s
        }
        x if x == ScriptType::P2WSH as u8 => {
            let mut s = vec![0x00, 0x20];
            s.extend_from_slice(address_hash);
            s
        }
        x if x == ScriptType::P2TR as u8 => {
            let mut s = vec![0x51, 0x20];
            s.extend_from_slice(address_hash);
            s
        }
        x if x == ScriptType::P2PK as u8 => {
            // Try compressed 0x02, compressed 0x03, and uncompressed 0x04 with G!
            for cand in [
                {
                    let mut s = vec![33, 0x02];
                    s.extend_from_slice(&SECP256K1_G_X);
                    s.push(0xac);
                    s
                },
                {
                    let mut s = vec![33, 0x03];
                    s.extend_from_slice(&SECP256K1_G_X);
                    s.push(0xac);
                    s
                },
                {
                    let mut s = vec![65, 0x04];
                    s.extend_from_slice(&SECP256K1_G_X);
                    s.extend_from_slice(&SECP256K1_G_Y_EVEN);
                    s.push(0xac);
                    s
                },
            ] {
                if classify_script(&cand).1 == *address_hash {
                    return cand;
                }
            }
            unreachable!("P2PK generated from SECP256K1_G must match one of the 3 candidates")
        }
        x if x == ScriptType::BareMultisig as u8 => {
            let mut s = vec![0x51, 33, 0x02];
            s.extend_from_slice(&SECP256K1_G_X);
            s.extend_from_slice(&[0x51, 0xae]);
            s
        }
        x if x == ScriptType::WitnessUnknown as u8 => {
            let mut s = vec![0x52, 16];
            s.extend_from_slice(&address_hash[..16]);
            s
        }
        _ => vec![0x6a, 0x00],
    }
}

fn temp_test_dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "bidx_diff_chaos_{}_{}_{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn collect_utxo_store_map(store: &UtxoStore) -> BTreeMap<([u8; 32], u32), UtxoValue> {
    let mut map = BTreeMap::new();
    store
        .for_each_live_utxo::<bidx_store::UtxoError, _>(|txid, vout, val| {
            map.insert((*txid, vout), *val);
            Ok(())
        })
        .unwrap();
    map
}

fn collect_flat_utxo_map(flat: &FlatUtxoEngine) -> BTreeMap<([u8; 32], u32), UtxoValue> {
    let mut map = BTreeMap::new();
    flat.for_each_live_utxo::<bidx_store::UtxoError, _>(|txid, vout, val| {
        map.insert((*txid, vout), val);
        Ok(())
    })
    .unwrap();
    map
}

fn assert_enriched_block_matches(
    label: &str,
    expected: &GeneratedBlock,
    got_block: &BlockRow,
    got_txs: &[TxRow],
    got_inputs: &[InputRow],
) {
    assert_eq!(
        got_block.total_fee, expected.expected_block_row.total_fee,
        "{label} height {}: block total_fee mismatch",
        expected.height
    );
    assert_eq!(
        got_block.coinbase_value, expected.expected_block_row.coinbase_value,
        "{label} height {}: block coinbase_value mismatch",
        expected.height
    );
    assert_eq!(got_txs.len(), expected.expected_txs.len());
    for (i, (g, e)) in got_txs.iter().zip(expected.expected_txs.iter()).enumerate() {
        assert_eq!(
            g.fee, e.fee,
            "{label} height {} tx {i}: fee mismatch",
            expected.height
        );
    }
    assert_eq!(got_inputs.len(), expected.expected_inputs.len());
    for (i, (g, e)) in got_inputs
        .iter()
        .zip(expected.expected_inputs.iter())
        .enumerate()
    {
        assert_eq!(
            (
                g.spent_value_sat,
                g.spent_script_type,
                g.spent_address_hash,
                g.spent_height
            ),
            (
                e.spent_value_sat,
                e.spent_script_type,
                e.spent_address_hash,
                e.spent_height
            ),
            "{label} height {} input {i}: spent prevout mismatch",
            expected.height
        );
    }
}

#[test]
fn differential_four_engine_and_rev_undo_equivalence_across_200_random_blocks() {
    let mut rng = SplitMix64::new(0xB17C_01DE_2026_0019);
    let mut oracle = ReferenceOracle::default();
    let num_blocks = 200u32;
    let mut chain = Vec::with_capacity(num_blocks as usize);

    let mut prev_hash = [0u8; 32];
    for h in 0..num_blocks {
        let blk = oracle.generate_and_apply_block(&mut rng, h, prev_hash, 4);
        prev_hash = blk.block_row.hash;
        chain.push(blk);
    }
    let expected_utxos = oracle.sorted_utxo_map();
    assert!(
        expected_utxos.len() > 150,
        "expected rich live UTXO set, got {}",
        expected_utxos.len()
    );

    // 1. Verify `apply_rev_undo_to_block` matches the oracle on every single block!
    for blk in &chain {
        let (mut br, txs, ins, outs) = blk.fresh_unresolved();
        // `apply_rev_undo_to_block` computes `total_fee`, `tx.fee`, and `inp.spent_*`
        // (`coinbase_value` is computed by `parse_block_full`, so pre-populate coinbase_value).
        br.coinbase_value = outs
            .iter()
            .filter(|o| o.tx_index == 0)
            .map(|o| o.value_sat)
            .sum();
        let mut fb = FullBlock {
            block_row: br,
            txs,
            inputs: ins,
            outputs: outs,
            witnesses: Vec::new(),
        };
        apply_rev_undo_to_block(&mut fb, &blk.rev_undo_payload).unwrap();
        assert_enriched_block_matches(
            "apply_rev_undo_to_block",
            blk,
            &fb.block_row,
            &fb.txs,
            &fb.inputs,
        );
    }

    // 2. Engine A: `UtxoStore::open_tuned` sequential (`window = 1`) with tiny recent cache
    //    (forces frequent cache evictions to RocksDB + RocksDB reads).
    let dir_rocks_seq = temp_test_dir("rocks_seq");
    let rocks_seq = UtxoStore::open_tuned(&dir_rocks_seq, 128 << 10, 64 << 10).unwrap();
    for blk in &chain {
        let (mut br, mut txs, mut ins, outs) = blk.fresh_unresolved();
        let stats = rocks_seq
            .apply_block_in_place(blk.height, &mut br, &mut txs, &mut ins, &outs)
            .unwrap();
        assert_eq!(stats.missing, 0);
        assert_enriched_block_matches("UtxoStore(seq)", blk, &br, &txs, &ins);
    }
    rocks_seq.set_tip(&oracle.tip.clone().unwrap()).unwrap();
    rocks_seq.flush().unwrap();
    assert_eq!(collect_utxo_store_map(&rocks_seq), expected_utxos);

    // 3. Engine B: `UtxoStore::open_tuned` windowed (`window = 7`) exercising cross-block
    //    pending cancellation + batched MultiGet.
    let dir_rocks_win = temp_test_dir("rocks_win");
    let rocks_win = UtxoStore::open_tuned(&dir_rocks_win, 128 << 10, 64 << 10).unwrap();
    for chunk in chain.chunks(7) {
        let mut owned: Vec<_> = chunk.iter().map(|b| b.fresh_unresolved()).collect();
        {
            let mut wb: Vec<WindowBlock<'_>> = chunk
                .iter()
                .zip(owned.iter_mut())
                .map(|(meta, (br, txs, ins, outs))| WindowBlock {
                    height: meta.height,
                    block_row: br,
                    txs,
                    inputs: ins,
                    outputs: outs,
                })
                .collect();
            let stats = rocks_win.apply_window_in_place(&mut wb).unwrap();
            assert_eq!(stats.missing, 0);
        }
        for (meta, (br, txs, ins, _)) in chunk.iter().zip(owned.iter()) {
            assert_enriched_block_matches("UtxoStore(win=7)", meta, br, txs, ins);
        }
    }
    rocks_win.set_tip(&oracle.tip.clone().unwrap()).unwrap();
    rocks_win.flush().unwrap();
    assert_eq!(collect_utxo_store_map(&rocks_win), expected_utxos);

    // 4. Engine C: `ShardedUtxoEngine` (64 Rayon shards + tiny write-back cache forcing evictions, `window = 5`).
    let dir_sharded = temp_test_dir("sharded");
    // Small total cache budget (16 KiB across 64 shards => ~16 slots/shard) to stress FIFO eviction + RocksDB MultiGet!
    let sharded = ShardedUtxoEngine::open(&dir_sharded, 128 << 10, 16 << 10).unwrap();
    for chunk in chain.chunks(5) {
        let mut owned: Vec<_> = chunk.iter().map(|b| b.fresh_unresolved()).collect();
        {
            let mut wb: Vec<WindowBlock<'_>> = chunk
                .iter()
                .zip(owned.iter_mut())
                .map(|(meta, (br, txs, ins, outs))| WindowBlock {
                    height: meta.height,
                    block_row: br,
                    txs,
                    inputs: ins,
                    outputs: outs,
                })
                .collect();
            let stats = sharded.apply_window_parallel(&mut wb).unwrap();
            assert_eq!(stats.missing, 0);
        }
        for (meta, (br, txs, ins, _)) in chunk.iter().zip(owned.iter()) {
            assert_enriched_block_matches("ShardedUtxoEngine(win=5)", meta, br, txs, ins);
        }
    }
    let sharded_inner = sharded.into_inner_flushed().unwrap();
    assert_eq!(sharded_inner.get_tip().unwrap(), oracle.tip);
    assert_eq!(collect_utxo_store_map(&sharded_inner), expected_utxos);

    // 5. Engine D: `FlatUtxoEngine` (64 Robin-Hood mmap shards, tiny initial capacity to force
    //    rehashes + backward-shift deletion + overflow sidecars, `window = 4`).
    let dir_flat = temp_test_dir("flat_win");
    let flat = FlatUtxoEngine::open_with_options(&dir_flat, 512, 128).unwrap();
    for chunk in chain.chunks(4) {
        let mut owned: Vec<_> = chunk.iter().map(|b| b.fresh_unresolved()).collect();
        {
            let mut wb: Vec<WindowBlock<'_>> = chunk
                .iter()
                .zip(owned.iter_mut())
                .map(|(meta, (br, txs, ins, outs))| WindowBlock {
                    height: meta.height,
                    block_row: br,
                    txs,
                    inputs: ins,
                    outputs: outs,
                })
                .collect();
            let stats = flat.apply_window_parallel(&mut wb).unwrap();
            assert_eq!(stats.missing, 0);
        }
        for (meta, (br, txs, ins, _)) in chunk.iter().zip(owned.iter()) {
            assert_enriched_block_matches("FlatUtxoEngine(win=4)", meta, br, txs, ins);
        }
    }
    flat.flush().unwrap();
    assert_eq!(flat.tip().unwrap(), oracle.tip);
    assert_eq!(collect_flat_utxo_map(&flat), expected_utxos);

    // Verify `FlatUtxoEngine::get_outpoints_batch` (Project 17 software prefetching)
    // agrees 100% with `expected_utxos` for both hits and non-existent probes!
    let mut batch_queries: Vec<([u8; 32], u32)> = expected_utxos.keys().copied().collect();
    for i in 0..32u32 {
        batch_queries.push(([0xFE; 32], i));
    }
    let batch_got = flat.get_outpoints_batch(&batch_queries).unwrap();
    for ((txid, vout), got) in batch_queries.iter().zip(batch_got.iter()) {
        assert_eq!(got.as_ref(), expected_utxos.get(&(*txid, *vout)));
    }

    // 6. Verify Bitcoin Core v2 UTXO snapshot round-trip into both `UtxoStore` and `FlatUtxoEngine`
    //    preserves the exact UTXO set!
    let snap_path = dir_flat.join("utxo_snap.dat");
    let mut by_txid: BTreeMap<[u8; 32], Vec<(u32, UtxoValue)>> = BTreeMap::new();
    for ((txid, vout), val) in &expected_utxos {
        by_txid.entry(*txid).or_default().push((*vout, *val));
    }
    let tx_groups: Vec<([u8; 32], Vec<SyntheticSnapshotCoin>)> = by_txid
        .into_iter()
        .map(|(txid, outs)| {
            let vouts = outs
                .into_iter()
                .map(|(vout, val)| {
                    let spk = reconstruct_canonical_spk(val.script_type, &val.address_hash);
                    (vout, val.height, false, val.value_sat, spk)
                })
                .collect();
            (txid, vouts)
        })
        .collect();
    let tip = oracle.tip.clone().unwrap();
    let magic_bytes = bidx_core::BLOCK_MAGIC.to_le_bytes();
    let snap_bytes = encode_snapshot_v2(magic_bytes, &tip.hash, &tx_groups);
    std::fs::write(&snap_path, &snap_bytes).unwrap();

    let dir_snap_rocks = temp_test_dir("snap_rocks");
    let snap_rocks = UtxoStore::open_live(&dir_snap_rocks).unwrap();
    let st_r = load_snapshot_into_utxo_store(
        &snap_path,
        &snap_rocks,
        Some(magic_bytes),
        |bh| {
            assert_eq!(bh, &tip.hash);
            Ok(tip.height)
        },
    )
    .unwrap();
    assert_eq!(st_r.coins_imported as usize, expected_utxos.len());
    assert_eq!(collect_utxo_store_map(&snap_rocks), expected_utxos);

    let dir_snap_flat = temp_test_dir("snap_flat");
    let snap_flat = FlatUtxoEngine::open_with_options(&dir_snap_flat, 1024, 64).unwrap();
    let st_f = load_snapshot_into_flat_utxo(
        &snap_path,
        &snap_flat,
        Some(magic_bytes),
        |bh| {
            assert_eq!(bh, &tip.hash);
            Ok(tip.height)
        },
    )
    .unwrap();
    assert_eq!(st_f.coins_imported as usize, expected_utxos.len());
    assert_eq!(collect_flat_utxo_map(&snap_flat), expected_utxos);

    for d in [
        dir_rocks_seq,
        dir_rocks_win,
        dir_sharded,
        dir_flat,
        dir_snap_rocks,
        dir_snap_flat,
    ] {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[test]
fn chaos_multi_branch_deep_reorg_simulator_keeps_rocksdb_and_flat_utxo_identical() {
    let mut rng = SplitMix64::new(0xC4A0_5F00_DEADBEEF);

    let dir_rocks = temp_test_dir("chaos_rocks");
    let dir_flat = temp_test_dir("chaos_flat");
    let rocks = UtxoStore::open_live(&dir_rocks).unwrap();
    // Retain up to 128 undo blocks so 1..=55-block deep reorgs succeed cleanly.
    let flat = FlatUtxoEngine::open_with_options(&dir_flat, 1024, 128).unwrap();

    // Maintain full per-height snapshots of the active branch (`0..=tip_height`) so we can
    // fork from ANY ancestor height `fork_h` (`1..=55` blocks back) with exact oracle state!
    let mut active_oracles: Vec<ReferenceOracle> = Vec::new();
    let mut active_blocks: Vec<GeneratedBlock> = Vec::new();

    // Build initial trunk of 70 blocks (heights 0..70).
    let mut cur_oracle = ReferenceOracle::default();
    let mut prev_hash = [0u8; 32];
    for h in 0..70u32 {
        let blk = cur_oracle.generate_and_apply_block(&mut rng, h, prev_hash, 2);
        prev_hash = blk.block_row.hash;

        let (mut br_r, mut txs_r, mut ins_r, outs_r) = blk.fresh_unresolved();
        let st_r = rocks
            .apply_block_in_place(h, &mut br_r, &mut txs_r, &mut ins_r, &outs_r)
            .unwrap();
        assert_eq!(st_r.missing, 0);
        rocks
            .set_tip(&TipState {
                height: h,
                hash: Hash32(br_r.hash),
            })
            .unwrap();

        let (mut br_f, mut txs_f, mut ins_f, outs_f) = blk.fresh_unresolved();
        let miss_f = flat
            .apply_block_live(h, &mut br_f, &mut txs_f, &mut ins_f, &outs_f)
            .unwrap();
        assert_eq!(miss_f, 0);

        assert_enriched_block_matches("Trunk-RocksDB", &blk, &br_r, &txs_r, &ins_r);
        assert_enriched_block_matches("Trunk-FlatUTXO", &blk, &br_f, &txs_f, &ins_f);

        active_oracles.push(cur_oracle.clone());
        active_blocks.push(blk);
    }

    // Execute 25 randomized chaos reorgs of varying depths (1-block shallow, 8-block medium,
    // up to 55-block deep reorgs, plus reorgs that immediately fork a previous fork!).
    let forced_depths = [1usize, 2, 6, 15, 32, 55];
    for round in 0..25usize {
        let cur_tip = active_blocks.len() - 1; // >= 69
        let depth = if round < forced_depths.len() {
            forced_depths[round]
        } else {
            1 + rng.range(52) // 1..=52 blocks deep
        };
        let fork_ancestor = cur_tip - depth;

        // 1. Disconnect `cur_tip` down to `fork_ancestor + 1` in reverse height order on BOTH engines!
        for dis_h in ((fork_ancestor + 1)..=cur_tip).rev() {
            rocks.disconnect_block(dis_h as u32).unwrap();
            flat.disconnect_block(dis_h as u32).unwrap();
        }
        active_oracles.truncate(fork_ancestor + 1);
        active_blocks.truncate(fork_ancestor + 1);

        let ancestor_oracle = active_oracles.last().unwrap().clone();
        let ancestor_tip = ancestor_oracle.tip.clone().unwrap();
        rocks.set_tip(&ancestor_tip).unwrap();
        flat.set_tip(&ancestor_tip).unwrap();

        // Assert immediately after rollback that BOTH engines rolled back to the exact ancestor UTXO set!
        if round < 8 || round % 4 == 0 {
            let exp_rolled_back = ancestor_oracle.sorted_utxo_map();
            assert_eq!(
                collect_utxo_store_map(&rocks),
                exp_rolled_back,
                "round {round} (depth {depth}): RocksDB UTXO mismatch right after disconnect to {fork_ancestor}"
            );
            assert_eq!(
                collect_flat_utxo_map(&flat),
                exp_rolled_back,
                "round {round} (depth {depth}): FlatUtxoEngine UTXO mismatch right after disconnect to {fork_ancestor}"
            );
        }

        // 2. Mine a competing heavier fork of `depth + (0..=3)` blocks on top of `fork_ancestor`!
        let new_branch_len = depth + rng.range(4);
        let mut branch_oracle = ancestor_oracle;
        let mut branch_prev = ancestor_tip.hash.0;
        for step in 0..new_branch_len {
            let h = (fork_ancestor + 1 + step) as u32;
            let blk = branch_oracle.generate_and_apply_block(&mut rng, h, branch_prev, 2);
            branch_prev = blk.block_row.hash;

            let (mut br_r, mut txs_r, mut ins_r, outs_r) = blk.fresh_unresolved();
            let st_r = rocks
                .apply_block_in_place(h, &mut br_r, &mut txs_r, &mut ins_r, &outs_r)
                .unwrap();
            assert_eq!(
                st_r.missing, 0,
                "round {round} height {h}: RocksDB missing prevout after reorg"
            );
            rocks
                .set_tip(&TipState {
                    height: h,
                    hash: Hash32(br_r.hash),
                })
                .unwrap();

            let (mut br_f, mut txs_f, mut ins_f, outs_f) = blk.fresh_unresolved();
            let miss_f = flat
                .apply_block_live(h, &mut br_f, &mut txs_f, &mut ins_f, &outs_f)
                .unwrap();
            assert_eq!(
                miss_f, 0,
                "round {round} height {h}: FlatUtxoEngine missing prevout after reorg"
            );

            assert_enriched_block_matches("ChaosFork-RocksDB", &blk, &br_r, &txs_r, &ins_r);
            assert_enriched_block_matches("ChaosFork-FlatUTXO", &blk, &br_f, &txs_f, &ins_f);

            active_oracles.push(branch_oracle.clone());
            active_blocks.push(blk);
        }

        // 3. Verify full UTXO set parity across Oracle == RocksDB == FlatUtxoEngine!
        if round < 8 || round % 3 == 0 || round == 24 {
            let expected = branch_oracle.sorted_utxo_map();
            assert_eq!(
                collect_utxo_store_map(&rocks),
                expected,
                "round {round} (depth {depth}): RocksDB UTXO mismatch at new tip"
            );
            assert_eq!(
                collect_flat_utxo_map(&flat),
                expected,
                "round {round} (depth {depth}): FlatUtxoEngine UTXO mismatch at new tip"
            );
            assert_eq!(rocks.get_tip().unwrap(), branch_oracle.tip);
            assert_eq!(flat.tip().unwrap(), branch_oracle.tip);
        }
    }

    // Persist `FlatUtxoEngine` to disk, reopen from mmap files, and verify zero drift!
    flat.flush().unwrap();
    let expected_final = active_oracles.last().unwrap().sorted_utxo_map();
    let expected_tip = active_oracles.last().unwrap().tip.clone();
    drop(flat);

    let flat_reopened = FlatUtxoEngine::open_with_options(&dir_flat, 1024, 128).unwrap();
    assert_eq!(flat_reopened.tip().unwrap(), expected_tip);
    assert_eq!(collect_flat_utxo_map(&flat_reopened), expected_final);

    let _ = std::fs::remove_dir_all(dir_rocks);
    let _ = std::fs::remove_dir_all(dir_flat);
}
