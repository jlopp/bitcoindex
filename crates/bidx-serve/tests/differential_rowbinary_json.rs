//! Project 19: Differential `FORMAT RowBinary` vs `FORMAT JSON` Store & Codec Equivalence.
//!
//! Constructs a deterministic dual-protocol mock ClickHouse `Transport` holding a rich
//! dataset of blocks, transactions, inputs, outputs, address histories, UTXOs, outspends,
//! BIP-158 compact block filters, block scripts, scripthashes, and address prefixes, and
//! asserts that **every** `Store` query method returns identical Rust domain structures
//! whether `Store::with_row_binary(false)` (`FORMAT JSON`) or `Store::with_row_binary(true)`
//! (`FORMAT RowBinary`) is active!

use bidx_live::PrevoutLookup as _;
use bidx_serve::rowbinary::RbWriter;
use bidx_serve::store::{to_hex, Store, StoreError, Transport};
use serde_json::json;

/// Dual-protocol mock ClickHouse dataset serving identical logical rows over both
/// `FORMAT JSON` (`Transport::query`) and `FORMAT RowBinary` (`Transport::query_row_binary`).
struct DualProtocolChMock {
    addr_a: [u8; 32],
    addr_b: [u8; 32],
    sh_a: [u8; 32],
    sh_b: [u8; 32],
    tx1: [u8; 32],
    tx2: [u8; 32],
    blk100: [u8; 32],
    blk99: [u8; 32],
    merkle100: [u8; 32],
    fhash100: [u8; 32],
    fhdr100: [u8; 32],
    filter_bytes: Vec<u8>,
}

impl DualProtocolChMock {
    fn sample() -> Self {
        let mut addr_a = [0u8; 32];
        addr_a[..20].copy_from_slice(&[0xAA; 20]);
        let mut addr_b = [0xBB; 32];
        addr_b[0] = 0x77;
        Self {
            addr_a,
            addr_b,
            sh_a: [0x11; 32],
            sh_b: [0x22; 32],
            tx1: [0x31; 32],
            tx2: [0x32; 32],
            blk100: [0x41; 32],
            blk99: [0x40; 32],
            merkle100: [0x51; 32],
            fhash100: [0x61; 32],
            fhdr100: [0x71; 32],
            filter_bytes: vec![0x02, 0x99, 0xA5, 0xC3, 0xFF],
        }
    }
}

impl Transport for DualProtocolChMock {
    fn supports_row_binary(&self) -> bool {
        true
    }

    fn query(&self, sql: &str) -> Result<String, StoreError> {
        let data = if sql.contains("max(height)") {
            json!([{ "height": 100u32 }])
        } else if sql.contains("FROM bitcoin.scripthashes") && sql.contains("IN (") {
            json!([
                {
                    "scripthash": to_hex(&self.sh_a),
                    "script_type": 4u8,
                    "address_hash": to_hex(&self.addr_a),
                },
                {
                    "scripthash": to_hex(&self.sh_b),
                    "script_type": 6u8,
                    "address_hash": to_hex(&self.addr_b),
                }
            ])
        } else if sql.contains("FROM bitcoin.scripthashes") {
            json!([{
                "script_type": 4u8,
                "address_hash": to_hex(&self.addr_a),
            }])
        } else if sql.contains("funded_count") && sql.contains("GROUP BY") {
            json!([
                {
                    "address_hash": to_hex(&self.addr_a),
                    "funded_count": 3u64,
                    "funded_sum": 150_000u64,
                    "spent_count": 1u64,
                    "spent_sum": 40_000u64,
                    "history_count": 4u64,
                },
                {
                    "address_hash": to_hex(&self.addr_b),
                    "funded_count": 1u64,
                    "funded_sum": 90_000u64,
                    "spent_count": 0u64,
                    "spent_sum": 0u64,
                    "history_count": 1u64,
                }
            ])
        } else if sql.contains("funded_count") {
            json!([{
                "funded_count": 3u64,
                "funded_sum": 150_000u64,
                "spent_count": 1u64,
                "spent_sum": 40_000u64,
                "history_count": 4u64,
            }])
        } else if sql.contains("uniqExact(") {
            json!([{ "cnt": 2u64 }])
        } else if sql.contains("utxos_by_address") && sql.contains("IN (") {
            json!([{
                "address_hash": to_hex(&self.addr_a),
                "txid": to_hex(&self.tx1),
                "output_index": 0u32,
                "value_sat": 110_000u64,
                "height": 100u32,
                "tx_index": 1u32,
                "block_hash": to_hex(&self.blk100),
                "block_time": 1_700_060_000u32,
            }])
        } else if sql.contains("utxos_by_address") {
            json!([{
                "txid": to_hex(&self.tx1),
                "output_index": 0u32,
                "value_sat": 110_000u64,
                "height": 100u32,
                "tx_index": 1u32,
                "block_hash": to_hex(&self.blk100),
                "block_time": 1_700_060_000u32,
            }])
        } else if sql.contains("FROM bitcoin.address_history") && sql.contains("IN (") {
            json!([
                {
                    "address_hash": to_hex(&self.addr_a),
                    "txid": to_hex(&self.tx1),
                    "height": 100u32,
                    "tx_index": 1u32,
                    "value_sat": 110_000i64,
                    "kind": 0u8,
                },
                {
                    "address_hash": to_hex(&self.addr_b),
                    "txid": to_hex(&self.tx2),
                    "height": 100u32,
                    "tx_index": 2u32,
                    "value_sat": -25_000i64,
                    "kind": 1u8,
                }
            ])
        } else if sql.contains("any(txid)") {
            json!([{
                "txid": to_hex(&self.tx1),
                "height": 100u32,
                "tx_index": 1u32,
            }])
        } else if sql.contains("FROM bitcoin.address_history")
            && (sql.contains("SELECT txid, height, value_sat, kind")
                || sql.contains("SELECT hex(txid) AS txid, height, value_sat, kind"))
        {
            json!([
                {
                    "txid": to_hex(&self.tx1),
                    "height": 100u32,
                    "value_sat": 110_000i64,
                    "kind": 0u8,
                }
            ])
        } else if sql.contains("FROM bitcoin.address_history") {
            json!([
                {
                    "txid": to_hex(&self.tx1),
                    "height": 100u32,
                    "tx_index": 1u32,
                    "value_sat": 110_000i64,
                    "kind": 0u8,
                },
                {
                    "txid": to_hex(&self.tx2),
                    "height": 100u32,
                    "tx_index": 2u32,
                    "value_sat": -40_000i64,
                    "kind": 1u8,
                }
            ])
        } else if sql.contains("spends_by_spent_outpoint") {
            json!([{
                "spent_vout": 1u32,
                "spending_txid": to_hex(&self.tx2),
                "spending_input_index": 0u32,
                "height": 100u32,
                "block_hash": to_hex(&self.blk100),
                "block_time": 1_700_060_000u32,
            }])
        } else if sql.contains("FROM bitcoin.block_filters") {
            json!([{
                "height": 100u32,
                "block_hash": to_hex(&self.blk100),
                "filter_hash": to_hex(&self.fhash100),
                "filter_header": to_hex(&self.fhdr100),
                "filter_bytes": self.filter_bytes,
            }])
        } else if sql.contains("UNION ALL") && sql.contains("spent_script_type AS script_type") {
            json!([
                {
                    "script_type": 4u8,
                    "address_hash": to_hex(&self.addr_a),
                },
                {
                    "script_type": 6u8,
                    "address_hash": to_hex(&self.addr_b),
                }
            ])
        } else if sql.contains("b.blk_file_id AS blk_file_id") {
            json!([{
                "blk_file_id": 2u32,
                "blk_data_offset": 8192u64,
                "tx_offset": 81u32,
                "tx_len": 225u32,
            }])
        } else if sql.contains("SELECT blk_file_id, blk_data_offset, size") {
            json!([{
                "blk_file_id": 2u32,
                "blk_data_offset": 8192u64,
                "size": 1_450u32,
            }])
        } else if sql.contains("SELECT time FROM") {
            json!([
                { "time": 1_700_060_000u32 },
                { "time": 1_700_059_400u32 },
                { "time": 1_700_058_800u32 }
            ])
        } else if sql.contains("FROM bitcoin.blocks") {
            json!([{
                "height": 100u32,
                "hash": to_hex(&self.blk100),
                "prev_hash": to_hex(&self.blk99),
                "merkle_root": to_hex(&self.merkle100),
                "time": 1_700_060_000u32,
                "version": 0x2000_0000i32,
                "bits": 0x1d00_ffffu32,
                "nonce": 777_888u32,
                "tx_count": 3u32,
                "size": 1_450u32,
                "weight": 5_800u32,
            }])
        } else if sql.contains("SELECT height, value_sat, script_type, address_hash")
            || sql.contains("SELECT height, value_sat, script_type, hex(address_hash)")
        {
            json!([{
                "height": 95u32,
                "value_sat": 150_000u64,
                "script_type": 4u8,
                "address_hash": to_hex(&self.addr_a),
            }])
        } else if sql.contains("FROM bitcoin.outputs") {
            json!([
                {
                    "output_index": 0u32,
                    "value_sat": 110_000u64,
                    "script_type": 4u8,
                    "address_hash": to_hex(&self.addr_a),
                },
                {
                    "output_index": 1u32,
                    "value_sat": 38_500u64,
                    "script_type": 6u8,
                    "address_hash": to_hex(&self.addr_b),
                }
            ])
        } else if sql.contains("FROM bitcoin.inputs") {
            json!([{
                "input_index": 0u32,
                "prev_txid": to_hex(&self.tx2),
                "prev_vout": 1u32,
                "sequence": 0xFFFF_FFFEu32,
                "is_coinbase": 0u8,
                "spent_value_sat": 150_000u64,
                "spent_script_type": 4u8,
                "spent_address_hash": to_hex(&self.addr_a),
            }])
        } else if sql.contains("FROM bitcoin.address_prefix") {
            json!([{
                "address": "bc1qdifferentialtestaddress",
                "script_type": 4u8,
            }])
        } else if (sql.contains("SELECT txid FROM bitcoin.transactions")
            || sql.contains("SELECT hex(txid) AS txid FROM bitcoin.transactions"))
            && !sql.contains("version")
        {
            json!([
                { "txid": to_hex(&self.tx1) },
                { "txid": to_hex(&self.tx2) }
            ])
        } else if sql.contains("transactions") {
            json!([{
                "txid": to_hex(&self.tx1),
                "height": 100u32,
                "tx_index": 1u32,
                "version": 2i32,
                "locktime": 99u32,
                "size": 225u32,
                "weight": 900u32,
                "fee": 1_500u64,
                "output_count": 2u32,
            }])
        } else {
            json!([])
        };
        let rows = data.as_array().map(|a| a.len()).unwrap_or(0);
        Ok(json!({ "data": data, "rows": rows }).to_string())
    }

    fn query_row_binary(&self, sql: &str) -> Result<Vec<u8>, StoreError> {
        let mut w = RbWriter::new();
        if sql.contains("max(height)") {
            w.write_u32(100);
        } else if sql.contains("FROM bitcoin.scripthashes") && sql.contains("IN (") {
            w.write_hash32(&self.sh_a)
                .write_u8(4)
                .write_hash32(&self.addr_a);
            w.write_hash32(&self.sh_b)
                .write_u8(6)
                .write_hash32(&self.addr_b);
        } else if sql.contains("FROM bitcoin.scripthashes") {
            w.write_u8(4).write_hash32(&self.addr_a);
        } else if sql.contains("funded_count") && sql.contains("GROUP BY") {
            w.write_hash32(&self.addr_a)
                .write_u64(3)
                .write_u64(150_000)
                .write_u64(1)
                .write_u64(40_000)
                .write_u64(4);
            w.write_hash32(&self.addr_b)
                .write_u64(1)
                .write_u64(90_000)
                .write_u64(0)
                .write_u64(0)
                .write_u64(1);
        } else if sql.contains("funded_count") {
            w.write_u64(3)
                .write_u64(150_000)
                .write_u64(1)
                .write_u64(40_000)
                .write_u64(4);
        } else if sql.contains("uniqExact(") {
            w.write_u64(2);
        } else if sql.contains("utxos_by_address") && sql.contains("IN (") {
            w.write_hash32(&self.addr_a)
                .write_hash32(&self.tx1)
                .write_u32(0)
                .write_u64(110_000)
                .write_u32(100)
                .write_u32(1)
                .write_hash32(&self.blk100)
                .write_u32(1_700_060_000);
        } else if sql.contains("utxos_by_address") {
            w.write_hash32(&self.tx1)
                .write_u32(0)
                .write_u64(110_000)
                .write_u32(100)
                .write_u32(1)
                .write_hash32(&self.blk100)
                .write_u32(1_700_060_000);
        } else if sql.contains("FROM bitcoin.address_history") && sql.contains("IN (") {
            w.write_hash32(&self.addr_a)
                .write_hash32(&self.tx1)
                .write_u32(100)
                .write_u32(1)
                .write_i64(110_000)
                .write_u8(0);
            w.write_hash32(&self.addr_b)
                .write_hash32(&self.tx2)
                .write_u32(100)
                .write_u32(2)
                .write_i64(-25_000)
                .write_u8(1);
        } else if sql.contains("any(txid)") {
            w.write_hash32(&self.tx1).write_u32(100).write_u32(1);
        } else if sql.contains("FROM bitcoin.address_history")
            && sql.contains("SELECT txid, height, value_sat, kind")
        {
            w.write_hash32(&self.tx1)
                .write_u32(100)
                .write_i64(110_000)
                .write_u8(0);
        } else if sql.contains("FROM bitcoin.address_history") {
            w.write_hash32(&self.tx1)
                .write_u32(100)
                .write_u32(1)
                .write_i64(110_000)
                .write_u8(0);
            w.write_hash32(&self.tx2)
                .write_u32(100)
                .write_u32(2)
                .write_i64(-40_000)
                .write_u8(1);
        } else if sql.contains("spends_by_spent_outpoint") {
            w.write_u32(1)
                .write_hash32(&self.tx2)
                .write_u32(0)
                .write_u32(100)
                .write_hash32(&self.blk100)
                .write_u32(1_700_060_000);
        } else if sql.contains("FROM bitcoin.block_filters") {
            w.write_u32(100)
                .write_hash32(&self.blk100)
                .write_hash32(&self.fhash100)
                .write_hash32(&self.fhdr100)
                .write_leb128(self.filter_bytes.len());
            let mut v = w.into_vec();
            v.extend_from_slice(&self.filter_bytes);
            return Ok(v);
        } else if sql.contains("UNION ALL") && sql.contains("spent_script_type AS script_type") {
            w.write_u8(4).write_hash32(&self.addr_a);
            w.write_u8(6).write_hash32(&self.addr_b);
        } else if sql.contains("b.blk_file_id AS blk_file_id") {
            w.write_u32(2).write_u64(8192).write_u32(81).write_u32(225);
        } else if sql.contains("SELECT blk_file_id, blk_data_offset, size") {
            w.write_u32(2).write_u64(8192).write_u32(1_450);
        } else if sql.contains("SELECT time FROM") {
            w.write_u32(1_700_060_000)
                .write_u32(1_700_059_400)
                .write_u32(1_700_058_800);
        } else if sql.contains("FROM bitcoin.blocks") {
            w.write_u32(100)
                .write_hash32(&self.blk100)
                .write_hash32(&self.blk99)
                .write_hash32(&self.merkle100)
                .write_u32(1_700_060_000)
                .write_i32(0x2000_0000)
                .write_u32(0x1d00_ffff)
                .write_u32(777_888)
                .write_u32(3)
                .write_u32(1_450)
                .write_u32(5_800);
        } else if sql.contains("SELECT height, value_sat, script_type, address_hash") {
            w.write_u32(95)
                .write_u64(150_000)
                .write_u8(4)
                .write_hash32(&self.addr_a);
        } else if sql.contains("FROM bitcoin.outputs") {
            w.write_u32(0)
                .write_u64(110_000)
                .write_u8(4)
                .write_hash32(&self.addr_a);
            w.write_u32(1)
                .write_u64(38_500)
                .write_u8(6)
                .write_hash32(&self.addr_b);
        } else if sql.contains("FROM bitcoin.inputs") {
            w.write_u32(0)
                .write_hash32(&self.tx2)
                .write_u32(1)
                .write_u32(0xFFFF_FFFE)
                .write_u8(0)
                .write_u64(150_000)
                .write_u8(4)
                .write_hash32(&self.addr_a);
        } else if sql.contains("FROM bitcoin.address_prefix") {
            w.write_str("bc1qdifferentialtestaddress").write_u8(4);
        } else if sql.contains("SELECT txid")
            && sql.contains("FROM bitcoin.transactions")
            && !sql.contains("version")
        {
            w.write_hash32(&self.tx1).write_hash32(&self.tx2);
        } else if sql.contains("transactions") {
            w.write_hash32(&self.tx1)
                .write_u32(100)
                .write_u32(1)
                .write_i32(2)
                .write_u32(99)
                .write_u32(225)
                .write_u32(900)
                .write_u64(1_500)
                .write_u32(2);
        }
        Ok(w.into_vec())
    }
}

#[test]
fn differential_rowbinary_and_json_store_decoders_produce_identical_rows() {
    let fixture = DualProtocolChMock::sample();
    let json_store = Store::new(Box::new(DualProtocolChMock::sample()), "bitcoin")
        .with_row_binary(false);
    let rb_store = Store::new(Box::new(DualProtocolChMock::sample()), "bitcoin")
        .with_row_binary(true);

    assert!(!json_store.is_row_binary());
    assert!(rb_store.is_row_binary());

    // 1. Chain tip & blocks & mediantime
    assert_eq!(json_store.tip_height().unwrap(), rb_store.tip_height().unwrap());
    assert_eq!(
        json_store.block_by_height(100).unwrap(),
        rb_store.block_by_height(100).unwrap()
    );
    assert_eq!(
        json_store.block_by_hash(&fixture.blk100).unwrap(),
        rb_store.block_by_hash(&fixture.blk100).unwrap()
    );
    assert_eq!(
        json_store.blocks_from_height(100, 10).unwrap(),
        rb_store.blocks_from_height(100, 10).unwrap()
    );
    assert_eq!(
        json_store.block_mediantime(100, 0).unwrap(),
        rb_store.block_mediantime(100, 0).unwrap()
    );

    // 2. Transactions, inputs, outputs, outspends, raw disk positions, prevout lookup
    assert_eq!(
        json_store.tx(&fixture.tx1).unwrap(),
        rb_store.tx(&fixture.tx1).unwrap()
    );
    assert_eq!(
        json_store.tx_at(100, 1).unwrap(),
        rb_store.tx_at(100, 1).unwrap()
    );
    assert_eq!(
        json_store.tx_outputs(&fixture.tx1).unwrap(),
        rb_store.tx_outputs(&fixture.tx1).unwrap()
    );
    assert_eq!(
        json_store.tx_outputs_at(100, 1).unwrap(),
        rb_store.tx_outputs_at(100, 1).unwrap()
    );
    assert_eq!(
        json_store.tx_inputs(&fixture.tx1).unwrap(),
        rb_store.tx_inputs(&fixture.tx1).unwrap()
    );
    assert_eq!(
        json_store.tx_inputs_at(100, 1).unwrap(),
        rb_store.tx_inputs_at(100, 1).unwrap()
    );
    assert_eq!(
        json_store.tx_outspends(&fixture.tx1).unwrap(),
        rb_store.tx_outspends(&fixture.tx1).unwrap()
    );
    assert_eq!(
        json_store.tx_summaries(&fixture.tx1).unwrap(),
        rb_store.tx_summaries(&fixture.tx1).unwrap()
    );
    assert_eq!(
        json_store.block_txids(100).unwrap(),
        rb_store.block_txids(100).unwrap()
    );
    assert_eq!(
        json_store.txid_at(100, 1).unwrap(),
        rb_store.txid_at(100, 1).unwrap()
    );
    assert_eq!(
        json_store.tx_raw_pos(&fixture.tx1).unwrap(),
        rb_store.tx_raw_pos(&fixture.tx1).unwrap()
    );
    assert_eq!(
        json_store.block_raw_pos(&fixture.blk100).unwrap(),
        rb_store.block_raw_pos(&fixture.blk100).unwrap()
    );
    assert_eq!(
        json_store.get_prevout(&fixture.tx1, 0).unwrap(),
        rb_store.get_prevout(&fixture.tx1, 0).unwrap()
    );

    // 3. Single & multi-key batched address / scripthash queries (including 64-bit `addr_key` routing!)
    assert_eq!(
        json_store.resolve_scripthash(&fixture.sh_a).unwrap(),
        rb_store.resolve_scripthash(&fixture.sh_a).unwrap()
    );
    assert_eq!(
        json_store
            .resolve_scripthashes_batch(&[fixture.sh_a, fixture.sh_b])
            .unwrap(),
        rb_store
            .resolve_scripthashes_batch(&[fixture.sh_a, fixture.sh_b])
            .unwrap()
    );
    assert_eq!(
        json_store.address_stats(&fixture.addr_a).unwrap(),
        rb_store.address_stats(&fixture.addr_a).unwrap()
    );
    assert_eq!(
        json_store
            .address_stats_batch(&[fixture.addr_a, fixture.addr_b])
            .unwrap(),
        rb_store
            .address_stats_batch(&[fixture.addr_a, fixture.addr_b])
            .unwrap()
    );
    assert_eq!(
        json_store.address_tx_count(&fixture.addr_a).unwrap(),
        rb_store.address_tx_count(&fixture.addr_a).unwrap()
    );
    assert_eq!(
        json_store.address_utxos(&fixture.addr_a, 50).unwrap(),
        rb_store.address_utxos(&fixture.addr_a, 50).unwrap()
    );
    assert_eq!(
        json_store
            .address_utxos_batch(&[fixture.addr_a, fixture.addr_b], 50)
            .unwrap(),
        rb_store
            .address_utxos_batch(&[fixture.addr_a, fixture.addr_b], 50)
            .unwrap()
    );
    assert_eq!(
        json_store.address_history(&fixture.addr_a, 50).unwrap(),
        rb_store.address_history(&fixture.addr_a, 50).unwrap()
    );
    assert_eq!(
        json_store
            .address_history_batch(&[fixture.addr_a, fixture.addr_b], 50)
            .unwrap(),
        rb_store
            .address_history_batch(&[fixture.addr_a, fixture.addr_b], 50)
            .unwrap()
    );
    assert_eq!(
        json_store
            .address_tx_positions(&fixture.addr_a, None, 25)
            .unwrap(),
        rb_store
            .address_tx_positions(&fixture.addr_a, None, 25)
            .unwrap()
    );
    assert_eq!(
        json_store.address_prefix("bc1qdiff", 10).unwrap(),
        rb_store.address_prefix("bc1qdiff", 10).unwrap()
    );

    // 4. BIP-158 Compact Block Filters & Block Scripts (Project 15)
    assert_eq!(
        json_store.block_filter_by_height(100).unwrap(),
        rb_store.block_filter_by_height(100).unwrap()
    );
    assert_eq!(
        json_store.block_filter_scripts(100).unwrap(),
        rb_store.block_filter_scripts(100).unwrap()
    );
}
