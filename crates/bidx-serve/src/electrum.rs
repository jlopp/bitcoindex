//! Electrum JSON-RPC method handling aligned with `spesmilo/electrumx` and `electrs`.
//!
//! Implements the subset of the Electrum protocol that Fulcrum/electrs/electrumx
//! clients (and wallets built on them) use for confirmed-chain queries. Mempool
//! methods return empty results, because this index serves confirmed history
//! only — that is honest and keeps `get_mempool`/fee methods well-defined.
//!
//! Scripthashes arrive in Electrum *display* order (reversed sha256) and are
//! resolved through the `scripthash_map` table. Valid 64-hex scripthashes that
//! have never appeared on chain resolve cleanly to zero balance, empty history /
//! UTXO lists, and `null` subscription status, matching `electrumx` and `electrs`.

use crate::config::Config;
use crate::store::{self, Store, StoreError};
use rustc_hash::FxHashSet;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Maximum history / unspent rows fetched per Electrum call.
const ELECTRUM_ROW_CAP: u32 = 10_000;

/// A JSON-RPC error (code + message).
#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
}

impl RpcError {
    pub fn method_not_found(m: &str) -> Self {
        RpcError {
            code: -32601,
            message: format!("method not found: {m}"),
        }
    }
    pub fn invalid_params(m: &str) -> Self {
        RpcError {
            code: -32602,
            message: format!("invalid params: {m}"),
        }
    }
    pub fn internal(m: &str) -> Self {
        RpcError {
            code: -32603,
            message: format!("internal error: {m}"),
        }
    }
}

impl From<StoreError> for RpcError {
    fn from(e: StoreError) -> Self {
        RpcError::internal(&e.to_string())
    }
}

/// The Electrum surface.
pub struct Electrum<'a> {
    pub store: &'a Store,
    pub cfg: &'a Config,
}

impl<'a> Electrum<'a> {
    pub fn new(store: &'a Store, cfg: &'a Config) -> Self {
        Electrum { store, cfg }
    }

    /// Dispatch a JSON-RPC call. `params` is the JSON-RPC params value (array
    /// or object); positional params are read by index.
    pub fn handle(&self, method: &str, params: &Value) -> Result<Value, RpcError> {
        match method {
            "server.version" => Ok(json!(["bidx", "1.4"])),
            "server.banner" => Ok(json!("bitcoindex serving layer")),
            "server.ping" => Ok(Value::Null),
            "blockchain.headers.subscribe" => self.headers_subscribe(),
            "blockchain.block.header" => self.block_header(params),
            "blockchain.block.headers" => self.block_headers(params),
            "blockchain.scripthash.get_balance" => self.get_balance(params),
            "blockchain.scripthash.get_history" => self.get_history(params),
            "blockchain.scripthash.get_mempool" => self.get_mempool(params),
            "blockchain.scripthash.listunspent" => self.list_unspent(params),
            "blockchain.scripthash.subscribe" => self.subscribe(params),
            "blockchain.estimatefee" => Ok(json!(-1)),
            "blockchain.relayfee" => Ok(json!(0.00001)),
            "mempool.get_fee_histogram" => Ok(json!([])),
            other => Err(RpcError::method_not_found(other)),
        }
    }

    /// Validate an Electrum scripthash param (display order, 64 hex chars) and
    /// resolve it via `scripthash_map`. Returns `Ok(None)` when the scripthash
    /// is valid 32-byte hex that has never appeared on chain.
    fn resolve(&self, params: &Value) -> Result<Option<(u8, [u8; 32])>, RpcError> {
        let sh = params
            .get(0)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("missing scripthash"))?;
        let lower = sh.to_ascii_lowercase();
        let raw = store::parse_hex32(&lower).map_err(|_| RpcError::invalid_params("bad scripthash"))?;
        let mut bytes = raw;
        bytes.reverse();
        Ok(self.store.resolve_scripthash(&bytes)?)
    }

    fn headers_subscribe(&self) -> Result<Value, RpcError> {
        let h = self
            .store
            .tip_height()?
            .ok_or_else(|| RpcError::internal("no blocks indexed"))?;
        let block = self
            .store
            .block_by_height(h)?
            .ok_or_else(|| RpcError::internal("tip block missing"))?;
        Ok(json!({ "height": h, "hex": block.header_hex()? }))
    }

    fn block_header(&self, params: &Value) -> Result<Value, RpcError> {
        let height = params
            .get(0)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| RpcError::invalid_params("missing height"))? as u32;
        let block = self
            .store
            .block_by_height(height)?
            .ok_or_else(|| RpcError::invalid_params("height out of range"))?;
        Ok(json!(block.header_hex()?))
    }

    fn block_headers(&self, params: &Value) -> Result<Value, RpcError> {
        let start = params.get(0).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let count = params.get(1).and_then(|v| v.as_u64()).unwrap_or(1) as u32;
        let count = count.min(2016); // Electrum protocol cap
        let mut hex = String::with_capacity(count as usize * 160);
        let mut got = 0u32;
        for h in start..start.saturating_add(count) {
            let Some(b) = self.store.block_by_height(h)? else {
                break;
            };
            hex.push_str(&b.header_hex()?);
            got += 1;
        }
        Ok(json!({ "count": got, "max": 2016, "hex": hex }))
    }

    fn get_balance(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!({ "confirmed": 0, "unconfirmed": 0 }));
        };
        let confirmed = match self.store.address_stats(&hash)? {
            Some(s) => s.funded_sum.saturating_sub(s.spent_sum),
            None => 0,
        };
        Ok(json!({ "confirmed": confirmed, "unconfirmed": 0 }))
    }

    fn get_history(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!([]));
        };
        let rows = self.store.address_history(&hash, ELECTRUM_ROW_CAP)?;
        let out: Vec<Value> = dedup_history(&rows)
            .into_iter()
            .map(|(disp, height)| json!({ "tx_hash": disp, "height": height }))
            .collect();
        Ok(json!(out))
    }

    fn get_mempool(&self, params: &Value) -> Result<Value, RpcError> {
        // Validate scripthash parameter like electrumx / electrs, then return empty mempool.
        let _ = self.resolve(params)?;
        Ok(json!([]))
    }

    fn list_unspent(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!([]));
        };
        let rows = self.store.address_utxos(&hash, ELECTRUM_ROW_CAP)?;
        let out: Vec<Value> = rows
            .iter()
            .map(|u| {
                json!({
                    "tx_hash": store::reverse_hex(&u.txid).unwrap_or_else(|_| u.txid.clone()),
                    "tx_pos": u.output_index,
                    "height": u.height,
                    "value": u.value_sat,
                })
            })
            .collect();
        Ok(json!(out))
    }

    /// `blockchain.scripthash.subscribe` returns the current status hash (or
    /// `null` when the scripthash has no history). Without a mempool the status
    /// is a pure function of deduplicated confirmed history, computed the
    /// Electrum way: `sha256(concat("{tx_hash}:{height}:" for each unique tx,
    /// in ascending (height, tx_index) order))`.
    fn subscribe(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(Value::Null);
        };
        let rows = self.store.address_history(&hash, ELECTRUM_ROW_CAP)?;
        Ok(match scripthash_status(&rows) {
            Some(s) => json!(s),
            None => Value::Null,
        })
    }
}

/// Deduplicate history rows by `txid`, preserving ascending `(height, tx_index)`
/// confirmation order as returned by `Store::address_history`.
fn dedup_history(rows: &[store::HistoryRow]) -> Vec<(String, u32)> {
    let mut seen = FxHashSet::default();
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let disp = store::reverse_hex(&r.txid).unwrap_or_else(|_| r.txid.clone());
        if seen.insert(disp.clone()) {
            out.push((disp, r.height));
        }
    }
    out
}

/// Compute the Electrum status hash over history rows (already `(height, tx_index)`-ordered
/// by the query), deduplicating repeated `txid`s (e.g. self-spends or multi-output
/// transactions to the same address). Returns `None` for empty history.
fn scripthash_status(rows: &[store::HistoryRow]) -> Option<String> {
    let deduped = dedup_history(rows);
    if deduped.is_empty() {
        return None;
    }
    let mut hasher = Sha256::new();
    let mut line = String::with_capacity(80);
    for (disp, height) in deduped {
        line.clear();
        use std::fmt::Write as _;
        let _ = write!(&mut line, "{disp}:{height}:");
        hasher.update(line.as_bytes());
    }
    Some(store::to_hex(&hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{hex64, store, wire};

    fn cfg() -> &'static Config {
        Box::leak(Box::new(Config::default()))
    }

    fn scripthash_setup() -> (Store, std::sync::Arc<crate::testutil::RouteMock>) {
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        store(
            &[("FROM bitcoin.scripthash_map", &map)],
            r#"{"data":[],"rows":0}"#,
        )
    }

    #[test]
    fn server_methods() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        assert_eq!(
            e.handle("server.version", &json!([])).unwrap(),
            json!(["bidx", "1.4"])
        );
        assert_eq!(
            e.handle("server.banner", &json!([])).unwrap(),
            json!("bitcoindex serving layer")
        );
        assert_eq!(e.handle("server.ping", &json!([])).unwrap(), Value::Null);
        assert_eq!(
            e.handle("blockchain.estimatefee", &json!([2])).unwrap(),
            json!(-1)
        );
        assert_eq!(
            e.handle("blockchain.relayfee", &json!([])).unwrap(),
            json!(0.00001)
        );
        assert_eq!(
            e.handle("mempool.get_fee_histogram", &json!([])).unwrap(),
            json!([])
        );
        assert!(e.handle("bogus.method", &json!([])).is_err());
    }

    #[test]
    fn headers_subscribe_and_block_header() {
        let disp = hex64(0xaa);
        let block = format!(
            r#"{{"data":[{{"height":800000,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0)),
            wire(&hex64(0))
        );
        let (s, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":800000}],"rows":1}"#),
                ("WHERE height = 999999", r#"{"data":[],"rows":0}"#),
                ("FROM bitcoin.blocks", &block),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());

        let r = e
            .handle("blockchain.headers.subscribe", &json!([]))
            .unwrap();
        assert_eq!(r["height"], 800000);
        assert_eq!(r["hex"].as_str().unwrap().len(), 160);

        let r = e
            .handle("blockchain.block.header", &json!([800000]))
            .unwrap();
        assert_eq!(r.as_str().unwrap().len(), 160);

        // Missing height param & out-of-range height.
        assert!(e.handle("blockchain.block.header", &json!([])).is_err());
        assert!(e
            .handle("blockchain.block.header", &json!([999999]))
            .is_err());

        // Empty DB / missing tip block → internal error.
        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        assert!(Electrum::new(&s_empty, cfg())
            .handle("blockchain.headers.subscribe", &json!([]))
            .is_err());
        let (s_missing_tip, _) = store(
            &[("max(height)", r#"{"data":[{"height":1}],"rows":1}"#)],
            r#"{"data":[],"rows":0}"#,
        );
        assert!(Electrum::new(&s_missing_tip, cfg())
            .handle("blockchain.headers.subscribe", &json!([]))
            .is_err());
    }

    #[test]
    fn block_headers_range_and_cap() {
        let mk = |h: u32| {
            format!(
                r#"{{"data":[{{"height":{},"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
                h,
                wire(&hex64(0xaa)),
                wire(&hex64(0)),
                wire(&hex64(0))
            )
        };
        let (s, _) = store(
            &[
                ("WHERE height = 10", &mk(10)),
                ("WHERE height = 11", &mk(11)),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.block.headers", &json!([10, 5]))
            .unwrap();
        assert_eq!(r["count"], 2, "stops at the first missing height");
        assert_eq!(r["hex"].as_str().unwrap().len(), 320);
        assert_eq!(r["max"], 2016);
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        let r = e.handle("blockchain.block.headers", &json!([])).unwrap();
        assert_eq!(r["count"], 0);
    }

    #[test]
    fn get_balance_and_history_and_unspent() {
        let stats = r#"{"data":[{"funded_count":2,"funded_sum":10000,"spent_count":1,"spent_sum":4000,"history_count":3}],"rows":1}"#;
        let hist = format!(
            r#"{{"data":[{{"txid":"{}","height":50,"tx_index":0,"value_sat":6000,"kind":0}},{{"txid":"{}","height":50,"tx_index":0,"value_sat":-1000,"kind":1}},{{"txid":"{}","height":60,"tx_index":1,"value_sat":-1000,"kind":1}}],"rows":3}}"#,
            wire(&hex64(0xaa)),
            wire(&hex64(0xaa)),
            wire(&hex64(0xbb))
        );
        let utxos = format!(
            r#"{{"data":[{{"txid":"{}","output_index":2,"value_sat":"6000","height":50,"tx_index":0,"block_hash":"","block_time":0}}],"rows":1}}"#,
            wire(&hex64(0xaa))
        );
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        let (s, _) = store(
            &[
                ("FROM bitcoin.scripthash_map", &map),
                ("FROM bitcoin.address_stats", stats),
                ("FROM bitcoin.address_history", &hist),
                ("utxos_by_address", &utxos),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        let sh = hex64(0x55);

        let r = e
            .handle("blockchain.scripthash.get_balance", &json!([sh]))
            .unwrap();
        assert_eq!(r["confirmed"], 6000);
        assert_eq!(r["unconfirmed"], 0);

        let r = e
            .handle("blockchain.scripthash.get_history", &json!([sh]))
            .unwrap();
        let arr = r.as_array().unwrap();
        assert_eq!(arr.len(), 2, "duplicate txid in self-spend must be deduplicated");
        assert_eq!(arr[0]["tx_hash"], hex64(0xaa));
        assert_eq!(arr[0]["height"], 50);
        assert_eq!(arr[1]["tx_hash"], hex64(0xbb));
        assert_eq!(arr[1]["height"], 60);

        let r = e
            .handle("blockchain.scripthash.listunspent", &json!([sh]))
            .unwrap();
        assert_eq!(r[0]["tx_hash"], hex64(0xaa));
        assert_eq!(r[0]["tx_pos"], 2);
        assert_eq!(r[0]["value"], 6000);

        let r = e
            .handle("blockchain.scripthash.get_mempool", &json!([sh]))
            .unwrap();
        assert_eq!(r, json!([]));
    }

    #[test]
    fn get_balance_returns_zero_for_address_with_no_stats() {
        let (s, _) = scripthash_setup();
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.scripthash.get_balance", &json!([hex64(0x55)]))
            .unwrap();
        assert_eq!(r["confirmed"], 0);
        assert_eq!(r["unconfirmed"], 0);
    }

    #[test]
    fn unused_scripthash_returns_zero_empty_and_null_not_error() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        let unused = hex64(0x99);
        assert_eq!(
            e.handle("blockchain.scripthash.get_balance", &json!([unused]))
                .unwrap(),
            json!({ "confirmed": 0, "unconfirmed": 0 })
        );
        assert_eq!(
            e.handle("blockchain.scripthash.get_history", &json!([unused]))
                .unwrap(),
            json!([])
        );
        assert_eq!(
            e.handle("blockchain.scripthash.listunspent", &json!([unused]))
                .unwrap(),
            json!([])
        );
        assert_eq!(
            e.handle("blockchain.scripthash.get_mempool", &json!([unused]))
                .unwrap(),
            json!([])
        );
        assert_eq!(
            e.handle("blockchain.scripthash.subscribe", &json!([unused]))
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn subscribe_returns_deduped_status_hash_and_null_when_empty() {
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        // Self-spend: two rows with the same txid in the same block!
        let hist = format!(
            r#"{{"data":[{{"txid":"{}","height":50,"tx_index":0,"value_sat":6000,"kind":0}},{{"txid":"{}","height":50,"tx_index":0,"value_sat":-6000,"kind":1}}],"rows":2}}"#,
            wire(&hex64(0xaa)),
            wire(&hex64(0xaa))
        );
        let (s, _) = store(
            &[
                ("FROM bitcoin.scripthash_map", &map),
                ("FROM bitcoin.address_history", &hist),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.scripthash.subscribe", &json!([hex64(0x55)]))
            .unwrap();
        let mut expected_hasher = Sha256::new();
        expected_hasher.update(format!("{}:50:", hex64(0xaa)).as_bytes());
        let expected = store::to_hex(&expected_hasher.finalize());
        assert_eq!(r, json!(expected));

        // Empty history → null.
        let (s, _) = scripthash_setup();
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.scripthash.subscribe", &json!([hex64(0x55)]))
            .unwrap();
        assert_eq!(r, Value::Null);
    }

    #[test]
    fn status_hash_matches_electrum_algorithm_and_tolerates_raw_txid() {
        let rows = vec![store::HistoryRow {
            txid: store::to_hex(&hex_decode(&wire(&hex64(0xaa)))),
            height: 50,
            tx_index: 0,
            value_sat: 1,
            kind: 0,
        }];
        let status = scripthash_status(&rows).unwrap();
        let mut h = Sha256::new();
        h.update(format!("{}:50:", hex64(0xaa)).as_bytes());
        let expect = store::to_hex(&h.finalize());
        assert_eq!(status, expect);
        assert_eq!(scripthash_status(&[]), None);

        // Fallback branch when stored txid is non-hex.
        let raw_rows = vec![store::HistoryRow {
            txid: "zz".into(),
            height: 1,
            tx_index: 0,
            value_sat: 1,
            kind: 0,
        }];
        assert!(scripthash_status(&raw_rows).is_some());
    }

    #[test]
    fn invalid_scripthash_params_and_store_errors() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        // Missing param.
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!([]))
            .is_err());
        // Non-hex param.
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!(["zz"]))
            .is_err());
        // Wrong length hex (not 32 bytes).
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!(["abcd"]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.get_mempool", &json!(["abcd"]))
            .is_err());

        // Store errors propagate as -32603 internal error.
        struct Failing;
        impl crate::store::Transport for Failing {
            fn query(&self, _: &str) -> Result<String, StoreError> {
                Err(StoreError::Transport("down".into()))
            }
        }
        let s_fail = Store::new(Box::new(Failing), "bitcoin");
        let e_fail = Electrum::new(&s_fail, cfg());
        let sh = hex64(0x55);
        assert_eq!(
            e_fail
                .handle("blockchain.headers.subscribe", &json!([]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.block.header", &json!([0]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.block.headers", &json!([0, 1]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.get_balance", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.get_history", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.listunspent", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.subscribe", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
    }

    #[test]
    fn malformed_stored_header_and_utxo_txid_fallback() {
        let bad_block = r#"{"data":[{"height":0,"hash":"zz","prev_hash":"zz","merkle_root":"zz","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}],"rows":1}"#;
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        let bad_utxos = r#"{"data":[{"txid":"zz","output_index":0,"value_sat":"10","height":1,"tx_index":0,"block_hash":"","block_time":0}],"rows":1}"#;
        let (s, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":0}],"rows":1}"#),
                ("FROM bitcoin.blocks", bad_block),
                ("FROM bitcoin.scripthash_map", &map),
                ("utxos_by_address", bad_utxos),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        assert!(e.handle("blockchain.headers.subscribe", &json!([])).is_err());
        assert!(e.handle("blockchain.block.header", &json!([0])).is_err());
        assert!(e.handle("blockchain.block.headers", &json!([0, 1])).is_err());
        let r = e
            .handle("blockchain.scripthash.listunspent", &json!([hex64(0x55)]))
            .unwrap();
        assert_eq!(r[0]["tx_hash"], "zz");
    }

    #[test]
    fn secondary_query_errors_on_resolved_scripthash() {
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        struct FailAfterResolve {
            map: String,
        }
        impl crate::store::Transport for FailAfterResolve {
            fn query(&self, sql: &str) -> Result<String, StoreError> {
                if sql.contains("scripthash_map") {
                    Ok(self.map.clone())
                } else {
                    Err(StoreError::Transport("secondary down".into()))
                }
            }
        }
        let s = Store::new(Box::new(FailAfterResolve { map }), "bitcoin");
        let e = Electrum::new(&s, cfg());
        let sh = hex64(0x55);
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!([sh]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.get_history", &json!([sh]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.listunspent", &json!([sh]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.subscribe", &json!([sh]))
            .is_err());
    }

    #[test]
    fn error_codes_and_messages() {
        assert_eq!(RpcError::method_not_found("x").code, -32601);
        assert_eq!(RpcError::invalid_params("x").code, -32602);
        assert_eq!(RpcError::internal("x").code, -32603);
        let e: RpcError = StoreError::Transport("boom".into()).into();
        assert_eq!(e.code, -32603);
        assert!(e.message.contains("boom"));
    }

    fn hex_decode(s: &str) -> Vec<u8> {
        store::hex_to_bytes(s).unwrap()
    }
}
