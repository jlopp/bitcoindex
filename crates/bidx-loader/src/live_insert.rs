//! Direct ClickHouse inserts for live mode.
//!
//! Bulk ingest goes through Parquet and the `file()` table function (see
//! [`crate::ChLoader`]), which is the right shape for millions of rows but
//! leaves a gap at the tip: the newest block is only queryable after a part
//! file is closed and loaded. `LiveChWriter` closes that gap by streaming each
//! applied block straight into ClickHouse over the client's stdin in
//! [`RowBinary`](crate::rowbinary) format — no Parquet round-trip, so the tip
//! is queryable immediately when a block's `flush()` finishes.
//!
//! In bulk `--direct-clickhouse` mode (`open_bulk`), one long-lived
//! `clickhouse-client` process is kept open per table (`INSERT INTO ... FORMAT
//! RowBinary` reads rows from stdin until EOF) so multi-MiB chunks stream
//! without process-spawn overhead. In per-block live mode (`open`), each
//! `flush()` executes and commits per-table `INSERT` statements (closing stdin
//! and waiting for `clickhouse-client` exit) in dependency order (`transactions`
//! -> `outputs` -> `inputs` -> `witnesses` -> `address_prefix` -> `blocks`), so
//! rows are immediately committed on the server, `INNER JOIN transactions`
//! materialized views always find the block's transactions, and `blocks`
//! becomes visible only after the block's transactions and derived indexes are
//! committed.

use crate::driver::{AsyncFlushTransport, NativeHttpDriver, SharedTransport};
use crate::rowbinary as rb;
use crate::{ChConfig, LoadError};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;

/// Default per-table `RowBinary` buffer threshold (`8 MiB`) before a bulk
/// `--direct-clickhouse` pipe flushes to ClickHouse.
pub const BULK_PIPE_FLUSH_BYTES: usize = 8 << 20;

enum PipeBackend {
    /// Pure-Rust pooled HTTP `RowBinary` sink (zero subprocesses).
    Transport {
        transport: SharedTransport,
        sql: String,
    },
    /// Legacy `clickhouse-client` stdin pipe when an explicit client binary is given.
    Cli {
        client: PathBuf,
        args: Vec<String>,
        commit_on_flush: bool,
        child: Option<Child>,
        stdin: Option<ChildStdin>,
    },
}

struct Pipe {
    backend: PipeBackend,
    table: &'static str,
    /// Rows buffered prior to flushing to ClickHouse.
    buf: Vec<u8>,
    bytes_flushed: u64,
    flushes: u64,
    flush_nanos: u64,
    /// Configured per-table buffer capacity, used to request recycled
    /// allocations from a pipelined transport.
    buf_capacity: usize,
}

impl Drop for Pipe {
    fn drop(&mut self) {
        if let PipeBackend::Cli {
            ref mut stdin,
            ref mut child,
            ..
        } = self.backend
        {
            let _ = stdin.take();
            if let Some(mut c) = child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
}

impl Pipe {
    fn new(
        client: &PathBuf,
        transport: Option<&SharedTransport>,
        cfg: &ChConfig,
        table: &'static str,
        cols: &str,
        buf_cap: usize,
        commit_on_flush: bool,
    ) -> Result<Self, LoadError> {
        let sql = format!(
            "INSERT INTO {db}.{table} ({cols}) FORMAT RowBinary",
            db = cfg.database,
        );
        if client.as_os_str().is_empty() {
            let tr = match transport {
                Some(t) => Arc::clone(t),
                None => Arc::new(NativeHttpDriver::new(cfg)?) as SharedTransport,
            };
            let buf = tr.take_insert_buffer(buf_cap);
            return Ok(Pipe {
                backend: PipeBackend::Transport { transport: tr, sql },
                table,
                buf,
                bytes_flushed: 0,
                flushes: 0,
                flush_nanos: 0,
                buf_capacity: buf_cap,
            });
        }

        let mut args = cfg.client_args();
        args.push(format!("--query={sql}"));
        let (child, stdin) = if commit_on_flush {
            (None, None)
        } else {
            let (c, s) = Self::spawn_process(client, &args, table)?;
            (Some(c), Some(s))
        };
        Ok(Pipe {
            backend: PipeBackend::Cli {
                client: client.clone(),
                args,
                commit_on_flush,
                child,
                stdin,
            },
            table,
            buf: Vec::with_capacity(buf_cap),
            bytes_flushed: 0,
            flushes: 0,
            flush_nanos: 0,
            buf_capacity: buf_cap,
        })
    }

    fn spawn_process(
        client: &PathBuf,
        args: &[String],
        table: &'static str,
    ) -> Result<(Child, ChildStdin), LoadError> {
        let mut child = Command::new(client)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        // coverage-exempt — unreachable: the child is spawned with
        // `Stdio::piped()` for stdin, so `take()` always yields `Some`.
        let Some(stdin) = child.stdin.take() else {
            return Err(LoadError::Client(format!(
                "could not open stdin for table {table}"
            )));
        };
        Ok((child, stdin))
    }

    fn reap_child(mut child: Child, table: &'static str) -> Result<(), LoadError> {
        let mut stderr_buf = Vec::new();
        if let Some(mut err_pipe) = child.stderr.take() {
            let _ = std::io::Read::read_to_end(&mut err_pipe, &mut stderr_buf);
        }
        let status = child.wait()?;
        if !status.success() {
            return Err(LoadError::Client(format!(
                "insert into {} failed: {}",
                table,
                String::from_utf8_lossy(&stderr_buf)
            )));
        }
        Ok(())
    }

    /// Flush buffered rows to ClickHouse. A no-op when nothing is buffered, so
    /// callers can flush every table unconditionally.
    fn flush(&mut self) -> Result<(), LoadError> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let n_bytes = self.buf.len() as u64;
        let t0 = std::time::Instant::now();
        let out = match &mut self.backend {
            PipeBackend::Transport { transport, sql } => {
                if transport.pipelined() {
                    // Hand the filled allocation to the background compressor
                    // and immediately reclaim a recycled buffer for the next
                    // batch — no 8 MiB memcpy on the parse hot path.
                    let payload = std::mem::take(&mut self.buf);
                    let capacity = self.buf_capacity;
                    let res = transport
                        .insert_bytes_owned(sql, payload)
                        .map_err(|e| LoadError::Client(format!("insert into {} failed: {e}", self.table)));
                    self.buf = transport.take_insert_buffer(capacity);
                    res
                } else {
                    let res = transport
                        .insert_bytes(sql, &self.buf)
                        .map_err(|e| LoadError::Client(format!("insert into {} failed: {e}", self.table)));
                    self.buf.clear();
                    res
                }
            }
            PipeBackend::Cli {
                client,
                args,
                commit_on_flush,
                stdin,
                ..
            } => {
                if *commit_on_flush {
                    let (child, mut pipe_in) = Self::spawn_process(client, args, self.table)?;
                    let write_res = pipe_in
                        .write_all(&self.buf)
                        .map_err(|e| LoadError::Client(format!("write to {} failed: {e}", self.table)));
                    drop(pipe_in);
                    self.buf.clear();
                    let reap_res = Self::reap_child(child, self.table);
                    write_res.and(reap_res)
                } else {
                    if let Some(pipe_in) = stdin.as_mut() {
                        pipe_in
                            .write_all(&self.buf)
                            .map_err(|e| LoadError::Client(format!("write to {} failed: {e}", self.table)))?;
                    }
                    self.buf.clear();
                    Ok(())
                }
            }
        };
        self.flush_nanos += t0.elapsed().as_nanos() as u64;
        if out.is_ok() {
            self.bytes_flushed += n_bytes;
            self.flushes += 1;
        }
        out
    }

    #[inline]
    fn flush_if_at_least(&mut self, min_bytes: usize) -> Result<(), LoadError> {
        if self.buf.len() >= min_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Flush, close stdin (EOF ends the insert), and reap any open child.
    fn finish(mut self) -> Result<(u64, u64, u64), LoadError> {
        self.flush()?;
        let t_reap = std::time::Instant::now();
        if let PipeBackend::Cli {
            ref mut stdin,
            ref mut child,
            ..
        } = self.backend
        {
            drop(stdin.take());
            if let Some(c) = child.take() {
                Self::reap_child(c, self.table)?;
            }
        }
        if let PipeBackend::Transport { transport, .. } = &self.backend {
            // Block until every enqueued background compression + HTTP insert
            // for this table is durable, and surface the first failure.
            transport
                .sync()
                .map_err(|e| LoadError::Client(format!("insert into {} failed: {e}", self.table)))?;
        }
        let total_ms = (self.flush_nanos + t_reap.elapsed().as_nanos() as u64) / 1_000_000;
        Ok((self.bytes_flushed, self.flushes, total_ms))
    }
}

/// Streams base-entity rows into ClickHouse for live or direct-bulk mode, one
/// open insert pipe per table. The `witnesses` pipe exists only when witness
/// capture is enabled; `address_prefix` exists in live mode (`open`) so newly
/// funded addresses become immediately discoverable via `/address-prefix`.
pub struct LiveChWriter {
    blocks: Pipe,
    txs: Pipe,
    inputs: Pipe,
    outputs: Pipe,
    witnesses: Option<Pipe>,
    address_prefix: Option<Pipe>,
    flush_threshold: usize,
}

impl LiveChWriter {
    /// Open one `RowBinary` insert pipe per base table (plus `address_prefix`)
    /// for per-block live mode. When `client` is empty, uses the built-in native
    /// Rust HTTP driver (`NativeHttpDriver`).
    pub fn open(cfg: &ChConfig, client: PathBuf, capture_witness: bool) -> Result<Self, LoadError> {
        Self::open_inner(cfg, client, None, capture_witness, true, 0)
    }

    /// Open `LiveChWriter` directly over a shared [`SharedTransport`] (no subprocesses).
    pub fn open_transport(
        cfg: &ChConfig,
        transport: SharedTransport,
        capture_witness: bool,
    ) -> Result<Self, LoadError> {
        Self::open_inner(cfg, PathBuf::new(), Some(transport), capture_witness, true, 0)
    }

    /// Open `RowBinary` insert pipes configured for high-throughput bulk ingest
    /// (`8 MiB` per-table buffers flushed lazily via [`Self::flush_if_needed`],
    /// skipping per-row `address_prefix` since bulk finalize runs a fused pass).
    pub fn open_bulk(
        cfg: &ChConfig,
        client: PathBuf,
        capture_witness: bool,
    ) -> Result<Self, LoadError> {
        Self::open_with_flush_threshold(cfg, client, capture_witness, BULK_PIPE_FLUSH_BYTES)
    }

    /// Open bulk `RowBinary` insert pipes sharing an existing [`SharedTransport`]
    /// (used by concurrent partition workers in `--use-rev-files --direct-clickhouse` mode).
    pub fn open_bulk_transport(
        cfg: &ChConfig,
        transport: SharedTransport,
        capture_witness: bool,
    ) -> Result<Self, LoadError> {
        Self::open_inner(
            cfg,
            PathBuf::new(),
            Some(transport),
            capture_witness,
            false,
            BULK_PIPE_FLUSH_BYTES,
        )
    }

    /// Open `RowBinary` insert pipes with an explicit per-table byte threshold
    /// for [`Self::flush_if_needed`].
    pub fn open_with_flush_threshold(
        cfg: &ChConfig,
        client: PathBuf,
        capture_witness: bool,
        flush_threshold: usize,
    ) -> Result<Self, LoadError> {
        Self::open_inner(cfg, client, None, capture_witness, false, flush_threshold)
    }

    /// Open bulk pipes over a shared transport with Zstd compression and HTTP
    /// flushes moved off the parse thread.
    ///
    /// The returned writer's `flush()` enqueues filled RowBinary buffers into
    /// [`AsyncFlushTransport`], and `finish()` drains them in order. This is
    /// the DirectRowBinary hot-path constructor used by the pipeline.
    pub fn open_bulk_pipelined(
        cfg: &ChConfig,
        transport: SharedTransport,
        capture_witness: bool,
    ) -> Result<Self, LoadError> {
        let async_transport: SharedTransport =
            Arc::new(AsyncFlushTransport::new(transport));
        Self::open_inner(
            cfg,
            PathBuf::new(),
            Some(async_transport),
            capture_witness,
            false,
            BULK_PIPE_FLUSH_BYTES,
        )
    }

    fn open_inner(
        cfg: &ChConfig,
        client: PathBuf,
        transport: Option<SharedTransport>,
        capture_witness: bool,
        include_address_prefix: bool,
        flush_threshold: usize,
    ) -> Result<Self, LoadError> {
        // Live mode (`include_address_prefix == true`) commits per block so
        // readers observe tip updates immediately; bulk mode streams continuously.
        let commit_on_flush = include_address_prefix;
        let cap = flush_threshold.min(BULK_PIPE_FLUSH_BYTES);
        let shared = if client.as_os_str().is_empty() {
            Some(match transport {
                Some(t) => t,
                None => Arc::new(NativeHttpDriver::new(cfg)?) as SharedTransport,
            })
        } else {
            None
        };
        let tr_ref = shared.as_ref();
        let witnesses = if capture_witness {
            Some(Pipe::new(
                &client,
                tr_ref,
                cfg,
                "witnesses",
                rb::WITNESSES_COLS,
                cap,
                commit_on_flush,
            )?)
        } else {
            None
        };
        let address_prefix = if include_address_prefix {
            Some(Pipe::new(
                &client,
                tr_ref,
                cfg,
                "address_prefix",
                rb::ADDRESS_PREFIX_COLS,
                cap.min(1 << 20),
                commit_on_flush,
            )?)
        } else {
            None
        };
        Ok(LiveChWriter {
            blocks: Pipe::new(
                &client,
                tr_ref,
                cfg,
                "blocks",
                rb::BLOCKS_COLS,
                cap.min(1 << 20),
                commit_on_flush,
            )?,
            txs: Pipe::new(&client, tr_ref, cfg, "transactions", rb::TXS_COLS, cap, commit_on_flush)?,
            inputs: Pipe::new(&client, tr_ref, cfg, "inputs", rb::INPUTS_COLS, cap, commit_on_flush)?,
            outputs: Pipe::new(&client, tr_ref, cfg, "outputs", rb::OUTPUTS_COLS, cap, commit_on_flush)?,
            witnesses,
            address_prefix,
            flush_threshold,
        })
    }

    pub fn write_block(&mut self, r: &bidx_core::BlockRow) {
        rb::block(r, &mut self.blocks.buf);
    }

    pub fn write_tx(&mut self, r: &bidx_core::TxRow) {
        rb::tx(r, &mut self.txs.buf);
    }

    pub fn write_input(&mut self, r: &bidx_core::InputRow) {
        rb::input(r, &mut self.inputs.buf);
    }

    pub fn write_output(&mut self, r: &bidx_core::OutputRow) {
        rb::output(r, &mut self.outputs.buf);
    }

    /// Buffer one rendered `address_prefix` row when the live `address_prefix`
    /// pipe is enabled (no-op in bulk mode).
    pub fn write_address_prefix(&mut self, address: &str, script_type: u8, address_hash: &[u8; 32]) {
        if let Some(ap) = self.address_prefix.as_mut() {
            rb::address_prefix(address, script_type, address_hash, &mut ap.buf);
        }
    }

    /// Buffer one witness payload row. A no-op unless the writer was opened
    /// with `capture_witness`, so callers can push unconditionally.
    pub fn write_witness(&mut self, r: &bidx_core::WitnessRow) {
        if let Some(w) = self.witnesses.as_mut() {
            rb::witness(r, &mut w.buf);
        }
    }

    /// Push every buffered row set to its table. Called once per applied block
    /// in live mode. Flushes `transactions` before `outputs` and `inputs` so
    /// materialized views that `INNER JOIN transactions` always match, and
    /// flushes `blocks` last so readers polling `blocks` tip only observe the
    /// new height once its transactions and derived indexes are committed.
    pub fn flush(&mut self) -> Result<(), LoadError> {
        self.txs.flush()?;
        self.outputs.flush()?;
        self.inputs.flush()?;
        if let Some(w) = self.witnesses.as_mut() {
            w.flush()?;
        }
        if let Some(ap) = self.address_prefix.as_mut() {
            ap.flush()?;
        }
        self.blocks.flush()?;
        Ok(())
    }

    /// Flush only those table pipes whose buffered byte count has reached
    /// `flush_threshold` (used in `--direct-clickhouse` bulk mode to batch
    /// thousands of rows into multi-MiB writes).
    pub fn flush_if_needed(&mut self) -> Result<(), LoadError> {
        let min = self.flush_threshold;
        self.txs.flush_if_at_least(min)?;
        self.outputs.flush_if_at_least(min)?;
        self.inputs.flush_if_at_least(min)?;
        if let Some(w) = self.witnesses.as_mut() {
            w.flush_if_at_least(min)?;
        }
        // coverage-exempt — `address_prefix` is `None` whenever `flush_if_needed`
        // is used (`open_with_flush_threshold` / `open_bulk`).
        if let Some(ap) = self.address_prefix.as_mut() {
            ap.flush_if_at_least(min)?;
        }
        self.blocks.flush_if_at_least(min)?;
        Ok(())
    }

    /// Flush any pending rows and close every insert, surfacing any per-table
    /// failure. Consumes the writer.
    pub fn finish(self) -> Result<(), LoadError> {
        let t0 = std::time::Instant::now();
        let LiveChWriter {
            blocks,
            txs,
            inputs,
            outputs,
            witnesses,
            address_prefix,
            flush_threshold: _,
        } = self;
        let (tx_b, tx_f, tx_ms) = txs.finish()?;
        let (out_b, out_f, out_ms) = outputs.finish()?;
        let (in_b, in_f, in_ms) = inputs.finish()?;
        let (wit_b, wit_ms) = if let Some(w) = witnesses {
            let (b, _, ms) = w.finish()?;
            (b, ms)
        } else {
            (0, 0)
        };
        let (ap_b, ap_ms) = if let Some(ap) = address_prefix {
            let (b, _, ms) = ap.finish()?;
            (b, ms)
        } else {
            (0, 0)
        };
        let (blk_b, _, blk_ms) = blocks.finish()?;
        let total_bytes = tx_b + out_b + in_b + wit_b + ap_b + blk_b;
        // coverage-exempt — `tracing::info!` field expressions evaluate only when a subscriber is active
        tracing::info!(
            total_mb = total_bytes / (1024 * 1024),
            txs_mb = tx_b / (1024 * 1024),
            txs_flushes = tx_f,
            txs_ms = tx_ms,
            outputs_mb = out_b / (1024 * 1024),
            outputs_flushes = out_f,
            outputs_ms = out_ms,
            inputs_mb = in_b / (1024 * 1024),
            inputs_flushes = in_f,
            inputs_ms = in_ms,
            witnesses_mb = wit_b / (1024 * 1024),
            witnesses_ms = wit_ms,
            address_prefix_kb = ap_b / 1024,
            address_prefix_ms = ap_ms,
            blocks_kb = blk_b / 1024,
            blocks_ms = blk_ms,
            finish_drain_ms = t0.elapsed().as_millis() as u64,
            "LiveChWriter closed all RowBinary pipes"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    /// A `clickhouse-client` stand-in that copies its stdin to
    /// `<script>.<table>.out`, deriving the table from the `--query` argument.
    /// Writes the file via a private temp then renames, so a concurrent fork
    /// cannot observe a partially-written script (see the loader tests).
    fn fake_client(tag: &str, fail: bool) -> PathBuf {
        let path = std::env::temp_dir().join(format!("bidx-live-ch-{tag}-{}", std::process::id()));
        let body = if fail {
            "#!/bin/sh\ncat >/dev/null\necho 'simulated failure' >&2\nexit 1\n".to_string()
        } else {
            "#!/bin/sh\nq=''\nfor a in \"$@\"; do case \"$a\" in --query=INSERT*) q=\"$a\";; esac; done\n\
             t=$(echo \"$q\" | sed -E 's/.*INTO [^.]+[.]([^ ]+) .*/\\1/')\n\
             cat > \"$0.$t.out\"\nexit 0\n"
                .to_string()
        };
        use std::os::unix::fs::PermissionsExt;
        let tmp =
            std::env::temp_dir().join(format!("bidx-live-ch-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    fn read_out(script: &Path, table: &str) -> Vec<u8> {
        let p = PathBuf::from(format!("{}.{table}.out", script.display()));
        std::fs::read(&p).unwrap_or_default()
    }

    fn sample_block() -> bidx_core::BlockRow {
        bidx_core::BlockRow {
            height: 42,
            hash: [0xAA; 32],
            prev_hash: [0xBB; 32],
            merkle_root: [0xCC; 32],
            time: 1,
            bits: 2,
            nonce: 3,
            version: 1,
            tx_count: 1,
            size: 100,
            weight: 400,
            total_fee: 5,
            coinbase_value: 50,
            blk_file_id: 0,
            blk_data_offset: 8,
        }
    }

    fn sample_tx() -> bidx_core::TxRow {
        bidx_core::TxRow {
            height: 42,
            tx_index: 0,
            txid: [0x11; 32],
            version: 1,
            locktime: 0,
            size: 10,
            weight: 40,
            fee: 0,
            input_count: 1,
            output_count: 1,
            has_witness: false,
            tx_offset: 81,
        }
    }

    fn sample_input() -> bidx_core::InputRow {
        bidx_core::InputRow {
            height: 42,
            tx_index: 0,
            input_index: 0,
            prev_txid: [0; 32],
            prev_vout: 0xFFFF_FFFF,
            script_sig_len: 0,
            sequence: 0,
            witness_items: 0,
            witness_bytes: 0,
            is_coinbase: true,
            spent_value_sat: 0,
            spent_script_type: 0,
            spent_address_hash: [0; 32],
            spent_height: 0,
        }
    }

    fn sample_output() -> bidx_core::OutputRow {
        bidx_core::OutputRow {
            height: 42,
            tx_index: 0,
            output_index: 0,
            value_sat: 50,
            script_pubkey_len: 0,
            script_type: 0,
            address_hash: [0; 32],
        }
    }

    #[test]
    fn writer_streams_every_base_table_and_closes_cleanly() {
        let _g = crate::tests::fork_guard();
        let client = fake_client("ok", false);
        let mut w = LiveChWriter::open(&ChConfig::default(), client.clone(), false).unwrap();
        w.write_block(&sample_block());
        w.write_tx(&sample_tx());
        w.write_input(&sample_input());
        w.write_output(&sample_output());
        w.write_address_prefix("bcrt1qtest", 4, &[0x42; 32]);
        // No witness pipe when capture is off: the call must be a silent no-op.
        w.write_witness(&bidx_core::WitnessRow {
            height: 42,
            tx_index: 0,
            input_index: 0,
            item_index: 0,
            item_len: 1,
            item_bytes: vec![0xAA],
        });
        w.flush().unwrap();
        w.finish().unwrap();

        // Each table received exactly one encoded row.
        assert_eq!(read_out(&client, "blocks").len(), 156);
        assert_eq!(
            read_out(&client, "transactions").len(),
            4 + 4 + 32 + 4 + 4 + 4 + 4 + 8 + 4 + 4 + 1 + 4
        );
        assert_eq!(
            read_out(&client, "inputs").len(),
            4 + 4 + 4 + 32 + 4 + 4 + 4 + 4 + 4 + 1 + 8 + 1 + 32 + 4
        );
        assert_eq!(
            read_out(&client, "outputs").len(),
            4 + 4 + 4 + 8 + 4 + 1 + 32
        );
        assert_eq!(
            read_out(&client, "address_prefix").len(),
            1 + "bcrt1qtest".len() + 1 + 32
        );
        // No witnesses file was produced.
        let wit = PathBuf::from(format!("{}.witnesses.out", client.display()));
        assert!(!wit.exists());

        for t in [
            "blocks",
            "transactions",
            "inputs",
            "outputs",
            "witnesses",
            "address_prefix",
        ] {
            let _ = std::fs::remove_file(format!("{}.{t}.out", client.display()));
        }
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn writer_emits_witness_rows_when_capture_enabled() {
        let _g = crate::tests::fork_guard();
        let client = fake_client("wit", false);
        let mut w = LiveChWriter::open(&ChConfig::default(), client.clone(), true).unwrap();
        w.write_witness(&bidx_core::WitnessRow {
            height: 1,
            tx_index: 2,
            input_index: 3,
            item_index: 4,
            item_len: 2,
            item_bytes: vec![0xDE, 0xAD],
        });
        w.flush().unwrap();
        w.finish().unwrap();
        let bytes = read_out(&client, "witnesses");
        assert_eq!(
            bytes.len(),
            20 + 1 + 2,
            "five u32s + a 1-byte length + payload"
        );
        assert_eq!(&bytes[20..23], &[0x02, 0xDE, 0xAD]);
        for t in [
            "blocks",
            "transactions",
            "inputs",
            "outputs",
            "witnesses",
            "address_prefix",
        ] {
            let _ = std::fs::remove_file(format!("{}.{t}.out", client.display()));
        }
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn flush_with_no_buffered_rows_writes_nothing() {
        let _g = crate::tests::fork_guard();
        let client = fake_client("empty", false);
        let mut w = LiveChWriter::open(&ChConfig::default(), client.clone(), false).unwrap();
        w.flush().unwrap();
        w.finish().unwrap();
        // Empty buffers mean no bytes written; the fake client still creates
        // the (empty) output files on EOF.
        assert!(read_out(&client, "blocks").is_empty());
        for t in [
            "blocks",
            "transactions",
            "inputs",
            "outputs",
            "witnesses",
            "address_prefix",
        ] {
            let _ = std::fs::remove_file(format!("{}.{t}.out", client.display()));
        }
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn finish_surfaces_a_failing_insert() {
        let _g = crate::tests::fork_guard();
        let client = fake_client("fail", true);
        // Live mode commits immediately on `flush()`, surfacing the client error right away.
        let mut live_w = LiveChWriter::open(&ChConfig::default(), client.clone(), false).unwrap();
        live_w.write_block(&sample_block());
        let e = live_w.flush().err().expect("failing live client must error on flush");
        assert!(
            matches!(e, LoadError::Client(ref m) if m.contains("insert into blocks failed")),
            "got: {e:?}"
        );
        // Bulk mode streams over a persistent pipe and surfaces the client exit error on `finish()`.
        let mut bulk_w =
            LiveChWriter::open_bulk(&ChConfig::default(), client.clone(), false).unwrap();
        bulk_w.write_block(&sample_block());
        bulk_w.flush().unwrap();
        let e2 = bulk_w
            .finish()
            .err()
            .expect("failing bulk client must error on finish");
        assert!(
            matches!(e2, LoadError::Client(ref m) if m.contains("insert into transactions failed") || m.contains("insert into blocks failed")),
            "got: {e2:?}"
        );
        let _ = std::fs::remove_file(&client);
    }

    /// A `clickhouse-client` stand-in that appends its argv (one arg per line)
    /// to `<script>.args`, so a test can assert the connection flags the writer
    /// passes. It also drains stdin so the parent's writes never block.
    fn fake_client_recording_args(tag: &str) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("bidx-live-chargs-{tag}-{}", std::process::id()));
        let body = "#!/bin/sh\nfor a in \"$@\"; do echo \"$a\"; done >> \"$0.args\"\n\
                    cat >/dev/null\nexit 0\n"
            .to_string();
        use std::os::unix::fs::PermissionsExt;
        let tmp =
            std::env::temp_dir().join(format!("bidx-live-chargs-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        let _ = std::fs::remove_file(format!("{}.args", path.display()));
        path
    }

    #[test]
    fn open_passes_connection_flags_including_password_when_set() {
        let _g = crate::tests::fork_guard();
        let client = fake_client_recording_args("flags");
        let cfg = ChConfig {
            host: "ch.example".into(),
            port: 9440,
            http_port: None,
            user: "reader".into(),
            password: Some("s3cr3t".into()),
            database: "btc".into(),
            secure: true,
        };
        let mut w = LiveChWriter::open(&cfg, client.clone(), false).unwrap();
        w.write_block(&sample_block());
        // Flush and close the pipes so the live insert child records its argv.
        w.finish().unwrap();
        let args = std::fs::read_to_string(format!("{}.args", client.display())).unwrap();
        assert!(args.contains("--host=ch.example"), "got {args}");
        assert!(args.contains("--port=9440"), "got {args}");
        assert!(args.contains("--user=reader"), "got {args}");
        // The password branch only pushes the flag when `password` is `Some`.
        assert!(args.contains("--password=s3cr3t"), "got {args}");
        // Live pipes share `client_args`, so TLS reaches them too.
        assert!(args.contains("--secure"), "got {args}");
        let _ = std::fs::remove_file(format!("{}.args", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn open_omits_password_flag_when_unset() {
        let _g = crate::tests::fork_guard();
        let client = fake_client_recording_args("nopass");
        let cfg = ChConfig {
            password: None,
            ..ChConfig::default()
        };
        let mut w = LiveChWriter::open(&cfg, client.clone(), false).unwrap();
        w.write_block(&sample_block());
        w.finish().unwrap();
        let args = std::fs::read_to_string(format!("{}.args", client.display())).unwrap();
        assert!(!args.contains("--password"), "got {args}");
        let _ = std::fs::remove_file(format!("{}.args", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn flush_surfaces_a_broken_pipe_when_the_client_exits() {
        // A client that exits without reading stdin closes the pipe's read end,
        // so the next `write_all` fails with EPIPE. This exercises the flush
        // error arm in both persistent bulk pipes and per-block live commits
        // (when writing a large buffer past kernel pipe capacity).
        let _g = crate::tests::fork_guard();
        let path = std::env::temp_dir().join(format!("bidx-live-chexit-{}", std::process::id()));
        let body = "#!/bin/sh\nexit 0\n";
        use std::os::unix::fs::PermissionsExt;
        let tmp = std::env::temp_dir().join(format!("bidx-live-chexit-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();

        let mut w = LiveChWriter::open_bulk(&ChConfig::default(), path.clone(), false).unwrap();
        // Poll until `blocks.child` has exited (typically <5ms) instead of sleeping 300ms.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while let PipeBackend::Cli {
            child: Some(ref mut c),
            ..
        } = w.blocks.backend
        {
            if c.try_wait().unwrap().is_some() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        w.write_block(&sample_block());
        let e = w.flush().expect_err("writing to a closed pipe must error");
        assert!(
            matches!(e, LoadError::Client(ref m) if m.contains("write to blocks failed")),
            "got: {e:?}"
        );

        // Also exercise the `commit_on_flush` EPIPE path by overflowing kernel pipe buffer (>1 MiB).
        let mut live_w = LiveChWriter::open(&ChConfig::default(), path.clone(), false).unwrap();
        for _ in 0..10_000 {
            live_w.write_block(&sample_block());
        }
        let e_live = live_w
            .flush()
            .expect_err("overflowing closed live pipe must error");
        assert!(
            matches!(e_live, LoadError::Client(ref m) if m.contains("write to blocks failed")),
            "got: {e_live:?}"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn bulk_writer_and_threshold_flush_only_pipes_at_or_above_threshold() {
        let _g = crate::tests::fork_guard();
        let client = fake_client("bulk-thresh", false);
        let mut w = LiveChWriter::open_with_flush_threshold(
            &ChConfig::default(),
            client.clone(),
            true,
            200,
        )
        .unwrap();

        // 1 block row = 144 bytes (< 200): stays buffered across `flush_if_needed`.
        w.write_block(&sample_block());
        w.write_tx(&sample_tx());
        w.write_input(&sample_input());
        w.write_output(&sample_output());
        // No address_prefix pipe in bulk mode: silent no-op.
        w.write_address_prefix("bcrt1qignored", 4, &[0x42; 32]);
        w.write_witness(&bidx_core::WitnessRow {
            height: 1,
            tx_index: 0,
            input_index: 0,
            item_index: 0,
            item_len: 2,
            item_bytes: vec![0xAA, 0xBB],
        });
        w.flush_if_needed().unwrap();
        assert_eq!(w.blocks.buf.len(), 156);

        // 2nd block row brings `blocks.buf` to 312 bytes (>= 200) -> flushed!
        w.write_block(&sample_block());
        w.flush_if_needed().unwrap();
        assert!(w.blocks.buf.is_empty());
        assert!(!w.txs.buf.is_empty());
        w.finish().unwrap();
        assert_eq!(read_out(&client, "blocks").len(), 312);

        // Also exercise `open_bulk` constructor directly.
        let bulk = LiveChWriter::open_bulk(&ChConfig::default(), client.clone(), false).unwrap();
        assert_eq!(bulk.flush_threshold, BULK_PIPE_FLUSH_BYTES);
        bulk.finish().unwrap();

        for t in [
            "blocks",
            "transactions",
            "inputs",
            "outputs",
            "witnesses",
            "address_prefix",
        ] {
            let _ = std::fs::remove_file(format!("{}.{t}.out", client.display()));
        }
        let _ = std::fs::remove_file(&client);
    }

    struct MemTransport {
        inserts: parking_lot::Mutex<Vec<(String, Vec<u8>)>>,
        fail: bool,
    }

    impl crate::driver::ChTransport for MemTransport {
        // coverage-exempt — `LiveChWriter` only invokes `insert_bytes`.
        fn execute(&self, _sql: &str) -> Result<(), LoadError> {
            Ok(())
        }
        // coverage-exempt — `LiveChWriter` only invokes `insert_bytes`.
        fn query_scalar(&self, _sql: &str) -> Result<String, LoadError> {
            Ok(String::new())
        }
        // coverage-exempt — `LiveChWriter` only invokes `insert_bytes`.
        fn query_stream(&self, _sql: &str) -> Result<Box<dyn std::io::Read + Send>, LoadError> {
            Ok(Box::new(std::io::empty()))
        }
        fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
            if self.fail {
                return Err(LoadError::Client("mem transport fail".into()));
            }
            self.inserts.lock().push((sql.to_string(), payload.to_vec()));
            Ok(())
        }
        // coverage-exempt — `LiveChWriter` only invokes `insert_bytes`.
        fn insert_file(&self, _sql: &str, _path: &std::path::Path) -> Result<(), LoadError> {
            Ok(())
        }
    }

    #[test]
    fn native_transport_backend_streams_and_surfaces_errors_without_subprocesses() {
        let mem = Arc::new(MemTransport {
            inserts: parking_lot::Mutex::new(Vec::new()),
            fail: false,
        });
        let cfg = ChConfig::default();
        let mut w = LiveChWriter::open_transport(&cfg, mem.clone(), true).unwrap();
        w.write_block(&sample_block());
        w.write_tx(&sample_tx());
        w.write_input(&sample_input());
        w.write_output(&sample_output());
        w.write_address_prefix("bc1qtest", 4, &[0x11; 32]);
        w.write_witness(&bidx_core::WitnessRow {
            height: 42,
            tx_index: 0,
            input_index: 0,
            item_index: 0,
            item_len: 1,
            item_bytes: vec![0x99],
        });
        w.flush().unwrap();
        w.finish().unwrap();
        let recorded = mem.inserts.lock();
        assert_eq!(recorded.len(), 6);
        // Dependency order: transactions -> outputs -> inputs -> witnesses -> address_prefix -> blocks.
        assert!(recorded[0].0.contains("bitcoin.transactions"));
        assert!(recorded[5].0.contains("bitcoin.blocks"));
        drop(recorded);

        // Also test default `PathBuf::new()` opening a `NativeHttpDriver` (no subprocess) and failing on unreachable port.
        let dead_cfg = ChConfig {
            host: "127.0.0.1".into(),
            port: 1,
            ..ChConfig::default()
        };
        let mut dead_w = LiveChWriter::open(&dead_cfg, PathBuf::new(), false).unwrap();
        dead_w.write_block(&sample_block());
        assert!(dead_w.flush().is_err());

        // Failing shared transport surfaces table name in error.
        let bad_mem = Arc::new(MemTransport {
            inserts: parking_lot::Mutex::new(Vec::new()),
            fail: true,
        });
        let mut bad_w = LiveChWriter::open_transport(&cfg, bad_mem, false).unwrap();
        bad_w.write_block(&sample_block());
        let err = bad_w.flush().unwrap_err();
        assert!(err.to_string().contains("insert into blocks failed"));

        // Exercise Pipe::new with `client = ""` and `transport = None` directly via Pipe::new fallback.
        let p = Pipe::new(&PathBuf::new(), None, &dead_cfg, "blocks", rb::BLOCKS_COLS, 64, true).unwrap();
        assert!(p.finish().is_ok());
    }
}
