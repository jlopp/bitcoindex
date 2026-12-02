//! Native ClickHouse `RowBinary` read-path codecs and batch decoders (Project 7).
//!
//! Eliminates `FORMAT JSON` string serialization and `serde_json` parsing overhead
//! on hot serving queries (`Store::with_row_binary(true)`):
//! * Fixed-size `FixedString(32)` hashes arrive as exact 32 raw wire bytes (instead
//!   of 64-byte `hex(...)` strings + JSON quotes + column keys).
//! * Integer columns (`UInt8`, `UInt32`, `Int32`, `UInt64`, `Int64`) arrive as
//!   compact little-endian words read directly via `from_le_bytes`.
//! * Variable-length `String` columns arrive as LEB128 length + UTF-8 bytes.

use crate::store::{
    to_hex, AddressStatsRow, AddressTxPosRow, BlockFilterRow, BlockInputRow, BlockOutputRow,
    BlockRawPosRow, BlockRow, BlockScriptRow, BlockTxRow, CountRow, HistoryRow, InputDetailRow,
    OutputDetailRow, OutspendRow, PrefixRow, PrevoutDetailRow, ScriptHashRow, StoreError, TimeRow,
    TipRow, TxRawPosRow, TxRow, TxSummaryRow, TxidRow, UtxoRow,
};

/// Trait implemented by row types that can decode directly from a ClickHouse
/// `FORMAT RowBinary` stream.
pub trait RowBinaryDecode: Sized {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError>;
}

/// Zero-copy cursor over a `FORMAT RowBinary` byte buffer.
pub struct RbReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> RbReader<'a> {
    #[inline]
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub fn is_eof(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline]
    pub fn read_exact<const N: usize>(&mut self) -> Result<[u8; N], StoreError> {
        if self.pos + N > self.buf.len() {
            return Err(StoreError::Parse(format!(
                "RowBinary truncated: need {N} bytes at offset {}, len {}",
                self.pos,
                self.buf.len()
            )));
        }
        let mut out = [0u8; N];
        out.copy_from_slice(&self.buf[self.pos..self.pos + N]);
        self.pos += N;
        Ok(out)
    }

    #[inline]
    pub fn read_u8(&mut self) -> Result<u8, StoreError> {
        Ok(self.read_exact::<1>()?[0])
    }

    #[inline]
    pub fn read_u32(&mut self) -> Result<u32, StoreError> {
        Ok(u32::from_le_bytes(self.read_exact::<4>()?))
    }

    #[inline]
    pub fn read_i32(&mut self) -> Result<i32, StoreError> {
        Ok(i32::from_le_bytes(self.read_exact::<4>()?))
    }

    #[inline]
    pub fn read_u64(&mut self) -> Result<u64, StoreError> {
        Ok(u64::from_le_bytes(self.read_exact::<8>()?))
    }

    #[inline]
    pub fn read_i64(&mut self) -> Result<i64, StoreError> {
        Ok(i64::from_le_bytes(self.read_exact::<8>()?))
    }

    #[inline]
    pub fn read_hash32(&mut self) -> Result<[u8; 32], StoreError> {
        self.read_exact::<32>()
    }

    #[inline]
    pub fn read_hash32_hex(&mut self) -> Result<String, StoreError> {
        Ok(to_hex(&self.read_hash32()?))
    }

    /// Read a ClickHouse LEB128 unsigned varint length.
    pub fn read_leb128(&mut self) -> Result<usize, StoreError> {
        let mut result = 0usize;
        let mut shift = 0u32;
        loop {
            let byte = self.read_u8()?;
            result |= ((byte & 0x7f) as usize) << shift;
            if (byte & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift >= 63 {
                return Err(StoreError::Parse("RowBinary LEB128 overflow".into()));
            }
        }
    }

    /// Read a LEB128-prefixed UTF-8 `String` column.
    pub fn read_string(&mut self) -> Result<String, StoreError> {
        let len = self.read_leb128()?;
        if self.pos + len > self.buf.len() {
            return Err(StoreError::Parse(format!(
                "RowBinary string truncated: need {len} bytes at offset {}, len {}",
                self.pos,
                self.buf.len()
            )));
        }
        let s = std::str::from_utf8(&self.buf[self.pos..self.pos + len])
            .map_err(|e| StoreError::Parse(format!("RowBinary invalid UTF-8: {e}")))?
            .to_string();
        self.pos += len;
        Ok(s)
    }

    /// Read a ClickHouse `Array(UInt8)` column (LEB128 element count + raw bytes).
    pub fn read_bytes_vec(&mut self) -> Result<Vec<u8>, StoreError> {
        let len = self.read_leb128()?;
        if self.pos + len > self.buf.len() {
            return Err(StoreError::Parse(format!(
                "RowBinary Array(UInt8) truncated: need {len} bytes at offset {}, len {}",
                self.pos,
                self.buf.len()
            )));
        }
        let out = self.buf[self.pos..self.pos + len].to_vec();
        self.pos += len;
        Ok(out)
    }
}

/// Decode all rows from a `FORMAT RowBinary` response payload until EOF.
pub fn decode_rows<T: RowBinaryDecode>(bytes: &[u8]) -> Result<Vec<T>, StoreError> {
    let mut r = RbReader::new(bytes);
    let mut out = Vec::new();
    while !r.is_eof() {
        out.push(T::decode_row(&mut r)?);
    }
    Ok(out)
}

/// Encode helpers used by unit tests and mock `RowBinary` servers.
pub struct RbWriter {
    buf: Vec<u8>,
}

impl Default for RbWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl RbWriter {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }

    pub fn write_u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(v);
        self
    }

    pub fn write_u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    pub fn write_i32(&mut self, v: i32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    pub fn write_u64(&mut self, v: u64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    pub fn write_i64(&mut self, v: i64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    pub fn write_hash32(&mut self, h: &[u8; 32]) -> &mut Self {
        self.buf.extend_from_slice(h);
        self
    }

    pub fn write_leb128(&mut self, mut n: usize) -> &mut Self {
        loop {
            let mut b = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                b |= 0x80;
            }
            self.buf.push(b);
            if n == 0 {
                break;
            }
        }
        self
    }

    pub fn write_str(&mut self, s: &str) -> &mut Self {
        self.write_leb128(s.len());
        self.buf.extend_from_slice(s.as_bytes());
        self
    }
}

impl RowBinaryDecode for TipRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(TipRow {
            height: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for CountRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(CountRow {
            cnt: r.read_u64()?,
        })
    }
}

impl RowBinaryDecode for TimeRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(TimeRow {
            time: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for AddressStatsRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(AddressStatsRow {
            funded_count: r.read_u64()?,
            funded_sum: r.read_u64()?,
            spent_count: r.read_u64()?,
            spent_sum: r.read_u64()?,
            history_count: r.read_u64()?,
        })
    }
}

impl RowBinaryDecode for UtxoRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(UtxoRow {
            txid: r.read_hash32_hex()?,
            output_index: r.read_u32()?,
            value_sat: r.read_u64()?,
            height: r.read_u32()?,
            tx_index: r.read_u32()?,
            block_hash: r.read_hash32_hex()?,
            block_time: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for HistoryRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(HistoryRow {
            txid: r.read_hash32_hex()?,
            height: r.read_u32()?,
            tx_index: r.read_u32()?,
            value_sat: r.read_i64()?,
            kind: r.read_u8()?,
        })
    }
}

/// Multi-address batch history row: `(address_hash[32], HistoryRow)`.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchHistoryRow {
    pub address_hash: [u8; 32],
    pub row: HistoryRow,
}

impl RowBinaryDecode for BatchHistoryRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BatchHistoryRow {
            address_hash: r.read_hash32()?,
            row: HistoryRow::decode_row(r)?,
        })
    }
}

/// Multi-scripthash batch lookup row: `(scripthash[32], script_type, address_hash[32])`.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchScriptHashRow {
    pub scripthash: [u8; 32],
    pub script_type: u8,
    pub address_hash: [u8; 32],
}

impl RowBinaryDecode for BatchScriptHashRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BatchScriptHashRow {
            scripthash: r.read_hash32()?,
            script_type: r.read_u8()?,
            address_hash: r.read_hash32()?,
        })
    }
}

/// Multi-address batch stats row: `(address_hash[32], AddressStatsRow)`.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchAddressStatsRow {
    pub address_hash: [u8; 32],
    pub stats: AddressStatsRow,
}

impl RowBinaryDecode for BatchAddressStatsRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BatchAddressStatsRow {
            address_hash: r.read_hash32()?,
            stats: AddressStatsRow::decode_row(r)?,
        })
    }
}

/// Multi-address batch UTXO row: `(address_hash[32], UtxoRow)`.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchUtxoRow {
    pub address_hash: [u8; 32],
    pub row: UtxoRow,
}

impl RowBinaryDecode for BatchUtxoRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BatchUtxoRow {
            address_hash: r.read_hash32()?,
            row: UtxoRow::decode_row(r)?,
        })
    }
}

impl RowBinaryDecode for AddressTxPosRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(AddressTxPosRow {
            txid: r.read_hash32_hex()?,
            height: r.read_u32()?,
            tx_index: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for OutspendRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(OutspendRow {
            spent_vout: r.read_u32()?,
            spending_txid: r.read_hash32_hex()?,
            spending_input_index: r.read_u32()?,
            height: r.read_u32()?,
            block_hash: r.read_hash32_hex()?,
            block_time: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for TxRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(TxRow {
            txid: r.read_hash32_hex()?,
            height: r.read_u32()?,
            tx_index: r.read_u32()?,
            version: r.read_i32()?,
            locktime: r.read_u32()?,
            size: r.read_u32()?,
            weight: r.read_u32()?,
            fee: r.read_u64()?,
            output_count: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for BlockRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockRow {
            height: r.read_u32()?,
            hash: r.read_hash32_hex()?,
            prev_hash: r.read_hash32_hex()?,
            merkle_root: r.read_hash32_hex()?,
            time: r.read_u32()?,
            version: r.read_i32()?,
            bits: r.read_u32()?,
            nonce: r.read_u32()?,
            tx_count: r.read_u32()?,
            size: r.read_u32()?,
            weight: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for ScriptHashRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(ScriptHashRow {
            script_type: r.read_u8()?,
            address_hash: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for PrefixRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(PrefixRow {
            address: r.read_string()?,
            script_type: r.read_u8()?,
        })
    }
}

impl RowBinaryDecode for OutputDetailRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(OutputDetailRow {
            output_index: r.read_u32()?,
            value_sat: r.read_u64()?,
            script_type: r.read_u8()?,
            address_hash: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for BlockTxRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockTxRow {
            txid: r.read_hash32_hex()?,
            tx_index: r.read_u32()?,
            version: r.read_i32()?,
            locktime: r.read_u32()?,
            size: r.read_u32()?,
            weight: r.read_u32()?,
            fee: r.read_u64()?,
        })
    }
}

impl RowBinaryDecode for BlockInputRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockInputRow {
            tx_index: r.read_u32()?,
            input_index: r.read_u32()?,
            prev_txid: r.read_hash32_hex()?,
            prev_vout: r.read_u32()?,
            sequence: r.read_u32()?,
            is_coinbase: r.read_u8()?,
            spent_value_sat: r.read_u64()?,
            spent_script_type: r.read_u8()?,
            spent_address_hash: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for BlockOutputRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockOutputRow {
            tx_index: r.read_u32()?,
            output_index: r.read_u32()?,
            value_sat: r.read_u64()?,
            script_type: r.read_u8()?,
            address_hash: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for InputDetailRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(InputDetailRow {
            input_index: r.read_u32()?,
            prev_txid: r.read_hash32_hex()?,
            prev_vout: r.read_u32()?,
            sequence: r.read_u32()?,
            is_coinbase: r.read_u8()?,
            spent_value_sat: r.read_u64()?,
            spent_script_type: r.read_u8()?,
            spent_address_hash: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for TxSummaryRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(TxSummaryRow {
            txid: r.read_hash32_hex()?,
            height: r.read_u32()?,
            value_sat: r.read_i64()?,
            kind: r.read_u8()?,
        })
    }
}

impl RowBinaryDecode for TxidRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(TxidRow {
            txid: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for TxRawPosRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(TxRawPosRow {
            blk_file_id: r.read_u32()?,
            blk_data_offset: r.read_u64()?,
            tx_offset: r.read_u32()?,
            tx_len: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for BlockRawPosRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockRawPosRow {
            blk_file_id: r.read_u32()?,
            blk_data_offset: r.read_u64()?,
            size: r.read_u32()?,
        })
    }
}

impl RowBinaryDecode for BlockFilterRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockFilterRow {
            height: r.read_u32()?,
            block_hash: r.read_hash32_hex()?,
            filter_hash: r.read_hash32_hex()?,
            filter_header: r.read_hash32_hex()?,
            filter_bytes: r.read_bytes_vec()?,
        })
    }
}

impl RowBinaryDecode for BlockScriptRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(BlockScriptRow {
            script_type: r.read_u8()?,
            address_hash: r.read_hash32_hex()?,
        })
    }
}

impl RowBinaryDecode for PrevoutDetailRow {
    fn decode_row(r: &mut RbReader<'_>) -> Result<Self, StoreError> {
        Ok(PrevoutDetailRow {
            height: r.read_u32()?,
            value_sat: r.read_u64()?,
            script_type: r.read_u8()?,
            address_hash: r.read_hash32_hex()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_all_rowbinary_row_codecs_and_leb128_strings() {
        // TipRow, CountRow, TimeRow
        let mut w = RbWriter::default();
        w.write_u32(840_000);
        assert_eq!(
            decode_rows::<TipRow>(&w.into_vec()).unwrap(),
            vec![TipRow { height: 840_000 }]
        );

        let mut w = RbWriter::new();
        w.write_u64(999);
        assert_eq!(
            decode_rows::<CountRow>(&w.into_vec()).unwrap(),
            vec![CountRow { cnt: 999 }]
        );

        let mut w = RbWriter::new();
        w.write_u32(1_700_000_000);
        assert_eq!(
            decode_rows::<TimeRow>(&w.into_vec()).unwrap(),
            vec![TimeRow {
                time: 1_700_000_000
            }]
        );

        // AddressStatsRow + BatchAddressStatsRow
        let mut w = RbWriter::new();
        w.write_hash32(&[0x11; 32])
            .write_u64(3)
            .write_u64(5_000)
            .write_u64(1)
            .write_u64(2_000)
            .write_u64(4);
        let bstats = decode_rows::<BatchAddressStatsRow>(&w.into_vec()).unwrap();
        assert_eq!(bstats.len(), 1);
        assert_eq!(bstats[0].address_hash, [0x11; 32]);
        assert_eq!(bstats[0].stats.funded_sum, 5_000);

        // UtxoRow + BatchUtxoRow
        let mut w = RbWriter::new();
        w.write_hash32(&[0x22; 32])
            .write_hash32(&[0xaa; 32])
            .write_u32(1)
            .write_u64(50_000)
            .write_u32(100)
            .write_u32(2)
            .write_hash32(&[0xbb; 32])
            .write_u32(1_700_000_123);
        let butxo = decode_rows::<BatchUtxoRow>(&w.into_vec()).unwrap();
        assert_eq!(butxo[0].address_hash, [0x22; 32]);
        assert_eq!(butxo[0].row.value_sat, 50_000);

        // HistoryRow + BatchHistoryRow
        let mut w = RbWriter::new();
        w.write_hash32(&[0x33; 32])
            .write_hash32(&[0xcc; 32])
            .write_u32(10)
            .write_u32(1)
            .write_i64(-25_000)
            .write_u8(1);
        let bhist = decode_rows::<BatchHistoryRow>(&w.into_vec()).unwrap();
        assert_eq!(bhist[0].address_hash, [0x33; 32]);
        assert_eq!(bhist[0].row.value_sat, -25_000);

        // BatchScriptHashRow & ScriptHashRow
        let mut w = RbWriter::new();
        w.write_hash32(&[0x44; 32])
            .write_u8(4)
            .write_hash32(&[0x55; 32]);
        let bsh = decode_rows::<BatchScriptHashRow>(&w.into_vec()).unwrap();
        assert_eq!(bsh[0].script_type, 4);
        assert_eq!(bsh[0].address_hash, [0x55; 32]);

        let mut w = RbWriter::new();
        w.write_u8(6).write_hash32(&[0x66; 32]);
        assert_eq!(decode_rows::<ScriptHashRow>(&w.into_vec()).unwrap()[0].script_type, 6);

        // AddressTxPosRow, OutspendRow, TxRow, BlockRow
        let mut w = RbWriter::new();
        w.write_hash32(&[0x77; 32]).write_u32(5).write_u32(2);
        assert_eq!(decode_rows::<AddressTxPosRow>(&w.into_vec()).unwrap()[0].tx_index, 2);

        let mut w = RbWriter::new();
        w.write_u32(0)
            .write_hash32(&[0x88; 32])
            .write_u32(1)
            .write_u32(12)
            .write_hash32(&[0x99; 32])
            .write_u32(1234);
        assert_eq!(decode_rows::<OutspendRow>(&w.into_vec()).unwrap()[0].height, 12);

        let mut w = RbWriter::new();
        w.write_hash32(&[0x01; 32])
            .write_u32(50)
            .write_u32(3)
            .write_i32(2)
            .write_u32(0)
            .write_u32(220)
            .write_u32(560)
            .write_u64(1500)
            .write_u32(2);
        assert_eq!(decode_rows::<TxRow>(&w.into_vec()).unwrap()[0].fee, 1500);

        let mut w = RbWriter::new();
        w.write_u32(1)
            .write_hash32(&[0x02; 32])
            .write_hash32(&[0x03; 32])
            .write_hash32(&[0x04; 32])
            .write_u32(1000)
            .write_i32(0x2000_0000)
            .write_u32(0x1d00_ffff)
            .write_u32(77)
            .write_u32(10)
            .write_u32(4000)
            .write_u32(16000);
        assert_eq!(decode_rows::<BlockRow>(&w.into_vec()).unwrap()[0].nonce, 77);

        // PrefixRow with multi-byte LEB128 string (> 128 chars)
        let long_addr = "bc1q".to_string() + &"a".repeat(200);
        let mut w = RbWriter::new();
        w.write_str(&long_addr).write_u8(4);
        let pfx = decode_rows::<PrefixRow>(&w.into_vec()).unwrap();
        assert_eq!(pfx[0].address, long_addr);

        // OutputDetailRow, InputDetailRow, TxSummaryRow, TxidRow, TxRawPosRow, BlockRawPosRow
        let mut w = RbWriter::new();
        w.write_u32(0)
            .write_u64(9000)
            .write_u8(4)
            .write_hash32(&[0x05; 32]);
        assert_eq!(decode_rows::<OutputDetailRow>(&w.into_vec()).unwrap()[0].value_sat, 9000);

        let mut w = RbWriter::new();
        w.write_u32(0)
            .write_hash32(&[0x06; 32])
            .write_u32(1)
            .write_u32(0xffff_fffd)
            .write_u8(0)
            .write_u64(10000)
            .write_u8(4)
            .write_hash32(&[0x07; 32]);
        assert_eq!(decode_rows::<InputDetailRow>(&w.into_vec()).unwrap()[0].prev_vout, 1);

        let mut w = RbWriter::new();
        w.write_hash32(&[0x08; 32])
            .write_u32(9)
            .write_i64(500)
            .write_u8(0);
        assert_eq!(decode_rows::<TxSummaryRow>(&w.into_vec()).unwrap()[0].value_sat, 500);

        let mut w = RbWriter::new();
        w.write_hash32(&[0x09; 32]);
        assert_eq!(decode_rows::<TxidRow>(&w.into_vec()).unwrap().len(), 1);

        let mut w = RbWriter::new();
        w.write_u32(3).write_u64(1024).write_u32(81).write_u32(250);
        assert_eq!(decode_rows::<TxRawPosRow>(&w.into_vec()).unwrap()[0].tx_len, 250);

        let mut w = RbWriter::new();
        w.write_u32(3).write_u64(1024).write_u32(5000);
        assert_eq!(decode_rows::<BlockRawPosRow>(&w.into_vec()).unwrap()[0].size, 5000);

        let mut w = RbWriter::new();
        w.write_u32(10)
            .write_hash32(&[0xaa; 32])
            .write_hash32(&[0xbb; 32])
            .write_hash32(&[0xcc; 32])
            .write_leb128(3);
        let mut raw_bf = w.into_vec();
        raw_bf.extend_from_slice(&[0x01, 0x02, 0x03]);
        let bf = decode_rows::<BlockFilterRow>(&raw_bf).unwrap();
        assert_eq!(bf[0].height, 10);
        assert_eq!(bf[0].filter_bytes, vec![1, 2, 3]);
        assert!(decode_rows::<BlockFilterRow>(&raw_bf[..raw_bf.len() - 1]).is_err());

        let mut w = RbWriter::new();
        w.write_u8(4).write_hash32(&[0xdd; 32]);
        let bs = decode_rows::<BlockScriptRow>(&w.into_vec()).unwrap();
        assert_eq!(bs[0].script_type, 4);

        let mut w = RbWriter::new();
        w.write_u32(42)
            .write_u64(50_000)
            .write_u8(4)
            .write_hash32(&[0xee; 32]);
        let pd = decode_rows::<PrevoutDetailRow>(&w.into_vec()).unwrap();
        assert_eq!(pd[0].height, 42);
        assert_eq!(pd[0].value_sat, 50_000);
        assert_eq!(pd[0].script_type, 4);
    }

    #[test]
    fn rejects_truncated_buffers_leb128_overflow_and_invalid_utf8() {
        assert!(decode_rows::<TipRow>(&[0x01, 0x02]).is_err());
        assert!(decode_rows::<PrefixRow>(&[0x05, b'a', b'b']).is_err());
        // Invalid UTF-8
        assert!(decode_rows::<PrefixRow>(&[0x02, 0xff, 0xfe, 0x04]).is_err());
        // LEB128 overflow (10 continuation bytes)
        let bad_leb = [0x80u8; 10];
        assert!(decode_rows::<PrefixRow>(&bad_leb).is_err());
    }
}
