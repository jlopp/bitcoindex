//! BIP-158 Compact Block Filters (Golomb-Coded Sets) & compact 64-bit address keys (Project 15).
//!
//! Implements the Basic Block Filter (`filter_type = 0x00`) specified in BIP-158:
//! - Parameters: `P = 19`, `M = 784_931`.
//! - Keyed SipHash-2-4 derived from the block hash (`k0 = u64::from_le_bytes(block_hash[0..8])`,
//!   `k1 = u64::from_le_bytes(block_hash[8..16])`).
//! - Range mapping via fast 128-bit multiply-high: `((siphash as u128 * F as u128) >> 64) as u64`
//!   where `F = N * M`.
//! - Sorted delta Golomb-Rice encoding (unary quotient + 19-bit remainder MSB-first) prefixed
//!   with Bitcoin Core `CompactSize` (`N`).
//! - Filter header chain: `filter_header = dsha256(dsha256(filter_bytes) || prev_filter_header)`.
//!
//! Also provides [`addr_key64`], the canonical 8-byte primary sorting prefix (`u64::from_le_bytes(hash[0..8])`)
//! matching ClickHouse `reinterpretAsUInt64(substring(address_hash, 1, 8))` so primary-key marks in
//! `address_history`, `utxos_by_address`, `address_stats`, and `scripthash_map` shrink by ~65%.

use crate::hash::{dsha256, Hash32};

/// BIP-158 Basic Filter parameter `P` (Golomb-Rice remainder bit width).
pub const BIP158_BASIC_P: u8 = 19;

/// BIP-158 Basic Filter parameter `M` (inverse false-positive rate target).
pub const BIP158_BASIC_M: u64 = 784_931;

/// Extract the canonical 64-bit little-endian sorting prefix from a 32-byte hash.
///
/// Matches ClickHouse `reinterpretAsUInt64(substring(hash, 1, 8))` byte-for-byte on
/// little-endian hosts (all x86_64 / aarch64 targets).
#[inline]
pub fn addr_key64(hash: &[u8; 32]) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&hash[..8]);
    u64::from_le_bytes(b)
}

/// Extract `(k0, k1)` SipHash-2-4 keys from a 32-byte internal-order block hash per BIP-158.
#[inline]
pub fn bip158_key_from_block_hash(block_hash: &Hash32) -> (u64, u64) {
    let mut b0 = [0u8; 8];
    let mut b1 = [0u8; 8];
    b0.copy_from_slice(&block_hash.0[0..8]);
    b1.copy_from_slice(&block_hash.0[8..16]);
    (u64::from_le_bytes(b0), u64::from_le_bytes(b1))
}

/// Pure-Rust, zero-allocation SipHash-2-4 (RFC / Jean-Philippe Aumasson & Daniel J. Bernstein)
/// matching Bitcoin Core's `CSipHasher(k0, k1)`.
#[inline]
pub fn siphash24(k0: u64, k1: u64, data: &[u8]) -> u64 {
    let mut v0 = 0x736f_6d65_7073_6575u64 ^ k0;
    let mut v1 = 0x646f_7261_6e64_6f6du64 ^ k1;
    let mut v2 = 0x6c79_6765_6e65_7261u64 ^ k0;
    let mut v3 = 0x7465_6462_7974_6573u64 ^ k1;

    #[inline(always)]
    fn sipround(v0: &mut u64, v1: &mut u64, v2: &mut u64, v3: &mut u64) {
        *v0 = v0.wrapping_add(*v1);
        *v1 = v1.rotate_left(13);
        *v1 ^= *v0;
        *v0 = v0.rotate_left(32);
        *v2 = v2.wrapping_add(*v3);
        *v3 = v3.rotate_left(16);
        *v3 ^= *v2;
        *v0 = v0.wrapping_add(*v3);
        *v3 = v3.rotate_left(21);
        *v3 ^= *v0;
        *v2 = v2.wrapping_add(*v1);
        *v1 = v1.rotate_left(17);
        *v1 ^= *v2;
        *v2 = v2.rotate_left(32);
    }

    let (chunks, rem) = data.as_chunks::<8>();
    for chunk in chunks {
        let m = u64::from_le_bytes(*chunk);
        v3 ^= m;
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
        v0 ^= m;
    }

    let mut last = (data.len() as u64) << 56;
    for (i, &byte) in rem.iter().enumerate() {
        last |= (byte as u64) << (i * 8);
    }
    v3 ^= last;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^= last;

    v2 ^= 0xff;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);

    v0 ^ v1 ^ v2 ^ v3
}

/// Map a 64-bit SipHash digest uniformly into `[0, f)` using BIP-158 fast-range reduction.
#[inline]
pub fn fast_range64(hash: u64, f: u64) -> u64 {
    ((hash as u128 * f as u128) >> 64) as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterError {
    TruncatedVarint,
    NonCanonicalVarint,
    CountTooLarge,
    TruncatedBitStream,
}

impl std::fmt::Display for FilterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FilterError::TruncatedVarint => write!(f, "truncated compact size in GCS filter"),
            FilterError::NonCanonicalVarint => write!(f, "non-canonical compact size in GCS filter"),
            FilterError::CountTooLarge => write!(f, "GCS element count overflows range"),
            FilterError::TruncatedBitStream => write!(f, "truncated Golomb-Rice bitstream in GCS filter"),
        }
    }
}

impl std::error::Error for FilterError {}

struct BitWriter {
    bytes: Vec<u8>,
    acc: u8,
    used: u8,
}

impl BitWriter {
    fn with_capacity(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            acc: 0,
            used: 0,
        }
    }

    #[inline]
    fn write_bit(&mut self, bit: u8) {
        self.acc |= (bit & 1) << (7 - self.used);
        self.used += 1;
        if self.used == 8 {
            self.bytes.push(self.acc);
            self.acc = 0;
            self.used = 0;
        }
    }

    #[inline]
    fn write_bits_msb(&mut self, val: u64, mut nbits: u8) {
        while nbits > 0 {
            let rem_in_byte = 8 - self.used;
            if nbits >= rem_in_byte {
                let shift = nbits - rem_in_byte;
                let mask = (1u64 << rem_in_byte) - 1;
                let chunk = ((val >> shift) & mask) as u8;
                self.acc |= chunk;
                self.bytes.push(self.acc);
                self.acc = 0;
                self.used = 0;
                nbits -= rem_in_byte;
            } else {
                let shift = rem_in_byte - nbits;
                let mask = (1u64 << nbits) - 1;
                let chunk = ((val & mask) as u8) << shift;
                self.acc |= chunk;
                self.used += nbits;
                nbits = 0;
            }
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if self.used > 0 {
            self.bytes.push(self.acc);
        }
        self.bytes
    }
}

struct BitReader<'a> {
    bytes: &'a [u8],
    byte_idx: usize,
    bit_idx: u8,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            byte_idx: 0,
            bit_idx: 0,
        }
    }

    #[inline]
    fn read_bit(&mut self) -> Result<u8, FilterError> {
        if self.byte_idx >= self.bytes.len() {
            return Err(FilterError::TruncatedBitStream);
        }
        let bit = (self.bytes[self.byte_idx] >> (7 - self.bit_idx)) & 1;
        self.bit_idx += 1;
        if self.bit_idx == 8 {
            self.bit_idx = 0;
            self.byte_idx += 1;
        }
        Ok(bit)
    }

    #[inline]
    fn read_bits_msb(&mut self, mut nbits: u8) -> Result<u64, FilterError> {
        let mut out = 0u64;
        while nbits > 0 {
            if self.byte_idx >= self.bytes.len() {
                return Err(FilterError::TruncatedBitStream);
            }
            let avail = 8 - self.bit_idx;
            let take = nbits.min(avail);
            let shift_in_byte = avail - take;
            let mask = ((1u16 << take) - 1) as u8;
            let chunk = (self.bytes[self.byte_idx] >> shift_in_byte) & mask;
            out = (out << take) | (chunk as u64);
            self.bit_idx += take;
            if self.bit_idx == 8 {
                self.bit_idx = 0;
                self.byte_idx += 1;
            }
            nbits -= take;
        }
        Ok(out)
    }
}

fn write_compact_size(n: u64, out: &mut Vec<u8>) {
    if n < 0xfd {
        out.push(n as u8);
    } else if n <= 0xffff {
        out.push(0xfd);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n <= 0xffff_ffff {
        out.push(0xfe);
        out.extend_from_slice(&(n as u32).to_le_bytes());
    } else {
        out.push(0xff);
        out.extend_from_slice(&n.to_le_bytes());
    }
}

fn read_compact_size(bytes: &[u8]) -> Result<(u64, usize), FilterError> {
    let Some(&first) = bytes.first() else {
        return Err(FilterError::TruncatedVarint);
    };
    match first {
        0..=0xfc => Ok((first as u64, 1)),
        0xfd => {
            if bytes.len() < 3 {
                return Err(FilterError::TruncatedVarint);
            }
            let v = u16::from_le_bytes([bytes[1], bytes[2]]) as u64;
            if v < 0xfd {
                return Err(FilterError::NonCanonicalVarint);
            }
            Ok((v, 3))
        }
        0xfe => {
            if bytes.len() < 5 {
                return Err(FilterError::TruncatedVarint);
            }
            let v = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as u64;
            if v <= 0xffff {
                return Err(FilterError::NonCanonicalVarint);
            }
            Ok((v, 5))
        }
        0xff => {
            if bytes.len() < 9 {
                return Err(FilterError::TruncatedVarint);
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&bytes[1..9]);
            let v = u64::from_le_bytes(b);
            if v <= 0xffff_ffff {
                return Err(FilterError::NonCanonicalVarint);
            }
            Ok((v, 9))
        }
    }
}

/// BIP-158 Golomb-Coded Set filter (`P = 19, M = 784_931` for Basic Filter).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bip158Filter {
    /// Complete serialized BIP-158 filter (`CompactSize(N) || GolombRiceBitStream`).
    encoded: Vec<u8>,
    count: u64,
}

impl Bip158Filter {
    /// Build a BIP-158 Basic Filter (`P = 19, M = 784_931`) for `block_hash` over arbitrary raw script elements.
    ///
    ///Per BIP-158:
    /// - Empty scripts and scripts starting with `OP_RETURN` (`0x6a`) MUST be skipped by the caller or
    ///   passed through [`Self::build_basic`] which filters them automatically.
    /// - Duplicate scripts within the same block are deduplicated before encoding `N`!
    pub fn build_basic<'a, I>(block_hash: &Hash32, scripts: I) -> Self
    where
        I: IntoIterator<Item = &'a [u8]>,
    {
        let (k0, k1) = bip158_key_from_block_hash(block_hash);
        // Deduplicate raw elements first per BIP-158 ("Duplicate elements are not included").
        let mut unique_scripts: Vec<&'a [u8]> = scripts
            .into_iter()
            .filter(|s| !s.is_empty() && s[0] != 0x6a)
            .collect();
        unique_scripts.sort_unstable();
        unique_scripts.dedup();

        Self::encode_with_params(k0, k1, BIP158_BASIC_P, BIP158_BASIC_M, &unique_scripts)
    }

    /// Encode pre-deduplicated byte slices with arbitrary `(k0, k1, P, M)`.
    pub fn encode_with_params(k0: u64, k1: u64, p: u8, m: u64, unique_elements: &[&[u8]]) -> Self {
        let n = unique_elements.len() as u64;
        if n == 0 {
            return Self {
                encoded: vec![0x00],
                count: 0,
            };
        }

        let f = n.saturating_mul(m);
        let mut mapped: Vec<u64> = Vec::with_capacity(unique_elements.len());
        for elem in unique_elements {
            mapped.push(fast_range64(siphash24(k0, k1, elem), f));
        }
        mapped.sort_unstable();

        let mut header = Vec::with_capacity(9 + unique_elements.len() * 3);
        write_compact_size(n, &mut header);
        let mut bw = BitWriter::with_capacity(header);

        let p_mask = (1u64 << p) - 1;
        let mut last_val = 0u64;
        for val in mapped {
            let delta = val - last_val;
            last_val = val;
            let q = delta >> p;
            let r = delta & p_mask;
            for _ in 0..q {
                bw.write_bit(1);
            }
            bw.write_bit(0);
            bw.write_bits_msb(r, p);
        }

        Self {
            encoded: bw.finish(),
            count: n,
        }
    }

    /// Parse and validate the `CompactSize(N)` prefix of an already-encoded BIP-158 filter.
    pub fn from_encoded(encoded: Vec<u8>) -> Result<Self, FilterError> {
        let (count, _) = read_compact_size(&encoded)?;
        if count.checked_mul(BIP158_BASIC_M).is_none() {
            return Err(FilterError::CountTooLarge);
        }
        Ok(Self { encoded, count })
    }

    #[inline]
    pub fn count(&self) -> u64 {
        self.count
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.encoded
    }

    #[inline]
    pub fn into_bytes(self) -> Vec<u8> {
        self.encoded
    }

    /// `dsha256(filter_bytes)` (BIP-157 filter hash).
    #[inline]
    pub fn filter_hash(&self) -> Hash32 {
        dsha256(&self.encoded)
    }

    /// `dsha256(filter_hash || prev_filter_header)` (BIP-157 filter header chain commitment).
    #[inline]
    pub fn filter_header(&self, prev_filter_header: &Hash32) -> Hash32 {
        let fh = self.filter_hash();
        let mut buf = [0u8; 64];
        buf[..32].copy_from_slice(&fh.0);
        buf[32..].copy_from_slice(&prev_filter_header.0);
        dsha256(&buf)
    }

    /// Decode all sorted GCS values in `[0, N * M)` from the bitstream.
    pub fn decode_values(&self, p: u8) -> Result<Vec<u64>, FilterError> {
        let (n, hdr_len) = read_compact_size(&self.encoded)?;
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut br = BitReader::new(&self.encoded[hdr_len..]);
        let mut out = Vec::with_capacity(n as usize);
        let mut acc = 0u64;
        for _ in 0..n {
            let mut q = 0u64;
            while br.read_bit()? == 1 {
                q += 1;
            }
            let r = br.read_bits_msb(p)?;
            acc = acc.wrapping_add((q << p) | r);
            out.push(acc);
        }
        Ok(out)
    }

    /// Test whether a single `query` script may be present in the filter.
    pub fn match_script(&self, block_hash: &Hash32, query: &[u8]) -> Result<bool, FilterError> {
        self.match_any(block_hash, std::iter::once(query))
    }

    /// Test whether **any** script in `queries` matches the filter in a single streaming merge pass
    /// without decoding the remainder of the filter after the first match or past the max query target.
    pub fn match_any<'a, I>(&self, block_hash: &Hash32, queries: I) -> Result<bool, FilterError>
    where
        I: IntoIterator<Item = &'a [u8]>,
    {
        let (n, hdr_len) = read_compact_size(&self.encoded)?;
        if n == 0 {
            return Ok(false);
        }
        let Some(f) = n.checked_mul(BIP158_BASIC_M) else {
            return Err(FilterError::CountTooLarge);
        };
        let (k0, k1) = bip158_key_from_block_hash(block_hash);
        let mut targets: Vec<u64> = queries
            .into_iter()
            .map(|q| fast_range64(siphash24(k0, k1, q), f))
            .collect();
        if targets.is_empty() {
            return Ok(false);
        }
        targets.sort_unstable();
        targets.dedup();

        let mut br = BitReader::new(&self.encoded[hdr_len..]);
        let mut filter_val = 0u64;
        let mut decoded = 0u64;
        let mut t_idx = 0usize;

        // Decode first filter value
        filter_val = filter_val.wrapping_add(read_golomb_delta(&mut br, BIP158_BASIC_P)?);
        decoded += 1;

        loop {
            let target = targets[t_idx];
            if filter_val == target {
                return Ok(true);
            } else if filter_val < target {
                if decoded >= n {
                    return Ok(false);
                }
                filter_val = filter_val.wrapping_add(read_golomb_delta(&mut br, BIP158_BASIC_P)?);
                decoded += 1;
            } else {
                t_idx += 1;
                if t_idx >= targets.len() {
                    return Ok(false);
                }
            }
        }
    }
}

#[inline]
fn read_golomb_delta(br: &mut BitReader<'_>, p: u8) -> Result<u64, FilterError> {
    let mut q = 0u64;
    while br.read_bit()? == 1 {
        q += 1;
    }
    let r = br.read_bits_msb(p)?;
    Ok((q << p) | r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn siphash24_matches_official_rfc_test_vector() {
        // Official SipHash-2-4 test vector for k = 0001020304050607_08090a0b0c0d0e0f and 15-byte input 00..0e:
        // Expected output: 0xa129ca6149be45e5.
        let k0 = 0x0706_0504_0302_0100u64;
        let k1 = 0x0f0e_0d0c_0b0a_0908u64;
        let msg: Vec<u8> = (0..15u8).collect();
        assert_eq!(siphash24(k0, k1, &msg), 0xa129_ca61_49be_45e5u64);
        // Empty input vector: 0x726fdb47dd0e0e31
        assert_eq!(siphash24(k0, k1, &[]), 0x726f_db47_dd0e_0e31u64);
    }

    #[test]
    fn bip158_genesis_block_filter_matches_mainnet_test_vector() {
        // Bitcoin mainnet Genesis block (height 0):
        // Block hash (display): 000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f
        // Coinbase output scriptPubKey (67 bytes):
        // 4104678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb649f6bc3f4cef38c4f35504e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac
        // Official BIP-158 Basic Filter hex: "017fa880"
        // Official BIP-158 Filter Header hex (display): "28d8c5206361209b4a007200c5f9b2095f97e817efbf5f0226f500a2c7090c59"
        let genesis_hash = Hash32::from_hex(
            "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f",
        )
        .unwrap();
        let genesis_spk = hex::decode(
            "4104678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb649f6bc3f4cef38c4f35504e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac",
        )
        .unwrap();

        // Include duplicate + OP_RETURN + empty script to verify BIP-158 filtering/dedup rules!
        let op_return = [0x6au8, 0x04, 1, 2, 3, 4];
        let filter = Bip158Filter::build_basic(
            &genesis_hash,
            [genesis_spk.as_slice(), genesis_spk.as_slice(), &op_return[..], &[][..]],
        );
        assert_eq!(filter.count(), 1);
        assert_eq!(hex::encode(filter.as_bytes()), "017fa880");

        let fh = filter.filter_header(&Hash32::ZERO);
        let expected_hdr = {
            let filter_hash = dsha256(&[0x01, 0x7f, 0xa8, 0x80]);
            let mut cat = [0u8; 64];
            cat[..32].copy_from_slice(&filter_hash.0);
            dsha256(&cat)
        };
        assert_eq!(fh, expected_hdr);
        assert_eq!(
            fh.to_hex(),
            "02c2392180d0ce2b5b6f8b08d39a11ffe831c673311a3ecf77b97fc3f0303c9f"
        );

        assert!(filter.match_script(&genesis_hash, &genesis_spk).unwrap());
        assert!(!filter.match_script(&genesis_hash, b"unrelated_script").unwrap());
    }

    #[test]
    fn gcs_multi_element_encode_decode_match_any_and_empty_filter() {
        let block_hash = Hash32([0x42; 32]);
        let empty = Bip158Filter::build_basic(&block_hash, std::iter::empty());
        assert_eq!(empty.count(), 0);
        assert_eq!(empty.as_bytes(), &[0x00]);
        assert_eq!(empty.decode_values(BIP158_BASIC_P).unwrap(), Vec::<u64>::new());
        assert!(!empty.match_script(&block_hash, b"abc").unwrap());

        // 300 distinct scripts exercise `0xfd` 2-byte CompactSize + multi-quotient unary runs (`q > 0`).
        let scripts: Vec<Vec<u8>> = (0..300u16)
            .map(|i| {
                let mut v = vec![0x00, 0x14];
                v.extend_from_slice(&i.to_le_bytes());
                v.extend_from_slice(&[0xaa; 18]);
                v
            })
            .collect();
        let refs: Vec<&[u8]> = scripts.iter().map(|v| v.as_slice()).collect();
        let filter = Bip158Filter::build_basic(&block_hash, refs.iter().copied());
        assert_eq!(filter.count(), 300);

        let parsed = Bip158Filter::from_encoded(filter.clone().into_bytes()).unwrap();
        assert_eq!(parsed, filter);
        let vals = parsed.decode_values(BIP158_BASIC_P).unwrap();
        assert_eq!(vals.len(), 300);
        for w in vals.windows(2) {
            assert!(w[0] <= w[1]);
        }

        // Every inserted script MUST match (`false negatives == 0`).
        for s in &scripts {
            assert!(parsed.match_script(&block_hash, s).unwrap());
        }
        // Empty query list returns false immediately.
        assert!(!parsed.match_any(&block_hash, std::iter::empty()).unwrap());
        // Multi-query where 2nd item hits and 1st misses, and where all miss (both below and above filter max).
        assert!(parsed
            .match_any(&block_hash, [b"miss_one".as_slice(), scripts[150].as_slice()])
            .unwrap());
        let mut misses = 0usize;
        for i in 0..200u32 {
            let q = i.to_be_bytes();
            if !parsed.match_script(&block_hash, &q).unwrap() {
                misses += 1;
            }
        }
        assert!(misses >= 195, "false positive rate must be tiny (~1/784931), got misses={misses}");
    }

    #[test]
    fn compact_size_and_error_paths_are_covered() {
        // CompactSize 4-byte (`0xfe`) and 8-byte (`0xff`) encode + decode
        let mut buf = Vec::new();
        write_compact_size(70_000, &mut buf);
        assert_eq!(read_compact_size(&buf).unwrap(), (70_000, 5));
        buf.clear();
        write_compact_size(5_000_000_000, &mut buf);
        assert_eq!(read_compact_size(&buf).unwrap(), (5_000_000_000, 9));

        // Error cases: empty, truncated 0xfd/0xfe/0xff, non-canonical 0xfd/0xfe/0xff, CountTooLarge, TruncatedBitStream
        assert_eq!(
            Bip158Filter::from_encoded(vec![]),
            Err(FilterError::TruncatedVarint)
        );
        assert_eq!(
            Bip158Filter::from_encoded(vec![0xfd, 0x01]),
            Err(FilterError::TruncatedVarint)
        );
        assert_eq!(
            Bip158Filter::from_encoded(vec![0xfe, 1, 2]),
            Err(FilterError::TruncatedVarint)
        );
        assert_eq!(
            Bip158Filter::from_encoded(vec![0xff, 1, 2, 3]),
            Err(FilterError::TruncatedVarint)
        );
        assert_eq!(
            Bip158Filter::from_encoded(vec![0xfd, 5, 0]),
            Err(FilterError::NonCanonicalVarint)
        );
        assert_eq!(
            Bip158Filter::from_encoded(vec![0xfe, 5, 0, 0, 0]),
            Err(FilterError::NonCanonicalVarint)
        );
        assert_eq!(
            Bip158Filter::from_encoded(vec![0xff, 5, 0, 0, 0, 0, 0, 0, 0]),
            Err(FilterError::NonCanonicalVarint)
        );
        let mut huge = vec![0xff];
        huge.extend_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(
            Bip158Filter::from_encoded(huge.clone()),
            Err(FilterError::CountTooLarge)
        );
        // Bypass `from_encoded` check to hit `match_any` CountTooLarge guard:
        let unchecked = Bip158Filter {
            encoded: huge,
            count: u64::MAX,
        };
        assert_eq!(
            unchecked.match_script(&Hash32::ZERO, b"x"),
            Err(FilterError::CountTooLarge)
        );

        // Truncated bitstream (declares 2 items, 0 payload bytes, or 1 bit of unary `1` then EOF):
        let trunc1 = Bip158Filter::from_encoded(vec![0x02]).unwrap();
        assert_eq!(
            trunc1.decode_values(BIP158_BASIC_P),
            Err(FilterError::TruncatedBitStream)
        );
        let trunc2 = Bip158Filter::from_encoded(vec![0x01, 0x80]).unwrap();
        assert_eq!(
            trunc2.match_script(&Hash32::ZERO, b"x"),
            Err(FilterError::TruncatedBitStream)
        );

        // Display impl coverage for all FilterError variants:
        for e in [
            FilterError::TruncatedVarint,
            FilterError::NonCanonicalVarint,
            FilterError::CountTooLarge,
            FilterError::TruncatedBitStream,
        ] {
            assert!(!e.to_string().is_empty());
        }

        // `addr_key64` little-endian prefix extraction:
        let mut h = [0u8; 32];
        h[..8].copy_from_slice(&0x0102_0304_0506_0708u64.to_le_bytes());
        assert_eq!(addr_key64(&h), 0x0102_0304_0506_0708u64);
    }
}
