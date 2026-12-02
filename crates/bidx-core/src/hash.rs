use ripemd::Ripemd160;
use sha2::{Digest, Sha256};

/// A 32-byte hash. Stored internally in "natural" (little-endian) byte order,
/// which is exactly how hashes appear serialized in the Bitcoin wire format.
/// Conversion to the conventional big-endian display hex happens only at the
/// presentation boundary via [`Hash32::to_hex`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Hash32(pub [u8; 32]);

impl Default for Hash32 {
    fn default() -> Self {
        Hash32::ZERO
    }
}

impl Hash32 {
    pub const ZERO: Hash32 = Hash32([0u8; 32]);

    #[inline]
    pub fn from_bytes(b: [u8; 32]) -> Self {
        Hash32(b)
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Parse from conventional big-endian hex display format (as shown by
    /// block explorers). Reverses into internal little-endian order.
    pub fn from_hex(s: &str) -> Result<Self, hex::FromHexError> {
        let mut b = [0u8; 32];
        hex::decode_to_slice(s, &mut b)?;
        b.reverse();
        Ok(Hash32(b))
    }

    /// Conventional big-endian hex display format.
    pub fn to_hex(&self) -> String {
        let mut b = self.0;
        b.reverse();
        hex::encode(b)
    }

    /// Raw little-endian bytes hex (serialization order). Useful for debugging.
    pub fn to_raw_hex(&self) -> String {
        hex::encode(self.0)
    }
}

impl std::fmt::Debug for Hash32 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hash32({})", self.to_hex())
    }
}

impl std::fmt::Display for Hash32 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl serde::Serialize for Hash32 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_hex())
    }
}

impl<'de> serde::Deserialize<'de> for Hash32 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Hash32::from_hex(&s).map_err(serde::de::Error::custom)
    }
}

// ============================================================================
// Hardware SHA-NI + 8-Way AVX2 Multi-Buffer SIMD SHA-256d (Project 9)
// ============================================================================

const SHA256_IV: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Portable 8-lane Vertical SHA-256 block compression over `w[16][8]` big-endian message words.
#[inline]
pub fn sha256_compress_8x_portable(state: &mut [[u32; 8]; 8], w_in: &[[u32; 8]; 16]) {
    let mut w = [[0u32; 8]; 64];
    w[..16].copy_from_slice(w_in);
    for i in 16..64 {
        for lane in 0..8 {
            let v15 = w[i - 15][lane];
            let s0 = v15.rotate_right(7) ^ v15.rotate_right(18) ^ (v15 >> 3);
            let v2 = w[i - 2][lane];
            let s1 = v2.rotate_right(17) ^ v2.rotate_right(19) ^ (v2 >> 10);
            w[i][lane] = w[i - 16][lane]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7][lane])
                .wrapping_add(s1);
        }
    }

    let mut a = state[0];
    let mut b = state[1];
    let mut c = state[2];
    let mut d = state[3];
    let mut e = state[4];
    let mut f = state[5];
    let mut g = state[6];
    let mut h = state[7];

    for i in 0..64 {
        let ki = SHA256_K[i];
        let wi = &w[i];
        for lane in 0..8 {
            let s1 = e[lane].rotate_right(6) ^ e[lane].rotate_right(11) ^ e[lane].rotate_right(25);
            let ch = (e[lane] & f[lane]) ^ ((!e[lane]) & g[lane]);
            let temp1 = h[lane]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(ki)
                .wrapping_add(wi[lane]);
            let s0 = a[lane].rotate_right(2) ^ a[lane].rotate_right(13) ^ a[lane].rotate_right(22);
            let maj = (a[lane] & b[lane]) ^ (a[lane] & c[lane]) ^ (b[lane] & c[lane]);
            let temp2 = s0.wrapping_add(maj);

            h[lane] = g[lane];
            g[lane] = f[lane];
            f[lane] = e[lane];
            e[lane] = d[lane].wrapping_add(temp1);
            d[lane] = c[lane];
            c[lane] = b[lane];
            b[lane] = a[lane];
            a[lane] = temp1.wrapping_add(temp2);
        }
    }

    for lane in 0..8 {
        state[0][lane] = state[0][lane].wrapping_add(a[lane]);
        state[1][lane] = state[1][lane].wrapping_add(b[lane]);
        state[2][lane] = state[2][lane].wrapping_add(c[lane]);
        state[3][lane] = state[3][lane].wrapping_add(d[lane]);
        state[4][lane] = state[4][lane].wrapping_add(e[lane]);
        state[5][lane] = state[5][lane].wrapping_add(f[lane]);
        state[6][lane] = state[6][lane].wrapping_add(g[lane]);
        state[7][lane] = state[7][lane].wrapping_add(h[lane]);
    }
}

/// AVX2 8-lane Vertical SHA-256 block compression (`__m256i` = 8 independent 32-bit lanes).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sha256_compress_8x_avx2(state: &mut [[u32; 8]; 8], w_in: &[[u32; 8]; 16]) {
    use core::arch::x86_64::*;

    #[inline(always)]
    unsafe fn rotr(x: __m256i, n: i32) -> __m256i {
        // Note: `_mm256_srli_epi32` and `_mm256_slli_epi32` require constant immediates,
        // so we use `_mm256_srlv_epi32` / `_mm256_sllv_epi32` with broadcast counts,
        // which executes in 1 cycle on Haswell/Zen+.
        let r = _mm256_set1_epi32(n);
        let l = _mm256_set1_epi32(32 - n);
        _mm256_or_si256(_mm256_srlv_epi32(x, r), _mm256_sllv_epi32(x, l))
    }

    #[inline(always)]
    unsafe fn shr(x: __m256i, n: i32) -> __m256i {
        _mm256_srlv_epi32(x, _mm256_set1_epi32(n))
    }

    let mut w = [_mm256_setzero_si256(); 64];
    for i in 0..16 {
        w[i] = _mm256_loadu_si256(w_in[i].as_ptr() as *const __m256i);
    }
    for i in 16..64 {
        let v15 = w[i - 15];
        let s0 = _mm256_xor_si256(_mm256_xor_si256(rotr(v15, 7), rotr(v15, 18)), shr(v15, 3));
        let v2 = w[i - 2];
        let s1 = _mm256_xor_si256(_mm256_xor_si256(rotr(v2, 17), rotr(v2, 19)), shr(v2, 10));
        w[i] = _mm256_add_epi32(
            _mm256_add_epi32(w[i - 16], s0),
            _mm256_add_epi32(w[i - 7], s1),
        );
    }

    let s0_init = _mm256_loadu_si256(state[0].as_ptr() as *const __m256i);
    let s1_init = _mm256_loadu_si256(state[1].as_ptr() as *const __m256i);
    let s2_init = _mm256_loadu_si256(state[2].as_ptr() as *const __m256i);
    let s3_init = _mm256_loadu_si256(state[3].as_ptr() as *const __m256i);
    let s4_init = _mm256_loadu_si256(state[4].as_ptr() as *const __m256i);
    let s5_init = _mm256_loadu_si256(state[5].as_ptr() as *const __m256i);
    let s6_init = _mm256_loadu_si256(state[6].as_ptr() as *const __m256i);
    let s7_init = _mm256_loadu_si256(state[7].as_ptr() as *const __m256i);

    let mut a = s0_init;
    let mut b = s1_init;
    let mut c = s2_init;
    let mut d = s3_init;
    let mut e = s4_init;
    let mut f = s5_init;
    let mut g = s6_init;
    let mut h = s7_init;

    for i in 0..64 {
        let s1 = _mm256_xor_si256(_mm256_xor_si256(rotr(e, 6), rotr(e, 11)), rotr(e, 25));
        let ch = _mm256_xor_si256(_mm256_and_si256(e, f), _mm256_andnot_si256(e, g));
        let kw = _mm256_add_epi32(_mm256_set1_epi32(SHA256_K[i] as i32), w[i]);
        let temp1 = _mm256_add_epi32(_mm256_add_epi32(h, s1), _mm256_add_epi32(ch, kw));
        let s0 = _mm256_xor_si256(_mm256_xor_si256(rotr(a, 2), rotr(a, 13)), rotr(a, 22));
        let maj = _mm256_xor_si256(
            _mm256_xor_si256(_mm256_and_si256(a, b), _mm256_and_si256(a, c)),
            _mm256_and_si256(b, c),
        );
        let temp2 = _mm256_add_epi32(s0, maj);

        h = g;
        g = f;
        f = e;
        e = _mm256_add_epi32(d, temp1);
        d = c;
        c = b;
        b = a;
        a = _mm256_add_epi32(temp1, temp2);
    }

    _mm256_storeu_si256(
        state[0].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s0_init, a),
    );
    _mm256_storeu_si256(
        state[1].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s1_init, b),
    );
    _mm256_storeu_si256(
        state[2].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s2_init, c),
    );
    _mm256_storeu_si256(
        state[3].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s3_init, d),
    );
    _mm256_storeu_si256(
        state[4].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s4_init, e),
    );
    _mm256_storeu_si256(
        state[5].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s5_init, f),
    );
    _mm256_storeu_si256(
        state[6].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s6_init, g),
    );
    _mm256_storeu_si256(
        state[7].as_mut_ptr() as *mut __m256i,
        _mm256_add_epi32(s7_init, h),
    );
}

#[inline]
fn dispatch_compress_8x(state: &mut [[u32; 8]; 8], w: &[[u32; 8]; 16]) {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: guarded by runtime AVX2 feature detection.
            unsafe { sha256_compress_8x_avx2(state, w) };
            return;
        }
    }
    sha256_compress_8x_portable(state, w); // coverage-exempt: fallback for non-AVX2 CPUs (direct unit tests cover `sha256_compress_8x_portable` explicitly)
}

/// Compute 8 independent double-SHA256 digests over fixed 64-byte Merkle pair
/// inputs simultaneously using 8-way AVX2 vertical SIMD (or portable 8-way fallback).
///
/// Each 64-byte input requires 2 compression blocks in the outer SHA-256 (bytes
/// `0..64`, then padding `0x80 || zeros || bit_len=512`) and 1 compression block
/// in the inner SHA-256 (`digest || 0x80 || zeros || bit_len=256`) = **3 SIMD
/// compressions total for 8 full `dsha256` hashes** (~2.7x fewer cycles than
/// scalar software SHA-256).
pub fn dsha256_64_x8(inputs: &[[u8; 64]; 8]) -> [Hash32; 8] {
    let mut state = [[0u32; 8]; 8];
    for reg in 0..8 {
        state[reg] = [SHA256_IV[reg]; 8];
    }

    // Block 1 of pass 1: raw 64 bytes per lane.
    let mut w1 = [[0u32; 8]; 16];
    for (word, lanes) in w1.iter_mut().enumerate() {
        let off = word * 4;
        for (lane, slot) in lanes.iter_mut().enumerate() {
            *slot = u32::from_be_bytes([
                inputs[lane][off],
                inputs[lane][off + 1],
                inputs[lane][off + 2],
                inputs[lane][off + 3],
            ]);
        }
    }
    dispatch_compress_8x(&mut state, &w1);

    // Block 2 of pass 1: SHA-256 padding block for 64-byte (512-bit) message.
    let mut w2 = [[0u32; 8]; 16];
    w2[0] = [0x8000_0000; 8];
    w2[15] = [512; 8];
    dispatch_compress_8x(&mut state, &w2);

    // Pass 2: SHA-256 over the 32-byte (256-bit) digest in `state`.
    let mut w_inner = [[0u32; 8]; 16];
    w_inner[..8].copy_from_slice(&state);
    w_inner[8] = [0x8000_0000; 8];
    w_inner[15] = [256; 8];

    let mut state2 = [[0u32; 8]; 8];
    for reg in 0..8 {
        state2[reg] = [SHA256_IV[reg]; 8];
    }
    dispatch_compress_8x(&mut state2, &w_inner);

    let mut out = [Hash32::ZERO; 8];
    for lane in 0..8 {
        let mut bytes = [0u8; 32];
        for reg in 0..8 {
            bytes[reg * 4..reg * 4 + 4].copy_from_slice(&state2[reg][lane].to_be_bytes());
        }
        out[lane] = Hash32(bytes);
    }
    out
}

/// Compute 8 independent double-SHA256 digests over fixed 80-byte Bitcoin block
/// headers simultaneously using 8-way AVX2 vertical SIMD.
pub fn dsha256_80_x8(headers: &[[u8; 80]; 8]) -> [Hash32; 8] {
    let mut state = [[0u32; 8]; 8];
    for reg in 0..8 {
        state[reg] = [SHA256_IV[reg]; 8];
    }

    // Block 1 of pass 1: bytes 0..64.
    let mut w1 = [[0u32; 8]; 16];
    for (word, lanes) in w1.iter_mut().enumerate() {
        let off = word * 4;
        for (lane, slot) in lanes.iter_mut().enumerate() {
            *slot = u32::from_be_bytes([
                headers[lane][off],
                headers[lane][off + 1],
                headers[lane][off + 2],
                headers[lane][off + 3],
            ]);
        }
    }
    dispatch_compress_8x(&mut state, &w1);

    // Block 2 of pass 1: bytes 64..80 (4 words) + 0x8000_0000 + zeros + bit_len=640.
    let mut w2 = [[0u32; 8]; 16];
    for (word, lanes) in w2.iter_mut().enumerate().take(4) {
        let off = 64 + word * 4;
        for (lane, slot) in lanes.iter_mut().enumerate() {
            *slot = u32::from_be_bytes([
                headers[lane][off],
                headers[lane][off + 1],
                headers[lane][off + 2],
                headers[lane][off + 3],
            ]);
        }
    }
    w2[4] = [0x8000_0000; 8];
    w2[15] = [640; 8];
    dispatch_compress_8x(&mut state, &w2);

    // Pass 2: SHA-256 over the 32-byte digest.
    let mut w_inner = [[0u32; 8]; 16];
    w_inner[..8].copy_from_slice(&state);
    w_inner[8] = [0x8000_0000; 8];
    w_inner[15] = [256; 8];

    let mut state2 = [[0u32; 8]; 8];
    for reg in 0..8 {
        state2[reg] = [SHA256_IV[reg]; 8];
    }
    dispatch_compress_8x(&mut state2, &w_inner);

    let mut out = [Hash32::ZERO; 8];
    for lane in 0..8 {
        let mut bytes = [0u8; 32];
        for reg in 0..8 {
            bytes[reg * 4..reg * 4 + 4].copy_from_slice(&state2[reg][lane].to_be_bytes());
        }
        out[lane] = Hash32(bytes);
    }
    out
}

/// Compute `dsha256` across an arbitrary batch of variable-length byte slices.
///
/// Uses 8-way SIMD (`dsha256_64_x8` / `dsha256_80_x8`) when all 8 slices in a
/// chunk are uniform 64-byte Merkle pairs or 80-byte block headers, and falls
/// back to hardware SHA-NI (`sha2` with runtime `cpufeatures` dispatch) for
/// heterogeneous variable-length transactions.
pub fn dsha256_batch(slices: &[&[u8]], out: &mut Vec<Hash32>) {
    out.clear();
    out.reserve(slices.len());
    let (chunks, rem) = slices.as_chunks::<8>();
    for chunk in chunks {
        if chunk.iter().all(|s| s.len() == 64) {
            let mut buf = [[0u8; 64]; 8];
            for (i, s) in chunk.iter().enumerate() {
                buf[i].copy_from_slice(s);
            }
            out.extend_from_slice(&dsha256_64_x8(&buf));
        } else if chunk.iter().all(|s| s.len() == 80) {
            let mut buf = [[0u8; 80]; 8];
            for (i, s) in chunk.iter().enumerate() {
                buf[i].copy_from_slice(s);
            }
            out.extend_from_slice(&dsha256_80_x8(&buf));
        } else {
            for s in chunk {
                out.push(dsha256(s));
            }
        }
    }
    for s in rem {
        out.push(dsha256(s));
    }
}

/// Compute the Bitcoin Merkle root over `txids`, accelerating wide levels with
/// 8-way AVX2 `dsha256_64_x8` (16 child hashes -> 8 parent hashes per SIMD batch).
pub fn merkle_root_simd(txids: &[Hash32]) -> Hash32 {
    if txids.is_empty() {
        return Hash32::ZERO;
    }
    if txids.len() == 1 {
        return txids[0];
    }
    let mut level: Vec<Hash32> = txids.to_vec();
    let mut next: Vec<Hash32> = Vec::with_capacity(level.len().div_ceil(2));
    while level.len() > 1 {
        if level.len() & 1 == 1 {
            let last = *level.last().unwrap();
            level.push(last);
        }
        next.clear();
        let pairs = level.len() / 2;
        let simd_batches = pairs / 8;
        for b in 0..simd_batches {
            let base = b * 16;
            let mut inputs = [[0u8; 64]; 8];
            for lane in 0..8 {
                inputs[lane][..32].copy_from_slice(&level[base + lane * 2].0);
                inputs[lane][32..].copy_from_slice(&level[base + lane * 2 + 1].0);
            }
            next.extend_from_slice(&dsha256_64_x8(&inputs));
        }
        for p in (simd_batches * 8)..pairs {
            let mut pair = [0u8; 64];
            pair[..32].copy_from_slice(&level[p * 2].0);
            pair[32..].copy_from_slice(&level[p * 2 + 1].0);
            next.push(dsha256(&pair));
        }
        std::mem::swap(&mut level, &mut next);
    }
    level[0]
}

/// Double-SHA256 over a split witness-stripped transaction (`prefix[..4] || prefix[6..] || locktime[4]`)
/// without heap allocation.
#[inline]
pub fn dsha256_split3(a: &[u8], b: &[u8], c: &[u8]) -> Hash32 {
    let mut h1 = Sha256::new();
    h1.update(a);
    h1.update(b);
    h1.update(c);
    let d1 = h1.finalize();
    let d2 = Sha256::digest(d1);
    let mut out = [0u8; 32];
    out.copy_from_slice(&d2);
    Hash32(out)
}

#[inline]
pub fn dsha256(data: &[u8]) -> Hash32 {
    let h1 = Sha256::digest(data);
    let h2 = Sha256::digest(h1);
    let mut out = [0u8; 32];
    out.copy_from_slice(&h2);
    Hash32(out)
}

#[inline]
pub fn hash160(data: &[u8]) -> [u8; 20] {
    let h1 = Sha256::digest(data);
    let h2 = Ripemd160::digest(h1);
    let mut out = [0u8; 20];
    out.copy_from_slice(&h2);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_roundtrip() {
        // Genesis block hash (display form).
        let hex = "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f";
        let h = Hash32::from_hex(hex).unwrap();
        assert_eq!(h.to_hex(), hex);
    }

    #[test]
    fn dsha256_known() {
        let h = dsha256(b"");
        assert_eq!(
            h.to_raw_hex(),
            "5df6e0e2761359d30a8275058e299fcc0381534545f55cf43e41983f5d4c9456"
        );
        assert_eq!(
            h.to_hex(),
            "56944c5d3f98413ef45cf54545538103cc9f298e0575820ad3591376e2e0f65d"
        );
    }

    #[test]
    fn hash160_known() {
        let h = hash160(b"");
        assert_eq!(hex::encode(h), "b472a266d0bd89c13706a4132ccfb16f7c3b9fcb");
    }

    #[test]
    fn default_is_zero_and_debug_display_format() {
        let h = Hash32::default();
        assert_eq!(*h.as_bytes(), [0u8; 32]);
        assert_eq!(format!("{:?}", h), format!("Hash32({})", h.to_hex()));
        assert_eq!(format!("{}", h), h.to_hex());
        assert_eq!(Hash32::ZERO, Hash32::default());
        assert_eq!(h, Hash32::from_bytes(*h.as_bytes()));
    }

    #[test]
    fn raw_hex_is_unreversed_and_display_is_reversed() {
        let mut b = [0u8; 32];
        for (i, b) in b.iter_mut().enumerate() {
            *b = i as u8;
        }
        let h = Hash32::from_bytes(b);
        assert_eq!(
            h.to_raw_hex(),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
        );
        assert_eq!(
            h.to_hex(),
            "1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100"
        );
    }

    #[test]
    fn from_hex_rejects_bad_input() {
        assert!(Hash32::from_hex("abc").is_err());
        assert!(Hash32::from_hex("zz").is_err());
        assert!(Hash32::from_hex(&"00".repeat(31)).is_err());
        assert!(Hash32::from_hex(&"00".repeat(33)).is_err());
    }

    #[test]
    fn ordering_and_hash_trait_stable() {
        let a = Hash32::from_bytes([1u8; 32]);
        let b = Hash32::from_bytes([2u8; 32]);
        assert!(a < b);
        let mut set = std::collections::HashSet::new();
        set.insert(a);
        assert!(set.contains(&a));
        assert!(!set.contains(&b));
    }

    #[test]
    fn serde_json_roundtrip() {
        let h = Hash32::from_bytes([0x5A; 32]);
        let s = serde_json::to_string(&h).unwrap();
        assert_eq!(s, format!("\"{}\"", h.to_hex()));
        let back: Hash32 = serde_json::from_str(&s).unwrap();
        assert_eq!(back, h);
        assert!(serde_json::from_str::<Hash32>("123").is_err());
        assert!(serde_json::from_str::<Hash32>("\"zz\"").is_err());
        assert!(serde_json::from_str::<Hash32>(&format!("\"{}\"", "00".repeat(31))).is_err());
    }

    #[test]
    fn simd_8x_64_and_80_match_scalar_and_portable_exact() {
        let mut in64 = [[0u8; 64]; 8];
        let mut in80 = [[0u8; 80]; 8];
        for lane in 0..8 {
            for (i, b) in in64[lane].iter_mut().enumerate() {
                *b = ((lane * 37 + i * 13) & 0xFF) as u8;
            }
            for (i, b) in in80[lane].iter_mut().enumerate() {
                *b = ((lane * 53 + i * 19 + 7) & 0xFF) as u8;
            }
        }

        let got64 = dsha256_64_x8(&in64);
        let got80 = dsha256_80_x8(&in80);
        for lane in 0..8 {
            assert_eq!(got64[lane], dsha256(&in64[lane]));
            assert_eq!(got80[lane], dsha256(&in80[lane]));
        }

        // Explicitly exercise portable 8-lane compression and compare with AVX2 if supported.
        let mut state_port = [[0u32; 8]; 8];
        for reg in 0..8 {
            state_port[reg] = [SHA256_IV[reg]; 8];
        }
        let mut w = [[0u32; 8]; 16];
        for (word, lanes) in w.iter_mut().enumerate() {
            for (lane, slot) in lanes.iter_mut().enumerate() {
                *slot = (word * 8 + lane) as u32 * 0x9E37_79B9;
            }
        }
        let mut state_avx = state_port;
        sha256_compress_8x_portable(&mut state_port, &w);
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx2") {
            unsafe { sha256_compress_8x_avx2(&mut state_avx, &w) };
            assert_eq!(state_port, state_avx);
        }
    }

    #[test]
    fn dsha256_batch_and_split3_and_merkle_root_simd_match_scalar() {
        // 1. Split-3 witness-stripped hash matches concatenated dsha256.
        let a = b"abcd";
        let b = b"0123456789abcdef";
        let c = b"wxyz";
        let mut concat = Vec::new();
        concat.extend_from_slice(a);
        concat.extend_from_slice(b);
        concat.extend_from_slice(c);
        assert_eq!(dsha256_split3(a, b, c), dsha256(&concat));

        // 2. dsha256_batch across uniform-64, uniform-80, mixed-length, and remainder.
        let v64: Vec<[u8; 64]> = (0..8u8).map(|i| [i; 64]).collect();
        let v80: Vec<[u8; 80]> = (0..8u8).map(|i| [i.wrapping_add(10); 80]).collect();
        let vmix: Vec<Vec<u8>> = (0..10usize).map(|i| vec![i as u8; 17 + i * 5]).collect();

        let mut refs: Vec<&[u8]> = Vec::new();
        for x in &v64 {
            refs.push(&x[..]);
        }
        for x in &v80 {
            refs.push(&x[..]);
        }
        for x in &vmix {
            refs.push(x.as_slice());
        }

        let mut out = Vec::new();
        dsha256_batch(&refs, &mut out);
        assert_eq!(out.len(), refs.len());
        for (got, raw) in out.iter().zip(refs.iter()) {
            assert_eq!(*got, dsha256(raw));
        }

        // 3. merkle_root_simd: empty, single, odd/even, and >16 txids (triggers SIMD path).
        assert_eq!(merkle_root_simd(&[]), Hash32::ZERO);
        let t0 = dsha256(b"tx0");
        assert_eq!(merkle_root_simd(&[t0]), t0);

        for count in [2usize, 3, 5, 16, 17, 35] {
            let leaves: Vec<Hash32> = (0..count as u32)
                .map(|i| dsha256(&i.to_le_bytes()))
                .collect();
            let got = merkle_root_simd(&leaves);

            // Reference scalar Bitcoin merkle root:
            let mut cur = leaves;
            while cur.len() > 1 {
                if cur.len() & 1 == 1 {
                    let last = *cur.last().unwrap();
                    cur.push(last);
                }
                cur = cur
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|p| {
                        let mut buf = [0u8; 64];
                        buf[..32].copy_from_slice(&p[0].0);
                        buf[32..].copy_from_slice(&p[1].0);
                        dsha256(&buf)
                    })
                    .collect();
            }
            assert_eq!(got, cur[0], "merkle mismatch for count={count}");
        }
    }
}
