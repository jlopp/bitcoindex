//! Zero-RPC local `blkNNNNN.dat` raw block & transaction reader with native Linux `io_uring`
//! batched NVMe prefetching (Projects 8 & 17).
//!
//! Eliminates `bitcoind -txindex=1` and JSON-RPC round-trips (`getrawtransaction`,
//! `getblock(..., 0)`) when serving `GET /tx/:txid/hex`, `GET /tx/:txid/raw`,
//! `GET /block/:hash/raw`, Esplora `/address/:addr/txs` (25-tx pages), and Electrum
//! `blockchain.transaction.get` batches:
//!
//! 1. ClickHouse `blocks` stores `(blk_file_id, blk_data_offset, size)` and
//!    `transactions` stores `(tx_offset, size)`.
//! 2. [`RawChainReader`] holds an LRU pool of open read-only file descriptors
//!    for `blkNNNNN.dat` plus the optional 8-byte `xor.dat` obfuscation key.
//! 3. Single-item lookups perform a direct kernel `pread64` (`FileExt::read_exact_at`).
//! 4. Multi-item batch lookups ([`RawChainReader::read_slices_batch`]) submit up to 64
//!    concurrent `IORING_OP_READ` SQEs in a **single** `io_uring_enter` syscall on Linux
//!    x86_64/aarch64 (keeping the NVMe hardware submission queue deep), with automatic
//!    zero-overhead fallback to `pread64` when `io_uring` is restricted by container seccomp
//!    or on short/partial reads.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;

/// Default max open `blkNNNNN.dat` file descriptors cached by [`RawChainReader`].
pub const DEFAULT_MAX_OPEN_BLK_FILES: usize = 64;

#[derive(Debug, Error)]
pub enum RawReadError {
    #[error("blk file id unavailable (block ingested without local blk*.dat location)")]
    NoLocalBlkLocation,
    #[error("failed to read {path} at offset {offset} (len {len}): {source}")]
    Io {
        path: PathBuf,
        offset: u64,
        len: usize,
        #[source]
        source: std::io::Error,
    },
}

/// One positional `(blk_file_id, byte_offset, byte_len)` read request in a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawSliceReq {
    pub file_id: u32,
    pub offset: u64,
    pub len: u32,
}

/// Open blk-file descriptors in least-recently-used order.
type FdLru = Mutex<(VecDeque<u32>, FxHashMap<u32, Arc<File>>)>;

/// Thread-safe, zero-RPC `pread` + Linux `io_uring` reader over a local Bitcoin Core `blocks/` directory.
pub struct RawChainReader {
    blocks_dir: PathBuf,
    xor_key: Option<[u8; 8]>,
    max_open_files: usize,
    fds: FdLru,
    #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
    uring_pool: Mutex<Vec<linux_uring::UringBatchEngine>>,
}

impl RawChainReader {
    /// Create a reader rooted at `blocks_dir`, auto-loading `xor.dat` if present.
    pub fn open(blocks_dir: impl Into<PathBuf>) -> Self {
        Self::open_with_cap(blocks_dir, DEFAULT_MAX_OPEN_BLK_FILES)
    }

    /// Create a reader with an explicit descriptor-LRU cap (`>= 1`).
    pub fn open_with_cap(blocks_dir: impl Into<PathBuf>, max_open_files: usize) -> Self {
        let blocks_dir = blocks_dir.into();
        let xor_key = read_xor_key(&blocks_dir);
        let cap = max_open_files.max(1);
        Self {
            blocks_dir,
            xor_key,
            max_open_files: cap,
            fds: Mutex::new((VecDeque::with_capacity(cap), FxHashMap::default())),
            #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
            uring_pool: Mutex::new(Vec::new()),
        }
    }

    #[inline]
    pub fn blocks_dir(&self) -> &Path {
        &self.blocks_dir
    }

    #[inline]
    pub fn has_xor_key(&self) -> bool {
        self.xor_key.is_some()
    }

    /// Returns `true` when the kernel accepted `io_uring_setup` and batched SQE submission is active.
    pub fn has_io_uring(&self) -> bool {
        #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            let mut pool = self.uring_pool.lock();
            if let Some(ring) = pool.pop() {
                pool.push(ring);
                return true;
            }
            if let Some(ring) = linux_uring::UringBatchEngine::new(linux_uring::URING_ENTRIES) {
                pool.push(ring);
                return true;
            }
            false
        }
        #[cfg(not(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64"))))]
        {
            false
        }
    }

    fn get_fd(&self, file_id: u32) -> Result<(Arc<File>, PathBuf), RawReadError> {
        let path = self.blocks_dir.join(format!("blk{file_id:05}.dat"));
        {
            let g = self.fds.lock();
            if let Some(f) = g.1.get(&file_id) {
                return Ok((Arc::clone(f), path));
            }
        }
        let file = File::open(&path).map_err(|source| RawReadError::Io {
            path: path.clone(),
            offset: 0,
            len: 0,
            source,
        })?;
        let arc = Arc::new(file);
        let mut evicted = Vec::new();
        {
            let mut g = self.fds.lock();
            if let Some(existing) = g.1.get(&file_id) {
                return Ok((Arc::clone(existing), path));
            }
            while g.0.len() >= self.max_open_files {
                if let Some(old_id) = g.0.pop_front() {
                    evicted.extend(g.1.remove(&old_id));
                }
            }
            g.0.push_back(file_id);
            g.1.insert(file_id, Arc::clone(&arc));
        }
        drop(evicted);
        Ok((arc, path))
    }

    /// Read `len` decoded bytes from `blk{file_id:05}.dat` at exact byte `offset`.
    pub fn read_slice(
        &self,
        file_id: u32,
        offset: u64,
        len: u32,
    ) -> Result<Vec<u8>, RawReadError> {
        if file_id == u32::MAX {
            return Err(RawReadError::NoLocalBlkLocation);
        }
        let len_usize = len as usize;
        if len_usize == 0 {
            return Ok(Vec::new());
        }
        let (file, path) = self.get_fd(file_id)?;
        let mut buf = vec![0u8; len_usize];
        read_exact_at(&file, &mut buf, offset).map_err(|source| RawReadError::Io {
            path,
            offset,
            len: len_usize,
            source,
        })?;
        if let Some(ref key) = self.xor_key {
            xor_decode_at_offset(&mut buf, key, offset as usize);
        }
        Ok(buf)
    }

    /// Read a batch of positional slices concurrently (Project 17).
    ///
    /// On Linux x86_64/aarch64, submits up to 64 `IORING_OP_READ` SQEs per `io_uring_enter`
    /// syscall so NVMe random reads execute in parallel inside the kernel block layer, then
    /// XOR-unwraps all buffers in L1 cache. Automatically falls back to `pread64` for any
    /// partial read or when `io_uring` is disabled by kernel policy.
    pub fn read_slices_batch(&self, reqs: &[RawSliceReq]) -> Result<Vec<Vec<u8>>, RawReadError> {
        if reqs.is_empty() {
            return Ok(Vec::new());
        }
        if reqs.len() == 1 {
            return Ok(vec![self.read_slice(
                reqs[0].file_id,
                reqs[0].offset,
                reqs[0].len,
            )?]);
        }

        for r in reqs {
            if r.file_id == u32::MAX {
                return Err(RawReadError::NoLocalBlkLocation);
            }
        }

        #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            let ring_opt = {
                let mut pool = self.uring_pool.lock();
                pool.pop()
                    .or_else(|| linux_uring::UringBatchEngine::new(linux_uring::URING_ENTRIES))
            };
            if let Some(mut ring) = ring_opt {
                let res = self.read_slices_via_uring(&mut ring, reqs);
                let mut pool = self.uring_pool.lock();
                if pool.len() < 16 {
                    pool.push(ring);
                }
                return res;
            }
        }

        self.read_slices_fallback(reqs)
    }

    fn read_slices_fallback(&self, reqs: &[RawSliceReq]) -> Result<Vec<Vec<u8>>, RawReadError> {
        let mut out = Vec::with_capacity(reqs.len());
        for r in reqs {
            out.push(self.read_slice(r.file_id, r.offset, r.len)?);
        }
        Ok(out)
    }

    #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
    fn read_slices_via_uring(
        &self,
        ring: &mut linux_uring::UringBatchEngine,
        reqs: &[RawSliceReq],
    ) -> Result<Vec<Vec<u8>>, RawReadError> {
        use std::os::unix::io::AsRawFd;

        let mut out: Vec<Vec<u8>> = reqs.iter().map(|r| vec![0u8; r.len as usize]).collect();
        let mut files: Vec<Option<(Arc<File>, PathBuf)>> = Vec::with_capacity(reqs.len());
        for r in reqs {
            if r.len == 0 {
                files.push(None);
            } else {
                files.push(Some(self.get_fd(r.file_id)?));
            }
        }

        let mut start = 0usize;
        while start < reqs.len() {
            let end = (start + linux_uring::URING_ENTRIES as usize).min(reqs.len());
            let mut submitted_indices = Vec::with_capacity(end - start);
            for idx in start..end {
                if let Some((ref f, _)) = files[idx] {
                    let buf = &mut out[idx];
                    // SAFETY: `buf` remains exclusively borrowed and pinned on heap across `submit_and_wait`,
                    // and `f` (`Arc<File>`) stays open in `files` until all CQEs complete.
                    unsafe {
                        ring.push_read(
                            idx as u64,
                            f.as_raw_fd(),
                            buf.as_mut_ptr(),
                            buf.len() as u32,
                            reqs[idx].offset,
                        );
                    }
                    submitted_indices.push(idx);
                }
            }

            if !submitted_indices.is_empty() {
                match ring.submit_and_wait(submitted_indices.len() as u32) {
                    Ok(cqes) => {
                        for (user_data, res) in cqes {
                            let idx = user_data as usize;
                            let expected = reqs[idx].len as i32;
                            if res != expected {
                                // Short read or kernel error (`res < 0`): fall back to `read_exact_at`
                                // which either completes short reads cleanly or returns the exact `Io` error.
                                let (ref f, ref path) = files[idx].as_ref().expect("open file");
                                read_exact_at(f, &mut out[idx], reqs[idx].offset).map_err(
                                    |source| RawReadError::Io {
                                        path: path.clone(),
                                        offset: reqs[idx].offset,
                                        len: reqs[idx].len as usize,
                                        source,
                                    },
                                )?;
                            }
                        }
                    }
                    Err(_) => {
                        for idx in submitted_indices {
                            let (ref f, ref path) = files[idx].as_ref().expect("open file");
                            read_exact_at(f, &mut out[idx], reqs[idx].offset).map_err(
                                |source| RawReadError::Io {
                                    path: path.clone(),
                                    offset: reqs[idx].offset,
                                    len: reqs[idx].len as usize,
                                    source,
                                },
                            )?;
                        }
                    }
                }
            }
            start = end;
        }

        if let Some(ref key) = self.xor_key {
            for (idx, buf) in out.iter_mut().enumerate() {
                if !buf.is_empty() {
                    xor_decode_at_offset(buf, key, reqs[idx].offset as usize);
                }
            }
        }
        Ok(out)
    }

    /// Read a full raw serialized block (`80-byte header + varint + txs`).
    #[inline]
    pub fn read_raw_block(
        &self,
        blk_file_id: u32,
        blk_data_offset: u64,
        block_size: u32,
    ) -> Result<Vec<u8>, RawReadError> {
        self.read_slice(blk_file_id, blk_data_offset, block_size)
    }

    /// Read a standalone raw serialized transaction directly from its block record.
    #[inline]
    pub fn read_raw_tx(
        &self,
        blk_file_id: u32,
        blk_data_offset: u64,
        tx_offset: u32,
        tx_size: u32,
    ) -> Result<Vec<u8>, RawReadError> {
        self.read_slice(blk_file_id, blk_data_offset + tx_offset as u64, tx_size)
    }

    /// Read multiple standalone raw serialized transactions in one batched `io_uring` / `pread` pass.
    pub fn read_raw_txs_batch(
        &self,
        positions: &[(u32, u64, u32, u32)],
    ) -> Result<Vec<Vec<u8>>, RawReadError> {
        let reqs: Vec<RawSliceReq> = positions
            .iter()
            .map(|&(fid, blk_off, tx_off, tx_len)| RawSliceReq {
                file_id: fid,
                offset: blk_off + tx_off as u64,
                len: tx_len,
            })
            .collect();
        self.read_slices_batch(&reqs)
    }
}

#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod linux_uring {
    use std::sync::atomic::{AtomicU32, Ordering};

    pub const URING_ENTRIES: u32 = 64;
    const SYS_IO_URING_SETUP: libc::c_long = 425;
    const SYS_IO_URING_ENTER: libc::c_long = 426;

    const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
    const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
    const IORING_OP_READ: u8 = 22;

    const IORING_OFF_SQ_RING: i64 = 0;
    const IORING_OFF_CQ_RING: i64 = 0x8000000;
    const IORING_OFF_SQES: i64 = 0x10000000;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoSqringOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        flags: u32,
        dropped: u32,
        array: u32,
        resv1: u32,
        user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoCqringOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        overflow: u32,
        cqes: u32,
        flags: u32,
        resv1: u32,
        user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoUringParams {
        sq_entries: u32,
        cq_entries: u32,
        flags: u32,
        sq_thread_cpu: u32,
        sq_thread_idle: u32,
        features: u32,
        wq_fd: u32,
        resv: [u32; 3],
        sq_off: IoSqringOffsets,
        cq_off: IoCqringOffsets,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct IoUringSqe {
        opcode: u8,
        flags: u8,
        ioprio: u16,
        fd: i32,
        off: u64,
        addr: u64,
        len: u32,
        rw_flags: u32,
        user_data: u64,
        buf_index: u16,
        personality: u16,
        splice_fd_in: i32,
        pad2: [u64; 2],
    }

    const _: () = assert!(std::mem::size_of::<IoUringSqe>() == 64);

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct IoUringCqe {
        user_data: u64,
        res: i32,
        flags: u32,
    }

    const _: () = assert!(std::mem::size_of::<IoUringCqe>() == 16);

    pub struct UringBatchEngine {
        ring_fd: i32,
        sq_ptr: *mut u8,
        sq_mmap_len: usize,
        cq_ptr: *mut u8,
        cq_mmap_len: usize,
        sqes_ptr: *mut IoUringSqe,
        sqes_mmap_len: usize,
        single_mmap: bool,
        sq_tail_off: usize,
        sq_mask: u32,
        sq_array_off: usize,
        cq_head_off: usize,
        cq_tail_off: usize,
        cq_mask: u32,
        cqes_off: usize,
        pending_sqes: u32,
    }

    // SAFETY: `UringBatchEngine` owns its kernel fd and mmaps exclusively and is checked out of a Mutex pool.
    unsafe impl Send for UringBatchEngine {}

    impl UringBatchEngine {
        pub fn new(entries: u32) -> Option<Self> {
            unsafe {
                let mut params = IoUringParams::default();
                let fd = libc::syscall(SYS_IO_URING_SETUP, entries, &mut params as *mut _) as i32;
                if fd < 0 {
                    return None;
                }

                let sq_len = params.sq_off.array as usize
                    + (params.sq_entries as usize) * std::mem::size_of::<u32>();
                let cq_len = params.cq_off.cqes as usize
                    + (params.cq_entries as usize) * std::mem::size_of::<IoUringCqe>();
                let single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
                let sq_mmap_len = if single_mmap {
                    sq_len.max(cq_len)
                } else {
                    sq_len
                };

                let sq_ptr = libc::mmap(
                    std::ptr::null_mut(),
                    sq_mmap_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    fd,
                    IORING_OFF_SQ_RING,
                );
                if sq_ptr == libc::MAP_FAILED {
                    libc::close(fd);
                    return None;
                }

                let (cq_ptr, cq_mmap_len) = if single_mmap {
                    (sq_ptr as *mut u8, 0)
                } else {
                    let p = libc::mmap(
                        std::ptr::null_mut(),
                        cq_len,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED | libc::MAP_POPULATE,
                        fd,
                        IORING_OFF_CQ_RING,
                    );
                    if p == libc::MAP_FAILED {
                        libc::munmap(sq_ptr, sq_mmap_len);
                        libc::close(fd);
                        return None;
                    }
                    (p as *mut u8, cq_len)
                };

                let sqes_mmap_len =
                    (params.sq_entries as usize) * std::mem::size_of::<IoUringSqe>();
                let sqes_raw = libc::mmap(
                    std::ptr::null_mut(),
                    sqes_mmap_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    fd,
                    IORING_OFF_SQES,
                );
                if sqes_raw == libc::MAP_FAILED {
                    if !single_mmap {
                        libc::munmap(cq_ptr as *mut libc::c_void, cq_mmap_len);
                    }
                    libc::munmap(sq_ptr, sq_mmap_len);
                    libc::close(fd);
                    return None;
                }

                let sq_mask = *(sq_ptr.cast::<u8>().add(params.sq_off.ring_mask as usize)
                    as *const u32);
                let cq_mask = *(cq_ptr.add(params.cq_off.ring_mask as usize) as *const u32);

                Some(Self {
                    ring_fd: fd,
                    sq_ptr: sq_ptr as *mut u8,
                    sq_mmap_len,
                    cq_ptr,
                    cq_mmap_len,
                    sqes_ptr: sqes_raw as *mut IoUringSqe,
                    sqes_mmap_len,
                    single_mmap,
                    sq_tail_off: params.sq_off.tail as usize,
                    sq_mask,
                    sq_array_off: params.sq_off.array as usize,
                    cq_head_off: params.cq_off.head as usize,
                    cq_tail_off: params.cq_off.tail as usize,
                    cq_mask,
                    cqes_off: params.cq_off.cqes as usize,
                    pending_sqes: 0,
                })
            }
        }

        pub unsafe fn push_read(
            &mut self,
            user_data: u64,
            fd: i32,
            buf: *mut u8,
            len: u32,
            offset: u64,
        ) {
            let tail_atom = &*(self.sq_ptr.add(self.sq_tail_off) as *const AtomicU32);
            let tail = tail_atom.load(Ordering::Relaxed);
            let idx = tail & self.sq_mask;
            let sqe = self.sqes_ptr.add(idx as usize);
            *sqe = IoUringSqe {
                opcode: IORING_OP_READ,
                flags: 0,
                ioprio: 0,
                fd,
                off: offset,
                addr: buf as u64,
                len,
                rw_flags: 0,
                user_data,
                buf_index: 0,
                personality: 0,
                splice_fd_in: 0,
                pad2: [0; 2],
            };
            let arr = self.sq_ptr.add(self.sq_array_off) as *mut u32;
            *arr.add(idx as usize) = idx;
            tail_atom.store(tail.wrapping_add(1), Ordering::Release);
            self.pending_sqes += 1;
        }

        pub fn submit_and_wait(&mut self, min_complete: u32) -> std::io::Result<Vec<(u64, i32)>> {
            let to_submit = self.pending_sqes;
            self.pending_sqes = 0;
            unsafe {
                loop {
                    let ret = libc::syscall(
                        SYS_IO_URING_ENTER,
                        self.ring_fd,
                        to_submit,
                        min_complete,
                        IORING_ENTER_GETEVENTS,
                        std::ptr::null::<libc::sigset_t>(),
                        std::mem::size_of::<libc::sigset_t>(),
                    );
                    if ret < 0 {
                        let err = std::io::Error::last_os_error();
                        if err.kind() == std::io::ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(err);
                    }
                    break;
                }

                let head_atom = &*(self.cq_ptr.add(self.cq_head_off) as *const AtomicU32);
                let tail_atom = &*(self.cq_ptr.add(self.cq_tail_off) as *const AtomicU32);
                let mut head = head_atom.load(Ordering::Relaxed);
                let tail = tail_atom.load(Ordering::Acquire);
                let cqes_base = self.cq_ptr.add(self.cqes_off) as *const IoUringCqe;

                let mut out = Vec::with_capacity(min_complete as usize);
                while head != tail {
                    let cqe = *cqes_base.add((head & self.cq_mask) as usize);
                    out.push((cqe.user_data, cqe.res));
                    head = head.wrapping_add(1);
                }
                head_atom.store(head, Ordering::Release);
                Ok(out)
            }
        }
    }

    impl Drop for UringBatchEngine {
        fn drop(&mut self) {
            unsafe {
                libc::munmap(self.sqes_ptr as *mut libc::c_void, self.sqes_mmap_len);
                if !self.single_mmap && self.cq_mmap_len > 0 {
                    libc::munmap(self.cq_ptr as *mut libc::c_void, self.cq_mmap_len);
                }
                libc::munmap(self.sq_ptr as *mut libc::c_void, self.sq_mmap_len);
                libc::close(self.ring_fd);
            }
        }
    }
}

fn read_xor_key(blocks_dir: &Path) -> Option<[u8; 8]> {
    let raw = std::fs::read(blocks_dir.join("xor.dat")).ok()?;
    let k: [u8; 8] = raw.try_into().ok()?;
    (k != [0u8; 8]).then_some(k)
}

#[inline]
fn xor_decode_at_offset(buf: &mut [u8], key: &[u8; 8], file_offset: usize) {
    let shift = file_offset & 7;
    let k64 = u64::from_le_bytes(*key).rotate_right((shift * 8) as u32);
    let (chunks, rem) = buf.as_chunks_mut::<8>();
    for c in chunks {
        *c = (u64::from_le_bytes(*c) ^ k64).to_le_bytes();
    }
    for (i, b) in rem.iter_mut().enumerate() {
        *b ^= key[(shift + i) & 7];
    }
}

#[cfg(unix)]
#[inline]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at(mut file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("bidx-rawchain-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn raw_chain_reader_preads_and_io_uring_batches_plain_and_xor_blocks_and_txs() {
        let dir = tmp_dir("plain_and_xor");
        let key = [0xAAu8, 0x55, 0x12, 0x34, 0x78, 0x9A, 0xBC, 0xDE];

        // Build synthetic blk00000.dat: 8-byte prefix + 80-byte header + 1-byte count + 37-byte tx0 + 53-byte tx1.
        let mut plain0 = Vec::new();
        plain0.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        let blk_size = 80 + 1 + 37 + 53;
        plain0.extend_from_slice(&(blk_size as u32).to_le_bytes());
        let header_bytes: Vec<u8> = (0..80u8).map(|i| i.wrapping_add(1)).collect();
        let tx0_bytes: Vec<u8> = (0..37u8).map(|i| i.wrapping_mul(3)).collect();
        let tx1_bytes: Vec<u8> = (0..53u8).map(|i| i.wrapping_mul(7).wrapping_add(9)).collect();
        plain0.extend_from_slice(&header_bytes);
        plain0.push(2u8); // varint tx_count = 2
        plain0.extend_from_slice(&tx0_bytes);
        plain0.extend_from_slice(&tx1_bytes);
        std::fs::write(dir.join("blk00000.dat"), &plain0).unwrap();

        // Plain reader (no xor.dat)
        let plain_reader = RawChainReader::open_with_cap(&dir, 1);
        assert_eq!(plain_reader.blocks_dir(), dir.as_path());
        assert!(!plain_reader.has_xor_key());
        let _ = plain_reader.has_io_uring();
        // Repeat `has_io_uring()` to cover the pooled-ring branch too.
        let _ = plain_reader.has_io_uring();
        assert_eq!(plain_reader.read_slice(0, 8, 0).unwrap(), Vec::<u8>::new());

        let got_blk = plain_reader.read_raw_block(0, 8, blk_size as u32).unwrap();
        assert_eq!(got_blk, &plain0[8..]);
        let got_tx0 = plain_reader.read_raw_tx(0, 8, 81, 37).unwrap();
        assert_eq!(got_tx0, tx0_bytes);
        let got_tx1 = plain_reader.read_raw_tx(0, 8, 81 + 37, 53).unwrap();
        assert_eq!(got_tx1, tx1_bytes);

        // Batch empty, 1-item, and 70-item (> URING_ENTRIES = 64, covering multi-chunk SQE ring wrap + len=0)
        assert_eq!(
            plain_reader.read_slices_batch(&[]).unwrap(),
            Vec::<Vec<u8>>::new()
        );
        assert_eq!(
            plain_reader.read_raw_txs_batch(&[(0, 8, 81, 37)]).unwrap(),
            vec![tx0_bytes.clone()]
        );
        let mut many_reqs = Vec::new();
        for i in 0..70usize {
            if i == 10 {
                many_reqs.push(RawSliceReq {
                    file_id: 0,
                    offset: 8,
                    len: 0,
                });
            } else if i % 2 == 0 {
                many_reqs.push(RawSliceReq {
                    file_id: 0,
                    offset: 8 + 81,
                    len: 37,
                });
            } else {
                many_reqs.push(RawSliceReq {
                    file_id: 0,
                    offset: 8 + 81 + 37,
                    len: 53,
                });
            }
        }
        let batch_out = plain_reader.read_slices_batch(&many_reqs).unwrap();
        assert_eq!(batch_out.len(), 70);
        for (i, b) in batch_out.iter().enumerate() {
            if i == 10 {
                assert!(b.is_empty());
            } else if i % 2 == 0 {
                assert_eq!(b, &tx0_bytes);
            } else {
                assert_eq!(b, &tx1_bytes);
            }
        }
        // Also cover explicit pread fallback directly:
        assert_eq!(
            plain_reader.read_slices_fallback(&many_reqs[..3]).unwrap()[0],
            tx0_bytes
        );

        // Second file blk00001.dat evicts blk00000.dat from cap=1 LRU cleanly, then cache-hits on repeat.
        std::fs::write(dir.join("blk00001.dat"), &plain0).unwrap();
        assert_eq!(plain_reader.read_raw_tx(1, 8, 81, 37).unwrap(), tx0_bytes);
        assert_eq!(plain_reader.read_raw_tx(1, 8, 81, 37).unwrap(), tx0_bytes);
        assert_eq!(plain_reader.read_raw_tx(0, 8, 81, 37).unwrap(), tx0_bytes);

        // Zero xor.dat is treated as no-op.
        std::fs::write(dir.join("xor.dat"), [0u8; 8]).unwrap();
        assert!(!RawChainReader::open(&dir).has_xor_key());

        // Real xor.dat obfuscation across misaligned offsets (`8 + 81 = 89`, `89 + 37 = 126`),
        // verified through BOTH single pread and `io_uring` batch reads!
        std::fs::write(dir.join("xor.dat"), key).unwrap();
        let obf0: Vec<u8> = plain0
            .iter()
            .enumerate()
            .map(|(i, b)| b ^ key[i & 7])
            .collect();
        std::fs::write(dir.join("blk00000.dat"), &obf0).unwrap();

        let xor_reader = RawChainReader::open(&dir);
        assert!(xor_reader.has_xor_key());
        assert_eq!(
            xor_reader.read_raw_block(0, 8, blk_size as u32).unwrap(),
            &plain0[8..]
        );
        let xor_batch = xor_reader
            .read_raw_txs_batch(&[(0, 8, 81, 37), (0, 8, 81 + 37, 53)])
            .unwrap();
        assert_eq!(xor_batch, vec![tx0_bytes, tx1_bytes]);

        // Failure modes: u32::MAX sentinel (single + batch), missing file, and out-of-bounds EOF (single + batch).
        assert!(matches!(
            xor_reader.read_raw_block(u32::MAX, 0, 80),
            Err(RawReadError::NoLocalBlkLocation)
        ));
        assert!(matches!(
            xor_reader.read_raw_txs_batch(&[(0, 8, 81, 37), (u32::MAX, 0, 0, 10)]),
            Err(RawReadError::NoLocalBlkLocation)
        ));
        assert!(xor_reader
            .read_raw_block(u32::MAX, 0, 80)
            .unwrap_err()
            .to_string()
            .contains("unavailable"));
        assert!(matches!(
            xor_reader.read_raw_block(999, 0, 80),
            Err(RawReadError::Io { .. })
        ));
        assert!(matches!(
            xor_reader.read_raw_block(0, 10_000, 80),
            Err(RawReadError::Io { .. })
        ));
        assert!(matches!(
            xor_reader.read_raw_txs_batch(&[(0, 8, 81, 37), (0, 10_000, 0, 80)]),
            Err(RawReadError::Io { .. })
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
