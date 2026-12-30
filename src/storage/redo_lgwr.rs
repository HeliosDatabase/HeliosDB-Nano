//! Hybrid Option 2 `nano-lgwr` Direct-I/O Redo Ring (`DirectRedoLgwr`).
//!
//! Design:
//! - Lock-free in-memory redo log buffer (`AlignedRedoRing`, power-of-two size,
//!   64-byte slots with ABA-safe sequence watermarks and zero mutexes on the
//!   writer reserve/copy path).
//! - Pre-allocated circular segment pool `<db_path>/redo/redo_0..3.seg` opened
//!   with `O_DIRECT | O_DSYNC` (automatic fallback to `O_DSYNC` on filesystems
//!   such as `tmpfs` where `O_DIRECT` returns `EINVAL`).
//! - 4,096-byte CRC32C-framed physical sectors (`HDRL`) with ping-pong partial
//!   tail overwrite protection so sub-4 KiB commits never tear previously durable
//!   sectors.
//! - Dedicated `"nano-lgwr"` OS thread combining a high-frequency 200 us
//!   heartbeat (or 128 KiB dirty-byte watermark) with 0 us instant demand
//!   beats for `durable_commit = true` commits.
//!
//! What a crash may rely on:
//! - A record is admitted before it is staged ([`DirectRedoLgwr::admit`]): its blocks are
//!   set aside, so the writer never reaches a block the last checkpoint still needs. A
//!   commit that finds no room waits for a checkpoint, or is refused with nothing written.
//! - A checkpoint takes its position while no commit is between its record and its rows,
//!   and only at the end of a record.
//! - Every write marks its blocks with the block it began at, which lets recovery
//!   (`super::redo_scan`) tell the end of the log from a hole in it.

use crate::{Error, Result};
use parking_lot::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use rocksdb::DB;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tracing::{debug, warn};

pub(super) const REDO_DIR_NAME: &str = "redo";
pub(super) const META_FILE_NAME: &str = "redo.meta";
pub(super) const NUM_SEGMENTS: usize = 4;

#[cfg(not(test))]
pub(super) const DEFAULT_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
#[cfg(test)]
pub(super) const DEFAULT_SEGMENT_BYTES: u64 = 2 * 1024 * 1024;

#[cfg(not(test))]
const DEFAULT_RING_BYTES: usize = 16 * 1024 * 1024;
#[cfg(test)]
const DEFAULT_RING_BYTES: usize = 2 * 1024 * 1024;

const IO_BUF_BYTES: usize = 2 * 1024 * 1024;
pub(super) const SECTOR_BYTES: usize = 4096;
pub(super) const SECTOR_HDR_BYTES: usize = 24;
const SECTOR_PAYLOAD_BYTES: usize = SECTOR_BYTES - SECTOR_HDR_BYTES; // 4072
pub(super) const SLOT_BYTES: usize = 64;
pub(super) const REC_HDR_BYTES: usize = 24;

pub(super) const REC_MAGIC: u32 = 0x4844_5243; // "HDRC"
const SECTOR_MAGIC: u32 = 0x4844_524C; // "HDRL"
const META_MAGIC: u32 = 0x4844_524D; // "HDRM"

#[cfg(test)]
const SECTOR_FLAG_PARTIAL: u16 = 1;
pub(super) const SECTOR_FLAG_SEALED: u16 = 2;
/// `overwrite_gen` counts the blocks back to the first one of the same write.
const SECTOR_FLAG_WRITE_START: u16 = 4;

/// The most one write of the log takes from the ring.
const MAX_WRITE_BYTES: usize = IO_BUF_BYTES / 2;
/// How long a commit waits for room while no checkpoint finishes.
const ROOM_PATIENCE: Duration = Duration::from_secs(60);

const DIRTY_WATERMARK_BYTES: u64 = 131_072; // 128 KiB
const HEARTBEAT_US: u64 = 200;
const DURABLE_HEARTBEAT_US: u64 = 10_000;
const EARLY_FLUSH_WAITERS: u64 = 8;
const NUM_READ_PINS: usize = 64;

const LGWR_PARKED: u8 = 0;
const LGWR_AWAKE: u8 = 1;

pub(super) const INITIAL_STREAM_SEQ: u64 = 64;

#[repr(C, align(64))]
struct CacheAlignedU64 {
    val: AtomicU64,
    _pad: [u8; 56],
}

impl CacheAlignedU64 {
    const fn new(v: u64) -> Self {
        Self {
            val: AtomicU64::new(v),
            _pad: [0u8; 56],
        }
    }
}

#[repr(C, align(64))]
struct CacheAlignedState {
    state: AtomicU8,
    stop: AtomicBool,
    _pad: [u8; 62],
}

impl CacheAlignedState {
    const fn new() -> Self {
        Self {
            state: AtomicU8::new(LGWR_PARKED),
            stop: AtomicBool::new(false),
            _pad: [0u8; 62],
        }
    }
}

/// 4 KiB page-aligned heap buffer safe for `O_DIRECT` I/O and slice indexing.
struct AlignedRedoBuf {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: `AlignedRedoBuf` owns a unique heap allocation from `std::alloc::alloc_zeroed`.
unsafe impl Send for AlignedRedoBuf {}
// SAFETY: Concurrent access to disjoint 64-byte ring slots is synchronized via
// release/acquire stores in `slot_ready`, while the I/O buffer is owned solely
// by the dedicated `"nano-lgwr"` thread.
unsafe impl Sync for AlignedRedoBuf {}

impl AlignedRedoBuf {
    fn new_zeroed(min_len: usize) -> Result<Self> {
        let len = min_len.max(SECTOR_BYTES).next_multiple_of(SECTOR_BYTES);
        let layout = std::alloc::Layout::from_size_align(len, SECTOR_BYTES)
            .map_err(|e| Error::storage(format!("invalid redo buffer layout({len}, {SECTOR_BYTES}): {e}")))?;
        // SAFETY: `len >= SECTOR_BYTES > 0` and `SECTOR_BYTES` (4096) is a valid power-of-two alignment.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err(Error::storage(format!("alloc_zeroed({len}) failed for AlignedRedoBuf")));
        }
        Ok(Self { ptr, len })
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        // SAFETY: `ptr` is valid for reads of `len` bytes for `self`'s lifetime.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: Unique `&mut self` grants exclusive mutable access to `len` bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    /// Copy `src` into `[ring_offset .. ring_offset + src.len())` modulo `self.len`.
    ///
    /// SAFETY contract for lock-free ring callers: the caller MUST have reserved
    /// `[start_seq, start_seq + padded_len)` exclusively and waited until
    /// `end_seq - flushed_lsn <= self.len`, so no concurrent reader or writer
    /// accesses these ring bytes until the caller publishes `slot_ready`.
    #[inline]
    unsafe fn write_ring_unchecked(&self, ring_offset: usize, src: &[u8]) {
        if src.is_empty() {
            return;
        }
        let first = (self.len - ring_offset).min(src.len());
        // SAFETY: Disjoint reserved ring region guaranteed by caller contract.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(ring_offset), first);
            if first < src.len() {
                std::ptr::copy_nonoverlapping(src.as_ptr().add(first), self.ptr, src.len() - first);
            }
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }
}

impl Drop for AlignedRedoBuf {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            if let Ok(layout) = std::alloc::Layout::from_size_align(self.len, SECTOR_BYTES) {
                // SAFETY: `self.ptr` was allocated with `std::alloc::alloc_zeroed(layout)`.
                unsafe { std::alloc::dealloc(self.ptr, layout) };
            }
            self.ptr = std::ptr::null_mut();
        }
    }
}

struct AlignedRedoRing {
    buf: AlignedRedoBuf,
    mask: usize,
    num_slots: usize,
    slot_ready: Box<[AtomicU64]>,
    reserve_lsn: CacheAlignedU64,
    flushed_lsn: CacheAlignedU64,
    requested_durable_lsn: CacheAlignedU64,
    durable_lsn: CacheAlignedU64,
    checkpoint_lsn: CacheAlignedU64,
    active_waiters: CacheAlignedU64,
    commit_arrivals: CacheAlignedU64,
    wake_target_waiters: AtomicU64,
    durable_next_block: AtomicU64,
    checkpoint_start_block: AtomicU64,
    /// No record admitted so far can make the log reach this block.
    admitted_end_block: AtomicU64,
    base_window_us: u64,
    non_durable_heartbeat_us: u64,
    lgwr: CacheAlignedState,
    space_mu: Mutex<()>,
    space_cv: Condvar,
    space_waiters: AtomicUsize,
    read_pins: [CacheAlignedU64; NUM_READ_PINS],
    doorbell_mu: Mutex<()>,
    doorbell_cv: Condvar,
    /// The end of the last durable record (its LSN and the block after it): where a
    /// checkpoint may let recovery start.
    durable_mu: Mutex<(u64, u64)>,
    durable_cv: Condvar,
    durable_notify_async: tokio::sync::Notify,
    last_error: Mutex<Option<String>>,
}

impl AlignedRedoRing {
    fn new(
        ring_bytes: usize,
        initial_seq: u64,
        initial_next_block: u64,
        base_window_us: u64,
        durable_commit: bool,
    ) -> Result<Self> {
        let cap = ring_bytes.max(1024 * 1024).next_power_of_two();
        let num_slots = cap / SLOT_BYTES;
        let mut slots = Vec::with_capacity(num_slots);
        for _ in 0..num_slots {
            slots.push(AtomicU64::new(0));
        }
        Ok(Self {
            buf: AlignedRedoBuf::new_zeroed(cap)?,
            mask: cap - 1,
            num_slots,
            slot_ready: slots.into_boxed_slice(),
            reserve_lsn: CacheAlignedU64::new(initial_seq),
            flushed_lsn: CacheAlignedU64::new(initial_seq),
            requested_durable_lsn: CacheAlignedU64::new(initial_seq),
            durable_lsn: CacheAlignedU64::new(initial_seq),
            checkpoint_lsn: CacheAlignedU64::new(initial_seq),
            active_waiters: CacheAlignedU64::new(0),
            commit_arrivals: CacheAlignedU64::new(0),
            wake_target_waiters: AtomicU64::new(EARLY_FLUSH_WAITERS),
            durable_next_block: AtomicU64::new(initial_next_block),
            checkpoint_start_block: AtomicU64::new(initial_next_block),
            admitted_end_block: AtomicU64::new(initial_next_block),
            base_window_us,
            non_durable_heartbeat_us: if durable_commit {
                DURABLE_HEARTBEAT_US
            } else {
                HEARTBEAT_US
            },
            lgwr: CacheAlignedState::new(),
            space_mu: Mutex::new(()),
            space_cv: Condvar::new(),
            space_waiters: AtomicUsize::new(0),
            read_pins: std::array::from_fn(|_| CacheAlignedU64::new(0)),
            doorbell_mu: Mutex::new(()),
            doorbell_cv: Condvar::new(),
            durable_mu: Mutex::new((initial_seq, initial_next_block)),
            durable_cv: Condvar::new(),
            durable_notify_async: tokio::sync::Notify::new(),
            last_error: Mutex::new(None),
        })
    }

    #[inline]
    fn wake_lgwr(&self) {
        let prev = self.lgwr.state.swap(LGWR_AWAKE, Ordering::AcqRel);
        if prev == LGWR_PARKED {
            let _g = self.doorbell_mu.lock();
            self.doorbell_cv.notify_one();
        }
    }

    #[inline]
    fn force_wake_lgwr(&self) {
        self.lgwr.state.store(LGWR_AWAKE, Ordering::Release);
        let _g = self.doorbell_mu.lock();
        self.doorbell_cv.notify_one();
    }

    #[inline]
    fn check_error(&self) -> Result<()> {
        if let Some(ref msg) = *self.last_error.lock() {
            return Err(Error::storage(msg.clone()));
        }
        Ok(())
    }

    #[inline]
    fn record_error(&self, msg: String) {
        {
            let mut guard = self.last_error.lock();
            if guard.is_none() {
                *guard = Some(msg);
            }
        }
        {
            let _g = self.durable_mu.lock();
            self.durable_cv.notify_all();
        }
        self.durable_notify_async.notify_waiters();
        {
            let _g = self.space_mu.lock();
            self.space_cv.notify_all();
        }
    }

    #[inline]
    fn slot_index(&self, slot_seq: u64) -> usize {
        ((slot_seq / SLOT_BYTES as u64) as usize) & (self.num_slots - 1)
    }

    #[inline]
    fn has_space_for(&self, end_seq: u64) -> bool {
        let cap = self.buf.len() as u64;
        if end_seq.saturating_sub(self.flushed_lsn.val.load(Ordering::Acquire)) > cap {
            return false;
        }
        for pin in &self.read_pins {
            let p = pin.val.load(Ordering::Acquire);
            if p != 0 && end_seq.saturating_sub(p) > cap {
                return false;
            }
        }
        true
    }

    /// Wait until `[start_seq, end_seq)` has free space in the ring.
    fn wait_for_space(&self, end_seq: u64) -> Result<()> {
        if self.has_space_for(end_seq) {
            return Ok(());
        }
        struct SpaceWaiterGuard<'a>(&'a AtomicUsize);
        impl Drop for SpaceWaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.space_waiters.fetch_add(1, Ordering::SeqCst);
        let _waiter_guard = SpaceWaiterGuard(&self.space_waiters);
        self.wake_lgwr();
        loop {
            self.check_error()?;
            if self.lgwr.stop.load(Ordering::Acquire) {
                return Err(Error::storage("nano-lgwr stopped while staging redo record"));
            }
            if self.has_space_for(end_seq) {
                return Ok(());
            }
            let mut g = self.space_mu.lock();
            if self.has_space_for(end_seq) {
                return Ok(());
            }
            self.wake_lgwr();
            self.space_cv.wait_for(&mut g, Duration::from_micros(250));
        }
    }

    /// Publish all 64-byte slots covered by `[start_seq, end_seq)`.
    /// Slot 0 is stored LAST so the consumer sees a contiguous record body once
    /// the start slot becomes ready, or monotonically across all slots.
    #[inline]
    fn publish_slots(&self, start_seq: u64, end_seq: u64) {
        let mut cur = start_seq + SLOT_BYTES as u64;
        while cur < end_seq {
            let idx = self.slot_index(cur);
            if let Some(slot) = self.slot_ready.get(idx) {
                slot.store(cur, Ordering::Release);
            }
            cur += SLOT_BYTES as u64;
        }
        let first_idx = self.slot_index(start_seq);
        if let Some(slot) = self.slot_ready.get(first_idx) {
            slot.store(start_seq, Ordering::Release);
        }
    }

    fn stage_bytes(&self, payload: &[u8]) -> Result<u64> {
        let (end_seq, _) = self.stage_bytes_inner(payload, false)?;
        Ok(end_seq)
    }

    fn stage_bytes_pinned(&self, payload: &[u8]) -> Result<(u64, Option<(usize, u64, u64, usize)>)> {
        self.stage_bytes_inner(payload, true)
    }

    fn stage_bytes_inner(
        &self,
        payload: &[u8],
        pin_for_read: bool,
    ) -> Result<(u64, Option<(usize, u64, u64, usize)>)> {
        self.check_error()?;
        let payload_len = payload.len();
        let total_raw = REC_HDR_BYTES.saturating_add(payload_len);
        let padded_len = total_raw.next_multiple_of(SLOT_BYTES);
        let crc = crc32fast::hash(payload);

        let start_seq = self.reserve_lsn.val.fetch_add(padded_len as u64, Ordering::AcqRel);
        let end_seq = start_seq + padded_len as u64;

        self.wait_for_space(end_seq)?;

        let mut pin_slot = None;
        if pin_for_read {
            for (idx, slot) in self.read_pins.iter().enumerate() {
                if slot
                    .val
                    .compare_exchange(0, start_seq, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    pin_slot = Some(idx);
                    break;
                }
            }
        }

        let mut hdr = [0u8; REC_HDR_BYTES];
        if let Some(s) = hdr.get_mut(0..4) {
            s.copy_from_slice(&REC_MAGIC.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(4..8) {
            s.copy_from_slice(&(payload_len as u32).to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(8..16) {
            s.copy_from_slice(&end_seq.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(16..20) {
            s.copy_from_slice(&crc.to_le_bytes());
        }
        // bytes 20..24 stay 0 (`rec_flags`)

        let ring_off = (start_seq as usize) & self.mask;
        let payload_off = (ring_off + REC_HDR_BYTES) & self.mask;
        let pad_len = padded_len - total_raw;
        let pad_off = (ring_off + total_raw) & self.mask;
        let zeros = [0u8; SLOT_BYTES];

        // SAFETY: `[start_seq, end_seq)` was exclusively reserved above and
        // `wait_for_space` confirmed `end_seq - flushed_lsn <= ring_cap`.
        unsafe {
            self.buf.write_ring_unchecked(ring_off, &hdr);
            self.buf.write_ring_unchecked(payload_off, payload);
            if pad_len > 0 {
                if let Some(z) = zeros.get(..pad_len) {
                    self.buf.write_ring_unchecked(pad_off, z);
                }
            }
        }

        self.publish_slots(start_seq, end_seq);

        // Ring the doorbell proactively once dirty bytes hit the watermark.
        if end_seq.saturating_sub(self.flushed_lsn.val.load(Ordering::Relaxed)) >= DIRTY_WATERMARK_BYTES {
            self.force_wake_lgwr();
        }
        Ok((end_seq, pin_slot.map(|idx| (idx, start_seq, end_seq, payload_len))))
    }

    fn stage_point_op(&self, is_put: bool, key: &[u8], value: Option<&[u8]>) -> Result<u64> {
        let val_slice = value.unwrap_or(&[]);
        let batch_len = point_batch_len(is_put, key, val_slice);

        let mut stack_buf = [0u8; 512];
        if let Some(buf) = stack_buf.get_mut(..batch_len) {
            encode_point_write_batch(buf, is_put, key, value);
            self.stage_bytes(buf)
        } else {
            let mut heap = vec![0u8; batch_len];
            encode_point_write_batch(&mut heap, is_put, key, value);
            self.stage_bytes(&heap)
        }
    }

    #[inline]
    fn copy_ready_range(&self, start_seq: u64, dst: &mut [u8]) {
        let ring_off = (start_seq as usize) & self.mask;
        let ring_slice = self.buf.as_slice();
        let first = (ring_slice.len() - ring_off).min(dst.len());
        if let (Some(src1), Some(dst1)) = (ring_slice.get(ring_off..ring_off + first), dst.get_mut(..first)) {
            dst1.copy_from_slice(src1);
        }
        if first < dst.len() {
            let rem = dst.len() - first;
            if let (Some(src2), Some(dst2)) = (ring_slice.get(..rem), dst.get_mut(first..)) {
                dst2.copy_from_slice(src2);
            }
        }
    }
}

#[inline]
fn varint32_len(mut v: u32) -> usize {
    let mut n = 1usize;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

#[inline]
fn encode_varint32(dst: &mut [u8], mut offset: usize, mut v: u32) -> usize {
    while v >= 0x80 {
        if let Some(slot) = dst.get_mut(offset) {
            *slot = ((v & 0x7f) as u8) | 0x80;
        }
        offset += 1;
        v >>= 7;
    }
    if let Some(slot) = dst.get_mut(offset) {
        *slot = (v & 0x7f) as u8;
    }
    offset + 1
}

#[inline]
fn encode_point_write_batch(dst: &mut [u8], is_put: bool, key: &[u8], value: Option<&[u8]>) {
    if let Some(hdr) = dst.get_mut(..12) {
        if let Some((seq, cnt)) = hdr.split_at_mut_checked(8) {
            seq.fill(0);
            cnt.copy_from_slice(&1u32.to_le_bytes());
        }
    }
    let mut pos = 12usize;
    if let Some(tag) = dst.get_mut(pos) {
        *tag = if is_put { 1 } else { 0 };
    }
    pos += 1;
    pos = encode_varint32(dst, pos, key.len() as u32);
    if let Some(kdst) = dst.get_mut(pos..pos + key.len()) {
        kdst.copy_from_slice(key);
    }
    pos += key.len();
    if is_put {
        let val = value.unwrap_or(&[]);
        pos = encode_varint32(dst, pos, val.len() as u32);
        if let Some(vdst) = dst.get_mut(pos..pos + val.len()) {
            vdst.copy_from_slice(val);
        }
    }
}

struct SegmentPool {
    redo_dir: PathBuf,
    files: Vec<File>,
    seg_bytes: u64,
    blocks_per_seg: u64,
    total_blocks: u64,
    direct_io_active: bool,
    seg_initialized: [AtomicBool; NUM_SEGMENTS],
    seg_preinit_inflight: [AtomicBool; NUM_SEGMENTS],
    init_mu: Mutex<()>,
    preinit_handle: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for SegmentPool {
    fn drop(&mut self) {
        if let Some(handle) = self.preinit_handle.lock().take() {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

impl SegmentPool {
    fn open_or_create(redo_dir: &Path, seg_bytes: u64, initial_logical_block: u64) -> Result<Self> {
        std::fs::create_dir_all(redo_dir)
            .map_err(|e| Error::storage(format!("create redo dir {} failed: {e}", redo_dir.display())))?;
        let seg_bytes = seg_bytes
            .max(64 * SECTOR_BYTES as u64)
            .next_multiple_of(SECTOR_BYTES as u64);
        let blocks_per_seg = seg_bytes / SECTOR_BYTES as u64;
        let total_blocks = blocks_per_seg * NUM_SEGMENTS as u64;
        let active_seg = ((initial_logical_block % total_blocks) / blocks_per_seg) as usize;

        let mut files = Vec::with_capacity(NUM_SEGMENTS);
        let mut direct_io_active = true;
        let mut created_any = false;
        let seg_initialized: [AtomicBool; NUM_SEGMENTS] = std::array::from_fn(|_| AtomicBool::new(false));
        let seg_preinit_inflight: [AtomicBool; NUM_SEGMENTS] = std::array::from_fn(|_| AtomicBool::new(false));

        for idx in 0..NUM_SEGMENTS {
            let seg_path = redo_dir.join(format!("redo_{idx}.seg"));
            let existed = seg_path.exists();
            let current_len = std::fs::metadata(&seg_path).map_or(0, |m| m.len());
            if idx == active_seg {
                if current_len < seg_bytes {
                    preallocate_and_zero_file(&seg_path, current_len, seg_bytes)?;
                    created_any = true;
                }
                if let Some(flag) = seg_initialized.get(idx) {
                    flag.store(true, Ordering::Release);
                }
            } else if current_len >= seg_bytes {
                if let Some(flag) = seg_initialized.get(idx) {
                    flag.store(true, Ordering::Release);
                }
            } else if !existed {
                created_any = true;
            }
            let (file, used_direct) = open_segment_file(&seg_path, direct_io_active)?;
            if !used_direct {
                direct_io_active = false;
            }
            files.push(file);
        }

        if created_any {
            sync_dir(redo_dir)?;
        }

        Ok(Self {
            redo_dir: redo_dir.to_path_buf(),
            files,
            seg_bytes,
            blocks_per_seg,
            total_blocks,
            direct_io_active,
            seg_initialized,
            seg_preinit_inflight,
            init_mu: Mutex::new(()),
            preinit_handle: Mutex::new(None),
        })
    }

    fn ensure_segment_initialized(&self, seg_idx: usize) -> Result<()> {
        if self
            .seg_initialized
            .get(seg_idx)
            .is_some_and(|f| f.load(Ordering::Acquire))
        {
            return Ok(());
        }
        let _guard = self.init_mu.lock();
        if self
            .seg_initialized
            .get(seg_idx)
            .is_some_and(|f| f.load(Ordering::Acquire))
        {
            return Ok(());
        }
        let seg_path = self.redo_dir.join(format!("redo_{seg_idx}.seg"));
        let current_len = std::fs::metadata(&seg_path).map_or(0, |m| m.len());
        if current_len < self.seg_bytes {
            preallocate_and_zero_file(&seg_path, current_len, self.seg_bytes)?;
        }
        if let Some(flag) = self.seg_initialized.get(seg_idx) {
            flag.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn maybe_preinit_next_segment(self: &Arc<Self>, seg_idx: usize, block_in_seg: u64) {
        if block_in_seg < (self.blocks_per_seg * 3) / 4 {
            return;
        }
        let next_idx = (seg_idx + 1) % NUM_SEGMENTS;
        if self
            .seg_initialized
            .get(next_idx)
            .is_none_or(|f| f.load(Ordering::Acquire))
        {
            return;
        }
        if self.seg_preinit_inflight.get(next_idx).is_none_or(|f| {
            f.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        }) {
            return;
        }
        let mut handle_slot = self.preinit_handle.lock();
        if let Some(prev) = handle_slot.take() {
            if prev.thread().id() != thread::current().id() {
                let _ = prev.join();
            }
        }
        let pool = Arc::clone(self);
        match thread::Builder::new()
            .name("nano-lgwr-seginit".to_string())
            .spawn(move || {
                let _ = pool.ensure_segment_initialized(next_idx);
                if let Some(flag) = pool.seg_preinit_inflight.get(next_idx) {
                    flag.store(false, Ordering::Release);
                }
            }) {
            Ok(h) => *handle_slot = Some(h),
            Err(_) => {
                if let Some(flag) = self.seg_preinit_inflight.get(next_idx) {
                    flag.store(false, Ordering::Release);
                }
            }
        }
    }

    #[cfg(test)]
    fn locate(&self, phys_block: u64) -> Option<(&File, usize, u64)> {
        let wrapped = phys_block % self.total_blocks;
        let seg_idx = (wrapped / self.blocks_per_seg) as usize;
        let block_in_seg = wrapped % self.blocks_per_seg;
        let file = self.files.get(seg_idx)?;
        Some((file, seg_idx, block_in_seg * SECTOR_BYTES as u64))
    }

    fn pwrite_contiguous(&self, start_phys_block: u64, buf: &[u8]) -> Result<()> {
        debug_assert_eq!(buf.len() % SECTOR_BYTES, 0);
        let total_blocks_to_write = (buf.len() / SECTOR_BYTES) as u64;
        let mut written_blocks = 0u64;

        while written_blocks < total_blocks_to_write {
            let cur_phys = (start_phys_block + written_blocks) % self.total_blocks;
            let seg_idx = (cur_phys / self.blocks_per_seg) as usize;
            self.ensure_segment_initialized(seg_idx)?;
            let block_in_seg = cur_phys % self.blocks_per_seg;
            let rem_in_seg = self.blocks_per_seg - block_in_seg;
            let chunk_blocks = (total_blocks_to_write - written_blocks).min(rem_in_seg);

            let byte_start = (written_blocks as usize) * SECTOR_BYTES;
            let byte_len = (chunk_blocks as usize) * SECTOR_BYTES;
            let slice = buf
                .get(byte_start..byte_start + byte_len)
                .ok_or_else(|| Error::internal("redo pwrite slice out of bounds"))?;
            let file = self
                .files
                .get(seg_idx)
                .ok_or_else(|| Error::internal("redo segment index out of bounds"))?;
            pwrite_all_at(file, slice, block_in_seg * SECTOR_BYTES as u64, self.direct_io_active)?;
            written_blocks += chunk_blocks;
        }
        Ok(())
    }

    #[cfg(test)]
    fn read_sector(&self, phys_block: u64, sector_buf: &mut AlignedRedoBuf) -> Result<()> {
        let (file, _, offset) = self
            .locate(phys_block)
            .ok_or_else(|| Error::internal("redo physical block locate failed"))?;
        let dst = sector_buf
            .as_mut_slice()
            .get_mut(..SECTOR_BYTES)
            .ok_or_else(|| Error::internal("redo read buffer too small"))?;
        pread_exact_at(file, dst, offset)
    }

    #[cfg(test)]
    fn read_sector_for_test(&self, phys_block: u64) -> Result<[u8; SECTOR_BYTES]> {
        let mut buf = AlignedRedoBuf::new_zeroed(SECTOR_BYTES)?;
        self.read_sector(phys_block, &mut buf)?;
        let mut out = [0u8; SECTOR_BYTES];
        if let Some(src) = buf.as_slice().get(..SECTOR_BYTES) {
            out.copy_from_slice(src);
        }
        Ok(out)
    }

    #[cfg(test)]
    fn try_read_sector_for_test(&self, phys_block: u64) -> Result<Option<[u8; SECTOR_BYTES]>> {
        let (file, seg_idx, offset) = self
            .locate(phys_block)
            .ok_or_else(|| Error::internal("redo physical block locate failed"))?;
        let initialized = self
            .seg_initialized
            .get(seg_idx)
            .is_some_and(|f| f.load(Ordering::Acquire));
        if !initialized {
            let file_len = file
                .metadata()
                .map_err(|e| Error::storage(format!("redo segment metadata failed: {e}")))?
                .len();
            if file_len < offset + SECTOR_BYTES as u64 {
                return Ok(None);
            }
        }
        self.read_sector_for_test(phys_block).map(Some)
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn path_is_rotational(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let mut probe = path.to_path_buf();
    while !probe.exists() {
        let Some(parent) = probe.parent() else {
            break;
        };
        if parent.as_os_str().is_empty() {
            break;
        }
        probe = parent.to_path_buf();
    }
    let Ok(meta) = std::fs::metadata(&probe) else {
        return false;
    };
    let dev = meta.dev();
    let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff_u64);
    let minor = (dev & 0xff) | ((dev >> 12) & !0xff_u64);
    for sys_path in [
        format!("/sys/dev/block/{major}:{minor}/queue/rotational"),
        format!("/sys/dev/block/{major}:{minor}/../queue/rotational"),
    ] {
        if let Ok(val) = std::fs::read_to_string(&sys_path) {
            return val.trim() == "1";
        }
    }
    false
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn path_is_rotational(_path: &Path) -> bool {
    false
}

fn open_segment_file(path: &Path, try_direct: bool) -> Result<(File, bool)> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        if try_direct {
            match OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT | libc::O_DSYNC)
                .open(path)
            {
                Ok(f) => return Ok((f, true)),
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(code) if code == libc::EINVAL || code == libc::EOPNOTSUPP || code == libc::ENOTSUP
                    ) =>
                {
                    warn!(
                        path = %path.display(),
                        "O_DIRECT unsupported on redo filesystem ({e}); falling back to O_DSYNC"
                    );
                }
                Err(e) => {
                    return Err(Error::storage(format!(
                        "open redo segment {} failed: {e}",
                        path.display()
                    )));
                }
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| Error::storage(format!("open redo segment {} failed: {e}", path.display())))?;
        Ok((file, false))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = try_direct;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| Error::storage(format!("open redo segment {} failed: {e}", path.display())))?;
        Ok((file, false))
    }
}

fn preallocate_and_zero_file(path: &Path, current_len: u64, size_bytes: u64) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| Error::storage(format!("open {} for redo zero-fill failed: {e}", path.display())))?;
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let fd = file.as_raw_fd();
        // Reserve contiguous blocks before zero-filling so extents are
        // initialized (`XFS_EXT_NORM`) rather than `unwritten`.
        // SAFETY: `fd` is a valid open file descriptor owned by `file`.
        let _ = unsafe { libc::posix_fallocate(fd, 0, size_bytes as libc::off_t) };
    }
    if current_len < size_bytes {
        file.seek(SeekFrom::Start(current_len))
            .map_err(|e| Error::storage(format!("seek {} to {current_len} failed: {e}", path.display())))?;
        let mut remaining = size_bytes - current_len;
        let chunk_len = usize::try_from(remaining.min(1024 * 1024)).unwrap_or(1024 * 1024);
        let zeros = vec![0u8; chunk_len];
        while remaining > 0 {
            let to_write = usize::try_from(remaining.min(zeros.len() as u64)).unwrap_or(zeros.len());
            if let Some(buf) = zeros.get(..to_write) {
                file.write_all(buf)
                    .map_err(|e| Error::storage(format!("zero-fill {} failed: {e}", path.display())))?;
            }
            remaining -= to_write as u64;
        }
    }
    file.sync_all()
        .map_err(|e| Error::storage(format!("fsync preallocated {} failed: {e}", path.display())))
}

#[cfg(unix)]
pub(super) fn sync_dir(dir: &Path) -> Result<()> {
    let f = OpenOptions::new()
        .read(true)
        .open(dir)
        .map_err(|e| Error::storage(format!("open dir {} for fsync failed: {e}", dir.display())))?;
    f.sync_all()
        .map_err(|e| Error::storage(format!("fsync dir {} failed: {e}", dir.display())))
}

#[cfg(not(unix))]
pub(super) fn sync_dir(_dir: &Path) -> Result<()> {
    Ok(())
}

fn pwrite_all_at(file: &File, data: &[u8], offset: u64, direct_io: bool) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let fd = file.as_raw_fd();
        let mut written = 0usize;
        while written < data.len() {
            // SAFETY: `written < data.len()` and `data.as_ptr().add(written)` is valid for `data.len() - written` bytes.
            let ptr = unsafe { data.as_ptr().add(written).cast::<libc::c_void>() };
            let count = data.len() - written;
            let off = (offset + written as u64) as libc::off_t;
            // SAFETY: `fd` is a valid open file descriptor owned by `file`.
            let n = unsafe { libc::pwrite64(fd, ptr, count, off) };
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(Error::storage(format!("redo pwrite64 at {offset} failed: {err}")));
            }
            if n == 0 {
                return Err(Error::storage("redo pwrite64 returned 0 bytes"));
            }
            written += n as usize;
        }
        if !direct_io {
            file.sync_data()
                .map_err(|e| Error::storage(format!("redo fdatasync failed: {e}")))?;
        }
        Ok(())
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        use std::os::unix::fs::FileExt;
        let _ = direct_io;
        file.write_all_at(data, offset)
            .map_err(|e| Error::storage(format!("redo write_all_at failed: {e}")))?;
        file.sync_data()
            .map_err(|e| Error::storage(format!("redo sync_data failed: {e}")))
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let _ = direct_io;
        let mut written = 0usize;
        while written < data.len() {
            let buf = data
                .get(written..)
                .ok_or_else(|| Error::storage("redo seek_write slice out of bounds"))?;
            let n = file
                .seek_write(buf, offset + written as u64)
                .map_err(|e| Error::storage(format!("redo seek_write at {offset} failed: {e}")))?;
            if n == 0 {
                return Err(Error::storage("redo seek_write wrote 0 bytes"));
            }
            written += n;
        }
        file.sync_data()
            .map_err(|e| Error::storage(format!("redo sync_data failed: {e}")))
    }
}

fn pread_exact_at(file: &File, dst: &mut [u8], offset: u64) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(dst, offset)
            .map_err(|e| Error::storage(format!("redo read_exact_at {offset} failed: {e}")))
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut read = 0usize;
        while read < dst.len() {
            let buf = dst
                .get_mut(read..)
                .ok_or_else(|| Error::storage("redo seek_read slice out of bounds"))?;
            let n = file
                .seek_read(buf, offset + read as u64)
                .map_err(|e| Error::storage(format!("redo seek_read {offset} failed: {e}")))?;
            if n == 0 {
                return Err(Error::storage(format!("redo seek_read {offset} unexpected EOF")));
            }
            read += n;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct DecodedSector {
    pub(super) logical_block: u64,
    pub(super) overwrite_gen: u32,
    pub(super) valid_len: usize,
    pub(super) flags: u16,
}

impl DecodedSector {
    /// The first block of the write this block belongs to. Everything before it was
    /// durable when the write began. `None` in the logs of earlier releases.
    pub(super) fn write_start(&self) -> Option<u64> {
        (self.flags & SECTOR_FLAG_WRITE_START != 0)
            .then(|| self.logical_block.saturating_sub(u64::from(self.overwrite_gen)))
    }
}

pub(super) fn decode_sector(raw: &[u8]) -> Option<DecodedSector> {
    if raw.len() < SECTOR_BYTES {
        return None;
    }
    let magic = u32::from_le_bytes(raw.get(0..4)?.try_into().ok()?);
    if magic != SECTOR_MAGIC {
        return None;
    }
    let stored_crc = u32::from_le_bytes(raw.get(4..8)?.try_into().ok()?);
    let logical_block = u64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
    let overwrite_gen = u32::from_le_bytes(raw.get(16..20)?.try_into().ok()?);
    let valid_len = u16::from_le_bytes(raw.get(20..22)?.try_into().ok()?) as usize;
    let flags = u16::from_le_bytes(raw.get(22..24)?.try_into().ok()?);
    if valid_len == 0 || valid_len > SECTOR_PAYLOAD_BYTES {
        return None;
    }
    let crc_end = SECTOR_HDR_BYTES + valid_len;
    let computed_crc = crc32fast::hash(raw.get(8..crc_end)?);
    if computed_crc != stored_crc {
        return None;
    }
    Some(DecodedSector {
        logical_block,
        overwrite_gen,
        valid_len,
        flags,
    })
}

fn stamp_sector_header(sector: &mut [u8], logical_block: u64, overwrite_gen: u32, valid_len: usize, flags: u16) {
    if sector.len() < SECTOR_BYTES || valid_len == 0 || valid_len > SECTOR_PAYLOAD_BYTES {
        return;
    }
    let crc_end = SECTOR_HDR_BYTES + valid_len;
    if let Some(zero_tail) = sector.get_mut(crc_end..SECTOR_BYTES) {
        zero_tail.fill(0);
    }
    if let Some(hdr) = sector.get_mut(0..SECTOR_HDR_BYTES) {
        if let Some(s) = hdr.get_mut(0..4) {
            s.copy_from_slice(&SECTOR_MAGIC.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(8..16) {
            s.copy_from_slice(&logical_block.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(16..20) {
            s.copy_from_slice(&overwrite_gen.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(20..22) {
            s.copy_from_slice(&(valid_len as u16).to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(22..24) {
            s.copy_from_slice(&flags.to_le_bytes());
        }
    }
    let crc = sector.get(8..crc_end).map_or(0, crc32fast::hash);
    if let Some(c) = sector.get_mut(4..8) {
        c.copy_from_slice(&crc.to_le_bytes());
    }
}

const META_FLAG_OVERSIZED_V2: u32 = 1;

#[derive(Debug, Clone, Copy)]
pub(super) struct MetaSuperblock {
    pub(super) meta_epoch: u64,
    pub(super) checkpoint_lsn: u64,
    pub(super) start_logical_block: u64,
    pub(super) start_block_stream_base: u64,
    pub(super) segment_bytes: u64,
    pub(super) num_segments: u32,
    /// The log was durable up to here when this was written; 0 from earlier releases.
    pub(super) durable_block: u64,
    pub(super) oversized_wal_seq: u64,
    pub(super) oversized_flushed_seq: u64,
}

impl MetaSuperblock {
    fn encode_sector(&self) -> [u8; SECTOR_BYTES] {
        let mut buf = [0u8; SECTOR_BYTES];
        if let Some(s) = buf.get_mut(0..4) {
            s.copy_from_slice(&META_MAGIC.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(8..16) {
            s.copy_from_slice(&self.meta_epoch.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(16..24) {
            s.copy_from_slice(&self.checkpoint_lsn.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(24..32) {
            s.copy_from_slice(&self.start_logical_block.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(32..40) {
            s.copy_from_slice(&self.start_block_stream_base.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(40..48) {
            s.copy_from_slice(&self.segment_bytes.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(48..52) {
            s.copy_from_slice(&self.num_segments.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(52..60) {
            s.copy_from_slice(&self.durable_block.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(60..64) {
            s.copy_from_slice(&META_FLAG_OVERSIZED_V2.to_le_bytes());
        }
        let crc = buf.get(8..64).map_or(0, crc32fast::hash);
        if let Some(s) = buf.get_mut(4..8) {
            s.copy_from_slice(&crc.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(64..72) {
            s.copy_from_slice(&self.oversized_wal_seq.to_le_bytes());
        }
        if let Some(s) = buf.get_mut(72..80) {
            s.copy_from_slice(&self.oversized_flushed_seq.to_le_bytes());
        }
        let ext_crc = buf.get(64..80).map_or(0, crc32fast::hash);
        if let Some(s) = buf.get_mut(80..84) {
            s.copy_from_slice(&ext_crc.to_le_bytes());
        }
        buf
    }

    fn decode_sector(raw: &[u8]) -> Option<Self> {
        if raw.len() < 64 {
            return None;
        }
        let magic = u32::from_le_bytes(raw.get(0..4)?.try_into().ok()?);
        if magic != META_MAGIC {
            return None;
        }
        let stored_crc = u32::from_le_bytes(raw.get(4..8)?.try_into().ok()?);
        if crc32fast::hash(raw.get(8..64)?) != stored_crc {
            return None;
        }
        let meta_epoch = u64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
        let checkpoint_lsn = u64::from_le_bytes(raw.get(16..24)?.try_into().ok()?);
        let start_logical_block = u64::from_le_bytes(raw.get(24..32)?.try_into().ok()?);
        let start_block_stream_base = u64::from_le_bytes(raw.get(32..40)?.try_into().ok()?);
        let segment_bytes = u64::from_le_bytes(raw.get(40..48)?.try_into().ok()?);
        let num_segments = u32::from_le_bytes(raw.get(48..52)?.try_into().ok()?);
        let durable_block = u64::from_le_bytes(raw.get(52..60)?.try_into().ok()?);
        let flags = u32::from_le_bytes(raw.get(60..64)?.try_into().ok()?);
        let (oversized_wal_seq, oversized_flushed_seq) = if (flags & META_FLAG_OVERSIZED_V2) != 0 {
            if raw.len() < 84 {
                return None;
            }
            let ext_crc = u32::from_le_bytes(raw.get(80..84)?.try_into().ok()?);
            if crc32fast::hash(raw.get(64..80)?) != ext_crc {
                return None;
            }
            (
                u64::from_le_bytes(raw.get(64..72)?.try_into().ok()?),
                u64::from_le_bytes(raw.get(72..80)?.try_into().ok()?),
            )
        } else {
            (0, 0)
        };
        Some(Self {
            meta_epoch,
            checkpoint_lsn,
            start_logical_block,
            start_block_stream_base,
            segment_bytes,
            num_segments,
            durable_block,
            oversized_wal_seq,
            oversized_flushed_seq,
        })
    }
}

pub(super) fn read_meta_superblock(redo_dir: &Path) -> Result<Option<MetaSuperblock>> {
    let path = redo_dir.join(META_FILE_NAME);
    if !path.exists() {
        return Ok(None);
    }
    let file = OpenOptions::new()
        .read(true)
        .open(&path)
        .map_err(|e| Error::storage(format!("open {} failed: {e}", path.display())))?;
    let len = file
        .metadata()
        .map_err(|e| Error::storage(format!("stat {} failed: {e}", path.display())))?
        .len();
    let mut best: Option<MetaSuperblock> = None;
    let mut sec = [0u8; SECTOR_BYTES];
    for slot in 0..2u64 {
        let off = slot * SECTOR_BYTES as u64;
        if off + (SECTOR_BYTES as u64) > len {
            continue;
        }
        if pread_exact_at(&file, &mut sec, off).is_ok() {
            if let Some(sb) = MetaSuperblock::decode_sector(&sec) {
                if best.is_none_or(|b| sb.meta_epoch > b.meta_epoch) {
                    best = Some(sb);
                }
            }
        }
    }
    Ok(best)
}

pub(crate) fn read_oversized_wal_seq(db_path: &Path) -> Option<u64> {
    let redo_dir = db_path.join(REDO_DIR_NAME);
    read_meta_superblock(&redo_dir)
        .ok()
        .flatten()
        .map(|m| m.oversized_wal_seq)
}

pub(super) fn write_meta_superblock(redo_dir: &Path, sb: &MetaSuperblock) -> Result<()> {
    let path = redo_dir.join(META_FILE_NAME);
    let existed = path.exists();
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| Error::storage(format!("open {} failed: {e}", path.display())))?;
    let current_len = file
        .metadata()
        .map_err(|e| Error::storage(format!("stat {} failed: {e}", path.display())))?
        .len();
    if current_len < (2 * SECTOR_BYTES) as u64 {
        file.set_len((2 * SECTOR_BYTES) as u64)
            .map_err(|e| Error::storage(format!("resize {} failed: {e}", path.display())))?;
    }
    let slot = (sb.meta_epoch & 1) * SECTOR_BYTES as u64;
    let sector = sb.encode_sector();
    pwrite_all_at(&file, &sector, slot, false)?;
    file.sync_all()
        .map_err(|e| Error::storage(format!("write/sync {} failed: {e}", path.display())))?;
    if !existed {
        sync_dir(redo_dir)?;
    }
    Ok(())
}

/// Tracks concurrent durable-commit waiters on `AlignedRedoRing` across both
/// synchronous and async suspension paths.
struct DurableWaiterGuard<'a>(&'a AlignedRedoRing);

impl<'a> DurableWaiterGuard<'a> {
    #[inline]
    fn enter(ring: &'a AlignedRedoRing) -> (Self, u64) {
        let now_waiting = ring.active_waiters.val.fetch_add(1, Ordering::AcqRel) + 1;
        ring.commit_arrivals.val.fetch_add(1, Ordering::Release);
        (Self(ring), now_waiting)
    }
}

impl Drop for DurableWaiterGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.active_waiters.val.fetch_sub(1, Ordering::Release);
    }
}

/// Active tail block state maintained exclusively by `"nano-lgwr"`.
struct LgwrTailState {
    logical_block: u64,
    io_buf: AlignedRedoBuf,
    staging: Vec<u8>,
    ewma_flush_us: u64,
    ewma_durable_cohort_x16: u64,
    last_multi_client_at: Option<Instant>,
    /// What is left of a record that is larger than one write, and what it was admitted for.
    open_record: (usize, u64),
    /// Blocks written for records whose admission is not given back yet.
    unsettled_blocks: u64,
}

/// The blocks a record of `padded` bytes is admitted for. Records written together share
/// blocks, and one larger than a write rounds up once per write, so this is never too few.
fn blocks_of_record(padded: usize) -> u64 {
    (padded.div_ceil(SECTOR_PAYLOAD_BYTES) + padded.saturating_sub(1) / MAX_WRITE_BYTES) as u64
}

fn padded_record_len(payload_len: usize) -> usize {
    REC_HDR_BYTES.saturating_add(payload_len).next_multiple_of(SLOT_BYTES)
}

/// The length of the single-operation batch `encode_point_write_batch` makes.
fn point_batch_len(is_put: bool, key: &[u8], value: &[u8]) -> usize {
    let value_len = if is_put {
        varint32_len(value.len() as u32).saturating_add(value.len())
    } else {
        0
    };
    13usize
        .saturating_add(varint32_len(key.len() as u32))
        .saturating_add(key.len())
        .saturating_add(value_len)
}

impl LgwrTailState {
    fn new(start_logical_block: u64) -> Result<Self> {
        Ok(Self {
            logical_block: start_logical_block,
            io_buf: AlignedRedoBuf::new_zeroed(IO_BUF_BYTES)?,
            staging: Vec::with_capacity(64 * 1024),
            ewma_flush_us: 0,
            ewma_durable_cohort_x16: 16,
            last_multi_client_at: None,
            open_record: (0, 0),
            unsettled_blocks: 0,
        })
    }
}

/// Where a test holds, fails or observes the log, so that a crash test does not depend on
/// timing.
#[cfg(any(test, feature = "internal-tests"))]
#[derive(Default)]
pub(crate) struct RedoTestHooks {
    /// In a checkpoint, before RocksDB's flush. An error fails the checkpoint.
    before_flush: Mutex<Option<RedoTestHook>>,
    /// In a write, after its record is staged and before its rows are applied.
    after_stage: Mutex<Option<RedoTestHook>>,
    /// In the log writer, before it takes what is staged. An error is ignored.
    before_log_write: Mutex<Option<RedoTestHook>>,
    /// In a write that bypasses the ring, before RocksDB's own log takes it.
    before_native_write: Mutex<Option<RedoTestHook>>,
    /// Records that are still admitted before one is refused; 0 is off.
    refuse_countdown: AtomicU64,
    /// How long a write waits for a checkpoint that does not finish, in milliseconds; 0 is
    /// the default.
    patience_ms: AtomicU64,
}

#[cfg(any(test, feature = "internal-tests"))]
type RedoTestHook = Arc<dyn Fn() -> Result<()> + Send + Sync>;

#[cfg(any(test, feature = "internal-tests"))]
impl RedoTestHooks {
    pub(crate) fn set_before_flush(&self, hook: Option<RedoTestHook>) {
        *self.before_flush.lock() = hook;
    }

    pub(crate) fn set_after_stage(&self, hook: Option<RedoTestHook>) {
        *self.after_stage.lock() = hook;
    }

    pub(crate) fn set_before_log_write(&self, hook: Option<RedoTestHook>) {
        *self.before_log_write.lock() = hook;
    }

    pub(crate) fn set_before_native_write(&self, hook: Option<RedoTestHook>) {
        *self.before_native_write.lock() = hook;
    }

    pub(crate) fn set_patience(&self, patience: Duration) {
        self.patience_ms.store(patience.as_millis() as u64, Ordering::SeqCst);
    }

    fn patience(&self) -> Option<Duration> {
        match self.patience_ms.load(Ordering::SeqCst) {
            0 => None,
            ms => Some(Duration::from_millis(ms)),
        }
    }

    /// Refuse the `nth` record from now on (1 is the next one), once.
    pub(crate) fn refuse_nth_record(&self, nth: u64) {
        self.refuse_countdown.store(nth, Ordering::SeqCst);
    }

    /// Whether the refusal asked for has not happened yet.
    pub(crate) fn refusal_is_pending(&self) -> bool {
        self.refuse_countdown.load(Ordering::SeqCst) != 0
    }

    fn refuses_this_record(&self) -> bool {
        self.refuse_countdown
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1))
            == Ok(1)
    }

    fn run(hook: &Mutex<Option<RedoTestHook>>) -> Result<()> {
        let hook = hook.lock().clone();
        hook.map_or(Ok(()), |hook| hook())
    }

    pub(super) fn run_after_stage(&self) -> Result<()> {
        Self::run(&self.after_stage)
    }

    pub(super) fn run_before_native_write(&self) -> Result<()> {
        Self::run(&self.before_native_write)
    }
}

/// The right to stage one record and apply its rows. No checkpoint takes its position
/// while one is held: drop it once the rows are in the memtable, before waiting for
/// anything else.
pub(super) struct RedoTicket<'a> {
    redo: &'a DirectRedoLgwr,
    /// Blocks set aside for the record, until it is staged.
    blocks: u64,
    _applying: RwLockReadGuard<'a, ()>,
}

impl<'a> RedoTicket<'a> {
    /// Stage the batch the ticket was taken for.
    pub(super) fn stage(&mut self, raw_batch: &[u8]) -> Result<u64> {
        let lsn = self.redo.ring.stage_bytes(raw_batch)?;
        self.staged(raw_batch.len());
        Ok(lsn)
    }

    /// Stage the batch the ticket was taken for and acquire a temporary read pin
    /// so the caller can skip copying `batch.data()` unless RocksDB returns `Incomplete`.
    pub(super) fn stage_pinned(&mut self, raw_batch: &[u8]) -> Result<(u64, Option<RedoRingReadPin<'a>>)> {
        let (end_seq, pin_meta) = self.redo.ring.stage_bytes_pinned(raw_batch)?;
        self.staged(raw_batch.len());
        let pin = pin_meta.map(|(slot_idx, start_seq, end_seq, payload_len)| RedoRingReadPin {
            ring: &self.redo.ring,
            slot_idx,
            start_seq,
            end_seq,
            payload_len,
        });
        Ok((end_seq, pin))
    }

    /// Stage the single Put or Delete the ticket was taken for, without a `WriteBatch`.
    pub(super) fn stage_point_op(&mut self, is_put: bool, key: &[u8], value: Option<&[u8]>) -> Result<u64> {
        let lsn = self.redo.ring.stage_point_op(is_put, key, value)?;
        self.staged(point_batch_len(is_put, key, value.unwrap_or(&[])));
        Ok(lsn)
    }

    /// From here on the log writer gives the blocks back.
    fn staged(&mut self, payload_len: usize) {
        debug_assert_eq!(self.blocks, blocks_of_record(padded_record_len(payload_len)));
        self.blocks = 0;
    }
}

impl Drop for RedoTicket<'_> {
    fn drop(&mut self) {
        if self.blocks > 0 {
            self.redo
                .ring
                .admitted_end_block
                .fetch_sub(self.blocks, Ordering::AcqRel);
        }
    }
}

/// RAII pin protecting a staged record in `AlignedRedoRing` until the memtable
/// write completes, enabling zero-copy normal execution and CRC-verified
/// ring readback only on `ErrorKind::Incomplete` write stalls.
pub struct RedoRingReadPin<'a> {
    ring: &'a AlignedRedoRing,
    slot_idx: usize,
    start_seq: u64,
    end_seq: u64,
    payload_len: usize,
}

impl RedoRingReadPin<'_> {
    /// Read and CRC-verify the staged payload directly from the pinned ring slot.
    pub fn read_payload_verified(&self) -> Option<Vec<u8>> {
        let mut raw = vec![0u8; REC_HDR_BYTES.checked_add(self.payload_len)?];
        self.ring.copy_ready_range(self.start_seq, &mut raw);
        let magic = u32::from_le_bytes(raw.get(0..4)?.try_into().ok()?);
        let len = u32::from_le_bytes(raw.get(4..8)?.try_into().ok()?) as usize;
        let end_seq = u64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
        let stored_crc = u32::from_le_bytes(raw.get(16..20)?.try_into().ok()?);
        if magic != REC_MAGIC || len != self.payload_len || end_seq != self.end_seq {
            return None;
        }
        let payload = raw.split_off(REC_HDR_BYTES);
        if crc32fast::hash(&payload) != stored_crc {
            return None;
        }
        Some(payload)
    }
}

impl Drop for RedoRingReadPin<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.ring.read_pins.get(self.slot_idx) {
            slot.val.store(0, Ordering::Release);
        }
        if self.ring.space_waiters.load(Ordering::SeqCst) > 0 {
            let _g = self.ring.space_mu.lock();
            self.ring.space_cv.notify_all();
        }
    }
}

/// Keeps every other commit out while a batch that is too large for the log goes through
/// RocksDB's own.
pub(super) struct BypassGuard<'a> {
    _applying: RwLockWriteGuard<'a, ()>,
    _checkpoint: MutexGuard<'a, ()>,
}

fn off_worker<T>(f: impl FnOnce() -> T) -> T {
    if crate::runtime_offload::in_worker_write() {
        crate::runtime_offload::off_worker(f)
    } else {
        f()
    }
}
/// Dedicated Option 2 `DirectRedoLgwr` durability engine.
pub struct DirectRedoLgwr {
    redo_dir: PathBuf,
    ring: Arc<AlignedRedoRing>,
    pool: Arc<SegmentPool>,
    db_ref: std::sync::Weak<DB>,
    self_weak: std::sync::OnceLock<std::sync::Weak<DirectRedoLgwr>>,
    meta_epoch: AtomicU64,
    oversized_wal_seq: AtomicU64,
    oversized_flushed_seq: AtomicU64,
    checkpoint_in_progress: AtomicBool,
    ckpt_mu: Mutex<()>,
    /// Held shared from a record's staging until its rows are in the memtable, and
    /// exclusively by a checkpoint while it reads its position. Taken after `ckpt_mu`.
    applying: RwLock<()>,
    failed_checkpoints: AtomicU64,
    last_checkpoint_error: Mutex<String>,
    thread_handle: Mutex<Option<JoinHandle<()>>>,
    #[cfg(any(test, feature = "internal-tests"))]
    hooks: RedoTestHooks,
}

impl std::fmt::Debug for DirectRedoLgwr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectRedoLgwr")
            .field("redo_dir", &self.redo_dir)
            .field("direct_io_active", &self.pool.direct_io_active)
            .field("reserve_lsn", &self.ring.reserve_lsn.val.load(Ordering::Relaxed))
            .field("durable_lsn", &self.ring.durable_lsn.val.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// Raw `WriteBatch` payloads collected from `DirectRedoLgwr` sectors after a
/// snapshot's `checkpoint_redo_seq`, used for crash-incremental index recovery.
#[derive(Debug, Clone, Default)]
pub struct RedoTailRecovery {
    /// `(end_seq, raw_write_batch_bytes)` in ascending sequence order.
    pub batches: Vec<(u64, Vec<u8>)>,
    /// True when the circular redo log wrapped or lacked contiguous sealed
    /// sectors back to `tail_floor_seq`, requiring a full-scan index rebuild.
    pub wal_gap: bool,
    /// First RocksDB sequence reserved for an oversized (`> 16 MiB`) native WAL batch.
    pub oversized_wal_seq: u64,
    /// Highest `oversized_wal_seq` already covered by a subsequent `db.flush()`.
    pub oversized_flushed_seq: u64,
}

impl DirectRedoLgwr {
    /// Open or recover `<db_path>/redo` and spawn `"nano-lgwr"`.
    pub fn open_and_recover(db_path: &Path, db: &Arc<DB>, segment_bytes: Option<u64>) -> Result<Arc<Self>> {
        Self::open_and_recover_with_options(db_path, db, segment_bytes, Duration::from_micros(1_000), true)
    }

    /// Open or recover `<db_path>/redo` and spawn `"nano-lgwr"` with explicit
    /// group-commit coalescing window and `durable_commit` heartbeat policy.
    pub fn open_and_recover_with_options(
        db_path: &Path,
        db: &Arc<DB>,
        segment_bytes: Option<u64>,
        group_commit_window: Duration,
        durable_commit: bool,
    ) -> Result<Arc<Self>> {
        let (engine, _) = Self::open_and_recover_with_tail_since(
            db_path,
            db,
            segment_bytes,
            group_commit_window,
            durable_commit,
            None,
        )?;
        Ok(engine)
    }

    /// Open or recover `<db_path>/redo` while also collecting any raw
    /// `WriteBatch` payloads with `end_seq > tail_floor_seq` for incremental
    /// index snapshot recovery.
    pub fn open_and_recover_with_tail_since(
        db_path: &Path,
        db: &Arc<DB>,
        segment_bytes: Option<u64>,
        group_commit_window: Duration,
        durable_commit: bool,
        tail_floor_seq: Option<u64>,
    ) -> Result<(Arc<Self>, RedoTailRecovery)> {
        Self::open_and_recover_with_tail_floor_fn(
            db_path,
            db,
            segment_bytes,
            group_commit_window,
            durable_commit,
            tail_floor_seq,
            None::<fn(&DB) -> Option<u64>>,
        )
    }

    pub(crate) fn open_and_recover_with_tail_floor_fn<F>(
        db_path: &Path,
        db: &Arc<DB>,
        segment_bytes: Option<u64>,
        group_commit_window: Duration,
        durable_commit: bool,
        tail_floor_seq: Option<u64>,
        post_replay_floor: Option<F>,
    ) -> Result<(Arc<Self>, RedoTailRecovery)>
    where
        F: FnOnce(&DB) -> Option<u64>,
    {
        let (resume, tail) = match super::redo_scan::RedoScan::for_open(db_path, true, false)? {
            Some(scan) => {
                let (resume, tail) = scan.recover_with_tail_floor_fn(db, false, tail_floor_seq, post_replay_floor)?;
                (Some(resume), tail)
            }
            None => (None, RedoTailRecovery::default()),
        };
        let engine = Self::start(db_path, db, resume, segment_bytes, group_commit_window, durable_commit)?;
        Ok((engine, tail))
    }

    /// Start the log writer after recovery, or on a new log.
    pub(super) fn start(
        db_path: &Path,
        db: &Arc<DB>,
        resume: Option<super::redo_scan::RedoResume>,
        segment_bytes: Option<u64>,
        group_commit_window: Duration,
        durable_commit: bool,
    ) -> Result<Arc<Self>> {
        let redo_dir = db_path.join(REDO_DIR_NAME);
        let seg_bytes = resume
            .map(|r| r.meta.segment_bytes)
            .or(segment_bytes)
            .unwrap_or(DEFAULT_SEGMENT_BYTES);
        let next_block = resume.map_or(0, |r| r.next_block);
        let fresh_stream_seq = resume.map_or(INITIAL_STREAM_SEQ, |r| r.stream_seq);
        let oversized_wal_seq = resume.map_or(0, |r| r.meta.oversized_wal_seq);
        let oversized_flushed_seq = resume.map_or(0, |r| r.meta.oversized_flushed_seq);
        let pool = Arc::new(SegmentPool::open_or_create(&redo_dir, seg_bytes, next_block)?);
        let meta_epoch = if let Some(resume) = resume {
            resume.meta.meta_epoch
        } else {
            write_meta_superblock(
                &redo_dir,
                &MetaSuperblock {
                    meta_epoch: 1,
                    checkpoint_lsn: fresh_stream_seq,
                    start_logical_block: next_block,
                    start_block_stream_base: fresh_stream_seq,
                    segment_bytes: pool.seg_bytes,
                    num_segments: NUM_SEGMENTS as u32,
                    durable_block: next_block,
                    oversized_wal_seq: 0,
                    oversized_flushed_seq: 0,
                },
            )?;
            1
        };

        let base_window_us = group_commit_window.as_micros().min(u128::from(u64::MAX)) as u64;
        let ring = Arc::new(AlignedRedoRing::new(
            DEFAULT_RING_BYTES,
            fresh_stream_seq,
            next_block,
            base_window_us,
            durable_commit,
        )?);
        let engine = Arc::new(Self {
            redo_dir,
            ring: Arc::clone(&ring),
            pool: Arc::clone(&pool),
            db_ref: Arc::downgrade(db),
            self_weak: std::sync::OnceLock::new(),
            meta_epoch: AtomicU64::new(meta_epoch),
            oversized_wal_seq: AtomicU64::new(oversized_wal_seq),
            oversized_flushed_seq: AtomicU64::new(oversized_flushed_seq),
            checkpoint_in_progress: AtomicBool::new(false),
            ckpt_mu: Mutex::new(()),
            applying: RwLock::new(()),
            failed_checkpoints: AtomicU64::new(0),
            last_checkpoint_error: Mutex::new(String::new()),
            thread_handle: Mutex::new(None),
            #[cfg(any(test, feature = "internal-tests"))]
            hooks: RedoTestHooks::default(),
        });
        let _ = engine.self_weak.set(Arc::downgrade(&engine));

        let ring_worker = Arc::clone(&ring);
        let pool_worker = Arc::clone(&pool);
        let weak_self = Arc::downgrade(&engine);
        let mut tail = LgwrTailState::new(next_block)?;
        let handle = thread::Builder::new()
            .name("nano-lgwr".to_string())
            .spawn(move || {
                Self::lgwr_loop(ring_worker, pool_worker, weak_self, &mut tail);
            })
            .map_err(|e| Error::storage(format!("spawn nano-lgwr thread failed: {e}")))?;

        *engine.thread_handle.lock() = Some(handle);
        debug!(
            direct_io = engine.pool.direct_io_active,
            seg_bytes = engine.pool.seg_bytes,
            start_block = next_block,
            "nano-lgwr DirectRedoLgwr initialized"
        );
        Ok((engine, tail_recovery))
    }

    pub(super) fn collect_redo_tail_for_scan(
        redo_dir: &Path,
        meta: &MetaSuperblock,
        forward_stream: &[u8],
        floor: u64,
    ) -> Result<RedoTailRecovery> {
        let pool = SegmentPool::open_or_create(redo_dir, meta.segment_bytes, meta.start_logical_block)?;
        let mut sec_buf = AlignedRedoBuf::new_zeroed(SECTOR_BYTES)?;
        Self::collect_redo_tail_since(&pool, meta, forward_stream, floor, &mut sec_buf)
    }

    fn collect_redo_tail_since(
        pool: &SegmentPool,
        meta: &MetaSuperblock,
        forward_stream: &[u8],
        floor: u64,
        sec_buf: &mut AlignedRedoBuf,
    ) -> Result<RedoTailRecovery> {
        let mut recovery = RedoTailRecovery::default();

        // Collect bytes starting at `stream_start_seq` (`floor` when walking back,
        // or `meta.start_block_stream_base` when `floor >= start_block_stream_base`).
        let (combined_stream, stream_base): (Vec<u8>, u64) = if floor >= meta.start_block_stream_base {
            let skip = (floor - meta.start_block_stream_base) as usize;
            let Some(slice) = forward_stream.get(skip..) else {
                // No records past `floor` if checkpoint_lsn <= floor and stream hasn't reached floor;
                // if checkpoint_lsn > floor, forward_stream cannot be shorter unless ring wrapped.
                if meta.checkpoint_lsn > floor {
                    recovery.wal_gap = true;
                }
                return Ok(recovery);
            };
            (slice.to_vec(), floor)
        } else {
            let needed = usize::try_from(meta.start_block_stream_base - floor).unwrap_or(usize::MAX);
            let mut rev_chunks: Vec<Vec<u8>> = Vec::new();
            let mut collected = 0usize;
            let mut cur = meta.start_logical_block;
            let mut steps = 0u64;
            while collected < needed && cur > 0 && steps < pool.total_blocks {
                cur -= 1;
                steps += 1;
                let phys = cur % pool.total_blocks;
                let Ok(()) = pool.read_sector(phys, sec_buf) else {
                    recovery.wal_gap = true;
                    return Ok(recovery);
                };
                let Some(decoded) = decode_sector(sec_buf.as_slice())
                    .filter(|d| d.logical_block == cur && (d.flags & SECTOR_FLAG_SEALED) != 0)
                else {
                    recovery.wal_gap = true;
                    return Ok(recovery);
                };
                let end = SECTOR_HDR_BYTES + decoded.valid_len;
                let Some(payload) = sec_buf.as_slice().get(SECTOR_HDR_BYTES..end) else {
                    recovery.wal_gap = true;
                    return Ok(recovery);
                };
                collected = collected.saturating_add(payload.len());
                rev_chunks.push(payload.to_vec());
            }
            if collected < needed {
                recovery.wal_gap = true;
                return Ok(recovery);
            }
            let mut pre_stream = Vec::with_capacity(collected + forward_stream.len());
            for chunk in rev_chunks.into_iter().rev() {
                pre_stream.extend_from_slice(&chunk);
            }
            let drop_prefix = collected - needed;
            let mut combined = pre_stream.get(drop_prefix..).unwrap_or(&[]).to_vec();
            combined.extend_from_slice(forward_stream);
            (combined, floor)
        };

        let mut scan = combined_stream.as_slice();
        let mut expected_pos = stream_base;
        while scan.len() >= REC_HDR_BYTES {
            let magic = u32::from_le_bytes(
                scan.get(0..4)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| Error::internal("redo tail magic slice failed"))?,
            );
            if magic != REC_MAGIC {
                break;
            }
            let payload_len = u32::from_le_bytes(
                scan.get(4..8)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| Error::internal("redo tail len slice failed"))?,
            ) as usize;
            let end_seq = u64::from_le_bytes(
                scan.get(8..16)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| Error::internal("redo tail seq slice failed"))?,
            );
            let stored_crc = u32::from_le_bytes(
                scan.get(16..20)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| Error::internal("redo tail crc slice failed"))?,
            );
            let total_raw = REC_HDR_BYTES.saturating_add(payload_len);
            let padded_len = total_raw.next_multiple_of(SLOT_BYTES);
            if scan.len() < padded_len {
                break;
            }
            let Some(payload) = scan.get(REC_HDR_BYTES..total_raw) else {
                break;
            };
            if crc32fast::hash(payload) != stored_crc {
                recovery.wal_gap = true;
                recovery.batches.clear();
                return Ok(recovery);
            }
            let start_seq = end_seq.saturating_sub(padded_len as u64);
            if start_seq > expected_pos {
                recovery.wal_gap = true;
                recovery.batches.clear();
                return Ok(recovery);
            }
            expected_pos = expected_pos.max(end_seq);
            if end_seq > floor && !payload.is_empty() {
                recovery.batches.push((end_seq, payload.to_vec()));
            }
            let Some(next_scan) = scan.get(padded_len..) else {
                break;
            };
            scan = next_scan;
        }

        Ok(recovery)
    }

    pub fn direct_io_active(&self) -> bool {
        self.pool.direct_io_active
    }

    /// Wait for a running checkpoint and let no later one flush, so that a test can copy
    /// the directory file by file and still get the state of one moment.
    #[cfg(test)]
    pub(super) fn stop_checkpoints(&self, db: &DB) {
        self.hooks
            .set_before_flush(Some(Arc::new(|| Err(Error::storage("stopped by the test")))));
        // It takes its turn after the running one, and fails at the hook.
        let _ = self.checkpoint(db);
    }

    #[cfg(any(test, feature = "internal-tests"))]
    pub(crate) fn test_hooks(&self) -> &RedoTestHooks {
        &self.hooks
    }

    #[inline]
    pub fn latest_reserved_lsn(&self) -> u64 {
        self.ring.reserve_lsn.val.load(Ordering::Acquire)
    }

    #[inline]
    pub fn durable_lsn(&self) -> u64 {
        self.ring.durable_lsn.val.load(Ordering::Acquire)
    }

    /// Whether a batch of `raw_batch_len` bytes can go through the log at all: it must fit
    /// in the ring in memory and in half of the pool on disk.
    #[inline]
    pub fn fits_in_ring(&self, raw_batch_len: usize) -> bool {
        let padded = padded_record_len(raw_batch_len);
        padded <= self.ring.buf.len().saturating_sub(SECTOR_BYTES)
            && blocks_of_record(padded) <= self.pool.total_blocks / 2
    }

    /// Let a batch the log cannot take (`!fits_in_ring`) go through RocksDB's own log.
    ///
    /// Recovery replays this log after RocksDB's. Therefore no record may be left in it
    /// from before the batch, and none may join until the batch is applied: the first
    /// checkpoint does most of the work beside other commits, the second is short.
    pub(super) fn bypass(&self, db: &DB) -> Result<BypassGuard<'_>> {
        self.checkpoint(db)?;
        let checkpoint = self.ckpt_mu.lock();
        let applying = self.applying.write();
        self.sync_latest()?;
        let point = self.recovery_point();
        self.checkpoint_at(db, point, true)?;
        Ok(BypassGuard {
            _applying: applying,
            _checkpoint: checkpoint,
        })
    }

    /// Set room in the log aside for a batch of `payload_len` bytes and enter the stretch
    /// between staging and applying it. Waits for a checkpoint when there is no room.
    /// After an error nothing is staged: the commit may be reported as not made.
    pub(super) fn admit(&self, payload_len: usize) -> Result<RedoTicket<'_>> {
        #[cfg(any(test, feature = "internal-tests"))]
        if self.hooks.refuses_this_record() {
            return Err(Self::log_is_full("injected"));
        }
        self.admit_within(payload_len, self.pool.total_blocks - self.reserved_blocks())
    }

    /// As [`Self::admit`] for a Put or a Delete of one key.
    pub(super) fn admit_point_op(&self, is_put: bool, key: &[u8], value: Option<&[u8]>) -> Result<RedoTicket<'_>> {
        self.admit(point_batch_len(is_put, key, value.unwrap_or(&[])))
    }

    /// Admit the small record that completes a statement whose rows are already applied.
    /// It may use the last blocks, which other records leave free for it.
    pub(super) fn admit_follow_up(&self, key: &[u8], value: &[u8]) -> Result<RedoTicket<'_>> {
        self.admit_within(point_batch_len(true, key, value), self.pool.total_blocks)
    }

    fn reserved_blocks(&self) -> u64 {
        (self.pool.total_blocks / 16).min(64)
    }

    fn admit_within(&self, payload_len: usize, capacity: u64) -> Result<RedoTicket<'_>> {
        self.ring.check_error()?;
        let blocks = blocks_of_record(padded_record_len(payload_len));
        self.maybe_trigger_async_checkpoint();
        if !self.set_blocks_aside(blocks, capacity) {
            off_worker(|| self.wait_for_room(blocks, capacity))?;
        }
        // Only now: a commit that waits for a checkpoint must not hold it up.
        let applying = self
            .applying
            .try_read()
            .unwrap_or_else(|| off_worker(|| self.applying.read()));
        Ok(RedoTicket {
            redo: self,
            blocks,
            _applying: applying,
        })
    }

    fn set_blocks_aside(&self, blocks: u64, capacity: u64) -> bool {
        let limit = self.ring.checkpoint_start_block.load(Ordering::Acquire) + capacity;
        self.ring
            .admitted_end_block
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |end| {
                end.checked_add(blocks).filter(|&end| end <= limit)
            })
            .is_ok()
    }

    fn log_is_full(why: &str) -> Error {
        Error::sql_state(
            "53000",
            format!(
                "the {}: {why}. Nothing of this commit was written; try again",
                crate::error::REDO_LOG_FULL_MARKER
            ),
        )
    }

    /// Wait until `blocks` fit, as long as checkpoints finish. A checkpoint that fails, or
    /// none that finishes for a while, refuses the commit.
    fn wait_for_room(&self, blocks: u64, capacity: u64) -> Result<()> {
        #[cfg(not(any(test, feature = "internal-tests")))]
        let patience = ROOM_PATIENCE;
        #[cfg(any(test, feature = "internal-tests"))]
        let patience = self.hooks.patience().unwrap_or(ROOM_PATIENCE);
        let failures = self.failed_checkpoints.load(Ordering::Acquire);
        let mut start = self.ring.checkpoint_start_block.load(Ordering::Acquire);
        let mut deadline = Instant::now() + patience;
        loop {
            if self.set_blocks_aside(blocks, capacity) {
                return Ok(());
            }
            self.ring.check_error()?;
            if self.ring.lgwr.stop.load(Ordering::Acquire) || self.db_ref.strong_count() == 0 {
                return Err(Error::storage("the redo log is shut down"));
            }
            if self.failed_checkpoints.load(Ordering::Acquire) != failures {
                let error = self.last_checkpoint_error.lock().clone();
                return Err(Self::log_is_full(&format!(
                    "the checkpoint that would make room failed ({error})"
                )));
            }
            let now_at = self.ring.checkpoint_start_block.load(Ordering::Acquire);
            if now_at != start {
                start = now_at;
                deadline = Instant::now() + patience;
            }
            if Instant::now() >= deadline {
                return Err(Self::log_is_full(&format!(
                    "no checkpoint finished within {} s",
                    patience.as_secs_f32()
                )));
            }
            if self.recovery_point().1 > start {
                self.start_async_checkpoint();
            }
            // Records just written give back what they did not need, and say so here.
            self.ring.wake_lgwr();
            let mut guard = self.ring.space_mu.lock();
            self.ring.space_cv.wait_for(&mut guard, Duration::from_millis(1));
        }
    }

    /// Stage a batch without applying it.
    #[cfg(test)]
    fn stage_batch(&self, raw_batch: &[u8]) -> Result<u64> {
        self.admit(raw_batch.len())?.stage(raw_batch)
    }

    fn maybe_trigger_async_checkpoint(&self) {
        let durable = self.ring.durable_lsn.val.load(Ordering::Relaxed);
        let ckpt = self.ring.checkpoint_lsn.val.load(Ordering::Relaxed);
        let half_pool_payload =
            ((self.pool.total_blocks * SECTOR_PAYLOAD_BYTES as u64) / 2).max(SECTOR_PAYLOAD_BYTES as u64);
        let blocks_used = self
            .ring
            .durable_next_block
            .load(Ordering::Relaxed)
            .saturating_sub(self.ring.checkpoint_start_block.load(Ordering::Relaxed));
        let half_blocks = (self.pool.total_blocks / 2).max(2);
        if durable.saturating_sub(ckpt) < half_pool_payload && blocks_used < half_blocks {
            return;
        }
        self.start_async_checkpoint();
    }

    /// Checkpoint on a thread of its own, unless one is running.
    fn start_async_checkpoint(&self) {
        if self
            .checkpoint_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Some(weak_self) = self.self_weak.get().cloned() else {
            self.checkpoint_in_progress.store(false, Ordering::Release);
            return;
        };
        let spawned = thread::Builder::new()
            .name("nano-lgwr-ckpt".to_string())
            .spawn(move || {
                if let Some(engine) = weak_self.upgrade() {
                    if let Some(db) = engine.db_ref.upgrade() {
                        if let Err(e) = engine.checkpoint(&db) {
                            warn!("background DirectRedoLgwr checkpoint failed: {e}");
                        }
                    }
                    engine.checkpoint_in_progress.store(false, Ordering::Release);
                }
            });
        if let Err(e) = spawned {
            self.checkpoint_failed(&Error::storage(format!("no thread for a checkpoint: {e}")));
            self.checkpoint_in_progress.store(false, Ordering::Release);
        }
    }

    /// Block synchronously until `target_lsn` is persisted via `O_DIRECT | O_DSYNC`.
    pub fn request_and_wait_durable(&self, target_lsn: u64) -> Result<()> {
        self.ring.check_error()?;
        if self.ring.durable_lsn.val.load(Ordering::Acquire) >= target_lsn {
            return Ok(());
        }
        let (_waiter_guard, now_waiting) = DurableWaiterGuard::enter(&self.ring);
        self.ring
            .requested_durable_lsn
            .val
            .fetch_max(target_lsn, Ordering::AcqRel);
        let wake_target = self.ring.wake_target_waiters.load(Ordering::Relaxed).max(2);
        if now_waiting >= wake_target {
            self.ring.force_wake_lgwr();
        } else {
            self.ring.wake_lgwr();
        }

        if self.ring.durable_lsn.val.load(Ordering::Acquire) >= target_lsn {
            return Ok(());
        }
        let mut guard = self.ring.durable_mu.lock();
        loop {
            self.ring.check_error()?;
            if self.ring.durable_lsn.val.load(Ordering::Acquire) >= target_lsn {
                return Ok(());
            }
            if self.ring.lgwr.stop.load(Ordering::Acquire) {
                return Err(Error::storage("nano-lgwr shut down before durable flush completed"));
            }
            self.ring.wake_lgwr();
            self.ring.durable_cv.wait(&mut guard);
        }
    }

    /// Async non-blocking wait until `target_lsn` is persisted via `O_DIRECT | O_DSYNC`.
    pub async fn request_and_wait_durable_async(&self, target_lsn: u64) -> Result<()> {
        self.ring.check_error()?;
        if self.ring.durable_lsn.val.load(Ordering::Acquire) >= target_lsn {
            return Ok(());
        }
        let (_waiter_guard, now_waiting) = DurableWaiterGuard::enter(&self.ring);
        self.ring
            .requested_durable_lsn
            .val
            .fetch_max(target_lsn, Ordering::AcqRel);
        let wake_target = self.ring.wake_target_waiters.load(Ordering::Relaxed).max(2);
        if now_waiting >= wake_target {
            self.ring.force_wake_lgwr();
        } else {
            self.ring.wake_lgwr();
        }

        loop {
            let notified = self.ring.durable_notify_async.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.ring.check_error()?;
            if self.ring.durable_lsn.val.load(Ordering::Acquire) >= target_lsn {
                return Ok(());
            }
            if self.ring.lgwr.stop.load(Ordering::Acquire) {
                return Err(Error::storage("nano-lgwr shut down before durable flush completed"));
            }
            self.ring.wake_lgwr();
            notified.await;
        }
    }

    /// Force all currently reserved records to disk and return the synced sequence.
    pub fn sync_latest(&self) -> Result<u64> {
        let target = self.latest_reserved_lsn();
        self.request_and_wait_durable(target)?;
        Ok(target)
    }

    /// Async variant of `sync_latest`.
    pub async fn sync_latest_async(&self) -> Result<u64> {
        let target = self.latest_reserved_lsn();
        self.request_and_wait_durable_async(target).await?;
        Ok(target)
    }

    fn checkpoint_failed(&self, error: &Error) {
        *self.last_checkpoint_error.lock() = error.to_string();
        self.failed_checkpoints.fetch_add(1, Ordering::AcqRel);
    }

    /// The end of the last durable record: its LSN and the block after it.
    fn recovery_point(&self) -> (u64, u64) {
        *self.ring.durable_mu.lock()
    }

    /// Checkpoint RocksDB memtables and advance `redo.meta` superblock. Afterwards no
    /// commit made before this call is replayed by a recovery.
    pub fn checkpoint(&self, db: &DB) -> Result<()> {
        self.checkpoint_inner(db, false)
    }

    fn checkpoint_inner(&self, db: &DB, mark_oversized: bool) -> Result<()> {
        let _guard = self.ckpt_mu.lock();
        self.sync_latest()?;
        // While no commit is between its record and its rows, every durable record is in
        // a memtable. Later ones may join while the flush runs; they stay in the log.
        let point = {
            let _all_applied = self.applying.write();
            self.recovery_point()
        };
        self.checkpoint_at(db, point, mark_oversized)
    }

    /// Flush, then let recovery start at `point`. Needs `ckpt_mu`.
    fn checkpoint_at(&self, db: &DB, point: (u64, u64), mark_oversized: bool) -> Result<()> {
        let done = self.flush_and_move_start(db, point, mark_oversized);
        if let Err(e) = &done {
            self.checkpoint_failed(e);
        }
        done
    }

    fn flush_and_move_start(&self, db: &DB, (lsn, start_logical_block): (u64, u64), mark_oversized: bool) -> Result<()> {
        #[cfg(any(test, feature = "internal-tests"))]
        RedoTestHooks::run(&self.hooks.before_flush)?;
        db.flush()
            .map_err(|e| Error::storage(format!("DirectRedoLgwr checkpoint db.flush failed: {e}")))?;

        let prev_oversized = self.oversized_wal_seq.load(Ordering::Acquire);
        if prev_oversized > 0 {
            self.oversized_flushed_seq.fetch_max(prev_oversized, Ordering::AcqRel);
        }
        if mark_oversized {
            let seq = db.latest_sequence_number().saturating_add(1);
            self.oversized_wal_seq.fetch_max(seq, Ordering::AcqRel);
        }

        // The epoch chooses the slot. It moves on only after a write that succeeded, so a
        // failed one is repeated in its slot and the other keeps the last good superblock.
        let next_epoch = self.meta_epoch.load(Ordering::Acquire).saturating_add(1);
        let sb = MetaSuperblock {
            meta_epoch: next_epoch,
            checkpoint_lsn: lsn,
            start_logical_block,
            start_block_stream_base: lsn,
            segment_bytes: self.pool.seg_bytes,
            num_segments: NUM_SEGMENTS as u32,
            durable_block: self.ring.durable_next_block.load(Ordering::Acquire),
            oversized_wal_seq: self.oversized_wal_seq.load(Ordering::Acquire),
            oversized_flushed_seq: self.oversized_flushed_seq.load(Ordering::Acquire),
        };
        write_meta_superblock(&self.redo_dir, &sb)?;
        self.meta_epoch.store(next_epoch, Ordering::Release);
        self.ring
            .checkpoint_start_block
            .store(start_logical_block, Ordering::Release);
        self.ring.checkpoint_lsn.val.store(lsn, Ordering::Release);
        Ok(())
    }

    /// Choose where a write of `avail` ready bytes ends, and what the records completed by
    /// it were admitted for. A write ends with a record unless it begins inside or with
    /// one that is larger than a write.
    fn end_of_write(ring: &AlignedRedoRing, start_seq: u64, avail: usize, tail: &mut LgwrTailState) -> (usize, u64) {
        let (mut pos, mut settled) = (0, 0);
        let (left, admitted) = tail.open_record;
        if left > avail {
            tail.open_record = (left - avail, admitted);
            return (avail, 0);
        }
        if left > 0 {
            (pos, settled) = (left, admitted);
            tail.open_record = (0, 0);
        }
        while pos < avail {
            let mut len = [0u8; 4];
            ring.copy_ready_range(start_seq + pos as u64 + 4, &mut len);
            let padded = padded_record_len(u32::from_le_bytes(len) as usize);
            let blocks = blocks_of_record(padded);
            if pos + padded > avail {
                if pos == 0 {
                    tail.open_record = (padded - avail, blocks);
                    return (avail, 0);
                }
                break;
            }
            pos += padded;
            settled += blocks;
        }
        (pos, settled)
    }

    fn drain_and_flush_once(ring: &AlignedRedoRing, pool: &Arc<SegmentPool>, tail: &mut LgwrTailState) -> bool {
        // After a failed write the place of the next one is uncertain, and so is what a
        // later one would vouch for. The log stays as it is; commits get the error.
        if ring.last_error.lock().is_some() {
            return false;
        }
        let mut cursor = ring.flushed_lsn.val.load(Ordering::Relaxed);
        let reserve = ring.reserve_lsn.val.load(Ordering::Acquire);
        let mut avail = 0u64;

        while cursor < reserve && (avail as usize) < MAX_WRITE_BYTES {
            let idx = ring.slot_index(cursor);
            let ready = ring.slot_ready.get(idx).map_or(0, |s| s.load(Ordering::Acquire));
            if ready != cursor {
                break;
            }
            cursor += SLOT_BYTES as u64;
            avail += SLOT_BYTES as u64;
        }

        if avail == 0 {
            return false;
        }

        let start_seq = ring.flushed_lsn.val.load(Ordering::Relaxed);
        let (avail_usize, settled) = Self::end_of_write(ring, start_seq, avail as usize, tail);
        let avail = avail_usize as u64;
        let first_block = tail.logical_block;
        tail.staging.resize(avail_usize, 0);
        ring.copy_ready_range(start_seq, &mut tail.staging);

        let mut remaining: &[u8] = &tail.staging;
        let mut sectors_in_io = 0usize;
        let mut io_start_phys_block = 0u64;
        let pre_arrivals = ring.commit_arrivals.val.load(Ordering::Acquire);
        let pre_waiters = ring.active_waiters.val.load(Ordering::Acquire);
        let io_start = Instant::now();

        let flush_res = (|| -> Result<()> {
            let past = first_block + avail_usize.div_ceil(SECTOR_PAYLOAD_BYTES) as u64;
            if past > ring.checkpoint_start_block.load(Ordering::Acquire) + pool.total_blocks {
                return Err(Error::internal(
                    "the redo log would overwrite blocks no checkpoint covers",
                ));
            }
            while !remaining.is_empty() {
                if sectors_in_io * SECTOR_BYTES >= tail.io_buf.len() {
                    let slice = tail
                        .io_buf
                        .as_slice()
                        .get(..sectors_in_io * SECTOR_BYTES)
                        .ok_or_else(|| Error::internal("redo io_buf slice"))?;
                    pool.pwrite_contiguous(io_start_phys_block, slice)?;
                    sectors_in_io = 0;
                }

                let take = SECTOR_PAYLOAD_BYTES.min(remaining.len());
                let phys = tail.logical_block % pool.total_blocks;
                if sectors_in_io == 0 {
                    io_start_phys_block = phys;
                }

                let off = sectors_in_io * SECTOR_BYTES;
                let sec = tail
                    .io_buf
                    .as_mut_slice()
                    .get_mut(off..off + SECTOR_BYTES)
                    .ok_or_else(|| Error::internal("redo io_buf sector slice"))?;
                if let (Some(src), Some(dst)) = (
                    remaining.get(..take),
                    sec.get_mut(SECTOR_HDR_BYTES..SECTOR_HDR_BYTES + take),
                ) {
                    dst.copy_from_slice(src);
                }
                stamp_sector_header(
                    sec,
                    tail.logical_block,
                    (tail.logical_block - first_block) as u32,
                    take,
                    SECTOR_FLAG_SEALED | SECTOR_FLAG_WRITE_START,
                );
                tail.logical_block = tail.logical_block.saturating_add(1);
                sectors_in_io += 1;
                remaining = remaining.get(take..).unwrap_or(&[]);
            }

            if sectors_in_io > 0 {
                let slice = tail
                    .io_buf
                    .as_slice()
                    .get(..sectors_in_io * SECTOR_BYTES)
                    .ok_or_else(|| Error::internal("redo io_buf final slice"))?;
                pool.pwrite_contiguous(io_start_phys_block, slice)?;
            }
            Ok(())
        })();

        match flush_res {
            Ok(()) => {
                let io_us = io_start.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
                tail.ewma_flush_us = if tail.ewma_flush_us == 0 {
                    io_us
                } else {
                    (tail.ewma_flush_us.saturating_mul(3).saturating_add(io_us)) / 4
                };
                let post_arrivals = ring.commit_arrivals.val.load(Ordering::Acquire);
                let post_waiters = ring.active_waiters.val.load(Ordering::Acquire);
                let req_lsn = ring.requested_durable_lsn.val.load(Ordering::Acquire);
                if pre_waiters >= 2 || post_waiters >= 2 || post_arrivals > pre_arrivals {
                    tail.last_multi_client_at = Some(Instant::now());
                }
                let peak_waiters = pre_waiters.max(post_waiters).max(1);
                if req_lsn > start_seq || peak_waiters >= 2 {
                    let decayed = tail
                        .last_multi_client_at
                        .is_none_or(|t| t.elapsed() > Duration::from_millis(250));
                    let sample_x16 = peak_waiters.saturating_mul(16);
                    tail.ewma_durable_cohort_x16 = if decayed {
                        16
                    } else {
                        (tail.ewma_durable_cohort_x16.saturating_mul(3) + sample_x16 + 2) / 4
                    };
                }

                let end_seq = start_seq + avail;
                ring.flushed_lsn.val.store(end_seq, Ordering::Release);
                ring.durable_next_block.store(tail.logical_block, Ordering::Release);
                ring.durable_lsn.val.store(end_seq, Ordering::Release);
                {
                    let mut g = ring.durable_mu.lock();
                    if tail.open_record.0 == 0 {
                        *g = (end_seq, tail.logical_block);
                    }
                    ring.durable_cv.notify_all();
                }
                tail.unsettled_blocks += tail.logical_block - first_block;
                if settled > tail.unsettled_blocks {
                    ring.admitted_end_block
                        .fetch_sub(settled - tail.unsettled_blocks, Ordering::AcqRel);
                }
                tail.unsettled_blocks = tail.unsettled_blocks.saturating_sub(settled);
                ring.durable_notify_async.notify_waiters();
                {
                    let _g = ring.space_mu.lock();
                    ring.space_cv.notify_all();
                }
                let cur_phys = tail.logical_block % pool.total_blocks;
                let cur_seg = (cur_phys / pool.blocks_per_seg) as usize;
                let block_in_seg = cur_phys % pool.blocks_per_seg;
                pool.maybe_preinit_next_segment(cur_seg, block_in_seg);
                true
            }
            Err(e) => {
                ring.record_error(e.to_string());
                false
            }
        }
    }

    fn maybe_coalesce_before_flush(ring: &AlignedRedoRing, tail: &mut LgwrTailState, just_flushed: bool) {
        if ring.base_window_us == 0 || ring.lgwr.stop.load(Ordering::Acquire) {
            return;
        }
        let req = ring.requested_durable_lsn.val.load(Ordering::Acquire);
        let durable = ring.durable_lsn.val.load(Ordering::Relaxed);
        if req <= durable {
            return;
        }
        let reserve = ring.reserve_lsn.val.load(Ordering::Acquire);
        let flushed = ring.flushed_lsn.val.load(Ordering::Relaxed);
        if reserve.saturating_sub(flushed) >= DIRTY_WATERMARK_BYTES {
            return;
        }
        let waiters = ring.active_waiters.val.load(Ordering::Acquire);
        if waiters >= 2 {
            tail.last_multi_client_at = Some(Instant::now());
        }
        if tail
            .last_multi_client_at
            .is_none_or(|t| t.elapsed() > Duration::from_millis(250))
        {
            tail.ewma_durable_cohort_x16 = 16;
            return;
        }
        let ewma_cohort = (tail.ewma_durable_cohort_x16.saturating_add(8) / 16).max(1);
        let dynamic_early = ewma_cohort.max(EARLY_FLUSH_WAITERS).min(128);
        if waiters >= dynamic_early {
            return;
        }
        if just_flushed && waiters >= 2 && waiters >= ewma_cohort {
            return;
        }

        let base = ring.base_window_us;
        let ewma = tail.ewma_flush_us;
        let (coalesce_us, wake_target) = if just_flushed {
            let us = if ewma < 500 {
                (ewma / 4).min(100)
            } else {
                (ewma / 5).clamp(400, 1_500)
            };
            (us, ewma_cohort.clamp(3, 128))
        } else {
            let us = if ewma == 0 {
                base.min(1_000)
            } else if ewma < 500 {
                (ewma / 2).min(base)
            } else if ewma < 4_000 {
                let hi = base.max(1_500);
                let lo = (base / 2).min(hi);
                (ewma / 3).clamp(lo, hi)
            } else {
                let lo = base.clamp(1_500, 4_500);
                (ewma / 3).clamp(lo, 4_500)
            };
            let target = if waiters >= 2 {
                waiters.saturating_add(2).max(ewma_cohort).min(128)
            } else {
                ewma_cohort.clamp(4, 128)
            };
            (us, target)
        };
        if coalesce_us == 0 {
            return;
        }

        ring.wake_target_waiters.store(wake_target, Ordering::Release);
        let deadline = Instant::now() + Duration::from_micros(coalesce_us);
        if coalesce_us <= 60 {
            while Instant::now() < deadline {
                if ring.lgwr.stop.load(Ordering::Acquire)
                    || ring.active_waiters.val.load(Ordering::Acquire) >= wake_target
                {
                    break;
                }
                let r = ring.reserve_lsn.val.load(Ordering::Acquire);
                let f = ring.flushed_lsn.val.load(Ordering::Relaxed);
                if r.saturating_sub(f) >= DIRTY_WATERMARK_BYTES {
                    break;
                }
                std::hint::spin_loop();
            }
            ring.wake_target_waiters.store(EARLY_FLUSH_WAITERS, Ordering::Relaxed);
            return;
        }

        {
            let mut g = ring.doorbell_mu.lock();
            loop {
                if ring.lgwr.stop.load(Ordering::Acquire)
                    || ring.active_waiters.val.load(Ordering::Acquire) >= wake_target
                {
                    break;
                }
                let r = ring.reserve_lsn.val.load(Ordering::Acquire);
                let f = ring.flushed_lsn.val.load(Ordering::Relaxed);
                if r.saturating_sub(f) >= DIRTY_WATERMARK_BYTES {
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                ring.doorbell_cv
                    .wait_for(&mut g, deadline.saturating_duration_since(now));
            }
        }
        ring.wake_target_waiters.store(EARLY_FLUSH_WAITERS, Ordering::Relaxed);
    }

    fn lgwr_loop(
        ring: Arc<AlignedRedoRing>,
        pool: Arc<SegmentPool>,
        weak_self: std::sync::Weak<DirectRedoLgwr>,
        tail: &mut LgwrTailState,
    ) {
        let _ = &weak_self;
        let mut just_flushed = false;
        loop {
            ring.lgwr.state.store(LGWR_AWAKE, Ordering::Release);
            Self::maybe_coalesce_before_flush(&ring, tail, just_flushed);
            #[cfg(any(test, feature = "internal-tests"))]
            if ring.reserve_lsn.val.load(Ordering::Acquire) > ring.flushed_lsn.val.load(Ordering::Relaxed) {
                if let Some(engine) = weak_self.upgrade() {
                    let _ = RedoTestHooks::run(&engine.hooks.before_log_write);
                }
            }
            let did_work = Self::drain_and_flush_once(&ring, &pool, tail);
            if ring.last_error.lock().is_some() {
                let mut g = ring.doorbell_mu.lock();
                while !ring.lgwr.stop.load(Ordering::Acquire) {
                    ring.doorbell_cv.wait_for(&mut g, Duration::from_secs(1));
                }
                break;
            }
            just_flushed = did_work;

            let reserve = ring.reserve_lsn.val.load(Ordering::Acquire);
            let flushed = ring.flushed_lsn.val.load(Ordering::Relaxed);
            let req = ring.requested_durable_lsn.val.load(Ordering::Acquire);
            let durable = ring.durable_lsn.val.load(Ordering::Relaxed);

            if ring.lgwr.stop.load(Ordering::Acquire) {
                while Self::drain_and_flush_once(&ring, &pool, tail) {}
                break;
            }

            if req > durable || reserve.saturating_sub(flushed) >= DIRTY_WATERMARK_BYTES {
                if !did_work {
                    std::hint::spin_loop();
                }
                continue;
            }

            just_flushed = false;
            if reserve > flushed {
                // High-frequency heartbeat for dirty uncommitted/non-durable ring data.
                ring.lgwr.state.store(LGWR_PARKED, Ordering::Release);
                let mut g = ring.doorbell_mu.lock();
                if ring.requested_durable_lsn.val.load(Ordering::Acquire)
                    <= ring.durable_lsn.val.load(Ordering::Relaxed)
                    && ring
                        .reserve_lsn
                        .val
                        .load(Ordering::Acquire)
                        .saturating_sub(ring.flushed_lsn.val.load(Ordering::Relaxed))
                        < DIRTY_WATERMARK_BYTES
                    && !ring.lgwr.stop.load(Ordering::Acquire)
                {
                    ring.doorbell_cv
                        .wait_for(&mut g, Duration::from_micros(ring.non_durable_heartbeat_us));
                }
                ring.lgwr.state.store(LGWR_AWAKE, Ordering::Release);
                continue;
            }

            // Ring is completely clean: park with 0% CPU until woken by watermark/commit/stop.
            ring.lgwr.state.store(LGWR_PARKED, Ordering::Release);
            let mut g = ring.doorbell_mu.lock();
            if ring.reserve_lsn.val.load(Ordering::Acquire) == ring.flushed_lsn.val.load(Ordering::Relaxed)
                && ring.requested_durable_lsn.val.load(Ordering::Acquire)
                    <= ring.durable_lsn.val.load(Ordering::Relaxed)
                && !ring.lgwr.stop.load(Ordering::Acquire)
            {
                ring.doorbell_cv.wait(&mut g);
            } else {
                ring.lgwr.state.store(LGWR_AWAKE, Ordering::Release);
            }
        }
    }
}

impl Drop for DirectRedoLgwr {
    fn drop(&mut self) {
        self.ring.lgwr.stop.store(true, Ordering::Release);
        self.ring.wake_lgwr();
        {
            let _g = self.ring.doorbell_mu.lock();
            self.ring.doorbell_cv.notify_all();
        }
        if let Some(handle) = self.thread_handle.lock().take() {
            if handle.thread().id() != std::thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use rocksdb::{WriteBatch, WriteOptions};

    #[test]
    fn direct_redo_recovers_committed_batches_without_flush() {
        let dir = tempfile::tempdir().unwrap();
        let seg_bytes = 512 * 1024;
        {
            let mut opts = rocksdb::Options::default();
            opts.create_if_missing(true);
            let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
            let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(seg_bytes)).unwrap();

            let mut wopts = WriteOptions::default();
            wopts.disable_wal(true);
            for i in 0..50u32 {
                let mut b = WriteBatch::default();
                b.put(format!("data:t:{i}").as_bytes(), format!("val_{i}").as_bytes());
                let lsn = redo.stage_batch(b.data()).unwrap();
                db.write_opt(b, &wopts).unwrap();
                if i % 7 == 0 {
                    redo.request_and_wait_durable(lsn).unwrap();
                }
            }
            redo.sync_latest().unwrap();
            // Simulate crash by corrupting/skipping memtable flush: `db` dropped cleanly
            // isn't possible if RocksDB flushes memtables? RocksDB `disable_wal=true` does
            // NOT flush memtables on `DB::drop` unless triggered! Verify after reopen.
            drop(redo);
        }

        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(false);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(seg_bytes)).unwrap();
        for i in 0..50u32 {
            let v = db.get(format!("data:t:{i}").as_bytes()).unwrap();
            assert_eq!(v.as_deref(), Some(format!("val_{i}").as_bytes()), "missing key {i}");
        }
        drop(redo);
    }

    #[test]
    fn torn_ping_pong_tail_preserves_prior_durable_beat() {
        let dir = tempfile::tempdir().unwrap();
        let seg_bytes = 256 * 1024;
        let redo_dir = dir.path().join(REDO_DIR_NAME);
        let pool = SegmentPool::open_or_create(&redo_dir, seg_bytes, 0).unwrap();
        let meta = MetaSuperblock {
            meta_epoch: 1,
            checkpoint_lsn: INITIAL_STREAM_SEQ,
            start_logical_block: 0,
            start_block_stream_base: INITIAL_STREAM_SEQ,
            segment_bytes: pool.seg_bytes,
            num_segments: NUM_SEGMENTS as u32,
            durable_block: 0,
            oversized_wal_seq: 0,
            oversized_flushed_seq: 0,
        };
        write_meta_superblock(&redo_dir, &meta).unwrap();

        // Prepare batch 1 (durable beat 1) and batch 2.
        let mut b1 = WriteBatch::default();
        b1.put(b"k1", b"v1");
        let rec1_raw = REC_HDR_BYTES + b1.data().len();
        let rec1_padded = rec1_raw.next_multiple_of(SLOT_BYTES);
        let mut rec1 = vec![0u8; rec1_padded];
        rec1[0..4].copy_from_slice(&REC_MAGIC.to_le_bytes());
        rec1[4..8].copy_from_slice(&(b1.data().len() as u32).to_le_bytes());
        rec1[8..16].copy_from_slice(&(INITIAL_STREAM_SEQ + rec1_padded as u64).to_le_bytes());
        rec1[16..20].copy_from_slice(&crc32fast::hash(b1.data()).to_le_bytes());
        rec1[REC_HDR_BYTES..rec1_raw].copy_from_slice(b1.data());

        // Write durable beat 1 to canonical slot phys(0) (`overwrite_gen = 0`, PARTIAL).
        let mut sec0 = AlignedRedoBuf::new_zeroed(SECTOR_BYTES).unwrap();
        sec0.as_mut_slice()[SECTOR_HDR_BYTES..SECTOR_HDR_BYTES + rec1.len()].copy_from_slice(&rec1);
        stamp_sector_header(sec0.as_mut_slice(), 0, 0, rec1.len(), SECTOR_FLAG_PARTIAL);
        pool.pwrite_contiguous(0, &sec0.as_slice()[..SECTOR_BYTES]).unwrap();

        // Simulate a TORN write of beat 2 on buddy slot phys(1) (`overwrite_gen = 1`, corrupted byte).
        let mut sec1 = AlignedRedoBuf::new_zeroed(SECTOR_BYTES).unwrap();
        sec1.as_mut_slice()[SECTOR_HDR_BYTES..SECTOR_HDR_BYTES + rec1.len()].copy_from_slice(&rec1);
        stamp_sector_header(sec1.as_mut_slice(), 0, 1, rec1.len(), SECTOR_FLAG_PARTIAL);
        sec1.as_mut_slice()[SECTOR_HDR_BYTES] ^= 0xff; // corrupt CRC
        pool.pwrite_contiguous(1, &sec1.as_slice()[..SECTOR_BYTES]).unwrap();

        // Recovering must recover beat 1 intact from canonical slot phys(0)!
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, dir.path()).unwrap();
        let scan = crate::storage::redo_scan::RedoScan::for_open(dir.path(), true, false)
            .unwrap()
            .unwrap();
        assert_eq!(scan.recover(&db, false).unwrap().next_block, 1);
        assert_eq!(db.get(b"k1").unwrap().as_deref(), Some(b"v1".as_slice()));
        let _ = pool.read_sector_for_test(0).unwrap();
    }

    #[tokio::test]
    async fn concurrent_c16_async_and_sync_waiters_all_persist() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(512 * 1024)).unwrap();

        let mut handles = Vec::new();
        for t in 0..16u32 {
            let redo = Arc::clone(&redo);
            let db = Arc::clone(&db);
            handles.push(tokio::spawn(async move {
                let mut wopts = WriteOptions::default();
                wopts.disable_wal(true);
                for iter in 0..10u32 {
                    let mut b = WriteBatch::default();
                    b.put(format!("data:c:{t}:{iter}").as_bytes(), b"payload");
                    let lsn = redo.stage_batch(b.data()).unwrap();
                    db.write_opt(b, &wopts).unwrap();
                    redo.request_and_wait_durable_async(lsn).await.unwrap();
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        redo.checkpoint(&db).unwrap();
        assert!(redo.durable_lsn() >= redo.latest_reserved_lsn());
    }

    #[test]
    fn multi_beat_checkpoint_and_recovery_preserves_post_checkpoint_writes() {
        let dir = tempfile::tempdir().unwrap();
        let seg_bytes = 256 * 1024;
        {
            let mut opts = rocksdb::Options::default();
            opts.create_if_missing(true);
            let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
            let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(seg_bytes)).unwrap();

            let mut wopts = WriteOptions::default();
            wopts.disable_wal(true);

            // Pre-checkpoint beats (2 distinct beats).
            for i in 0..8u32 {
                let mut b = WriteBatch::default();
                b.put(format!("data:pre:{i}").as_bytes(), format!("pre_{i}").as_bytes());
                let lsn = redo.stage_batch(b.data()).unwrap();
                db.write_opt(b, &wopts).unwrap();
                if i % 4 == 3 {
                    redo.request_and_wait_durable(lsn).unwrap();
                }
            }
            redo.checkpoint(&db).unwrap();

            // Post-checkpoint multi-beat writes (both small and multi-sector payload > 4072B).
            for i in 0..6u32 {
                let mut b = WriteBatch::default();
                let payload = vec![b'x'; if i == 3 { 5120 } else { 64 }];
                b.put(format!("data:post:{i}").as_bytes(), &payload);
                let lsn = redo.stage_batch(b.data()).unwrap();
                db.write_opt(b, &wopts).unwrap();
                redo.request_and_wait_durable(lsn).unwrap();
            }
            // Drop without extra checkpoint so reopen replays post-checkpoint sectors into DB.
            drop(redo);
        }

        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(false);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(seg_bytes)).unwrap();
        for i in 0..8u32 {
            assert_eq!(
                db.get(format!("data:pre:{i}").as_bytes()).unwrap().as_deref(),
                Some(format!("pre_{i}").as_bytes())
            );
        }
        for i in 0..6u32 {
            let expected = vec![b'x'; if i == 3 { 5120 } else { 64 }];
            assert_eq!(
                db.get(format!("data:post:{i}").as_bytes()).unwrap().as_deref(),
                Some(expected.as_slice()),
                "missing post-checkpoint key {i}"
            );
        }
        drop(redo);
    }

    #[test]
    fn concurrent_durable_commits_coalesce_and_recover() {
        let dir = tempfile::tempdir().unwrap();
        let seg_bytes = 256 * 1024;
        {
            let mut opts = rocksdb::Options::default();
            opts.create_if_missing(true);
            let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
            let redo = DirectRedoLgwr::open_and_recover_with_options(
                dir.path(),
                &db,
                Some(seg_bytes),
                Duration::from_micros(1_000),
                true,
            )
            .unwrap();

            let mut workers = Vec::new();
            for tid in 0..8u32 {
                let redo = Arc::clone(&redo);
                let db = Arc::clone(&db);
                workers.push(thread::spawn(move || {
                    let mut wopts = WriteOptions::default();
                    wopts.disable_wal(true);
                    for iter in 0..8u32 {
                        let mut b = WriteBatch::default();
                        b.put(
                            format!("data:coal:{tid}:{iter}").as_bytes(),
                            format!("v:{tid}:{iter}").as_bytes(),
                        );
                        let lsn = redo.stage_batch(b.data()).unwrap();
                        db.write_opt(b, &wopts).unwrap();
                        redo.request_and_wait_durable(lsn).unwrap();
                    }
                }));
            }
            for w in workers {
                w.join().unwrap();
            }
            assert_eq!(redo.ring.active_waiters.val.load(Ordering::Acquire), 0);
            assert!(redo.durable_lsn() >= redo.latest_reserved_lsn());
            drop(redo);
        }

        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(false);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover_with_options(
            dir.path(),
            &db,
            Some(seg_bytes),
            Duration::from_micros(1_000),
            true,
        )
        .unwrap();
        for tid in 0..8u32 {
            for iter in 0..8u32 {
                let expected = format!("v:{tid}:{iter}");
                assert_eq!(
                    db.get(format!("data:coal:{tid}:{iter}").as_bytes()).unwrap().as_deref(),
                    Some(expected.as_bytes()),
                    "missing coalesced key {tid}:{iter}"
                );
            }
        }
        drop(redo);
    }

    #[test]
    fn segment_boundary_crossing_and_lazy_init_recovers_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let seg_bytes = 256 * 1024;
        let payload = vec![b'z'; 64 * 1024];
        {
            let mut opts = rocksdb::Options::default();
            opts.create_if_missing(true);
            let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
            let redo = DirectRedoLgwr::open_and_recover_with_options(
                dir.path(),
                &db,
                Some(seg_bytes),
                Duration::from_micros(1_000),
                true,
            )
            .unwrap();
            let mut wopts = WriteOptions::default();
            wopts.disable_wal(true);

            // 5 * 64 KiB = 320 KiB > 256 KiB seg_bytes -> forces lazy init + spill into redo_1.seg.
            for i in 0..5u32 {
                let mut b = WriteBatch::default();
                b.put(format!("data:seg:{i}").as_bytes(), &payload);
                let lsn = redo.stage_batch(b.data()).unwrap();
                db.write_opt(b, &wopts).unwrap();
                redo.request_and_wait_durable(lsn).unwrap();
            }
            drop(redo);
        }

        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(false);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover_with_options(
            dir.path(),
            &db,
            Some(seg_bytes),
            Duration::from_micros(1_000),
            true,
        )
        .unwrap();
        for i in 0..5u32 {
            assert_eq!(
                db.get(format!("data:seg:{i}").as_bytes()).unwrap().as_deref(),
                Some(payload.as_slice()),
                "missing cross-segment key {i}"
            );
        }
        drop(redo);
    }

    /// The directory as a crash at this moment would leave it.
    fn crashed_copy(from: &Path) -> tempfile::TempDir {
        fn copy(from: &Path, to: &Path) {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                let target = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), &target).unwrap();
                }
            }
        }
        let crashed = tempfile::tempdir().unwrap();
        copy(from, crashed.path());
        crashed
    }

    /// One write of the log takes at most 1 MiB. Here it ends inside the second record,
    /// while a checkpoint that waited for the first one takes its position.
    #[test]
    fn a_checkpoint_after_part_of_a_record_starts_where_a_record_does() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, None).unwrap();
        let commit = |key: &str, len: usize| {
            let mut wopts = WriteOptions::default();
            wopts.disable_wal(true);
            let mut batch = WriteBatch::default();
            batch.put(key, vec![0x7A; len]);
            let mut ticket = redo.admit(batch.data().len()).unwrap();
            let lsn = ticket.stage(batch.data()).unwrap();
            db.write_opt(batch, &wopts).unwrap();
            lsn
        };

        // The log writer makes as many writes as it is allowed to.
        let allowed = Arc::new((Mutex::new(0_u64), Condvar::new()));
        let allow = |writes: u64| {
            let allowed = Arc::clone(&allowed);
            move || {
                *allowed.0.lock() = writes;
                allowed.1.notify_all();
            }
        };
        let waits = Arc::clone(&allowed);
        redo.test_hooks().set_before_log_write(Some(Arc::new(move || {
            let mut left = waits.0.lock();
            while *left == 0 {
                waits.1.wait(&mut left);
            }
            *left -= 1;
            Ok(())
        })));
        let go_on = allow(u64::MAX);
        redo.test_hooks().set_before_flush(Some(Arc::new(move || {
            go_on();
            Ok(())
        })));

        commit("first", 300_000);
        let checkpoint = {
            let (redo, db) = (Arc::clone(&redo), Arc::clone(&db));
            thread::spawn(move || redo.checkpoint(&db))
        };
        while redo.ring.active_waiters.val.load(Ordering::SeqCst) == 0 {
            thread::sleep(Duration::from_millis(1));
        }
        let second = commit("second", 1_200_000);
        allow(1)();
        checkpoint.join().unwrap().unwrap();
        redo.request_and_wait_durable(second).unwrap();
        // Its rows are in no table file, only in the log.
        let third = commit("third", 1_000);
        redo.request_and_wait_durable(third).unwrap();
        redo.test_hooks().set_before_log_write(None);
        redo.test_hooks().set_before_flush(None);

        let crashed = crashed_copy(dir.path());
        let db = Arc::new(DB::open(&opts, crashed.path()).unwrap());
        let _redo = DirectRedoLgwr::open_and_recover(crashed.path(), &db, None).unwrap();
        for (key, len) in [("first", 300_000), ("second", 1_200_000), ("third", 1_000)] {
            let found = db.get(key).unwrap().map(|value| value.len());
            assert_eq!(found, Some(len), "the acknowledged commit '{key}' after a crash");
        }
    }

    #[test]
    fn a_checkpoint_beside_large_writes_never_starts_inside_a_record() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        // The copy below takes one file after the other; no table file may change meanwhile.
        opts.set_disable_auto_compactions(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, None).unwrap();
        let done = Arc::new(AtomicBool::new(false));
        // Together they keep more in the ring than the log writer takes in one write.
        let writers: Vec<_> = (0..6_u32)
            .map(|writer| {
                let (redo, db, done) = (Arc::clone(&redo), Arc::clone(&db), Arc::clone(&done));
                thread::spawn(move || {
                    let mut wopts = WriteOptions::default();
                    wopts.disable_wal(true);
                    let mut written = 0_u32;
                    while !done.load(Ordering::SeqCst) {
                        let mut batch = WriteBatch::default();
                        batch.put(format!("w{writer}:last"), written.to_le_bytes());
                        batch.put(format!("w{writer}:body"), vec![0x7A; 300_000]);
                        let mut ticket = redo.admit(batch.data().len()).unwrap();
                        let lsn = ticket.stage(batch.data()).unwrap();
                        db.write_opt(batch, &wopts).unwrap();
                        drop(ticket);
                        redo.request_and_wait_durable(lsn).unwrap();
                        written += 1;
                    }
                    written
                })
            })
            .collect();
        let mut inside = Vec::new();
        for _ in 0..40 {
            redo.checkpoint(&db).unwrap();
            let meta = read_meta_superblock(&redo.redo_dir).unwrap().unwrap();
            thread::sleep(Duration::from_millis(3));
            let Some(raw) = redo
                .pool
                .try_read_sector_for_test(meta.start_logical_block % redo.pool.total_blocks)
                .unwrap()
            else {
                continue;
            };
            let skip = (meta.checkpoint_lsn - meta.start_block_stream_base) as usize;
            if decode_sector(&raw).is_some_and(|sector| sector.logical_block == meta.start_logical_block)
                && raw[SECTOR_HDR_BYTES + skip..][..4] != REC_MAGIC.to_le_bytes()
            {
                inside.push(meta.start_logical_block);
            }
        }
        done.store(true, Ordering::SeqCst);
        let written: Vec<u32> = writers.into_iter().map(|w| w.join().unwrap()).collect();
        assert!(inside.is_empty(), "checkpoints that start inside a record: {inside:?}");

        redo.stop_checkpoints(&db);
        let crashed = crashed_copy(dir.path());
        let db = Arc::new(DB::open(&opts, crashed.path()).unwrap());
        let _redo = DirectRedoLgwr::open_and_recover(crashed.path(), &db, None).unwrap();
        for (writer, count) in written.iter().enumerate() {
            let last = db.get(format!("w{writer}:last")).unwrap().unwrap();
            assert_eq!(u32::from_le_bytes(last.as_slice().try_into().unwrap()) + 1, *count);
        }
    }

    #[test]
    fn records_staged_together_count_against_the_room_in_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        // 256 blocks: five of the twelve records below.
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(256 * 1024)).unwrap();
        redo.test_hooks().set_patience(Duration::from_millis(200));
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let held = Arc::clone(&release);
        redo.test_hooks().set_before_flush(Some(Arc::new(move || {
            let mut open = held.0.lock();
            while !*open {
                held.1.wait(&mut open);
            }
            Ok(())
        })));

        let start = Arc::new(std::sync::Barrier::new(12));
        let writers: Vec<_> = (0..12_u32)
            .map(|id| {
                let (redo, db, start) = (Arc::clone(&redo), Arc::clone(&db), Arc::clone(&start));
                thread::spawn(move || {
                    let mut wopts = WriteOptions::default();
                    wopts.disable_wal(true);
                    let mut batch = WriteBatch::default();
                    batch.put(format!("k{id}"), vec![id as u8; 180_000]);
                    start.wait();
                    let mut ticket = redo.admit(batch.data().len()).ok()?;
                    let lsn = ticket.stage(batch.data()).ok()?;
                    db.write_opt(batch, &wopts).unwrap();
                    drop(ticket);
                    redo.request_and_wait_durable(lsn).ok()?;
                    Some(id)
                })
            })
            .collect();
        let acknowledged: Vec<u32> = writers.into_iter().filter_map(|w| w.join().unwrap()).collect();
        let crashed = crashed_copy(dir.path());
        redo.test_hooks().set_before_flush(None);
        *release.0.lock() = true;
        release.1.notify_all();
        drop(redo);

        let db = Arc::new(DB::open(&opts, crashed.path()).unwrap());
        let _redo = DirectRedoLgwr::open_and_recover(crashed.path(), &db, None).unwrap();
        let lost: Vec<u32> = acknowledged
            .iter()
            .copied()
            .filter(|id| db.get(format!("k{id}")).unwrap().is_none())
            .collect();
        assert!(lost.is_empty(), "acknowledged {acknowledged:?}, lost {lost:?}");
        assert!((1..=5).contains(&acknowledged.len()), "acknowledged {acknowledged:?}");
    }

    #[test]
    fn a_full_log_waits_for_a_checkpoint_and_refuses_when_it_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        // 256 blocks.
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, Some(256 * 1024)).unwrap();
        let write = |id: u32| -> Result<()> {
            let mut wopts = WriteOptions::default();
            wopts.disable_wal(true);
            let mut batch = WriteBatch::default();
            batch.put(format!("k{id}"), vec![id as u8; 180_000]);
            let mut ticket = redo.admit(batch.data().len())?;
            let lsn = ticket.stage(batch.data())?;
            db.write_opt(batch, &wopts)?;
            drop(ticket);
            redo.request_and_wait_durable(lsn)
        };
        // Many times the size of the log, without a refusal.
        for id in 0..60 {
            write(id).unwrap();
        }
        redo.checkpoint(&db).unwrap();

        redo.test_hooks()
            .set_before_flush(Some(Arc::new(|| Err(Error::storage("no space left")))));
        let started = Instant::now();
        let refused = (100..120).map(write).find_map(Result::err).expect("the log is full");
        assert!(refused.to_string().contains("no space left"), "{refused}");
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "a failure is reported at once"
        );
        assert!(write(120).is_err());

        redo.test_hooks().set_before_flush(None);
        write(121).unwrap();
        assert!(db.get("k120").unwrap().is_none());
        assert_eq!(
            redo.ring.admitted_end_block.load(Ordering::SeqCst),
            redo.ring.durable_next_block.load(Ordering::SeqCst),
            "every block set aside was used or given back"
        );
    }

    #[test]
    fn blocks_set_aside_match_what_mixed_records_use() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        let redo = DirectRedoLgwr::open_and_recover(dir.path(), &db, None).unwrap();
        let sizes = [
            10, 4_000, 4_100, 1_048_500, 1_048_576, 1_100_000, 100, 1_900_000, 70_000,
        ];
        for round in 0..4 {
            for size in sizes {
                redo.stage_batch(&vec![0; size + round]).unwrap();
            }
        }
        let end = redo.sync_latest().unwrap();
        // The writer reports a write before it settles the blocks of it.
        let deadline = Instant::now() + Duration::from_secs(10);
        while redo.ring.admitted_end_block.load(Ordering::SeqCst) != redo.recovery_point().1 {
            assert!(Instant::now() < deadline, "blocks set aside are never given back");
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(redo.recovery_point().0, end);
    }
}
