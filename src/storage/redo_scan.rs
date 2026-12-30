//! Reading back the direct redo log, before anything writes to the data directory.
//!
//! The log (`super::redo_lgwr`) is a ring of numbered 4 KiB blocks. Recovery starts at the
//! block the superblock names and follows the numbers. Where they stop is normally the end
//! of the log: the last write was torn by the crash, or there was none. It is not the end
//! when something proves that the block was on disk once:
//!
//! - the superblock says how far the log was durable when it was written;
//! - every write says in its blocks where it began, and it began only after everything
//!   before it was durable, so one valid block vouches for all blocks before its write;
//! - the block before the start carries a number from the next lap: the ring came round
//!   and overwrote its own start.
//!
//! Such a log lost commits that were acknowledged. The open is refused, with nothing
//! changed, until the operator accepts the loss. Logs of earlier releases carry no
//! write starts; for them only the last rule applies, since a gap alone could be the
//! leftover of an earlier crash.

use super::redo_lgwr::{
    decode_sector, read_meta_superblock, sync_dir, write_meta_superblock, DecodedSector, MetaSuperblock,
    DEFAULT_SEGMENT_BYTES, INITIAL_STREAM_SEQ, META_FILE_NAME, NUM_SEGMENTS, REC_HDR_BYTES, REC_MAGIC, REDO_DIR_NAME,
    SECTOR_BYTES, SECTOR_FLAG_SEALED, SECTOR_HDR_BYTES, SLOT_BYTES,
};
use crate::{Error, Result};
use rocksdb::{WriteBatch, WriteOptions, DB};
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use tracing::{info, warn};

/// Blocks looked at one by one after the end of the log; beyond them every `STRIDE`th is.
/// One write covers at most a quarter of it.
const WINDOW: u64 = 1032;
const STRIDE: u64 = 1024;
const READ_BLOCKS: u64 = 64;
/// No record is larger than the ring in memory (16 MiB).
const MAX_RECORD_BYTES: usize = 32 * 1024 * 1024;

/// Where a log goes on after recovery.
#[derive(Debug, Clone, Copy)]
pub(super) struct RedoResume {
    pub(super) meta: MetaSuperblock,
    pub(super) next_block: u64,
    pub(super) stream_seq: u64,
}

/// What a data directory's redo log holds.
pub(super) struct RedoScan {
    redo_dir: PathBuf,
    meta: Option<MetaSuperblock>,
    segment_bytes: u64,
    stream: Vec<u8>,
    /// The batches to apply, in order, as places in `stream`.
    batches: Vec<Range<usize>>,
    end_seq: u64,
    end_block: u64,
    next_block: u64,
    lost: Option<String>,
}

/// The segments, read through a small buffer.
struct Segments {
    files: Vec<Option<File>>,
    blocks_per_seg: u64,
    total: u64,
    buf: Vec<u8>,
    /// The first block in `buf`, by its place in the ring.
    buffered: Option<u64>,
}

/// A valid block and what it carries.
struct Block {
    number: u64,
    head: DecodedSector,
    payload: Vec<u8>,
}

impl Block {
    fn sealed(&self) -> bool {
        self.head.flags & SECTOR_FLAG_SEALED != 0
    }
}

fn read_at_most(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    let mut read = 0;
    while let Some(rest) = buf.get_mut(read..).filter(|rest| !rest.is_empty()) {
        #[cfg(unix)]
        let got = std::os::unix::fs::FileExt::read_at(file, rest, offset + read as u64);
        #[cfg(windows)]
        let got = std::os::windows::fs::FileExt::seek_read(file, rest, offset + read as u64);
        match got {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(read)
}

fn segment_path(redo_dir: &Path, index: usize) -> PathBuf {
    redo_dir.join(format!("redo_{index}.seg"))
}

impl Segments {
    fn open(redo_dir: &Path, segment_bytes: u64) -> Result<Self> {
        let mut files = Vec::with_capacity(NUM_SEGMENTS);
        for index in 0..NUM_SEGMENTS {
            let path = segment_path(redo_dir, index);
            files.push(match File::open(&path) {
                Ok(file) => Some(file),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => {
                    return Err(Error::storage(format!(
                        "open redo segment {} failed: {e}",
                        path.display()
                    )))
                }
            });
        }
        let blocks_per_seg = (segment_bytes / SECTOR_BYTES as u64).max(1);
        Ok(Self {
            files,
            blocks_per_seg,
            total: blocks_per_seg * NUM_SEGMENTS as u64,
            buf: Vec::new(),
            buffered: None,
        })
    }

    /// The valid block at a place of the ring, whatever its number. A place the file does
    /// not reach yet holds none; a read error is an error and not the end of the log.
    fn at(&mut self, place: u64) -> Result<Option<Block>> {
        let place = place % self.total;
        let first = place - (place % self.blocks_per_seg) % READ_BLOCKS;
        if self.buffered != Some(first) {
            self.buffered = None;
            self.buf.resize(READ_BLOCKS as usize * SECTOR_BYTES, 0);
            let offset = (first % self.blocks_per_seg) * SECTOR_BYTES as u64;
            let file = self
                .files
                .get((first / self.blocks_per_seg) as usize)
                .and_then(Option::as_ref);
            let read = match file {
                Some(file) => read_at_most(file, &mut self.buf, offset)
                    .map_err(|e| Error::storage(format!("reading the redo log failed: {e}")))?,
                None => 0,
            };
            self.buf.truncate(read);
            self.buffered = Some(first);
        }
        let at = (place - first) as usize * SECTOR_BYTES;
        let Some(raw) = self.buf.get(at..at + SECTOR_BYTES) else {
            return Ok(None);
        };
        Ok(decode_sector(raw).and_then(|head| {
            Some(Block {
                number: head.logical_block,
                head,
                payload: raw.get(SECTOR_HDR_BYTES..SECTOR_HDR_BYTES + head.valid_len)?.to_vec(),
            })
        }))
    }

    /// Block `number`. An unsealed block may have a second copy in the next place.
    fn block(&mut self, number: u64) -> Result<Option<Block>> {
        let first = self.at(number)?.filter(|b| b.number == number);
        if first.as_ref().is_some_and(Block::sealed) {
            return Ok(first);
        }
        let second = self.at(number + 1)?.filter(|b| b.number == number);
        Ok(match (first, second) {
            (Some(a), Some(b)) if b.sealed() || b.head.overwrite_gen > a.head.overwrite_gen => Some(b),
            (a, b) => a.or(b),
        })
    }

    /// The highest number of any valid block.
    fn highest(&mut self) -> Result<Option<u64>> {
        let mut highest = None;
        for place in 0..self.total {
            highest = highest.max(self.at(place)?.map(|b| b.number));
        }
        Ok(highest)
    }
}

/// A record header that fits its place in the stream.
struct RecordHead {
    payload: usize,
    padded: usize,
    crc: u32,
}

fn record_at(stream: &[u8], at: usize, seq: u64) -> Option<RecordHead> {
    let raw = stream.get(at..at.checked_add(REC_HDR_BYTES)?)?;
    let word = |from: usize| Some(u32::from_le_bytes(raw.get(from..from + 4)?.try_into().ok()?));
    if word(0)? != REC_MAGIC {
        return None;
    }
    let payload = word(4)? as usize;
    let end_seq = u64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
    let padded = REC_HDR_BYTES.checked_add(payload)?.next_multiple_of(SLOT_BYTES);
    (padded <= MAX_RECORD_BYTES && end_seq == seq.checked_add(padded as u64)?).then_some(RecordHead {
        payload,
        padded,
        crc: word(16)?,
    })
}

/// How reading records ended.
enum Stop {
    /// The bytes ran out, possibly inside a record.
    End,
    /// The bytes at this place are not what the log would hold there.
    Foreign(usize),
}

/// Follow the records from `at`, whose place in the log is `seq`.
fn records(stream: &[u8], mut at: usize, mut seq: u64) -> (Vec<Range<usize>>, u64, Stop) {
    let mut batches = Vec::new();
    loop {
        if stream.len() < at.saturating_add(REC_HDR_BYTES) {
            return (batches, seq, Stop::End);
        }
        let Some(head) = record_at(stream, at, seq) else {
            return (batches, seq, Stop::Foreign(at));
        };
        if stream.len() < at + head.padded {
            return (batches, seq, Stop::End);
        }
        let body = at + REC_HDR_BYTES..at + REC_HDR_BYTES + head.payload;
        if stream.get(body.clone()).map(crc32fast::hash) != Some(head.crc) {
            return (batches, seq, Stop::Foreign(at + head.padded - 1));
        }
        if head.payload > 0 {
            batches.push(body);
        }
        at += head.padded;
        seq += head.padded as u64;
    }
}

/// What precedes a start that is not the beginning of a record.
enum Before {
    /// The record the start lies in begins this many bytes earlier; the bytes.
    RecordFrom(Vec<u8>),
    /// A record ends exactly at the start.
    RecordEnds,
    Unknown,
}

impl RedoScan {
    /// Read the redo log of `db_path`, or `None` when there is none. Writes nothing.
    ///
    /// Refuses a log that cannot give back what it held, unless `accept_loss`, and a log
    /// with unapplied commits when this open may not write (`may_replay`).
    pub(super) fn for_open(db_path: &Path, may_replay: bool, accept_loss: bool) -> Result<Option<Self>> {
        let Some(scan) = Self::read(db_path)? else {
            return Ok(None);
        };
        if let Some(reason) = &scan.lost {
            if !accept_loss || !may_replay {
                return Err(Error::storage(format!(
                    "the redo log of {} is damaged: {reason}. Commits that were acknowledged after the last \
                     checkpoint cannot be replayed, at least from block {}. Nothing was changed. Restore the directory \
                     from a backup or a standby, or open it without them: \
                     `heliosdb-nano start --accept-redo-loss --data-dir <dir>` \
                     (storage.accept_redo_loss for an embedded database)",
                    db_path.display(),
                    scan.end_block,
                )));
            }
        }
        if !may_replay && !scan.batches.is_empty() {
            return Err(Error::storage(format!(
                "cannot open {} read-only: its redo log holds {} committed write(s) that are not in the tables yet, \
                 because a server is running on it or did not stop cleanly. Connect to the server, or open the \
                 directory once for writing to replay them",
                db_path.display(),
                scan.batches.len()
            )));
        }
        Ok(Some(scan))
    }

    /// As [`Self::for_open`], without its refusals.
    fn read(db_path: &Path) -> Result<Option<Self>> {
        let redo_dir = db_path.join(REDO_DIR_NAME);
        if !redo_dir.is_dir() {
            return Ok(None);
        }
        // A log that another process is writing changes while it is read and can look
        // broken. Only one that stays the same is judged.
        let mut before = None;
        for _ in 0..5 {
            let scan = Self::read_once(&redo_dir)?;
            let Some(broken) = scan.as_ref().filter(|s| s.lost.is_some()) else {
                return Ok(scan);
            };
            let now = (broken.meta.map(|m| m.meta_epoch), broken.end_block, broken.lost.clone());
            if before.as_ref() == Some(&now) {
                return Ok(scan);
            }
            before = Some(now);
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        Err(Error::storage(format!(
            "the redo log of {} changes while it is read: another process has this database open",
            db_path.display()
        )))
    }

    fn read_once(redo_dir: &Path) -> Result<Option<Self>> {
        let mut scan = Self {
            redo_dir: redo_dir.to_path_buf(),
            meta: read_meta_superblock(redo_dir)?,
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            stream: Vec::new(),
            batches: Vec::new(),
            end_seq: INITIAL_STREAM_SEQ,
            end_block: 0,
            next_block: 0,
            lost: None,
        };
        let usable = |m: &MetaSuperblock| {
            m.num_segments as usize == NUM_SEGMENTS
                && m.segment_bytes >= SECTOR_BYTES as u64
                && m.segment_bytes % SECTOR_BYTES as u64 == 0
        };
        let Some(meta) = scan.meta.filter(usable) else {
            // A crash while the log was being created leaves segments without a superblock,
            // but nothing in them.
            let longest = (0..NUM_SEGMENTS)
                .filter_map(|i| std::fs::metadata(segment_path(redo_dir, i)).ok())
                .map(|m| m.len() - m.len() % SECTOR_BYTES as u64)
                .max()
                .unwrap_or(0);
            if longest > 0 {
                scan.segment_bytes = longest;
            }
            let Some(highest) = Segments::open(redo_dir, scan.segment_bytes)?.highest()? else {
                return Ok(None);
            };
            scan.meta = None;
            scan.next_block = highest + 1;
            scan.lost = Some(format!(
                "{META_FILE_NAME} is missing or damaged, and it says where the log starts"
            ));
            return Ok(Some(scan));
        };
        scan.segment_bytes = meta.segment_bytes;
        let mut log = Segments::open(redo_dir, meta.segment_bytes)?;
        scan.follow(&mut log, &meta)?;
        if let Some(index) = log.files.iter().position(Option::is_none) {
            scan.lost = Some(format!("redo_{index}.seg is missing"));
        }
        if scan.lost.is_some() {
            // Nothing of the old log may be taken for a part of the new one.
            scan.next_block = log.highest()?.map_or(0, |n| n + 1).max(scan.next_block);
        }
        Ok(Some(scan))
    }

    /// Follow the blocks and records from the start the superblock names.
    fn follow(&mut self, log: &mut Segments, meta: &MetaSuperblock) -> Result<()> {
        let start = meta.start_logical_block;
        // Where each block begins in the stream.
        let mut begins = Vec::new();
        let mut marked = None;
        let mut end = start;
        while end < start + log.total {
            let Some(block) = log.block(end)? else { break };
            // Blocks of two releases never form one log: the other's are leftovers.
            if *marked.get_or_insert(block.head.write_start().is_some()) != block.head.write_start().is_some() {
                break;
            }
            begins.push(self.stream.len());
            self.stream.extend_from_slice(&block.payload);
            end += 1;
            if !block.sealed() {
                break;
            }
        }
        let skip = usize::try_from(meta.checkpoint_lsn.saturating_sub(meta.start_block_stream_base))
            .map_err(|_| Error::storage("the redo superblock names an impossible start"))?;
        let (mut batches, mut end_seq, mut stop) = records(&self.stream, skip, meta.checkpoint_lsn);

        // Earlier releases could store a start in the middle of a record.
        let mut prepended = 0;
        if matches!(stop, Stop::Foreign(at) if at == skip) && marked == Some(false) {
            match self.before_start(log, meta)? {
                Before::RecordFrom(head) => {
                    prepended = head.len();
                    let seq = meta.start_block_stream_base - prepended as u64;
                    let tail = std::mem::replace(&mut self.stream, head);
                    self.stream.extend_from_slice(&tail);
                    (batches, end_seq, stop) = records(&self.stream, 0, seq);
                }
                Before::Unknown if self.goes_on(meta) => {
                    self.lost = Some(format!(
                        "it starts at block {start} inside a record whose beginning is gone"
                    ));
                }
                Before::RecordEnds | Before::Unknown => {}
            }
        }
        self.batches = batches;
        self.end_seq = end_seq.max(meta.checkpoint_lsn);
        self.next_block = end;
        self.end_block = match stop {
            Stop::End => end,
            Stop::Foreign(at) => {
                let at = at.saturating_sub(prepended);
                start + (begins.partition_point(|&begin| begin <= at) as u64).saturating_sub(1)
            }
        };
        if self.lost.is_none() {
            self.lost = self.proof_of_loss(log, meta, marked == Some(false))?;
        }
        Ok(())
    }

    /// Why the log cannot end at `end_block`, if something proves it. Also moves
    /// `next_block` past what a torn write left behind the end.
    fn proof_of_loss(&mut self, log: &mut Segments, meta: &MetaSuperblock, unmarked: bool) -> Result<Option<String>> {
        let end = self.end_block;
        let total = log.total;
        let here = log.at(end)?;
        let overwritten = Some(format!("block {end} was overwritten by later writes"));
        if here
            .as_ref()
            .is_some_and(|b| b.number > end && b.head.write_start().is_some_and(|w| w > end))
        {
            return Ok(overwritten);
        }
        if end == meta.start_logical_block && here.is_none_or(|b| b.number != end) {
            // The ring was full, and it went on: the block before the start is a lap ahead.
            if log.at(end + total - 1)?.is_some_and(|b| b.number + 1 >= end + total) {
                return Ok(overwritten);
            }
        }
        let missing = |proof: String| Some(format!("block {end} is missing or damaged, although {proof}"));
        if meta.durable_block > end {
            return Ok(missing(format!(
                "the log was durable up to block {}",
                meta.durable_block
            )));
        }
        if unmarked {
            return Ok(None);
        }
        let far = (1..total / STRIDE).map(|n| n * STRIDE).filter(|&n| n > WINDOW);
        for ahead in (1..=WINDOW.min(total - 1)).chain(far) {
            let Some(block) = log.at(end + ahead)?.filter(|b| b.number > end) else {
                continue;
            };
            let Some(write_start) = block.head.write_start() else {
                continue;
            };
            if write_start > end {
                return Ok(missing(format!("block {} was written after it", block.number)));
            }
            self.next_block = self.next_block.max(block.number + 1);
        }
        Ok(None)
    }

    /// The record that the start of the log lies in, read backwards.
    fn before_start(&self, log: &mut Segments, meta: &MetaSuperblock) -> Result<Before> {
        let start = meta.start_logical_block;
        let mut blocks = Vec::new();
        let mut bytes = 0;
        for number in (start.saturating_sub(log.total - 1)..start).rev() {
            let Some(block) = log.block(number)?.filter(|_| bytes < MAX_RECORD_BYTES) else {
                break;
            };
            bytes += block.payload.len();
            blocks.push(block.payload);
        }
        blocks.reverse();
        let mut all = blocks.concat();
        all.extend_from_slice(&self.stream);
        let mut back = SLOT_BYTES;
        while back <= bytes && back as u64 <= meta.start_block_stream_base {
            let at = bytes - back;
            let seq = meta.start_block_stream_base - back as u64;
            if let Some(head) = record_at(&all, at, seq) {
                let body = all.get(at + REC_HDR_BYTES..at + REC_HDR_BYTES + head.payload);
                // A record the crash cut off has no body to check, and its commit was never
                // acknowledged.
                let sound = body.is_none_or(|body| crc32fast::hash(body) == head.crc);
                if sound && head.padded == back {
                    return Ok(Before::RecordEnds);
                }
                if sound && head.padded > back {
                    return Ok(all
                        .get(at..bytes)
                        .map_or(Before::Unknown, |head| Before::RecordFrom(head.to_vec())));
                }
            }
            back += SLOT_BYTES;
        }
        Ok(Before::Unknown)
    }

    /// Whether a sound record of this log follows its start somewhere, as opposed to
    /// blocks that an earlier crash left behind.
    fn goes_on(&self, meta: &MetaSuperblock) -> bool {
        (0..self.stream.len()).step_by(SLOT_BYTES).any(|at| {
            record_at(&self.stream, at, meta.start_block_stream_base + at as u64).is_some_and(|head| {
                self.stream
                    .get(at + REC_HDR_BYTES..at + REC_HDR_BYTES + head.payload)
                    .is_some_and(|body| crc32fast::hash(body) == head.crc)
            })
        })
    }

    /// Latest uncheckpointed value for `target_key` across the scanned redo batches, if any.
    ///
    /// Returns `Some(Some(bytes))` when the last pending operation on `target_key` is a `Put`,
    /// `Some(None)` when it is a `Delete`, and `None` when `target_key` does not appear in
    /// the pending redo batches.
    pub(super) fn pending_key_value(&self, target_key: &[u8]) -> Option<Option<Vec<u8>>> {
        struct KeyFinder<'a> {
            target: &'a [u8],
            found: Option<Option<Vec<u8>>>,
        }
        impl rocksdb::WriteBatchIterator for KeyFinder<'_> {
            fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
                if key.as_ref() == self.target {
                    self.found = Some(Some(value.into_vec()));
                }
            }
            fn delete(&mut self, key: Box<[u8]>) {
                if key.as_ref() == self.target {
                    self.found = Some(None);
                }
            }
        }
        let mut finder = KeyFinder {
            target: target_key,
            found: None,
        };
        for batch in &self.batches {
            if let Some(raw) = self.stream.get(batch.clone()) {
                WriteBatch::from_data(raw).iterate(&mut finder);
            }
        }
        finder.found
    }

    /// Apply the unapplied commits to `db`, make them durable there and move the start of
    /// the log past them, so that nothing replays them again over later writes.
    ///
    /// `through_wal` also writes them to RocksDB's own log, for a store whose log is
    /// shipped to standbys.
    pub(super) fn recover(self, db: &DB, through_wal: bool) -> Result<RedoResume> {
        let (resume, _) =
            self.recover_with_tail_floor_fn(db, through_wal, None, None::<fn(&DB) -> Option<u64>>)?;
        Ok(resume)
    }

    pub(super) fn recover_with_tail_floor_fn<F>(
        self,
        db: &DB,
        through_wal: bool,
        tail_floor_seq: Option<u64>,
        post_replay_floor: Option<F>,
    ) -> Result<(RedoResume, super::redo_lgwr::RedoTailRecovery)>
    where
        F: FnOnce(&DB) -> Option<u64>,
    {
        let mut options = WriteOptions::default();
        options.disable_wal(!through_wal);
        let replayed = self.batches.len();
        for batch in &self.batches {
            let raw = self
                .stream
                .get(batch.clone())
                .ok_or_else(|| Error::internal("redo batch out of bounds"))?;
            db.write_opt(WriteBatch::from_data(raw), &options)
                .map_err(|e| Error::storage(format!("redo replay apply failed: {e}")))?;
        }
        if replayed > 0 {
            db.flush()
                .map_err(|e| Error::storage(format!("redo recovery memtable flush failed: {e}")))?;
            info!(
                replayed_batches = replayed,
                next_logical_block = self.next_block,
                "crash recovery replayed the direct redo log"
            );
        }
        if let Some(reason) = &self.lost {
            warn!(
                "opened {} without the commits its redo log lost, as asked: {reason}; {} commit(s) before that \
                 point were replayed",
                self.redo_dir.display(),
                replayed
            );
            for index in 0..NUM_SEGMENTS {
                let path = segment_path(&self.redo_dir, index);
                if !path.exists() {
                    File::create(&path)
                        .map_err(|e| Error::storage(format!("create redo segment {} failed: {e}", path.display())))?;
                }
            }
            sync_dir(&self.redo_dir)?;
        }
        let effective_floor = if replayed > 0 {
            match post_replay_floor {
                Some(compute_floor) => compute_floor(db),
                None => tail_floor_seq,
            }
        } else {
            tail_floor_seq
        };
        let mut tail_recovery = match (effective_floor, self.meta) {
            (Some(floor), Some(meta)) if floor > 0 && self.lost.is_none() => {
                super::redo_lgwr::DirectRedoLgwr::collect_redo_tail_for_scan(
                    &self.redo_dir,
                    &meta,
                    &self.stream,
                    floor,
                )?
            }
            (Some(floor), _) if floor > 0 && self.lost.is_some() => super::redo_lgwr::RedoTailRecovery {
                wal_gap: true,
                ..Default::default()
            },
            _ => super::redo_lgwr::RedoTailRecovery::default(),
        };
        let stream_seq = self.end_seq.next_multiple_of(SLOT_BYTES as u64);
        let moved = self.meta.is_none_or(|m| m.start_logical_block != self.next_block);
        let oversized_wal_seq = self.meta.map_or(0, |m| m.oversized_wal_seq);
        let pre_recovery_flushed = self.meta.map_or(0, |m| m.oversized_flushed_seq);
        let mut oversized_flushed_seq = pre_recovery_flushed;
        if replayed > 0 && oversized_wal_seq > 0 {
            oversized_flushed_seq = oversized_flushed_seq.max(oversized_wal_seq);
        }
        tail_recovery.oversized_wal_seq = oversized_wal_seq;
        tail_recovery.oversized_flushed_seq = pre_recovery_flushed;
        let mut meta = MetaSuperblock {
            meta_epoch: self.meta.map_or(0, |m| m.meta_epoch),
            checkpoint_lsn: stream_seq,
            start_logical_block: self.next_block,
            start_block_stream_base: stream_seq,
            segment_bytes: self.segment_bytes,
            num_segments: NUM_SEGMENTS as u32,
            durable_block: self.next_block,
            oversized_wal_seq,
            oversized_flushed_seq,
        };
        if moved || self.lost.is_some() {
            meta.meta_epoch += 1;
            write_meta_superblock(&self.redo_dir, &meta)?;
        }
        Ok((
            RedoResume {
                meta,
                next_block: self.next_block,
                stream_seq,
            },
            tail_recovery,
        ))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::super::redo_lgwr::{decode_sector, DirectRedoLgwr};
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    const SEGMENT: u64 = 1024 * 1024;

    fn open_db(dir: &Path) -> Arc<DB> {
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        // No table file may change while `run` copies the directory.
        options.set_disable_auto_compactions(true);
        Arc::new(DB::open(&options, dir).unwrap())
    }

    /// A store with its log, and what a crash may do to it.
    struct Store {
        dir: tempfile::TempDir,
    }

    /// Small and repeatable; the tests need variety, not randomness.
    struct Dice(u64);

    impl Dice {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    impl Store {
        fn new() -> Self {
            Self {
                dir: tempfile::tempdir().unwrap(),
            }
        }

        /// Open, write `sizes` one commit each (`key` names them), and crash: the store
        /// becomes a copy taken while everything is still open. Checkpoints after
        /// `checkpoint_after` commits.
        fn run(&mut self, key: &str, sizes: &[usize], checkpoint_after: Option<usize>, durable_each: bool) {
            let db = open_db(self.dir.path());
            let redo = DirectRedoLgwr::open_and_recover(self.dir.path(), &db, Some(SEGMENT)).unwrap();
            let mut options = WriteOptions::default();
            options.disable_wal(true);
            for (n, size) in sizes.iter().enumerate() {
                let mut batch = WriteBatch::default();
                batch.put(format!("{key}{n:04}"), vec![n as u8; *size]);
                let mut ticket = redo.admit(batch.data().len()).unwrap();
                let lsn = ticket.stage(batch.data()).unwrap();
                db.write_opt(batch, &options).unwrap();
                drop(ticket);
                if durable_each {
                    redo.request_and_wait_durable(lsn).unwrap();
                }
                if checkpoint_after == Some(n + 1) {
                    redo.checkpoint(&db).unwrap();
                }
            }
            redo.sync_latest().unwrap();
            redo.stop_checkpoints(&db);
            let crashed = tempfile::tempdir().unwrap();
            copy(self.dir.path(), crashed.path());
            drop(redo);
            drop(db);
            self.dir = crashed;
        }

        fn redo_dir(&self) -> PathBuf {
            self.dir.path().join(REDO_DIR_NAME)
        }

        fn meta(&self) -> MetaSuperblock {
            read_meta_superblock(&self.redo_dir()).unwrap().unwrap()
        }

        fn total(&self) -> u64 {
            NUM_SEGMENTS as u64 * SEGMENT / SECTOR_BYTES as u64
        }

        fn place(&self, block: u64) -> (PathBuf, u64) {
            let per_segment = SEGMENT / SECTOR_BYTES as u64;
            let at = block % self.total();
            (
                segment_path(&self.redo_dir(), (at / per_segment) as usize),
                (at % per_segment) * SECTOR_BYTES as u64,
            )
        }

        fn raw(&self, block: u64) -> Option<Vec<u8>> {
            let (path, at) = self.place(block);
            let mut raw = vec![0; SECTOR_BYTES];
            (read_at_most(&File::open(path).unwrap(), &mut raw, at).unwrap() == SECTOR_BYTES).then_some(raw)
        }

        fn put_raw(&self, block: u64, raw: &[u8]) {
            use std::io::{Seek, SeekFrom, Write};
            let (path, at) = self.place(block);
            let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.seek(SeekFrom::Start(at)).unwrap();
            file.write_all(raw).unwrap();
        }

        /// The valid blocks from the start on: number and first block of the write.
        fn log(&self) -> Vec<(u64, Option<u64>)> {
            (self.meta().start_logical_block..)
                .map_while(|n| {
                    let head = decode_sector(&self.raw(n)?)?;
                    (head.logical_block == n).then(|| (n, head.write_start()))
                })
                .collect()
        }

        /// Turn everything into what an earlier release would have written.
        fn as_earlier_release(&self) {
            for block in 0..self.total() {
                let Some(mut raw) = self.raw(block) else { continue };
                let Some(head) = decode_sector(&raw) else { continue };
                raw[16..20].fill(0);
                raw[22..24].copy_from_slice(&SECTOR_FLAG_SEALED.to_le_bytes());
                seal(&mut raw, head.valid_len);
                self.put_raw(block, &raw);
            }
            self.start_at(MetaSuperblock {
                durable_block: 0,
                ..self.meta()
            });
        }

        fn start_at(&self, meta: MetaSuperblock) {
            write_meta_superblock(
                &self.redo_dir(),
                &MetaSuperblock {
                    meta_epoch: self.meta().meta_epoch + 1,
                    ..meta
                },
            )
            .unwrap();
        }

        /// Give a block the number it would have `laps` later.
        fn renumber(&self, block: u64, laps: u64) {
            let mut raw = self.raw(block).unwrap();
            let head = decode_sector(&raw).unwrap();
            raw[8..16].copy_from_slice(&(head.logical_block + laps * self.total()).to_le_bytes());
            seal(&mut raw, head.valid_len);
            self.put_raw(block, &raw);
        }

        fn scan(&self) -> RedoScan {
            RedoScan::read(self.dir.path()).unwrap().unwrap()
        }

        /// Recover as an open does; the keys that are there afterwards.
        fn recovered(&self) -> BTreeMap<String, usize> {
            let scan = RedoScan::for_open(self.dir.path(), true, false).unwrap();
            let db = open_db(self.dir.path());
            if let Some(scan) = scan {
                scan.recover(&db, false).unwrap();
            }
            db.iterator(rocksdb::IteratorMode::Start)
                .map(|entry| entry.unwrap())
                .map(|(key, value)| (String::from_utf8(key.to_vec()).unwrap(), value.len()))
                .collect()
        }
    }

    fn seal(raw: &mut [u8], len: usize) {
        let crc = crc32fast::hash(&raw[8..SECTOR_HDR_BYTES + len]);
        raw[4..8].copy_from_slice(&crc.to_le_bytes());
    }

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

    /// Whatever a crash leaves of the last write, in a log that has seen many crashes and
    /// went round several times: the open succeeds, with every commit before that write
    /// and none that would leave a gap.
    #[test]
    fn a_crash_at_any_write_is_never_taken_for_damage() {
        for seed in 1..=6_u64 {
            let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let mut store = Store::new();
            let mut survived = BTreeMap::new();
            for crash in 0..14 {
                let commits = dice.below(25) as usize;
                let sizes: Vec<usize> = (0..commits)
                    .map(|_| match dice.below(6) {
                        0 => 60_000 + dice.below(200_000) as usize,
                        1 => 4_000 + dice.below(200) as usize,
                        2 => 1_000_000 + dice.below(300_000) as usize,
                        _ => dice.below(3_000) as usize,
                    })
                    .collect();
                let checkpoint = (dice.below(3) == 0).then(|| dice.below(25) as usize);
                let each = dice.below(2) == 0;
                let name = format!("c{crash:02}-");
                store.run(&name, &sizes, checkpoint, each);

                // Undo the last writes, then leave any part of the one before them.
                let meta = store.meta();
                let log = store.log();
                let mut writes: Vec<u64> = log.iter().map(|(_, start)| start.unwrap()).collect();
                writes.dedup();
                writes.retain(|&w| w >= meta.durable_block);
                if !writes.is_empty() {
                    let torn = writes[dice.below(writes.len() as u64) as usize];
                    let how = dice.below(4);
                    for &(block, start) in &log {
                        let gone = match start.unwrap() {
                            w if w > torn => true,
                            w if w == torn => how == 0 || (how != 3 && dice.below(2) == 0),
                            _ => false,
                        };
                        if gone {
                            let mut raw = store.raw(block).unwrap();
                            raw[SECTOR_BYTES / 2] ^= 0x55;
                            raw[100] ^= 0x55;
                            raw[SECTOR_HDR_BYTES] ^= 0x55;
                            store.put_raw(block, &raw);
                        }
                    }
                }
                let scan = store.scan();
                assert!(
                    scan.lost.is_none(),
                    "seed {seed}, crash {crash}: {:?}, start {}, end {}",
                    scan.lost,
                    meta.start_logical_block,
                    scan.end_block
                );
                let now = store.recovered();
                for (key, len) in &survived {
                    assert_eq!(now.get(key), Some(len), "seed {seed}, crash {crash}: {key}");
                }
                // This run's commits are there up to some point, and none after it.
                let ours: Vec<&String> = now.keys().filter(|key| key.starts_with(&name)).collect();
                for (n, key) in ours.iter().enumerate() {
                    assert_eq!(**key, format!("{name}{n:04}"), "seed {seed}, crash {crash}");
                }
                survived = now;
            }
        }
    }

    #[test]
    fn a_second_crash_during_recovery_changes_nothing() {
        let mut store = Store::new();
        store.run("a", &[5_000; 20], Some(5), true);
        let before = store.meta().meta_epoch;
        let again = tempfile::tempdir().unwrap();
        {
            // The rows are applied, the superblock is not written yet.
            let scan = store.scan();
            let db = open_db(store.dir.path());
            let mut options = WriteOptions::default();
            options.disable_wal(true);
            for batch in &scan.batches[..7] {
                db.write_opt(WriteBatch::from_data(&scan.stream[batch.clone()]), &options)
                    .unwrap();
            }
            db.flush().unwrap();
            copy(store.dir.path(), again.path());
        }
        let store = Store { dir: again };
        assert_eq!(store.meta().meta_epoch, before);
        assert_eq!(store.recovered().len(), 20);
        assert!(store.scan().batches.is_empty(), "nothing is replayed twice");
    }

    #[test]
    fn a_damaged_log_opens_only_when_the_loss_is_accepted() {
        let mut store = Store::new();
        store.run("a", &[3_000; 20], Some(4), true);
        let hole = store.meta().start_logical_block + 6;
        store.put_raw(hole, &[0; SECTOR_BYTES]);
        let error = RedoScan::for_open(store.dir.path(), true, false)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("--accept-redo-loss"), "{error}");
        assert!(
            RedoScan::for_open(store.dir.path(), false, true).is_err(),
            "a read-only open cannot accept"
        );
        let scan = RedoScan::for_open(store.dir.path(), true, true).unwrap().unwrap();
        {
            let db = open_db(store.dir.path());
            scan.recover(&db, false).unwrap();
        }
        // Later opens need no flag, and what is written now survives the next crash.
        assert_eq!(store.recovered().len(), 10);
        store.run("b", &[3_000; 20], None, true);
        let now = store.recovered();
        assert_eq!(now.keys().filter(|key| key.starts_with('b')).count(), 20);
        assert_eq!(now.len(), 30);
    }

    #[test]
    fn a_gap_before_durable_block_refuses_even_without_later_writes() {
        let mut store = Store::new();
        store.run("a", &[3_000; 10], Some(2), true);
        let end = store.log().last().unwrap().0 + 1;
        assert!(end > store.meta().start_logical_block + 2);
        // Set `durable_block = end` and wipe the last block (`end - 1`) so there are no
        // valid blocks after `end - 1`: `meta.durable_block > end_block` alone must prove loss.
        store.start_at(MetaSuperblock {
            durable_block: end,
            ..store.meta()
        });
        store.put_raw(end - 1, &[0; SECTOR_BYTES]);
        let lost = store.scan().lost.expect("durable_block > end_block must refuse");
        assert!(lost.contains("was durable up to block"), "{lost}");
    }

    #[test]
    fn a_corrupt_record_before_later_writes_refuses_to_open() {
        let mut store = Store::new();
        store.run("a", &[3_000; 20], Some(4), true);
        let target = store.meta().start_logical_block + 3;
        let mut raw = store.raw(target).unwrap();
        let len = decode_sector(&raw).unwrap().valid_len;
        // Corrupt record bytes inside a valid-CRC sector so `records()` hits `Stop::Foreign`
        // before later valid writes.
        raw[SECTOR_HDR_BYTES] ^= 0xFF;
        raw[SECTOR_HDR_BYTES + 16] ^= 0xFF;
        seal(&mut raw, len);
        store.put_raw(target, &raw);
        let lost = store
            .scan()
            .lost
            .expect("corrupt record before later valid writes must refuse");
        assert!(lost.contains("missing or damaged"), "{lost}");
    }

    #[test]
    fn a_log_of_an_earlier_release_is_replayed() {
        let mut store = Store::new();
        store.run("a", &[200, 9_000, 1_200_000, 50, 4_072, 300_000], Some(1), true);
        store.as_earlier_release();
        assert_eq!(store.recovered().len(), 6);
        // And a crash after the upgrade.
        store.run("b", &[700; 30], None, true);
        assert_eq!(store.recovered().len(), 36);
    }

    /// Earlier releases ended a write after 1 MiB, also inside a record, and could store
    /// that place as the start.
    #[test]
    fn a_start_inside_a_record_is_found_and_replayed_from_its_beginning() {
        const CUT: usize = 1024 * 1024;
        let sizes = [
            300, 700_000, 600_000, 9_000, 1_500_000, 50, 4_072, 400_000, 900_000, 10, 20,
        ];
        let (mut stream, mut begins) = (Vec::new(), Vec::new());
        for (n, size) in sizes.iter().enumerate() {
            let mut batch = WriteBatch::default();
            batch.put(format!("k{n:02}"), vec![n as u8; *size]);
            let body = batch.data();
            let padded = (REC_HDR_BYTES + body.len()).next_multiple_of(SLOT_BYTES);
            begins.push(stream.len());
            let end_seq = INITIAL_STREAM_SEQ + (stream.len() + padded) as u64;
            stream.extend_from_slice(&REC_MAGIC.to_le_bytes());
            stream.extend_from_slice(&(body.len() as u32).to_le_bytes());
            stream.extend_from_slice(&end_seq.to_le_bytes());
            stream.extend_from_slice(&crc32fast::hash(body).to_le_bytes());
            stream.extend_from_slice(&[0; 4]);
            stream.extend_from_slice(body);
            stream.resize(begins[n] + padded, 0);
        }
        let mut store = Store::new();
        // Enough to make every segment exist in full.
        store.run("x", &[900_000; 4], Some(4), true);
        for index in 0..NUM_SEGMENTS {
            std::fs::write(segment_path(&store.redo_dir(), index), vec![0; SEGMENT as usize]).unwrap();
        }
        // Not a multiple of the ring, so that the log also crosses its end.
        let first = store.total() - 300;
        let (mut block, mut cuts) = (first, Vec::new());
        for (n, write) in stream.chunks(CUT).enumerate() {
            cuts.push((n * CUT, block));
            for payload in write.chunks(SECTOR_BYTES - SECTOR_HDR_BYTES) {
                let mut raw = vec![0; SECTOR_BYTES];
                raw[..4].copy_from_slice(&0x4844_524C_u32.to_le_bytes());
                raw[8..16].copy_from_slice(&block.to_le_bytes());
                raw[20..22].copy_from_slice(&(payload.len() as u16).to_le_bytes());
                raw[22..24].copy_from_slice(&SECTOR_FLAG_SEALED.to_le_bytes());
                raw[SECTOR_HDR_BYTES..SECTOR_HDR_BYTES + payload.len()].copy_from_slice(payload);
                seal(&mut raw, payload.len());
                store.put_raw(block, &raw);
                block += 1;
            }
        }
        assert!(cuts.len() >= 4 && block - first < store.total());
        for (at, block) in cuts {
            let seq = INITIAL_STREAM_SEQ + at as u64;
            store.start_at(MetaSuperblock {
                checkpoint_lsn: seq,
                start_block_stream_base: seq,
                start_logical_block: block,
                durable_block: 0,
                ..store.meta()
            });
            // The record the start lies in was durable only later: it is replayed too.
            let from = begins.iter().filter(|&&begin| begin <= at).count() - 1;
            let scan = store.scan();
            assert!(scan.lost.is_none(), "{at}: {:?}", scan.lost);
            assert_eq!(scan.batches.len(), sizes.len() - from, "start at byte {at}");
            assert_eq!(scan.end_seq, INITIAL_STREAM_SEQ + stream.len() as u64);

            if begins[from] < at {
                // Without its beginning that record is lost, and it was acknowledged.
                let before = store.raw(block - 1).unwrap();
                store.put_raw(block - 1, &[0; SECTOR_BYTES]);
                let lost = store.scan().lost.expect("the beginning of a record is gone");
                assert!(lost.contains("inside a record"), "{lost}");
                store.put_raw(block - 1, &before);
            }
        }
        assert_eq!(store.recovered().len(), 4 + 4, "from the last start on");
    }

    #[test]
    fn an_overrun_log_of_an_earlier_release_is_refused() {
        let mut store = Store::new();
        store.run("a", &[3_000; 40], Some(10), true);
        // The start moves to where the ring wrapped: a full ring, and one block more.
        let start = store.meta().start_logical_block;
        store.as_earlier_release();
        let (total, end) = (store.total(), store.log().last().unwrap().0 + 1);
        for block in end..start + total {
            let mut raw = store.raw(start).unwrap();
            let len = decode_sector(&raw).unwrap().valid_len;
            raw[8..16].copy_from_slice(&block.to_le_bytes());
            seal(&mut raw, len);
            store.put_raw(block, &raw);
        }
        assert!(store.scan().lost.is_none(), "a ring that is exactly full is whole");
        store.renumber(start, 1);
        let lost = store.scan().lost.unwrap();
        assert!(lost.contains("overwritten"), "{lost}");
    }

    /// An earlier release opened an overrun log without a word and went on writing. What
    /// the overrun left in the ring must not stop a later open.
    #[test]
    fn leftovers_of_an_old_overrun_are_not_damage() {
        let mut store = Store::new();
        store.run("a", &[3_000; 40], Some(20), true);
        store.as_earlier_release();
        let (start, log) = (store.meta().start_logical_block, store.log());
        let end = log.last().unwrap().0 + 1;
        // After the log: first blocks of the next lap, then of this one.
        for block in end..start + store.total() - 1 {
            let mut raw = store.raw(start).unwrap();
            let len = decode_sector(&raw).unwrap().valid_len;
            let lap = if block < end + 200 { store.total() } else { 0 };
            raw[8..16].copy_from_slice(&(block + lap).to_le_bytes());
            seal(&mut raw, len);
            store.put_raw(block, &raw);
        }
        assert_eq!(store.recovered().len(), 40);
        for round in 0..12 {
            store.run(&format!("r{round:02}-"), &[90_000; 6], None, true);
            let scan = store.scan();
            assert!(scan.lost.is_none(), "round {round}: {:?}", scan.lost);
        }
        assert_eq!(store.recovered().len(), 40 + 72);
    }
}
