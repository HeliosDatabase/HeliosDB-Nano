//! Tamper-evident audit file log: JSON lines, linear SHA-256 hash chain.
//!
//! Every record carries `prev` (the hash of the record before it) and `hash`
//! (SHA-256 of `prev` followed by the record's own JSON with `hash` empty).
//! The log is split into segment files `audit-<n>.log`; the chain continues
//! across segments and across restarts (the last hash is recovered from the
//! tail of the newest segment). Rotation is by size and age; retention keeps
//! the newest `max_segments` files (the oldest kept record is the anchor).
//!
//! Flush policy: records of the synchronous classes (admin, role, ddl,
//! connection failures are not special) are fsynced before `append` returns;
//! the other classes are written to the OS and flushed by the next
//! synchronous record or by `flush`. Tail truncation of the newest segment
//! cannot be detected without an external anchor (out of scope).
//!
//! A write cut short (a crash, a full disk) leaves a last line without its
//! newline. Nothing is ever appended after such a line: the next record goes
//! to a new segment and links to the last complete record, and `verify`
//! passes over the fragment.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// Hash that precedes the first record ever written.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Event classes selectable in `[audit] events`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EventClass {
    /// Connection, authentication, disconnect, SET ROLE.
    Connection,
    /// Schema statements.
    Ddl,
    /// Role, grant and policy changes.
    Role,
    /// Statements behind `require_admin`.
    Admin,
    /// INSERT, UPDATE, DELETE.
    Write,
    /// SELECT.
    Read,
    /// Outbound or local AI model calls.
    Ai,
}

impl EventClass {
    /// Classes whose records are durable before the statement returns.
    pub fn is_synchronous(self) -> bool {
        matches!(self, Self::Admin | Self::Role | Self::Ddl)
    }
}

/// What a failed audit write does to the audited statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum OnError {
    /// The audited statement fails.
    #[default]
    Refuse,
    /// The failure is counted and the statement proceeds.
    Continue,
}

/// The caller-supplied part of a record.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct AuditEntry {
    /// Node identifier.
    pub node: String,
    /// Session (backend) id.
    pub session: u64,
    /// Role of the session.
    pub role: String,
    /// Client address.
    pub client: String,
    /// Database name.
    pub database: String,
    /// Branch name.
    pub branch: String,
    /// Event class.
    pub class: Option<EventClass>,
    /// Statement text (literals as written unless redacted).
    pub statement: String,
    /// Object names touched.
    pub objects: Vec<String>,
    /// "ok", or the SQLSTATE of the failure.
    pub outcome: String,
    /// Rows affected.
    pub rows: u64,
}

/// A record as stored on disk.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AuditRecord {
    /// Position in the chain, starting at 1.
    pub seq: u64,
    /// RFC 3339 time.
    pub time: String,
    /// Caller fields.
    #[serde(flatten)]
    pub entry: AuditEntry,
    /// Hash of the previous record.
    pub prev: String,
    /// Hash of this record.
    pub hash: String,
}

fn compute_hash(rec: &AuditRecord) -> String {
    let mut body = rec.clone();
    body.hash = String::new();
    let json = serde_json::to_string(&body).unwrap_or_default();
    let mut h = Sha256::new();
    h.update(rec.prev.as_bytes());
    h.update(json.as_bytes());
    hex::encode(h.finalize())
}

/// Replace string and numeric literals with `?`: `'…'` (with `''` inside),
/// `E'…'` (a backslash escapes the next character), dollar-quoted text
/// (`$$…$$`, `$tag$…$tag$`) and numbers. A parameter (`$1`) is not a literal.
pub fn redact_literals(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    let mut prev_ident = false;
    let is_word = |c: &char| c.is_alphanumeric() || *c == '_';
    while let Some(&c) = chars.get(i) {
        if c == '\'' {
            let before = |back: usize| i.checked_sub(back).and_then(|at| chars.get(at));
            let escapes = before(1).is_some_and(|p| matches!(p, 'E' | 'e')) && !before(2).is_some_and(is_word);
            i += 1;
            while let Some(&n) = chars.get(i) {
                i += 1;
                if n == '\\' && escapes {
                    i += 1;
                } else if n == '\'' {
                    if chars.get(i) == Some(&'\'') {
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            out.push('?');
            prev_ident = false;
        } else if c == '$' && !prev_ident {
            let mut close = i + 1;
            while chars.get(close).is_some_and(is_word) {
                close += 1;
            }
            let is_tag = chars.get(close) == Some(&'$') && !chars.get(i + 1).is_some_and(char::is_ascii_digit);
            if is_tag {
                let tag = chars.get(i..=close).unwrap_or_default();
                let mut at = close + 1;
                // An unterminated body runs to the end of the statement.
                while at < chars.len() {
                    if chars.get(at..at + tag.len()) == Some(tag) {
                        at += tag.len();
                        break;
                    }
                    at += 1;
                }
                i = at;
                out.push('?');
                prev_ident = false;
            } else {
                out.push(c);
                prev_ident = true;
                i += 1;
            }
        } else if c.is_ascii_digit() && !prev_ident {
            while chars.get(i).is_some_and(|n| n.is_ascii_digit() || *n == '.') {
                i += 1;
            }
            out.push('?');
        } else {
            prev_ident = is_word(&c) || c == '$';
            out.push(c);
            i += 1;
        }
    }
    out
}

/// Writer settings.
#[derive(Debug, Clone)]
pub struct ChainConfig {
    /// Directory holding the segments.
    pub dir: PathBuf,
    /// Rotate when a segment reaches this many bytes.
    pub max_segment_bytes: u64,
    /// Rotate when a segment is older than this.
    pub max_segment_age: Option<Duration>,
    /// Keep at most this many segments (0 = keep all).
    pub max_segments: usize,
    /// Failure policy.
    pub on_error: OnError,
    /// Replace literals in statements.
    pub redact_literals: bool,
    /// Classes recorded (empty = all).
    pub events: Vec<EventClass>,
}

impl ChainConfig {
    /// Defaults: 64 MiB segments, keep everything, refuse on error.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            max_segment_bytes: 64 * 1024 * 1024,
            max_segment_age: None,
            max_segments: 0,
            on_error: OnError::Refuse,
            redact_literals: false,
            events: Vec::new(),
        }
    }
}

struct State {
    file: File,
    index: u64,
    bytes: u64,
    opened: SystemTime,
    last_hash: String,
    seq: u64,
    /// A write failed part-way: the segment may end in the middle of a
    /// line, so the next record starts a new segment.
    torn: bool,
}

/// Appends chained records.
pub struct ChainWriter {
    cfg: ChainConfig,
    state: Mutex<State>,
    written: AtomicU64,
    failures: AtomicU64,
}

fn segment_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("audit-{index:08}.log"))
}

fn list_segments(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut v = Vec::new();
    for e in fs::read_dir(dir)? {
        let p = e?.path();
        let idx = p
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("audit-"))
            .and_then(|n| n.strip_suffix(".log"))
            .and_then(|n| n.parse::<u64>().ok());
        if let Some(i) = idx {
            v.push((i, p));
        }
    }
    v.sort();
    Ok(v)
}

fn last_record(path: &Path) -> io::Result<Option<AuditRecord>> {
    // Read as bytes: a line a crash cut inside a character is not UTF-8, and
    // is simply not a record.
    let mut last = None;
    for line in BufReader::new(File::open(path)?).split(b'\n') {
        last = serde_json::from_slice::<AuditRecord>(&line?).ok().or(last);
    }
    Ok(last)
}

/// Whether the segment at `path` exists, is not empty and does not end with
/// a newline.
fn ends_torn(path: &Path) -> io::Result<bool> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if file.metadata()?.len() == 0 {
        return Ok(false);
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0_u8; 1];
    file.read_exact(&mut last)?;
    Ok(last != *b"\n")
}

impl ChainWriter {
    /// Open (or create) the log, recovering the chain tail.
    pub fn open(cfg: ChainConfig) -> io::Result<Self> {
        fs::create_dir_all(&cfg.dir)?;
        let segs = list_segments(&cfg.dir)?;
        let mut last_hash = GENESIS_HASH.to_string();
        let mut seq = 0;
        let mut index = 1;
        // The newest segment may be empty after a rotation: walk back to a record.
        for (i, p) in segs.iter().rev() {
            if let Some(r) = last_record(p)? {
                last_hash = r.hash;
                seq = r.seq;
                break;
            }
            index = *i;
        }
        if let Some((i, _)) = segs.last() {
            index = index.max(*i);
        }
        // A crash in the middle of a write leaves a last line without its
        // newline. Appending to it would glue the next record onto the torn
        // bytes; the chain continues in a fresh segment instead (the torn
        // line stays where it is; `verify` passes over it).
        if ends_torn(&segment_path(&cfg.dir, index))? {
            index += 1;
        }
        let path = segment_path(&cfg.dir, index);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let bytes = file.metadata()?.len();
        Ok(Self {
            cfg,
            state: Mutex::new(State {
                file,
                index,
                bytes,
                opened: SystemTime::now(),
                last_hash,
                seq,
                torn: false,
            }),
            written: AtomicU64::new(0),
            failures: AtomicU64::new(0),
        })
    }

    /// Records written by this writer.
    pub fn records_written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    /// Write failures seen by this writer.
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Whether records of `class` are written (`[audit] events`).
    pub fn wants(&self, class: Option<EventClass>) -> bool {
        class == Some(EventClass::Ai)
            || self.cfg.events.is_empty()
            || class.is_none_or(|c| self.cfg.events.contains(&c))
    }

    /// Append one record. With `on_error = Continue` a failure is counted and
    /// `Ok(())` is returned; with `Refuse` the error reaches the caller, who
    /// must fail the audited statement.
    pub fn append(&self, mut entry: AuditEntry) -> io::Result<()> {
        if !self.wants(entry.class) {
            return Ok(());
        }
        if self.cfg.redact_literals && entry.class != Some(EventClass::Ai) {
            entry.statement = redact_literals(&entry.statement);
        }
        match self.write(entry) {
            Ok(()) => {
                self.written.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                match self.cfg.on_error {
                    OnError::Refuse => Err(e),
                    OnError::Continue => Ok(()),
                }
            }
        }
    }

    fn write(&self, entry: AuditEntry) -> io::Result<()> {
        let mut st = self.state.lock().map_err(|_| io::Error::other("audit lock poisoned"))?;
        let aged = self
            .cfg
            .max_segment_age
            .is_some_and(|a| st.opened.elapsed().is_ok_and(|e| e >= a));
        if st.torn || (st.bytes > 0 && (st.bytes >= self.cfg.max_segment_bytes || aged)) {
            st.file.sync_data()?;
            let index = st.index + 1;
            st.file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(segment_path(&self.cfg.dir, index))?;
            st.index = index;
            st.bytes = 0;
            st.opened = SystemTime::now();
            st.torn = false;
            self.apply_retention()?;
        }
        let sync = entry.class.is_some_and(EventClass::is_synchronous);
        let mut rec = AuditRecord {
            seq: st.seq + 1,
            time: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            entry,
            prev: st.last_hash.clone(),
            hash: String::new(),
        };
        rec.hash = compute_hash(&rec);
        let mut line = serde_json::to_string(&rec).map_err(io::Error::other)?;
        line.push('\n');
        if let Err(e) = st.file.write_all(line.as_bytes()) {
            // Part of the line may be in the file: nothing is appended after it.
            st.torn = true;
            return Err(e);
        }
        // The line is in the file: the chain continues from it whether or not
        // the fsync below succeeds (a second record with the same sequence
        // number would break the chain for good).
        st.bytes += line.len() as u64;
        st.seq = rec.seq;
        st.last_hash = rec.hash;
        if sync {
            st.file.sync_data()?;
        }
        Ok(())
    }

    fn apply_retention(&self) -> io::Result<()> {
        if self.cfg.max_segments == 0 {
            return Ok(());
        }
        let segs = list_segments(&self.cfg.dir)?;
        let excess = segs.len().saturating_sub(self.cfg.max_segments);
        for (_, p) in segs.into_iter().take(excess) {
            fs::remove_file(p)?;
        }
        Ok(())
    }

    /// Force buffered records to disk.
    pub fn flush(&self) -> io::Result<()> {
        let st = self.state.lock().map_err(|_| io::Error::other("audit lock poisoned"))?;
        st.file.sync_data()
    }
}

/// Result of walking the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyReport {
    /// Every link checked out.
    Ok {
        /// Records verified.
        records: u64,
    },
    /// The first broken link.
    Broken {
        /// Segment file name.
        segment: String,
        /// 1-based line in the segment.
        line: u64,
        /// What failed.
        reason: String,
    },
}

/// Walk the chain in `dir`; optionally restrict the reported range to
/// records whose `seq` lies in `from..=to` (links are still walked from the
/// start so a break before the range is not hidden).
pub fn verify(dir: &Path, from: Option<u64>, to: Option<u64>) -> io::Result<VerifyReport> {
    let mut expected_prev: Option<String> = None;
    let mut expected_seq: Option<u64> = None;
    let mut count = 0;
    for (seg_no, path) in list_segments(dir)? {
        if expected_prev.is_none() && seg_no == 1 {
            expected_prev = Some(GENESIS_HASH.to_string());
            expected_seq = Some(1);
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        // A segment whose last line has no newline ends in a write that a
        // crash (or a full disk) cut short. The writer never appends after
        // such a line: the chain continues in the next segment from the
        // record before it, so skipping the fragment hides nothing: had a
        // complete record been cut down to it, the next record's link breaks.
        let torn = ends_torn(&path)?;
        let mut lines = BufReader::new(File::open(&path)?).split(b'\n').enumerate().peekable();
        while let Some((n, line)) = lines.next() {
            let line = line?;
            let lineno = n as u64 + 1;
            let broken = |reason: &str| VerifyReport::Broken {
                segment: name.clone(),
                line: lineno,
                reason: reason.to_string(),
            };
            let Ok(rec) = serde_json::from_slice::<AuditRecord>(&line) else {
                if torn && lines.peek().is_none() {
                    break;
                }
                return Ok(broken("unparseable record"));
            };
            if compute_hash(&rec) != rec.hash {
                return Ok(broken("record content does not match its hash"));
            }
            if let Some(p) = &expected_prev {
                if &rec.prev != p {
                    return Ok(broken("previous-hash link broken (record deleted or replaced)"));
                }
            }
            if let Some(s) = expected_seq {
                if rec.seq != s {
                    return Ok(broken("sequence gap"));
                }
            }
            expected_prev = Some(rec.hash);
            expected_seq = Some(rec.seq + 1);
            if from.is_none_or(|f| rec.seq >= f) && to.is_none_or(|t| rec.seq <= t) {
                count += 1;
            }
        }
    }
    Ok(VerifyReport::Ok { records: count })
}

/// Read all records (oldest first) for `hdb_audit_log`.
pub fn read_all(dir: &Path) -> io::Result<Vec<AuditRecord>> {
    let mut out = Vec::new();
    for (_, path) in list_segments(dir)? {
        for line in BufReader::new(File::open(path)?).split(b'\n') {
            if let Ok(r) = serde_json::from_slice::<AuditRecord>(&line?) {
                out.push(r);
            }
        }
    }
    Ok(out)
}
