//! Hybrid live/archive zstd log store with flat buffer layout (ADR-24),
//! adaptive plain->zstd capture (ADR-21), batched durability & archive-on-group-sync
//! (ADR-8 1B, ADR-20, ADR-22), capture failure resilience (ADR-8 2A),
//! orphan salvage & quarantine (ADR-10), and disk budget pressure reclamation.
//!
//! Ported from Go's `internal/logstore/` (`logstore.go`, `archive.go`, `budget.go`,
//! `coordination.go`, `diagnostics.go`, `layout.go`, `quarantine.go`).

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Cursor, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use chrono::{DateTime, Utc};
use parking_lot::lock_api::RawRwLock as RawRwLockTrait;
use parking_lot::{Condvar, Mutex, RawRwLock, RwLock};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio_util::sync::CancellationToken;
use zstd::bulk::Compressor;
use zstd::stream::read as zread;
use zstd::zstd_safe::{self, CParameter, DParameter};

use crate::fault;
use crate::logdb::{self, Chunk as DbChunk, LogDb, LogDbError, RunBatch};
use crate::logio::LogIo;
use crate::model::{rfc3339_nano, zero_utc};
use crate::profile::Profile;
use crate::sqlite::{self, PoolStats};

// ============================================================================
// Constants & Frame Types
// ============================================================================

/// Binary log frame format version.
pub const VERSION: u8 = 1;

/// Raw frame byte threshold before rotating to a new chunk file.
pub const CHUNK_LIMIT: usize = 1 << 20;

/// Match window size for per-writer and archive zstd encoders (128 KiB, WindowLog 17).
pub const ENCODER_WINDOW: usize = 128 << 10;
const ENCODER_WINDOW_LOG: u32 = 17;
const DECODER_WINDOW_LOG_MAX: u32 = 24; // 16 MiB (matches Go WithDecoderMaxWindow(16<<20))

/// Fast zstd compression level matching Go's `klauspost/compress/zstd` `SpeedFastest` (ADR-26).
const ZSTD_FAST_LEVEL: i32 = -1;

/// Maximum zstd block size for streaming writer encoders (16 KiB).
/// Bounds per-writer `ZSTD_CCtx` workspace to ~200 KiB instead of ~750 KiB+
/// while preserving `ENCODER_WINDOW_LOG = 17` and full RFC 8878 compatibility.
const ENCODER_MAX_BLOCK_SIZE: i32 = 16 << 10;

/// Thread-local scratch buffer sizing for streaming zstd compression output.
const ZSTD_OUT_INIT: usize = 32 << 10;
const ZSTD_OUT_MAX: usize = 64 << 10;

/// Adaptive capture threshold: runs start in a plain chunk (raw zstd blocks,
/// no encoder allocated) and promote to compressed chunks past this raw byte limit.
pub const DEFAULT_PLAIN_LIMIT: usize = 16 << 10;

/// Zstd frame header opening a plain chunk: magic + frame header descriptor (0x00)
/// + 128 KiB window descriptor (7 << 3 = 0x38).
pub const PLAIN_FRAME_HEADER: [u8; 6] = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 7 << 3];

/// Bounds plain chunk images handed from sealed writers to the archiver in memory.
pub const MAX_SEALED_IMAGES: i64 = 8 << 20;

/// Maximum payload size of a single binary frame (16 MiB).
pub const MAX_FRAME_PAYLOAD: usize = 16 << 20;

/// Default group-sync interval and per-writer dirty-byte limit (ADR-8 1B).
pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_secs(2);
pub const DEFAULT_SYNC_MAX_DIRTY: i64 = 1 << 20;

/// Default capture recovery backoff bounds (ADR-8 2A).
const DEFAULT_CAPTURE_RETRY_MIN: Duration = Duration::from_secs(1);
const DEFAULT_CAPTURE_RETRY_MAX: Duration = Duration::from_secs(30);

/// Concurrent background archive workers.
pub const ARCHIVE_WORKERS: usize = 2;

/// Archive transaction batch bounds.
const ARCHIVE_BATCH_BYTES: i64 = 8 << 20;
const ARCHIVE_BATCH_CHUNKS: usize = 64;

/// Compressed size from which a non-plain chunk is archived as an external file
/// under `log-archive/` instead of an inline SQLite blob (ADR-20).
pub const DEFAULT_FILE_CHUNK_MIN: i64 = 64 << 10;

/// Maximum queued short runs combined into one archive transaction (ADR-20).
const ARCHIVE_RUN_BATCH: usize = 32;

/// Bounds deferred seals waiting for the next group sync; beyond it seals sync inline.
const MAX_DEFERRED_SEALS: usize = 4096;

/// Bounds how long a group-sync pass waits for the archiver to commit & remove
/// queued short runs before fsyncing remaining buffers (ADR-22).
const ARCHIVE_FLUSH_WAIT: Duration = Duration::from_millis(500);

/// Default in-memory queue cap for sealed run IDs awaiting archival.
const DEFAULT_MAX_ARCHIVE_QUEUE: usize = 4096;

/// Bounds directory walk behind `ArchiveStats`.
const MAX_ARCHIVE_STAT_DIRS: usize = 10_000;

/// Consecutive non-DB orphan archive failures before moving a buffer to quarantine.
const ORPHAN_QUARANTINE_AFTER: usize = 3;

/// Quarantine directory name under the log root.
pub const QUARANTINE_DIR: &str = ".quarantine";

/// Read chunk size for pipe pumps (16 KiB).
pub const PIPE_READ_BUFFER: usize = 16 << 10;

/// Number of lazy helper threads in `SyncPool` (caller is always worker #0,
/// giving 8 total concurrent fsync workers matching ADR-20 `SEAL_SYNC_WORKERS`
/// so btrfs/ext4 group-commits all 8 concurrent fsyncs per barrier wave).
const SYNC_POOL_HELPERS: usize = 7;

/// Helper threads exit after 5 s without multi-item fsync work (still >2× the
/// 2 s group-sync cadence while active, and exiting cleanly before idle
/// measurements begin).
const SYNC_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Disk budget watermarks and headroom constants (ADR-10).
const BUDGET_HIGH_PERCENT: i64 = 90;
const BUDGET_LOW_PERCENT: i64 = 80;
const FREE_LOW_DIVISOR: i64 = 4;
const FREE_MAX_SHARE: i64 = 4;
const DEFAULT_ACTIVE_TAIL_BYTES: i64 = 8 << 20;

/// On-demand diagnostics tier usage cache TTL.
const USAGE_MAX_AGE: Duration = Duration::from_secs(5);
const MAX_DEGRADED_RUNS: usize = 10;
const MAX_PURGE_LOG_LINES: usize = 50;

/// Output stream identifier in binary and JSON frames.
pub type Stream = u8;

pub const STDOUT: Stream = 1;
pub const STDERR: Stream = 2;
pub const SYSTEM: Stream = 3;

/// Frame flag bitmask.
pub type Flags = u8;

pub const FLAG_PARTIAL: Flags = 1 << 0;
pub const FLAG_INVALID_UTF8: Flags = 1 << 1;
pub const FLAG_TRUNCATED: Flags = 1 << 2;

/// One captured log frame.
///
/// JSON layout strictly matches Go's `logstore.Frame`:
/// `{ "sequence": u64, "timestamp": RFC3339Nano, "stream": u8, "flags": u8, "payload": base64 }`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frame {
    pub sequence: u64,
    #[serde(with = "rfc3339_nano")]
    pub timestamp: DateTime<Utc>,
    pub stream: Stream,
    pub flags: Flags,
    #[serde(with = "base64_bytes")]
    pub payload: Vec<u8>,
}

mod base64_bytes {
    use super::*;

    pub fn serialize<S>(bytes: &Vec<u8>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        serializer.serialize_str(&encoded)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let opt = Option::<String>::deserialize(deserializer)?;
        match opt {
            None => Ok(Vec::new()),
            Some(s) => base64::engine::general_purpose::STANDARD
                .decode(s.as_bytes())
                .map_err(serde::de::Error::custom),
        }
    }
}

/// Errors returned by logstore operations.
#[derive(Debug, thiserror::Error)]
pub enum LogStoreError {
    #[error("operation canceled")]
    Canceled,
    #[error("log writer closed")]
    WriterClosed,
    #[error("log writer has no open chunk")]
    NoChunk,
    #[error("invalid log run id {0:?}")]
    InvalidRunId(String),
    #[error("cannot delete logs of an active writer")]
    ActiveWriter,
    #[error("archive database: {0}")]
    ArchiveDb(String),
    #[error("corrupt log chunk quarantined: {0}")]
    ChunkQuarantined(String),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    LogDb(#[from] LogDbError),
    #[error("{0}")]
    Other(String),
}

impl LogStoreError {
    pub fn is_canceled(&self) -> bool {
        matches!(self, LogStoreError::Canceled)
            || matches!(self, LogStoreError::LogDb(e) if e.is_canceled())
    }

    pub fn is_no_chunk(&self) -> bool {
        matches!(self, LogStoreError::NoChunk)
    }

    pub fn is_writer_closed(&self) -> bool {
        matches!(self, LogStoreError::WriterClosed)
    }

    pub fn is_archive_db(&self) -> bool {
        matches!(self, LogStoreError::ArchiveDb(_))
    }

    pub fn is_chunk_quarantined(&self) -> bool {
        matches!(self, LogStoreError::ChunkQuarantined(_))
    }
}

fn is_canceled(cancel: Option<&CancellationToken>) -> bool {
    cancel.is_some_and(CancellationToken::is_cancelled)
}

fn is_false(v: &bool) -> bool {
    !*v
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

fn deserialize_null_vec<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    let opt = Option::<Vec<T>>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

// ============================================================================
// Binary Frame Codec (24-byte Big-Endian Header + Payload)
// ============================================================================

/// Appends `f` in the 24-byte big-endian binary frame format to `dst`.
pub fn append_frame(dst: &mut Vec<u8>, f: &Frame) {
    dst.reserve(24 + f.payload.len());
    dst.push(VERSION);
    dst.push(f.stream);
    dst.push(f.flags);
    dst.push(0);
    dst.extend_from_slice(&f.sequence.to_be_bytes());
    dst.extend_from_slice(&f.timestamp.timestamp_micros().to_be_bytes());
    dst.extend_from_slice(&(f.payload.len() as u32).to_be_bytes());
    dst.extend_from_slice(&f.payload);
}

/// Writes `f` in the 24-byte big-endian binary frame format into `dst`.
pub fn encode_frame(dst: &mut impl Write, f: &Frame) -> io::Result<()> {
    let mut h = [0u8; 24];
    encode_frame_with_header(dst, f, &mut h)
}

fn encode_frame_with_header(dst: &mut impl Write, f: &Frame, h: &mut [u8; 24]) -> io::Result<()> {
    h[0] = VERSION;
    h[1] = f.stream;
    h[2] = f.flags;
    h[3] = 0;
    h[4..12].copy_from_slice(&f.sequence.to_be_bytes());
    h[12..20].copy_from_slice(&f.timestamp.timestamp_micros().to_be_bytes());
    h[20..24].copy_from_slice(&(f.payload.len() as u32).to_be_bytes());
    dst.write_all(h)?;
    dst.write_all(&f.payload)
}

/// Outcome of reading an exact number of bytes while distinguishing clean EOF at
/// byte 0 from a mid-record truncated EOF (`io::ErrorKind::UnexpectedEof`).
enum ExactRead {
    Filled,
    CleanEof,
}

fn read_exact_or_clean_eof(src: &mut impl Read, buf: &mut [u8]) -> io::Result<ExactRead> {
    let mut filled = 0;
    while filled < buf.len() {
        match src.read(&mut buf[filled..]) {
            Ok(0) => {
                if filled == 0 {
                    return Ok(ExactRead::CleanEof);
                }
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "unexpected EOF mid-frame",
                ));
            }
            Ok(n) => filled += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(ExactRead::Filled)
}

fn read_full(src: &mut impl Read, buf: &mut [u8]) -> io::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        match src.read(&mut buf[filled..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "unexpected EOF in frame payload",
                ));
            }
            Ok(n) => filled += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn discard_exact(src: &mut impl Read, mut n: usize) -> io::Result<()> {
    let mut scratch = [0u8; 4096];
    while n > 0 {
        let want = n.min(scratch.len());
        match src.read(&mut scratch[..want]) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "unexpected EOF while skipping frame payload",
                ));
            }
            Ok(got) => n -= got,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Decodes one frame header (24 bytes) from `src`, returning `Ok(None)` on a
/// clean EOF at byte 0.
fn decode_header_with_buf(
    src: &mut impl Read,
    h: &mut [u8; 24],
) -> Result<Option<(Frame, usize)>, io::Error> {
    match read_exact_or_clean_eof(src, h)? {
        ExactRead::CleanEof => return Ok(None),
        ExactRead::Filled => {}
    }
    if h[0] != VERSION {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported log frame version {}", h[0]),
        ));
    }
    let stream = h[1];
    let flags = h[2];
    let sequence = u64::from_be_bytes(h[4..12].try_into().unwrap());
    let ts_us = i64::from_be_bytes(h[12..20].try_into().unwrap());
    let timestamp = DateTime::<Utc>::from_timestamp_micros(ts_us).unwrap_or_else(zero_utc);
    let payload_len = u32::from_be_bytes(h[20..24].try_into().unwrap()) as usize;
    if payload_len > MAX_FRAME_PAYLOAD {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "log frame payload {} exceeds maximum {}",
                payload_len, MAX_FRAME_PAYLOAD
            ),
        ));
    }
    Ok(Some((
        Frame {
            sequence,
            timestamp,
            stream,
            flags,
            payload: Vec::new(),
        },
        payload_len,
    )))
}

/// Decodes one full frame from `src`, returning `Ok(None)` on clean EOF at byte 0.
pub fn decode_frame(src: &mut impl Read) -> io::Result<Option<Frame>> {
    let mut h = [0u8; 24];
    let Some((mut f, n)) = decode_header_with_buf(src, &mut h)? else {
        return Ok(None);
    };
    f.payload = vec![0u8; n];
    if n > 0 {
        read_full(src, &mut f.payload)?;
    }
    Ok(Some(f))
}

/// Writes a 3-byte little-endian zstd raw block header.
fn put_raw_block_header(dst: &mut [u8], size: usize, last: bool) {
    let mut v = (size as u32) << 3;
    if last {
        v |= 1;
    }
    dst[0] = v as u8;
    dst[1] = (v >> 8) as u8;
    dst[2] = (v >> 16) as u8;
}

/// Fast Unix epoch microseconds without `chrono::Utc::now()` Gregorian calendar conversion.
#[inline]
fn now_unix_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

thread_local! {
    /// Reusable per-thread output buffer for streaming zstd compression, avoiding
    /// per-writer output buffers while bounding retained capacity to `ZSTD_OUT_MAX`.
    static ZSTD_OUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Direct RAII wrapper around `zstd_sys::ZSTD_CCtx` configured with level `-1`,
/// `WindowLog(17)` (128 KiB), and `ZSTD_c_maxBlockSize` (`ZSTD_c_experimentalParam18`,
/// 16 KiB).
///
/// Calling `ZSTD_compressStream2` directly removes `zio::Writer`'s extra
/// internal buffering layer and allows configuring `ZSTD_c_maxBlockSize`
/// (unconditionally supported by bundled libzstd 1.6.0) without requiring the
/// `zstd/experimental` crate feature.
struct StreamCCtx(NonNull<zstd_safe::zstd_sys::ZSTD_CCtx>);

// SAFETY: `ZSTD_CCtx` has no thread affinity and is exclusively owned under
// `Writer::mu` (identical Send invariant to `zstd_safe::CCtx<'static>`).
unsafe impl Send for StreamCCtx {}

impl Drop for StreamCCtx {
    fn drop(&mut self) {
        // SAFETY: `self.0` was created by `ZSTD_createCCtx()` and has not been freed.
        unsafe {
            zstd_safe::zstd_sys::ZSTD_freeCCtx(self.0.as_ptr());
        }
    }
}

impl StreamCCtx {
    fn new() -> io::Result<Self> {
        use zstd_safe::zstd_sys::{self, ZSTD_cParameter};
        let raw = unsafe { zstd_sys::ZSTD_createCCtx() };
        let ptr = NonNull::new(raw).ok_or_else(|| io::Error::from(ErrorKind::OutOfMemory))?;
        let mut ctx = Self(ptr);
        ctx.set_param(ZSTD_cParameter::ZSTD_c_compressionLevel, ZSTD_FAST_LEVEL)?;
        ctx.set_param(
            ZSTD_cParameter::ZSTD_c_windowLog,
            ENCODER_WINDOW_LOG as std::ffi::c_int,
        )?;
        ctx.set_param(
            ZSTD_cParameter::ZSTD_c_experimentalParam18,
            ENCODER_MAX_BLOCK_SIZE,
        )?;
        Ok(ctx)
    }

    fn set_param(
        &mut self,
        param: zstd_safe::zstd_sys::ZSTD_cParameter,
        val: std::ffi::c_int,
    ) -> io::Result<()> {
        let rc = unsafe {
            zstd_safe::zstd_sys::ZSTD_CCtx_setParameter(self.0.as_ptr(), param, val)
        };
        Self::check_rc(rc).map(|_| ())
    }

    fn reset_session(&mut self) -> io::Result<()> {
        let rc = unsafe {
            zstd_safe::zstd_sys::ZSTD_CCtx_reset(
                self.0.as_ptr(),
                zstd_safe::zstd_sys::ZSTD_ResetDirective::ZSTD_reset_session_only,
            )
        };
        Self::check_rc(rc).map(|_| ())
    }

    /// Streams `src` through `ZSTD_compressStream2` with `end_op` (`ZSTD_e_flush`
    /// or `ZSTD_e_end`) and writes all compressed bytes into `file` using the
    /// thread-local scratch buffer. Handles arbitrarily large frames cleanly.
    fn compress_stream_to_file(
        &mut self,
        src: &[u8],
        end_op: zstd_safe::zstd_sys::ZSTD_EndDirective,
        file: &File,
    ) -> io::Result<()> {
        use zstd_safe::zstd_sys;
        ZSTD_OUT.with(|cell| {
            let mut out = cell.borrow_mut();
            if out.len() < ZSTD_OUT_INIT {
                out.resize(ZSTD_OUT_INIT, 0);
            }
            let mut in_buf = zstd_sys::ZSTD_inBuffer {
                src: src.as_ptr() as *const std::ffi::c_void,
                size: src.len(),
                pos: 0,
            };
            let res = loop {
                let mut out_buf = zstd_sys::ZSTD_outBuffer {
                    dst: out.as_mut_ptr() as *mut std::ffi::c_void,
                    size: out.len(),
                    pos: 0,
                };
                let rc = unsafe {
                    zstd_sys::ZSTD_compressStream2(
                        self.0.as_ptr(),
                        &mut out_buf,
                        &mut in_buf,
                        end_op,
                    )
                };
                let remaining = match Self::check_rc(rc) {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = self.reset_session();
                        break Err(e);
                    }
                };
                if out_buf.pos > 0 {
                    if let Err(e) = (&*file).write_all(&out[..out_buf.pos]) {
                        break Err(e);
                    }
                }
                if in_buf.pos == in_buf.size && remaining == 0 {
                    break Ok(());
                }
            };
            if out.capacity() > ZSTD_OUT_MAX {
                *out = Vec::new();
            }
            res
        })
    }

    #[inline]
    fn check_rc(rc: usize) -> io::Result<usize> {
        if unsafe { zstd_safe::zstd_sys::ZSTD_isError(rc) } != 0 {
            Err(io::Error::other(zstd_safe::get_error_name(rc)))
        } else {
            Ok(rc)
        }
    }
}

/// Extracts concatenated raw-block frame payloads from a complete plain chunk.
/// Returns `Cow::Borrowed` without copying for single-block plain chunks.
fn plain_records(chunk: &[u8]) -> Result<Cow<'_, [u8]>, &'static str> {
    if !chunk.starts_with(&PLAIN_FRAME_HEADER) {
        return Err("not a plain log chunk");
    }
    let mut rest = &chunk[PLAIN_FRAME_HEADER.len()..];
    let mut first: Option<&[u8]> = None;
    let mut out: Option<Vec<u8>> = None;
    while rest.len() >= 3 {
        let v = (rest[0] as u32) | ((rest[1] as u32) << 8) | ((rest[2] as u32) << 16);
        let size = (v >> 3) as usize;
        if ((v >> 1) & 3) != 0 || rest.len() < 3 + size {
            return Err("malformed plain log chunk");
        }
        let block = &rest[3..3 + size];
        rest = &rest[3 + size..];
        if !block.is_empty() {
            if first.is_none() && out.is_none() {
                first = Some(block);
            } else {
                let buf = out.get_or_insert_with(|| {
                    let prev = first.take().unwrap_or(&[]);
                    let mut v = Vec::with_capacity(prev.len() + block.len() + rest.len());
                    v.extend_from_slice(prev);
                    v
                });
                buf.extend_from_slice(block);
            }
        }
        if (v & 1) == 1 {
            if !rest.is_empty() {
                return Err("data after the end of a plain log chunk");
            }
            return Ok(match out {
                Some(v) => Cow::Owned(v),
                None => Cow::Borrowed(first.unwrap_or(&[])),
            });
        }
    }
    Err("plain log chunk without its last block")
}

/// Encodes `frames` into a single zstd-compressed chunk blob (level -1, 128 KiB window).
fn encode_frames(frames: &[Frame]) -> io::Result<Vec<u8>> {
    let raw_len: usize = frames.iter().map(|f| 24 + f.payload.len()).sum();
    let mut raw = Vec::with_capacity(raw_len);
    for f in frames {
        append_frame(&mut raw, f);
    }
    let mut comp = Compressor::new(ZSTD_FAST_LEVEL)?;
    comp.set_parameter(CParameter::WindowLog(ENCODER_WINDOW_LOG))?;
    comp.compress(&raw)
}

/// Creates a zstd decompression context with the 16 MiB window cap.
fn new_dctx() -> io::Result<zstd_safe::DCtx<'static>> {
    let mut dctx = zstd_safe::DCtx::try_create()
        .ok_or_else(|| io::Error::from(ErrorKind::OutOfMemory))?;
    dctx.set_parameter(DParameter::WindowLogMax(DECODER_WINDOW_LOG_MAX))
        .map_err(|code| io::Error::other(zstd_safe::get_error_name(code)))?;
    Ok(dctx)
}

/// Decodes frames from a possibly torn chunk stream, returning all intact frames
/// decoded before the first error (or `None` error on a clean EOF).
///
/// Mirrors Go's `salvageFrames`:
/// - empty `blob` -> `(vec![], None)`
/// - clean zstd frame end at frame boundary -> `(frames, None)`
/// - truncated stream/frame -> `(frames, Some(UnexpectedEof))`
/// - corrupt zstd / bad header / bad payload size -> `(frames, Some(other io::Error))`
fn salvage_frames(blob: &[u8]) -> (Vec<Frame>, Option<io::Error>) {
    if blob.is_empty() {
        return (Vec::new(), None);
    }
    let mut dctx = match new_dctx() {
        Ok(d) => d,
        Err(e) => return (Vec::new(), Some(e)),
    };
    let mut dec = zread::Decoder::with_context(Cursor::new(blob), &mut dctx);
    let mut frames = Vec::new();
    loop {
        match decode_frame(&mut dec) {
            Ok(Some(f)) => frames.push(f),
            Ok(None) => return (frames, None),
            Err(e) => return (frames, Some(e)),
        }
    }
}

// ============================================================================
// Flat Buffer Layout (ADR-24, layout.go)
// ============================================================================

const INDEX_SUFFIX: &str = ".json";
const TMP_SUFFIX: &str = ".json.tmp";
const CHUNK_SUFFIX: &str = ".zst";

/// Reports whether `run_id` can safely name flat buffer files (non-empty and
/// containing none of `.`, `/`, or `\`).
pub fn valid_run_id(run_id: &str) -> bool {
    logdb::valid_run_id(run_id)
}

fn append_suffix(base: &Path, suffix: &str) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

fn index_path(base: &Path) -> PathBuf {
    append_suffix(base, INDEX_SUFFIX)
}

fn index_tmp_path(base: &Path) -> PathBuf {
    append_suffix(base, TMP_SUFFIX)
}

fn chunk_path(base: &Path, n: i32) -> PathBuf {
    append_suffix(base, &format!(".{n:06}{CHUNK_SUFFIX}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BufferEntryKind {
    Index,
    Tmp,
    Chunk(i32),
}

fn buffer_entry(name: &str) -> Option<(&str, BufferEntryKind)> {
    let (run_id, rest) = name.split_once('.')?;
    if !valid_run_id(run_id) {
        return None;
    }
    match rest {
        "json" => return Some((run_id, BufferEntryKind::Index)),
        "json.tmp" => return Some((run_id, BufferEntryKind::Tmp)),
        _ => {}
    }
    let digits = rest.strip_suffix(CHUNK_SUFFIX)?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: i32 = digits.parse().ok()?;
    if n <= 0 {
        return None;
    }
    Some((run_id, BufferEntryKind::Chunk(n)))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ChunkMeta {
    number: i32,
    first: u64,
    last: u64,
    bytes: i64,
    raw: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    archived: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    plain: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Index {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    job: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    kind: String,
    version: i32,
    #[serde(default, deserialize_with = "deserialize_null_vec")]
    chunks: Vec<ChunkMeta>,
    #[serde(rename = "final", default)]
    final_flag: bool,
    #[serde(default)]
    truncated: bool,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    open: i32,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    dropped_frames: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    dropped_bytes: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    sync_failures: i64,
}

#[derive(Clone, Debug)]
struct ChunkFile {
    number: i32,
    path: PathBuf,
}

#[derive(Clone, Debug)]
struct RunFiles {
    id: String,
    chunks: Vec<ChunkFile>,
    index: bool,
    tmp: bool,
    bytes: i64,
    chunk_bytes: i64,
    mod_time: Option<SystemTime>,
}

fn sort_chunk_files(files: &mut [ChunkFile]) {
    files.sort_by_key(|c| c.number);
}

fn read_index_file(base: &Path) -> Option<Index> {
    let b = fs::read(index_path(base)).ok()?;
    if b.is_empty() {
        return None;
    }
    let idx: Index = serde_json::from_slice(&b).ok()?;
    if idx.version != VERSION as i32 {
        return None;
    }
    Some(idx)
}

/// Discovers a run's chunk files without listing `logs/`: checks chunks named in
/// the index plus `open` via `lstat`, then probes downward to 1 and upward until
/// a gap, merging `extra` from any directory listing.
fn buffer_chunks(base: &Path, extra: &[ChunkFile]) -> io::Result<(Vec<ChunkFile>, Option<Index>)> {
    let idx = read_index_file(base);
    let files = buffer_chunks_from(base, idx.as_ref(), extra)?;
    Ok((files, idx))
}

fn buffer_chunks_from(
    base: &Path,
    ip: Option<&Index>,
    extra: &[ChunkFile],
) -> io::Result<Vec<ChunkFile>> {
    let mut known: HashSet<i32> = HashSet::new();
    if let Some(idx) = ip {
        for m in &idx.chunks {
            if m.number > 0 {
                known.insert(m.number);
            }
        }
        if idx.open > 0 {
            known.insert(idx.open);
        }
    }
    let mut files: Vec<ChunkFile> = Vec::new();
    let exists = |n: i32| -> io::Result<bool> {
        match fs::symlink_metadata(chunk_path(base, n)) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    };
    let mut lo = 0i32;
    let mut hi = 0i32;
    for &n in &known {
        if exists(n)? {
            files.push(ChunkFile {
                number: n,
                path: chunk_path(base, n),
            });
        }
        if lo == 0 || n < lo {
            lo = n;
        }
        if n > hi {
            hi = n;
        }
    }
    if lo == 0 {
        hi = 0; // nothing known: probe upwards from chunk 1
    } else {
        let mut n = lo - 1;
        while n > 0 {
            if !exists(n)? {
                break;
            }
            files.push(ChunkFile {
                number: n,
                path: chunk_path(base, n),
            });
            n -= 1;
        }
    }
    let mut n = hi + 1;
    loop {
        if !exists(n)? {
            break;
        }
        files.push(ChunkFile {
            number: n,
            path: chunk_path(base, n),
        });
        known.insert(n);
        n += 1;
    }
    for f in extra {
        if !known.contains(&f.number) && !files.iter().any(|c| c.number == f.number) {
            files.push(f.clone());
        }
    }
    sort_chunk_files(&mut files);
    Ok(files)
}

fn remove_file_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Removes a run's flat buffer: chunks first, then `.json.tmp`, then `.json` last.
fn remove_run(base: &Path, extra: &[ChunkFile]) -> io::Result<()> {
    let (files, _) = buffer_chunks(base, extra)?;
    for f in &files {
        remove_file_if_exists(&f.path)?;
    }
    remove_file_if_exists(&index_tmp_path(base))?;
    remove_file_if_exists(&index_path(base))
}

fn create_dir_0700(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)
    }
}

fn open_0600_create_trunc(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

fn open_0600_create_excl(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    let d = File::open(dir)?;
    d.sync_all()
}

#[cfg(unix)]
fn open_dir_fd(dir: &Path) -> io::Result<std::os::unix::io::OwnedFd> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::FromRawFd;
    let c_path = CString::new(dir.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "path contains NUL"))?;
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a valid, freshly-opened directory descriptor owned exclusively here.
    Ok(unsafe { std::os::unix::io::OwnedFd::from_raw_fd(fd) })
}

/// Formats `<run_id>.<number:06>.zst\0` onto a 128-byte stack buffer for
/// zero-allocation `openat`/`unlinkat`/`fstatat` syscalls, falling back to a
/// heap `CString` if `run_id.len() > 100`.
#[cfg(unix)]
fn with_chunk_cname<R>(
    run_id: &str,
    number: i32,
    f: impl FnOnce(*const libc::c_char) -> R,
) -> io::Result<R> {
    if run_id.len() <= 100 && !run_id.as_bytes().contains(&0) {
        let mut buf = [0u8; 128];
        let mut cur = Cursor::new(&mut buf[..127]);
        let _ = write!(cur, "{run_id}.{number:06}{CHUNK_SUFFIX}");
        let len = cur.position() as usize;
        buf[len] = 0;
        return Ok(f(buf.as_ptr() as *const libc::c_char));
    }
    let s = format!("{run_id}.{number:06}{CHUNK_SUFFIX}");
    let c = std::ffi::CString::new(s)
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "path contains NUL"))?;
    Ok(f(c.as_ptr()))
}

/// Formats `<run_id><suffix>\0` onto a 128-byte stack buffer for zero-allocation
/// `*at` syscalls, falling back to a heap `CString` when longer than 127 bytes.
#[cfg(unix)]
fn with_suffix_cname<R>(
    run_id: &str,
    suffix: &str,
    f: impl FnOnce(*const libc::c_char) -> R,
) -> io::Result<R> {
    let total = run_id.len() + suffix.len();
    if total < 128 && !run_id.as_bytes().contains(&0) && !suffix.as_bytes().contains(&0) {
        let mut buf = [0u8; 128];
        buf[..run_id.len()].copy_from_slice(run_id.as_bytes());
        buf[run_id.len()..total].copy_from_slice(suffix.as_bytes());
        buf[total] = 0;
        return Ok(f(buf.as_ptr() as *const libc::c_char));
    }
    let mut s = String::with_capacity(total);
    s.push_str(run_id);
    s.push_str(suffix);
    let c = std::ffi::CString::new(s)
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "path contains NUL"))?;
    Ok(f(c.as_ptr()))
}

#[cfg(unix)]
fn openat_0600(
    dirfd: libc::c_int,
    cname: *const libc::c_char,
    flags: libc::c_int,
) -> io::Result<File> {
    use std::os::unix::io::FromRawFd;
    let fd = unsafe { libc::openat(dirfd, cname, flags, 0o600 as libc::c_uint) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a valid, freshly-opened file descriptor owned exclusively here.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(unix)]
fn openat_rdonly(dirfd: libc::c_int, cname: *const libc::c_char) -> io::Result<File> {
    use std::os::unix::io::FromRawFd;
    let fd = unsafe { libc::openat(dirfd, cname, libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a valid, freshly-opened file descriptor owned exclusively here.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(unix)]
fn unlinkat_if_exists(dirfd: libc::c_int, cname: *const libc::c_char) -> io::Result<()> {
    let rc = unsafe { libc::unlinkat(dirfd, cname, 0) };
    if rc == 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if err.kind() == ErrorKind::NotFound {
        Ok(())
    } else {
        Err(err)
    }
}

#[cfg(unix)]
fn fstatat_exists(dirfd: libc::c_int, cname: *const libc::c_char) -> io::Result<bool> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstatat(dirfd, cname, &mut st, libc::AT_SYMLINK_NOFOLLOW) };
    if rc == 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.kind() == ErrorKind::NotFound {
        Ok(false)
    } else {
        Err(err)
    }
}

#[cfg(unix)]
fn fsync_fd(fd: libc::c_int) -> io::Result<()> {
    loop {
        let rc = unsafe { libc::fsync(fd) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

/// Lists chunk files in an archive directory (`log-archive/<run>`).
fn list_archive_chunk_files(dir: &Path) -> io::Result<Vec<ChunkFile>> {
    let entries = match fs::read_dir(dir) {
        Ok(it) => it,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut files = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(digits) = name_str.strip_suffix(CHUNK_SUFFIX) else {
            continue;
        };
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if let Ok(number) = digits.parse::<i32>() {
            if number > 0 {
                files.push(ChunkFile {
                    number,
                    path: entry.path(),
                });
            }
        }
    }
    sort_chunk_files(&mut files);
    Ok(files)
}

// ============================================================================
// Coordination: Per-Run Locks & Archive Slots (coordination.go)
// ============================================================================

struct RunLock {
    raw: RawRwLock,
}

impl RunLock {
    fn new() -> Self {
        Self {
            raw: RawRwLock::INIT,
        }
    }
}

struct RunLockEntry {
    lock: Arc<RunLock>,
    refs: usize,
}

enum RawRunGuard {
    Exclusive(<RawRwLock as RawRwLockTrait>::ExclusiveGuard),
    Shared(<RawRwLock as RawRwLockTrait>::SharedGuard),
}

struct RunLockGuard<'a> {
    store: &'a Store,
    run_id: String,
    lock: Arc<RunLock>,
    guard: Option<RawRunGuard>,
    /// When `true`, `Drop` unlocks the lock without touching `Store::run_locks`
    /// (used when transferring ownership or batch-releasing lock references).
    own_ref: bool,
}

impl RunLockGuard<'_> {
    #[inline]
    fn unlock_raw(&mut self) {
        if let Some(guard) = self.guard.take() {
            // SAFETY: This guard token was returned by the matching lock call on `self.lock.raw`.
            unsafe {
                match guard {
                    RawRunGuard::Exclusive(g) => self.lock.raw.unlock_exclusive(g),
                    RawRunGuard::Shared(g) => self.lock.raw.unlock_shared(g),
                }
            }
        }
    }
}

impl Drop for RunLockGuard<'_> {
    fn drop(&mut self) {
        self.unlock_raw();
        if !self.own_ref {
            let mut st = self.store.mu.lock();
            if let Some(entry) = st.run_locks.get_mut(&self.run_id) {
                entry.refs = entry.refs.saturating_sub(1);
                if entry.refs == 0 {
                    st.run_locks.remove(&self.run_id);
                }
            }
        }
    }
}

/// Zero-allocation exclusive guard borrowing a `Writer`'s own `RunLock` reference
/// (avoids `run_id.clone()` and `Arc::clone(&lock_ref)` on every write/pipe batch).
struct OwnRunLockGuard<'a> {
    lock: &'a RunLock,
    guard: Option<<RawRwLock as RawRwLockTrait>::ExclusiveGuard>,
}

impl Drop for OwnRunLockGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            // SAFETY: This guard token was returned by the matching exclusive lock call on `self.lock.raw`.
            unsafe {
                self.lock.raw.unlock_exclusive(guard);
            }
        }
    }
}

struct ArchiveSlots {
    max: usize,
    mu: Mutex<usize>,
    cond: Condvar,
}

impl ArchiveSlots {
    fn new(max: usize) -> Self {
        Self {
            max,
            mu: Mutex::new(0),
            cond: Condvar::new(),
        }
    }

    fn acquire(&self, cancel: Option<&CancellationToken>) -> Result<ArchiveSlotGuard<'_>, LogStoreError> {
        let mut used = self.mu.lock();
        loop {
            if is_canceled(cancel) {
                return Err(LogStoreError::Canceled);
            }
            if *used < self.max {
                *used += 1;
                return Ok(ArchiveSlotGuard { slots: self });
            }
            if cancel.is_some() {
                self.cond.wait_for(&mut used, Duration::from_millis(20));
            } else {
                self.cond.wait(&mut used);
            }
        }
    }

    fn notify_all(&self) {
        self.cond.notify_all();
    }
}

struct ArchiveSlotGuard<'a> {
    slots: &'a ArchiveSlots,
}

impl Drop for ArchiveSlotGuard<'_> {
    fn drop(&mut self) {
        let mut used = self.slots.mu.lock();
        *used = used.saturating_sub(1);
        self.slots.cond.notify_one();
    }
}

// ============================================================================
// Diagnostics & Stats (diagnostics.go)
// ============================================================================

struct LockWaitStats {
    count: AtomicI64,
    total_ns: AtomicI64,
    max_ns: AtomicI64,
}

impl LockWaitStats {
    fn new() -> Self {
        Self {
            count: AtomicI64::new(0),
            total_ns: AtomicI64::new(0),
            max_ns: AtomicI64::new(0),
        }
    }

    fn observe(&self, d: Duration) {
        let ns = d.as_nanos().min(i64::MAX as u128) as i64;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.total_ns.fetch_add(ns, Ordering::Relaxed);
        let mut cur = self.max_ns.load(Ordering::Relaxed);
        while ns > cur {
            match self
                .max_ns
                .compare_exchange_weak(cur, ns, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn snapshot(&self) -> LockWaits {
        LockWaits {
            count: self.count.load(Ordering::Relaxed),
            total_ms: self.total_ns.load(Ordering::Relaxed) / 1_000_000,
            max_ms: self.max_ns.load(Ordering::Relaxed) / 1_000_000,
        }
    }
}

/// Summary of writer lock waits since the store was created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockWaits {
    pub count: i64,
    pub total_ms: i64,
    pub max_ms: i64,
}

/// Summary of one maintenance task's runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceStat {
    pub runs: i64,
    pub last_ms: i64,
    pub max_ms: i64,
    pub total_ms: i64,
    #[serde(with = "rfc3339_nano")]
    pub last_at: DateTime<Utc>,
}

impl Default for MaintenanceStat {
    fn default() -> Self {
        Self {
            runs: 0,
            last_ms: 0,
            max_ms: 0,
            total_ms: 0,
            last_at: zero_utc(),
        }
    }
}

/// A run whose log capture is currently failing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DegradedRun {
    pub run_id: String,
    pub dropped_frames: i64,
    pub dropped_bytes: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// Log-capture health diagnostics (ADR-8 2A).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureDiagnostics {
    pub failures_total: i64,
    pub dropped_frames: i64,
    pub dropped_bytes: i64,
    pub sync_failures: i64,
    pub active_writers: usize,
    pub degraded: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub degraded_runs: Vec<DegradedRun>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub unavailable: usize,
}

/// Disk-budget and tier footprint diagnostics for `GET /api/v1/daemon`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskDiagnostics {
    pub budget_enabled: bool,
    pub budget_bytes: i64,
    pub min_free_bytes: i64,
    pub free_bytes: u64,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub statfs_error: String,
    pub pressure: bool,
    pub insufficient: bool,
    pub passes: i64,
    pub pressure_passes: i64,
    pub insufficient_passes: i64,
    pub pruned_runs: i64,
    pub pruned_chunks: i64,
    pub pruned_bytes: i64,
    pub sealed_runs_deleted: i64,
    pub sealed_bytes_deleted: i64,
    pub archive_bytes: i64,
    pub archive_wal_bytes: i64,
    pub sealed_bytes: i64,
    pub sealed_runs: usize,
    pub hot_bytes: i64,
    pub hot_runs: usize,
    pub log_bytes: i64,
    pub quarantine_bytes: i64,
    pub quarantine_entries: usize,
    pub quarantine_oldest_age_s: i64,
    pub quarantine_purged_entries: i64,
    pub quarantine_purged_bytes: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub usage_error: String,
}

/// Log-storage section of `GET /api/v1/daemon`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostics {
    pub disk: DiskDiagnostics,
    pub capture: CaptureDiagnostics,
    pub maintenance: BTreeMap<String, MaintenanceStat>,
    pub writer_lock_waits: LockWaits,
}

/// Archiver backlog and sealed buffers still on disk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveStats {
    pub queued: usize,
    pub overflow: bool,
    pub overflow_total: i64,
    pub sealed_runs: usize,
    pub sealed_bytes: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
}

// ============================================================================
// Quarantine Purge Policy (quarantine.go)
// ============================================================================

/// Limits the quarantine directory. Zero values keep everything.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QuarantinePolicy {
    pub keep_for: Duration,
    pub max_bytes: i64,
}

impl QuarantinePolicy {
    pub fn enabled(&self) -> bool {
        !self.keep_for.is_zero() || self.max_bytes > 0
    }
}

/// Outcome of one quarantine purge pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QuarantineResult {
    pub entries: usize,
    pub by_age: usize,
    pub by_bytes: usize,
    pub bytes: i64,
}

struct QuarantineEntry {
    name: String,
    path: PathBuf,
    size: i64,
    mod_time: SystemTime,
}

fn dir_bytes(dir: &Path) -> i64 {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0i64;
    for entry in entries.flatten() {
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                total += meta.len() as i64;
            }
        }
    }
    total
}

fn list_quarantine(dir: &Path) -> Vec<QuarantineEntry> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut list = Vec::new();
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let path = entry.path();
        let mod_time = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let size = if meta.is_dir() {
            dir_bytes(&path)
        } else if meta.is_file() {
            meta.len() as i64
        } else {
            0
        };
        list.push(QuarantineEntry {
            name: entry.file_name().to_string_lossy().into_owned(),
            path,
            size,
            mod_time,
        });
    }
    list.sort_by(|a, b| a.mod_time.cmp(&b.mod_time).then_with(|| a.name.cmp(&b.name)));
    list
}

fn quarantine_usage(dir: &Path) -> (i64, usize, Option<SystemTime>) {
    let mut bytes = 0i64;
    let mut entries = 0usize;
    let mut oldest: Option<SystemTime> = None;
    for q in list_quarantine(dir) {
        bytes += q.size;
        entries += 1;
        if oldest.is_none_or(|o| q.mod_time < o) {
            oldest = Some(q.mod_time);
        }
    }
    (bytes, entries, oldest)
}

// ============================================================================
// Disk Budget & Pressure Enforcement (budget.go)
// ============================================================================

/// Configures the log disk budget and filesystem headroom. Zero disables a limit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskPolicy {
    pub dir: PathBuf,
    pub budget_bytes: i64,
    pub min_free_bytes: i64,
}

/// Footprint of the log tiers on disk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskUsage {
    pub archive_bytes: i64,
    pub archive_wal_bytes: i64,
    pub sealed_bytes: i64,
    pub hot_bytes: i64,
    pub sealed_runs: usize,
    pub hot_runs: usize,
    pub quarantine_bytes: i64,
    pub quarantine_entries: usize,
    pub quarantine_oldest: Option<SystemTime>,
    pub measured_at: Option<SystemTime>,
}

impl DiskUsage {
    /// Combined footprint to which the byte budget applies (excludes quarantine).
    pub fn log_bytes(&self) -> i64 {
        self.archive_bytes + self.sealed_bytes + self.hot_bytes
    }
}

/// Outcome of the latest disk-budget enforcement pass plus cumulative counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskStatus {
    pub enabled: bool,
    pub checked_at: Option<SystemTime>,
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub statfs_error: String,
    pub min_free_bytes: i64,
    pub budget_bytes: i64,
    pub usage: DiskUsage,
    pub pressure: bool,
    pub insufficient: bool,
    pub passes: i64,
    pub pressure_passes: i64,
    pub insufficient_passes: i64,
    pub pruned_runs: i64,
    pub pruned_chunks: i64,
    pub pruned_bytes: i64,
    pub sealed_runs_deleted: i64,
    pub sealed_bytes_deleted: i64,
    pub last_pruned_at: Option<SystemTime>,
}

impl DiskStatus {
    fn free_int(&self) -> i64 {
        self.free_bytes.min(1u64 << 62) as i64
    }

    fn headroom_low(&self) -> bool {
        self.min_free_bytes > 0
            && self.statfs_error.is_empty()
            && self.free_int() < self.min_free_bytes
    }
}

type StatfsFn = Arc<dyn Fn(&Path) -> io::Result<(u64, u64)> + Send + Sync>;
type PressureHookFn = Arc<dyn Fn() + Send + Sync>;
type SyncFileFn = Arc<dyn Fn(&File) -> io::Result<()> + Send + Sync>;

struct DiskUsageCache {
    usage: DiskUsage,
    err: Option<String>,
    valid: bool,
    at: Instant,
}

struct DiskState {
    policy: RwLock<Option<DiskPolicy>>,
    hook: RwLock<Option<PressureHookFn>>,
    statfs: RwLock<Option<StatfsFn>>,
    run_mu: Mutex<()>,
    status_mu: Mutex<DiskStatus>,
    usage_mu: Mutex<DiskUsageCache>,
}

impl DiskState {
    fn new() -> Self {
        Self {
            policy: RwLock::new(None),
            hook: RwLock::new(None),
            statfs: RwLock::new(None),
            run_mu: Mutex::new(()),
            status_mu: Mutex::new(DiskStatus::default()),
            usage_mu: Mutex::new(DiskUsageCache {
                usage: DiskUsage::default(),
                err: None,
                valid: false,
                at: Instant::now(),
            }),
        }
    }
}

fn statfs_bytes(dir: &Path) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c_path = CString::new(dir.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "path contains NUL"))?;
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statfs(c_path.as_ptr(), &mut st) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let bsize = st.f_bsize as u64;
        let free = (st.f_bavail as u64).saturating_mul(bsize);
        let total = (st.f_blocks as u64).saturating_mul(bsize);
        Ok((free, total))
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Err(io::Error::new(ErrorKind::Unsupported, "statfs unsupported"))
    }
}

fn evaluate_pressure(p: &DiskPolicy, st: &DiskStatus) -> (bool, i64) {
    let mut trigger = false;
    let mut want = 0i64;
    if st.headroom_low() {
        trigger = true;
        let target = st.min_free_bytes + st.min_free_bytes / FREE_LOW_DIVISOR;
        want = want.max(target - st.free_int());
    }
    if p.budget_bytes > 0 {
        let used = st.usage.log_bytes();
        if used > p.budget_bytes / 100 * BUDGET_HIGH_PERCENT {
            trigger = true;
            want = want.max(used - p.budget_bytes / 100 * BUDGET_LOW_PERCENT);
        }
    }
    (trigger, want)
}

// ============================================================================
// Internal Store / Archiver / Group-Sync State
// ============================================================================

/// Key for tracking unsynced sealed files without allocating/hashing `PathBuf`s
/// for flat buffer chunks under `logs/` (ADR-24).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum SealKey {
    BufferChunk(String, i32),
    ArchiveFile(PathBuf),
}

#[derive(Clone, Debug)]
enum SealedChunk {
    /// Flat buffer chunk under `logs/`: `<run_id>.<number:06>.zst` and `<run_id>.json`.
    Buffer { run_id: String, number: i32 },
    /// Moved ≥64 KiB archive file under `log-archive/<run>/<number:06>.zst`.
    ArchiveFile(PathBuf),
    /// Directory whose entries need fsyncing (e.g. `log-archive/<run>`).
    Dir(PathBuf),
}

enum SealedFileItem {
    BufferChunk { run_id: String, number: i32 },
    BufferIndex(String),
    ArchiveFile(PathBuf),
}

enum SyncDirTarget {
    Root,
    Dir(PathBuf),
}

struct SealedRun {
    job: String,
    kind: String,
    meta: ChunkMeta,
    image: Vec<u8>,
}

/// Pooled bulk compressor paired with a reusable output scratch buffer (capped
/// at `ZSTD_OUT_MAX`) for archive-time compression of plain chunks.
struct ArchiveCompressor {
    comp: Compressor<'static>,
    scratch: Vec<u8>,
}

struct ArchiverState {
    running: bool,
    queue: VecDeque<String>,
    queued: HashSet<String>,
    overflow: bool,
    sweeping: bool,
    overflow_total: i64,
    cancel: CancellationToken,
    workers: Vec<JoinHandle<()>>,
    /// Join handle of a lazily-spawned worker that exited after idle timeout,
    /// reaped on next spawn or `stop_archiver`.
    prev_worker: Option<JoinHandle<()>>,
    sealed: HashMap<String, SealedRun>,
    sealed_bytes: i64,
    oldest: Instant,
    flush: bool,
    busy: usize,
}

impl ArchiverState {
    fn new() -> Self {
        Self {
            running: false,
            queue: VecDeque::new(),
            queued: HashSet::new(),
            overflow: false,
            sweeping: false,
            overflow_total: 0,
            cancel: CancellationToken::new(),
            workers: Vec::new(),
            prev_worker: None,
            sealed: HashMap::new(),
            sealed_bytes: 0,
            oldest: Instant::now(),
            flush: false,
            busy: 0,
        }
    }
}

struct StoreCore {
    writers: HashMap<String, Arc<Writer>>,
    run_locks: HashMap<String, RunLockEntry>,
    owners: HashSet<String>,
    deferred: HashSet<String>,
    orphan_failures: HashMap<String, usize>,
    archiver: ArchiverState,
}

struct SyncState {
    dirty: HashMap<usize, Arc<Writer>>,
    sealed: Vec<SealedChunk>,
    unsynced_seals: HashSet<SealKey>,
    deadline: Option<Instant>,
    timer_spawned: bool,
    stopped: bool,
}

struct MovedChunk {
    number: i32,
    src: PathBuf,
    queued: bool,
    foreign: bool,
}

/// Hybrid live/archive zstd log store.
pub struct Store {
    self_weak: Weak<Store>,
    profile: Profile,
    root: PathBuf,
    /// Cached `O_RDONLY | O_DIRECTORY | O_CLOEXEC` fd for `self.root` (`logs/`)
    /// enabling zero-allocation `openat`/`unlinkat`/`fstatat`/`renameat`/`fsync`.
    #[cfg(unix)]
    root_fd: Option<std::os::unix::io::OwnedFd>,
    db: RwLock<Option<Arc<LogDb>>>,
    /// Deferred `LogDb::open` parameters used under `Profile::Minimal` so
    /// `minicrond-logs.db` is not opened until the first archive/read/prune.
    db_opener: Mutex<Option<(PathBuf, sqlite::Options)>>,
    db_open_failed: AtomicBool,
    mu: Mutex<StoreCore>,
    released: Condvar,
    archiver_cond: Condvar,
    archiver_idle_cond: Condvar,
    archive_slots: ArchiveSlots,
    /// Notified whenever a run writer is registered (`open` / `open_deferred`)
    /// so idle background loops can park without periodic wakeups.
    writer_opened: Arc<tokio::sync::Notify>,

    frame_sync: AtomicBool,
    sync_interval_ns: AtomicI64,
    sync_max_dirty: AtomicI64,
    /// Lock-free mirror of `sync_mu.sealed.len()` updated under `sync_mu`.
    deferred_seal_count: AtomicUsize,
    sync_mu: Mutex<SyncState>,
    sync_cond: Condvar,
    sync_thread: Mutex<Option<JoinHandle<()>>>,
    sync_pool: SyncPool,
    /// Threads for the async side's log file I/O, started on first use.
    io: OnceLock<Arc<LogIo>>,
    flush_mu: Mutex<()>,
    started: SystemTime,
    sync_file_hook: RwLock<Option<SyncFileFn>>,

    /// Pooled bulk compressors + scratch buffers for archive-time compression of
    /// plain chunks (at most `profile.archive_workers()`).
    archive_enc_pool: Mutex<Vec<ArchiveCompressor>>,
    archived_from_image: AtomicI64,

    // Tunables (default to production constants; tests can adjust per-Store safely).
    plain_limit: AtomicUsize,
    file_chunk_min: AtomicI64,
    max_archive_queue: AtomicUsize,
    active_tail_bytes: AtomicI64,
    capture_retry_min_ns: AtomicI64,
    capture_retry_max_ns: AtomicI64,
    #[cfg(test)]
    archiver_idle_exit_override: Mutex<Option<Duration>>,
    #[cfg(test)]
    sync_timer_idle_exit_override: Mutex<Option<Option<Duration>>>,

    // Observability & disk budget.
    disk: DiskState,
    lock_waits: LockWaitStats,
    maint: Mutex<BTreeMap<String, MaintenanceStat>>,
    capture_failures: AtomicI64,
    dropped_frames: AtomicI64,
    dropped_bytes: AtomicI64,
    sync_failures: AtomicI64,
    quarantine_purged_entries: AtomicI64,
    quarantine_purged_bytes: AtomicI64,
}

impl Drop for Store {
    fn drop(&mut self) {
        {
            let mut st = self.sync_mu.lock();
            st.stopped = true;
            st.deadline = None;
            self.sync_cond.notify_all();
        }
        join_unless_canceled(self.sync_pool.stop(), None);
    }
}

/// Options for opening one run's log buffer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriterOptions {
    /// Caps raw frame bytes in the file buffer (not the archive). 0 means unbounded.
    pub max_bytes: i64,
    /// Truncates single lines longer than this many bytes. 0 disables.
    pub max_line: usize,
    /// `true` (`drop_new`) refuses new frames once `max_bytes` is reached;
    /// `false` (`drop_old`) evicts oldest sealed chunks instead.
    pub drop_new: bool,
}

impl Store {
    /// Creates a new log store rooted at `root` using [`Profile::Default`].
    pub fn new(root: impl AsRef<Path>) -> Result<Arc<Self>, LogStoreError> {
        Self::new_with_profile(root, Profile::Default)
    }

    /// Creates a new log store rooted at `root` configured for `profile`.
    pub fn new_with_profile(
        root: impl AsRef<Path>,
        profile: Profile,
    ) -> Result<Arc<Self>, LogStoreError> {
        let root = root.as_ref().to_path_buf();
        create_dir_0700(&root)?;
        #[cfg(unix)]
        let root_fd = open_dir_fd(&root).ok();
        let sync_helpers = if profile.is_minimal() {
            3
        } else {
            SYNC_POOL_HELPERS
        };
        let store = Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            profile,
            root,
            #[cfg(unix)]
            root_fd,
            db: RwLock::new(None),
            db_opener: Mutex::new(None),
            db_open_failed: AtomicBool::new(false),
            mu: Mutex::new(StoreCore {
                writers: HashMap::new(),
                run_locks: HashMap::new(),
                owners: HashSet::new(),
                deferred: HashSet::new(),
                orphan_failures: HashMap::new(),
                archiver: ArchiverState::new(),
            }),
            released: Condvar::new(),
            archiver_cond: Condvar::new(),
            archiver_idle_cond: Condvar::new(),
            archive_slots: ArchiveSlots::new(profile.archive_workers()),
            writer_opened: Arc::new(tokio::sync::Notify::new()),
            frame_sync: AtomicBool::new(false),
            sync_interval_ns: AtomicI64::new(DEFAULT_SYNC_INTERVAL.as_nanos() as i64),
            sync_max_dirty: AtomicI64::new(DEFAULT_SYNC_MAX_DIRTY),
            deferred_seal_count: AtomicUsize::new(0),
            sync_mu: Mutex::new(SyncState {
                dirty: HashMap::new(),
                sealed: Vec::new(),
                unsynced_seals: HashSet::new(),
                deadline: None,
                timer_spawned: false,
                stopped: false,
            }),
            sync_cond: Condvar::new(),
            sync_thread: Mutex::new(None),
            sync_pool: SyncPool::new(sync_helpers, profile.thread_stack_size()),
            io: OnceLock::new(),
            flush_mu: Mutex::new(()),
            started: SystemTime::now(),
            sync_file_hook: RwLock::new(None),
            archive_enc_pool: Mutex::new(Vec::new()),
            archived_from_image: AtomicI64::new(0),
            plain_limit: AtomicUsize::new(DEFAULT_PLAIN_LIMIT),
            file_chunk_min: AtomicI64::new(DEFAULT_FILE_CHUNK_MIN),
            max_archive_queue: AtomicUsize::new(DEFAULT_MAX_ARCHIVE_QUEUE),
            active_tail_bytes: AtomicI64::new(DEFAULT_ACTIVE_TAIL_BYTES),
            capture_retry_min_ns: AtomicI64::new(DEFAULT_CAPTURE_RETRY_MIN.as_nanos() as i64),
            capture_retry_max_ns: AtomicI64::new(DEFAULT_CAPTURE_RETRY_MAX.as_nanos() as i64),
            #[cfg(test)]
            archiver_idle_exit_override: Mutex::new(None),
            #[cfg(test)]
            sync_timer_idle_exit_override: Mutex::new(None),
            disk: DiskState::new(),
            lock_waits: LockWaitStats::new(),
            maint: Mutex::new(BTreeMap::new()),
            capture_failures: AtomicI64::new(0),
            dropped_frames: AtomicI64::new(0),
            dropped_bytes: AtomicI64::new(0),
            sync_failures: AtomicI64::new(0),
            quarantine_purged_entries: AtomicI64::new(0),
            quarantine_purged_bytes: AtomicI64::new(0),
        });
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn base(&self, run_id: &str) -> PathBuf {
        self.root.join(run_id)
    }

    // ------------------------------------------------------------------------
    // Cached `root_fd` Flat-Buffer File Operations (Zero-Alloc `*at` Syscalls)
    // ------------------------------------------------------------------------

    fn open_chunk_create_excl(&self, run_id: &str, number: i32) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_chunk_cname(run_id, number, |cname| {
                openat_0600(
                    dirfd.as_raw_fd(),
                    cname,
                    libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                )
            })?;
        }
        open_0600_create_excl(&chunk_path(&self.base(run_id), number))
    }

    fn open_chunk_readonly(&self, run_id: &str, number: i32) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_chunk_cname(run_id, number, |cname| {
                openat_rdonly(dirfd.as_raw_fd(), cname)
            })?;
        }
        File::open(chunk_path(&self.base(run_id), number))
    }

    fn open_index_readonly(&self, run_id: &str) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_suffix_cname(run_id, INDEX_SUFFIX, |cname| {
                openat_rdonly(dirfd.as_raw_fd(), cname)
            })?;
        }
        File::open(index_path(&self.base(run_id)))
    }

    fn open_index_create_excl(&self, run_id: &str) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_suffix_cname(run_id, INDEX_SUFFIX, |cname| {
                openat_0600(
                    dirfd.as_raw_fd(),
                    cname,
                    libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                )
            })?;
        }
        open_0600_create_excl(&index_path(&self.base(run_id)))
    }

    fn open_index_tmp_create_trunc(&self, run_id: &str) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_suffix_cname(run_id, TMP_SUFFIX, |cname| {
                openat_0600(
                    dirfd.as_raw_fd(),
                    cname,
                    libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_CLOEXEC,
                )
            })?;
        }
        open_0600_create_trunc(&index_tmp_path(&self.base(run_id)))
    }

    fn rename_index_tmp(&self, run_id: &str) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            let raw_fd = dirfd.as_raw_fd();
            return with_suffix_cname(run_id, TMP_SUFFIX, |tmp_c| -> io::Result<()> {
                with_suffix_cname(run_id, INDEX_SUFFIX, |idx_c| -> io::Result<()> {
                    let rc = unsafe { libc::renameat(raw_fd, tmp_c, raw_fd, idx_c) };
                    if rc == 0 {
                        Ok(())
                    } else {
                        Err(io::Error::last_os_error())
                    }
                })?
            })?;
        }
        let base = self.base(run_id);
        fs::rename(index_tmp_path(&base), index_path(&base))
    }

    fn chunk_exists(&self, run_id: &str, number: i32) -> io::Result<bool> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_chunk_cname(run_id, number, |cname| {
                fstatat_exists(dirfd.as_raw_fd(), cname)
            })?;
        }
        match fs::symlink_metadata(chunk_path(&self.base(run_id), number)) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn unlink_chunk_if_exists(&self, run_id: &str, number: i32) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_chunk_cname(run_id, number, |cname| {
                unlinkat_if_exists(dirfd.as_raw_fd(), cname)
            })?;
        }
        remove_file_if_exists(&chunk_path(&self.base(run_id), number))
    }

    fn unlink_index_if_exists(&self, run_id: &str) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return with_suffix_cname(run_id, INDEX_SUFFIX, |cname| {
                unlinkat_if_exists(dirfd.as_raw_fd(), cname)
            })?;
        }
        remove_file_if_exists(&index_path(&self.base(run_id)))
    }

    fn sync_root_dir(&self) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(ref dirfd) = self.root_fd {
            use std::os::unix::io::AsRawFd;
            return fsync_fd(dirfd.as_raw_fd());
        }
        sync_dir(&self.root)
    }

    fn remove_short_buffer(&self, run_id: &str, r: &RunBatch) -> io::Result<()> {
        for c in &r.chunks {
            self.unlink_chunk_if_exists(run_id, c.number)?;
        }
        self.unlink_index_if_exists(run_id)
    }

    fn arc_self(&self) -> Arc<Self> {
        self.self_weak
            .upgrade()
            .expect("Store must live inside an Arc")
    }

    fn get_db_attached(&self) -> Option<Arc<LogDb>> {
        self.db.read().clone()
    }

    /// Reports whether `minicrond-logs.db` is currently open and attached.
    pub fn has_db_attached(&self) -> bool {
        self.db.read().is_some()
    }

    /// Reports whether an archive DB is either attached or configured for lazy open.
    pub fn has_db_configured(&self) -> bool {
        self.db.read().is_some() || self.db_opener.lock().is_some()
    }

    fn lazy_db_dir(&self) -> Option<PathBuf> {
        self.db_opener.lock().as_ref().map(|(dir, _)| dir.clone())
    }

    /// Configures deferred opening of `<data_dir>/minicrond-logs.db` on first
    /// archive, read, or prune operation (`Profile::Minimal`).
    pub fn set_lazy_db(&self, data_dir: PathBuf, opt: sqlite::Options) {
        *self.db_opener.lock() = Some((data_dir, opt));
        self.db_open_failed.store(false, Ordering::Relaxed);
    }

    /// Returns the attached `LogDb`, lazily opening it if `set_lazy_db` was
    /// configured. Failures are non-fatal per ADR-16.
    pub fn ensure_db(&self) -> Option<Arc<LogDb>> {
        if let Some(db) = self.get_db_attached() {
            return Some(db);
        }
        let mut opener = self.db_opener.lock();
        if let Some(db) = self.get_db_attached() {
            return Some(db);
        }
        let (data_dir, opt) = opener.as_ref()?.clone();
        self.open_db_locked(&mut opener, &data_dir, opt)
    }

    /// Returns the attached `LogDb`, or lazily opens it only if
    /// `minicrond-logs.db` already exists on disk (avoiding creating an empty
    /// archive file during reads, deletes, or prunes on idle instances).
    pub fn ensure_db_if_exists(&self) -> Option<Arc<LogDb>> {
        if let Some(db) = self.get_db_attached() {
            return Some(db);
        }
        let mut opener = self.db_opener.lock();
        if let Some(db) = self.get_db_attached() {
            return Some(db);
        }
        let (data_dir, opt) = opener.as_ref()?.clone();
        if !data_dir.join("minicrond-logs.db").exists() {
            return None;
        }
        self.open_db_locked(&mut opener, &data_dir, opt)
    }

    fn open_db_locked(
        &self,
        opener: &mut Option<(PathBuf, sqlite::Options)>,
        data_dir: &Path,
        opt: sqlite::Options,
    ) -> Option<Arc<LogDb>> {
        match LogDb::open(data_dir, opt) {
            Ok(db) => {
                *self.db.write() = Some(Arc::clone(&db));
                *opener = None;
                if self.db_open_failed.swap(false, Ordering::AcqRel) {
                    crate::log_info!("log archive database opened after earlier failure");
                }
                Some(db)
            }
            Err(err) => {
                if err.is_unsupported_schema() {
                    *opener = None;
                }
                if !self.db_open_failed.swap(true, Ordering::AcqRel) {
                    crate::log_error!(
                        "opening the log archive database failed; running with file log buffers only until storage recovers",
                        "error" => err
                    );
                }
                None
            }
        }
    }

    /// Detaches and returns the attached `LogDb` (if ever opened) and clears
    /// any pending lazy opener so shutdown closes only what was opened.
    pub fn take_db(&self) -> Option<Arc<LogDb>> {
        *self.db_opener.lock() = None;
        self.db.write().take()
    }

    /// Enables or removes SQLite archival into `db`.
    pub fn attach_db(&self, db: Option<Arc<LogDb>>) {
        if db.is_some() {
            *self.db_opener.lock() = None;
        }
        *self.db.write() = db;
    }

    /// Reports whether the dedicated ADR-27 log I/O runtime has been initialized.
    pub fn has_io(&self) -> bool {
        self.io.get().is_some()
    }

    /// Reports whether any active run writer is currently registered.
    pub fn has_active_writers(&self) -> bool {
        !self.mu.lock().writers.is_empty()
    }

    /// Fast peek checking whether `logs/` contains any flat buffer file.
    pub fn has_buffer_files(&self) -> bool {
        let Ok(entries) = fs::read_dir(&self.root) else {
            return false;
        };
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if !ft.is_file() {
                continue;
            }
            if entry
                .file_name()
                .to_str()
                .is_some_and(|s| buffer_entry(s).is_some())
            {
                return true;
            }
        }
        false
    }

    /// Notification signaled whenever a writer opens so idle maintenance loops
    /// can park without periodic timers.
    pub fn writer_opened_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.writer_opened)
    }

    fn archiver_idle_exit(&self) -> Duration {
        #[cfg(test)]
        if let Some(d) = *self.archiver_idle_exit_override.lock() {
            return d;
        }
        self.profile.archiver_idle_exit()
    }

    fn sync_timer_idle_exit(&self) -> Option<Duration> {
        #[cfg(test)]
        if let Some(opt) = *self.sync_timer_idle_exit_override.lock() {
            return opt;
        }
        self.profile.sync_timer_idle_exit()
    }

    #[cfg(test)]
    pub(crate) fn set_archiver_idle_exit(&self, d: Duration) {
        *self.archiver_idle_exit_override.lock() = Some(d);
    }

    #[cfg(test)]
    pub(crate) fn set_sync_timer_idle_exit(&self, d: Option<Duration>) {
        *self.sync_timer_idle_exit_override.lock() = Some(d);
    }

    #[cfg(test)]
    pub(crate) fn archiver_worker_count(&self) -> usize {
        self.mu.lock().archiver.workers.len()
    }

    #[cfg(test)]
    pub(crate) fn sync_timer_running(&self) -> bool {
        self.sync_mu.lock().timer_spawned
    }

    #[cfg(test)]
    pub(crate) fn archive_enc_pool_len(&self) -> usize {
        self.archive_enc_pool.lock().len()
    }

    /// Selects strict per-frame fsync (`true`) vs batched group sync (`false`).
    pub fn set_frame_sync(&self, enabled: bool) {
        self.frame_sync.store(enabled, Ordering::Relaxed);
    }

    /// Reports whether strict per-frame fsync durability is active.
    pub fn is_frame_sync(&self) -> bool {
        self.frame_sync.load(Ordering::Relaxed)
    }

    /// Configures batch-durability window. Non-positive values select defaults.
    pub fn set_group_sync(&self, interval: Duration, max_dirty: i64) {
        let interval = if interval.is_zero() {
            DEFAULT_SYNC_INTERVAL
        } else {
            interval
        };
        let max_dirty = if max_dirty <= 0 {
            DEFAULT_SYNC_MAX_DIRTY
        } else {
            max_dirty
        };
        self.sync_interval_ns
            .store(interval.as_nanos().min(i64::MAX as u128) as i64, Ordering::Relaxed);
        self.sync_max_dirty.store(max_dirty, Ordering::Relaxed);
    }

    fn sync_interval(&self) -> Duration {
        Duration::from_nanos(self.sync_interval_ns.load(Ordering::Relaxed).max(1) as u64)
    }

    fn sync_max_dirty(&self) -> i64 {
        self.sync_max_dirty.load(Ordering::Relaxed)
    }

    fn plain_limit(&self) -> usize {
        self.plain_limit.load(Ordering::Relaxed)
    }

    fn file_chunk_min(&self) -> i64 {
        self.file_chunk_min.load(Ordering::Relaxed)
    }

    fn max_archive_queue(&self) -> usize {
        self.max_archive_queue.load(Ordering::Relaxed)
    }

    fn active_tail_bytes(&self) -> i64 {
        self.active_tail_bytes.load(Ordering::Relaxed)
    }

    fn capture_retry_min(&self) -> Duration {
        Duration::from_nanos(self.capture_retry_min_ns.load(Ordering::Relaxed).max(1) as u64)
    }

    fn capture_retry_max(&self) -> Duration {
        Duration::from_nanos(self.capture_retry_max_ns.load(Ordering::Relaxed).max(1) as u64)
    }

    /// Number of writers that entered degraded capture since creation.
    pub fn capture_failures(&self) -> i64 {
        self.capture_failures.load(Ordering::Relaxed)
    }

    /// Reports archive database connection pool statistics without forcing a
    /// lazy `LogDb` open.
    pub fn archive_pool_stats(&self) -> Option<(PoolStats, PoolStats)> {
        if let Some(db) = self.get_db_attached() {
            Some(db.pool_stats())
        } else if self.has_db_configured() {
            Some((PoolStats::default(), PoolStats::default()))
        } else {
            None
        }
    }

    /// Reports how many sealed runs are queued for background archival.
    pub fn archive_backlog(&self) -> usize {
        self.mu.lock().archiver.queue.len()
    }

    /// Returns the active writer for `run_id`, if any.
    pub fn active(&self, run_id: &str) -> Option<Arc<Writer>> {
        self.mu.lock().writers.get(run_id).cloned()
    }

    // ------------------------------------------------------------------------
    // Coordination: Per-Run Locks & Ownership
    // ------------------------------------------------------------------------

    fn ref_run_lock(&self, run_id: &str) -> Arc<RunLock> {
        let mut st = self.mu.lock();
        if let Some(entry) = st.run_locks.get_mut(run_id) {
            entry.refs += 1;
            return Arc::clone(&entry.lock);
        }
        let lock = Arc::new(RunLock::new());
        st.run_locks.insert(
            run_id.to_string(),
            RunLockEntry {
                lock: Arc::clone(&lock),
                refs: 1,
            },
        );
        lock
    }

    fn lock_run(&self, run_id: &str, exclusive: bool) -> RunLockGuard<'_> {
        let lock = self.ref_run_lock(run_id);
        let guard = if exclusive {
            RawRunGuard::Exclusive(lock.raw.lock_exclusive())
        } else {
            RawRunGuard::Shared(lock.raw.lock_shared())
        };
        RunLockGuard {
            store: self,
            run_id: run_id.to_string(),
            lock,
            guard: Some(guard),
            own_ref: false,
        }
    }

    fn claim(&self, run_id: &str) -> bool {
        let mut st = self.mu.lock();
        if st.owners.contains(run_id) {
            return false;
        }
        st.owners.insert(run_id.to_string());
        true
    }

    fn claim_wait(&self, run_id: &str, cancel: Option<&CancellationToken>) -> Result<(), LogStoreError> {
        let mut st = self.mu.lock();
        while st.owners.contains(run_id) {
            if is_canceled(cancel) {
                return Err(LogStoreError::Canceled);
            }
            if cancel.is_some() {
                self.released.wait_for(&mut st, Duration::from_millis(20));
            } else {
                self.released.wait(&mut st);
            }
        }
        if is_canceled(cancel) {
            return Err(LogStoreError::Canceled);
        }
        st.owners.insert(run_id.to_string());
        Ok(())
    }

    fn drop_run_locks(&self, mut locks: Vec<RunLockGuard<'_>>) {
        if locks.is_empty() {
            return;
        }
        // Unlock all raw rwlocks before touching `Store::mu`.
        for l in &mut locks {
            l.unlock_raw();
        }
        let mut st = self.mu.lock();
        for l in &mut locks {
            if !l.own_ref {
                if let Some(entry) = st.run_locks.get_mut(&l.run_id) {
                    entry.refs = entry.refs.saturating_sub(1);
                    if entry.refs == 0 {
                        st.run_locks.remove(&l.run_id);
                    }
                }
                l.own_ref = true;
            }
        }
    }

    fn release(&self, run_id: &str) {
        let mut st = self.mu.lock();
        st.owners.remove(run_id);
        let again = !st.deferred.is_empty() && st.deferred.remove(run_id);
        self.released.notify_all();
        if again && st.archiver.running {
            self.enqueue_locked(&mut st.archiver, run_id);
        }
    }

    fn release_many(&self, run_ids: &[String]) {
        if run_ids.is_empty() {
            return;
        }
        let mut st = self.mu.lock();
        let mut reenqueue: Vec<&str> = Vec::new();
        for id in run_ids {
            st.owners.remove(id);
            if !st.deferred.is_empty() && st.deferred.remove(id) {
                reenqueue.push(id.as_str());
            }
        }
        self.released.notify_all();
        if !reenqueue.is_empty() && st.archiver.running {
            for id in reenqueue {
                self.enqueue_locked(&mut st.archiver, id);
            }
        }
    }

    // ------------------------------------------------------------------------
    // Flat Layout Directory Listing
    // ------------------------------------------------------------------------

    fn list_buffers(&self, with_info: bool) -> io::Result<Vec<RunFiles>> {
        let entries = fs::read_dir(&self.root)?;
        let mut by_id: HashMap<String, usize> = HashMap::new();
        let mut runs: Vec<RunFiles> = Vec::new();
        for entry in entries {
            let entry = match entry {
                Ok(e) => e,
                Err(_) => continue,
            };
            let ft = match entry.file_type() {
                Ok(ft) => ft,
                Err(_) => continue,
            };
            if !ft.is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some((id, kind)) = buffer_entry(name_str) else {
                continue;
            };
            let mut size = 0i64;
            let mut mod_time: Option<SystemTime> = None;
            if with_info {
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                size = meta.len() as i64;
                mod_time = meta.modified().ok();
            }
            let idx = if let Some(&idx) = by_id.get(id) {
                idx
            } else {
                let idx = runs.len();
                by_id.insert(id.to_string(), idx);
                runs.push(RunFiles {
                    id: id.to_string(),
                    chunks: Vec::new(),
                    index: false,
                    tmp: false,
                    bytes: 0,
                    chunk_bytes: 0,
                    mod_time: None,
                });
                idx
            };
            let r = &mut runs[idx];
            match kind {
                BufferEntryKind::Index => r.index = true,
                BufferEntryKind::Tmp => r.tmp = true,
                BufferEntryKind::Chunk(number) => {
                    r.chunks.push(ChunkFile {
                        number,
                        path: entry.path(),
                    });
                    r.chunk_bytes += size;
                }
            }
            r.bytes += size;
            if let Some(mt) = mod_time {
                if r.mod_time.is_none_or(|cur| mt > cur) {
                    r.mod_time = Some(mt);
                }
            }
        }
        runs.sort_by(|a, b| a.id.cmp(&b.id));
        for r in &mut runs {
            sort_chunk_files(&mut r.chunks);
        }
        Ok(runs)
    }

    fn list_run(&self, run_id: &str) -> io::Result<RunFiles> {
        let runs = self.list_buffers(false)?;
        for r in runs {
            if r.id == run_id {
                return Ok(r);
            }
        }
        Ok(RunFiles {
            id: run_id.to_string(),
            chunks: Vec::new(),
            index: false,
            tmp: false,
            bytes: 0,
            chunk_bytes: 0,
            mod_time: None,
        })
    }

    fn quarantine_buffer(&self, run_id: &str, target: &Path) -> io::Result<()> {
        let r = self.list_run(run_id)?;
        let base = self.base(run_id);
        let mut paths = Vec::with_capacity(r.chunks.len() + 2);
        for c in &r.chunks {
            paths.push(c.path.clone());
        }
        if r.tmp {
            paths.push(index_tmp_path(&base));
        }
        if r.index {
            paths.push(index_path(&base));
        }
        if paths.is_empty() {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                format!("no buffer files for run {run_id}"),
            ));
        }
        create_dir_0700(target)?;
        for path in &paths {
            let Some(file_name) = path.file_name() else {
                continue;
            };
            let dest = target.join(file_name);
            if let Err(err) = fs::rename(path, &dest) {
                if err.kind() != ErrorKind::NotFound {
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------------
    // Open / OpenDegraded / Close / Seal
    // ------------------------------------------------------------------------

    /// Opens a new run log buffer.
    pub fn open(
        &self,
        run_id: &str,
        job: &str,
        kind: &str,
        opt: WriterOptions,
    ) -> Result<Arc<Writer>, LogStoreError> {
        if !valid_run_id(run_id) {
            return Err(LogStoreError::InvalidRunId(run_id.to_string()));
        }
        let mut lock = self.lock_run(run_id, true);
        let lock_arc = Arc::clone(&lock.lock);
        let writer = Arc::new_cyclic(|weak| {
            Writer::new_inner(
                weak.clone(),
                self.arc_self(),
                run_id,
                job,
                kind,
                self.base(run_id),
                opt,
                self.frame_sync.load(Ordering::Relaxed),
                lock_arc,
            )
        });
        {
            let mut inner = writer.mu.lock();
            writer.rotate_locked(&mut inner)?;
        }
        {
            let mut st = self.mu.lock();
            st.writers.insert(run_id.to_string(), Arc::clone(&writer));
        }
        self.writer_opened.notify_waiters();
        // Transfer `lock`'s `run_locks` reference directly to `writer` (released
        // on close), avoiding a redundant refs += 1 followed by refs -= 1.
        lock.own_ref = true;
        drop(lock);
        Ok(writer)
    }

    /// Registers a run's writer without touching the disk, so this cannot block
    /// on a stalled one. The run is active from here on. [`Writer::start`]
    /// creates its first chunk; [`Store::forget`] drops it if that never happens.
    pub fn open_deferred(
        &self,
        run_id: &str,
        job: &str,
        kind: &str,
        opt: WriterOptions,
    ) -> Arc<Writer> {
        // The writer keeps this reference until it is closed or forgotten.
        let lock_ref = self.ref_run_lock(run_id);
        let writer = Arc::new_cyclic(|weak| {
            Writer::new_inner(
                weak.clone(),
                self.arc_self(),
                run_id,
                job,
                kind,
                self.base(run_id),
                opt,
                self.frame_sync.load(Ordering::Relaxed),
                lock_ref,
            )
        });
        self.mu
            .lock()
            .writers
            .insert(run_id.to_string(), Arc::clone(&writer));
        self.writer_opened.notify_waiters();
        writer
    }

    /// Drops a writer that was never started. There is nothing on disk to seal.
    pub fn forget(&self, w: &Arc<Writer>) {
        let mut st = self.mu.lock();
        if !st.writers.get(&w.run_id).is_some_and(|cur| Arc::ptr_eq(cur, w)) {
            return;
        }
        st.writers.remove(&w.run_id);
        if let Some(entry) = st.run_locks.get_mut(&w.run_id) {
            entry.refs = entry.refs.saturating_sub(1);
            if entry.refs == 0 {
                st.run_locks.remove(&w.run_id);
            }
        }
    }

    /// Threads that async code hands all log file I/O to (ADR-27). Their number
    /// is chosen here at first use; a later change of `durability` keeps it.
    pub fn io(&self) -> &Arc<LogIo> {
        self.io
            .get_or_init(|| LogIo::new_with_profile(self.is_frame_sync(), self.profile))
    }

    /// Returns `(current, desired)` if the log I/O runtime is already running
    /// with a different worker count than `frame_sync` would pick at startup.
    pub fn io_thread_mismatch(&self, frame_sync: bool) -> Option<(usize, usize)> {
        let current = self.io.get()?.worker_threads();
        let desired = LogIo::threads_for(frame_sync);
        (current != desired).then_some((current, desired))
    }

    #[cfg(test)]
    pub(crate) fn set_io(&self, io: Arc<LogIo>) {
        assert!(self.io.set(io).is_ok(), "log threads already started");
    }

    /// Finalizes a run's buffer and archives synchronously if a log DB is attached.
    pub fn close(&self, run_id: &str) -> Result<(), LogStoreError> {
        self.finalize(run_id, false)
    }

    /// Finalizes a run's buffer and queues archival if the background archiver is running.
    pub fn seal(&self, run_id: &str) -> Result<(), LogStoreError> {
        self.finalize(run_id, true)
    }

    fn finalize(&self, run_id: &str, async_archive: bool) -> Result<(), LogStoreError> {
        let Some(w) = self.active(run_id) else {
            return Ok(());
        };
        let (err, enqueued, has_db) = {
            // Borrow the writer's own `RunLock` directly instead of acquiring a
            // fresh `RunLockGuard` (which previously allocated and freed a brand
            // new `Arc<RunLock>` right after `w.close()` dropped the original).
            let _lock = w.lock_run_timed();
            let (err, sealed, release_ref) = w.close_inner(true);
            // On the common batched path, `finish_chunk_locked` already cleared
            // `dirty` inside the same `sync_mu` acquisition as `defer_seal_buffer`.
            if w.dirty_registered.load(Ordering::Acquire) {
                let mut st = self.sync_mu.lock();
                if st.dirty.remove(&writer_key(&w)).is_some() {
                    w.dirty_registered.store(false, Ordering::Release);
                }
            }
            let has_db = err.is_ok() && self.has_db_configured();
            let mut enqueued = false;
            {
                let mut st = self.mu.lock();
                if st.writers.get(run_id).is_some_and(|cur| Arc::ptr_eq(cur, &w)) {
                    st.writers.remove(run_id);
                }
                if release_ref {
                    if let Some(entry) = st.run_locks.get_mut(run_id) {
                        entry.refs = entry.refs.saturating_sub(1);
                        if entry.refs == 0 {
                            st.run_locks.remove(run_id);
                        }
                    }
                }
                if has_db && async_archive && st.archiver.running {
                    self.enqueue_sealed_locked(&mut st.archiver, run_id, sealed);
                    enqueued = true;
                }
            }
            (err, enqueued, has_db)
        };
        self.signal_pressure();
        if let Err(e) = err {
            return Err(e);
        }
        if !has_db || enqueued {
            return Ok(());
        }
        self.claim_wait(run_id, None)?;
        let res = self.archive_owned(None, run_id, &[]);
        self.release(run_id);
        res
    }

    // ------------------------------------------------------------------------
    // Group Sync (ADR-8 1B, ADR-20, ADR-22)
    // ------------------------------------------------------------------------

    fn fsync_file(&self, f: &File) -> io::Result<()> {
        if let Some(hook) = self.sync_file_hook.read().as_ref() {
            return hook(f);
        }
        f.sync_all()
    }

    fn ensure_sync_timer_locked(&self, st: &mut SyncState) {
        if st.stopped {
            return;
        }
        let armed_now = st.deadline.is_none();
        if armed_now {
            st.deadline = Some(Instant::now() + self.sync_interval());
        }
        if !st.timer_spawned {
            st.timer_spawned = true;
            let prev = self.sync_thread.lock().take();
            let weak = self.self_weak.clone();
            if let Ok(handle) = thread::Builder::new()
                .name("minicrond-log-sync".to_string())
                .stack_size(self.profile.thread_stack_size())
                .spawn(move || sync_timer_loop(weak, prev))
            {
                *self.sync_thread.lock() = Some(handle);
            } else {
                st.timer_spawned = false;
            }
        }
        // Only wake the sleeping timer thread when transitioning from disarmed
        // to armed; waking it while a deadline is already pending causes a
        // spurious futex wakeup on every write/seal.
        if armed_now {
            self.sync_cond.notify_one();
        }
    }

    fn mark_dirty(&self, w: Arc<Writer>) {
        let mut st = self.sync_mu.lock();
        if !w.dirty_registered.load(Ordering::Relaxed) {
            w.dirty_registered.store(true, Ordering::Release);
            st.dirty.insert(writer_key(&w), w);
            self.ensure_sync_timer_locked(&mut st);
        }
    }

    fn defer_seal_room(&self) -> bool {
        self.deferred_seal_count.load(Ordering::Relaxed) < MAX_DEFERRED_SEALS
    }

    fn defer_seal_buffer(
        &self,
        run_id: &str,
        number: i32,
        clear_dirty: Option<(usize, &AtomicBool)>,
    ) {
        let mut st = self.sync_mu.lock();
        if let Some((wkey, dirty_flag)) = clear_dirty {
            if dirty_flag.load(Ordering::Relaxed) {
                st.dirty.remove(&wkey);
                dirty_flag.store(false, Ordering::Release);
            }
        }
        self.defer_seal_locked(
            &mut st,
            SealedChunk::Buffer {
                run_id: run_id.to_string(),
                number,
            },
        );
    }

    fn defer_seal_locked(&self, st: &mut SyncState, c: SealedChunk) {
        match &c {
            SealedChunk::Buffer { run_id, number } => {
                st.unsynced_seals
                    .insert(SealKey::BufferChunk(run_id.clone(), *number));
            }
            SealedChunk::ArchiveFile(p) => {
                st.unsynced_seals.insert(SealKey::ArchiveFile(p.clone()));
            }
            SealedChunk::Dir(_) => {}
        }
        st.sealed.push(c);
        self.deferred_seal_count
            .store(st.sealed.len(), Ordering::Relaxed);
        self.ensure_sync_timer_locked(st);
    }

    fn drop_seals(&self, run_ids: &HashSet<&str>) {
        if run_ids.is_empty() {
            return;
        }
        let mut st = self.sync_mu.lock();
        let old = std::mem::take(&mut st.sealed);
        for c in old {
            match c {
                SealedChunk::Buffer { run_id, number } if run_ids.contains(run_id.as_str()) => {
                    st.unsynced_seals
                        .remove(&SealKey::BufferChunk(run_id, number));
                }
                other => st.sealed.push(other),
            }
        }
        self.deferred_seal_count
            .store(st.sealed.len(), Ordering::Relaxed);
    }

    fn timer_flush(&self) {
        let Some(_guard) = self.flush_mu.try_lock() else {
            let mut st = self.sync_mu.lock();
            if !st.stopped && st.deadline.is_none() {
                st.deadline = Some(Instant::now() + self.sync_interval());
                self.sync_cond.notify_one();
            }
            return;
        };
        self.flush_dirty_locked(true);
    }

    /// Fsyncs every dirty writer and every deferred sealed chunk now.
    pub fn sync_all(&self) {
        let _guard = self.flush_mu.lock();
        self.flush_dirty_locked(false);
    }

    fn flush_dirty_locked(&self, wait_archive: bool) {
        // ADR-22: let the archiver commit & delete queued short runs first so we
        // never fsync buffers it already removed.
        self.flush_archive(wait_archive);
        let (batch, sealed) = {
            let mut st = self.sync_mu.lock();
            st.deadline = None;
            let batch: Vec<Arc<Writer>> = st
                .dirty
                .drain()
                .map(|(_, w)| {
                    w.dirty_registered.store(false, Ordering::Release);
                    w
                })
                .collect();
            let sealed = std::mem::take(&mut st.sealed);
            self.deferred_seal_count.store(0, Ordering::Relaxed);
            (batch, sealed)
        };
        if !batch.is_empty() {
            let _ = self.sync_pool.run(SyncWork::Writers { items: batch });
        }
        self.sync_sealed(sealed);
    }

    fn open_sealed_file(&self, item: &SealedFileItem) -> io::Result<File> {
        match item {
            SealedFileItem::BufferChunk { run_id, number } => {
                self.open_chunk_readonly(run_id, *number)
            }
            SealedFileItem::BufferIndex(run_id) => self.open_index_readonly(run_id),
            SealedFileItem::ArchiveFile(path) => File::open(path),
        }
    }

    fn record_seal_sync_fail(&self, first_err: &Mutex<Option<String>>, err: io::Error) {
        self.sync_failures.fetch_add(1, Ordering::Relaxed);
        let mut guard = first_err.lock();
        if guard.is_none() {
            *guard = Some(err.to_string());
        }
    }

    fn sync_sealed(&self, sealed: Vec<SealedChunk>) {
        if sealed.is_empty() {
            return;
        }
        let mut files: Vec<SealedFileItem> = Vec::with_capacity(sealed.len() * 2);
        let mut seen_idx: HashSet<String> = HashSet::new();
        let mut extra_dirs: HashSet<PathBuf> = HashSet::new();

        for c in sealed {
            match c {
                SealedChunk::Buffer { run_id, number } => {
                    if seen_idx.insert(run_id.clone()) {
                        files.push(SealedFileItem::BufferIndex(run_id.clone()));
                    }
                    files.push(SealedFileItem::BufferChunk { run_id, number });
                }
                SealedChunk::ArchiveFile(path) => {
                    files.push(SealedFileItem::ArchiveFile(path));
                }
                SealedChunk::Dir(dir) => {
                    extra_dirs.insert(dir);
                }
            }
        }

        let mut first_err: Option<String> = None;
        let mut root_dirty = false;

        if !files.is_empty() {
            let job = self.sync_pool.run(SyncWork::SealedFiles {
                store: self.arc_self(),
                items: files,
                root_dirty: AtomicBool::new(false),
                extra_dirs: Mutex::new(HashSet::new()),
                first_err: Mutex::new(None),
            });
            if let SyncWork::SealedFiles {
                root_dirty: rd,
                extra_dirs: ed,
                first_err: fe,
                ..
            } = &job.work
            {
                root_dirty = rd.load(Ordering::Relaxed);
                for d in ed.lock().drain() {
                    extra_dirs.insert(d);
                }
                if first_err.is_none() {
                    first_err = fe.lock().take();
                }
            }
        }

        let mut dir_list: Vec<SyncDirTarget> =
            Vec::with_capacity(extra_dirs.len() + usize::from(root_dirty));
        if root_dirty {
            dir_list.push(SyncDirTarget::Root);
        }
        for d in extra_dirs {
            dir_list.push(SyncDirTarget::Dir(d));
        }

        if !dir_list.is_empty() {
            let job = self.sync_pool.run(SyncWork::Dirs {
                store: self.arc_self(),
                items: dir_list,
                first_err: Mutex::new(None),
            });
            if let SyncWork::Dirs { first_err: fe, .. } = &job.work {
                if first_err.is_none() {
                    first_err = fe.lock().take();
                }
            }
        }

        if let Some(err) = first_err {
            crate::log_error!(
                "log fsync of sealed chunks failed; recent output may not be durable",
                "error" => err
            );
        }
    }

    /// Stops the group-sync timer and its helpers. A thread stuck in an fsync
    /// is left behind once `cancel` triggers, so a stalled disk cannot hold up
    /// shutdown.
    fn stop_sync_timer(&self, cancel: Option<&CancellationToken>) {
        {
            let mut st = self.sync_mu.lock();
            st.stopped = true;
            st.deadline = None;
            self.sync_cond.notify_all();
        }
        let timer = self.sync_thread.lock().take();
        join_unless_canceled(timer, cancel);
        join_unless_canceled(self.sync_pool.stop(), cancel);
    }

    // ------------------------------------------------------------------------
    // Background Archiver (ADR-20, ADR-21, ADR-22)
    // ------------------------------------------------------------------------

    /// Starts the background archiver workers (no-op if already running or no DB).
    pub fn start_archiver(&self) {
        if !self.has_db_configured() {
            return;
        }
        let mut st = self.mu.lock();
        if st.archiver.running {
            return;
        }
        let a = &mut st.archiver;
        a.running = true;
        a.queue.clear();
        a.queued.clear();
        a.cancel = CancellationToken::new();
        if self.profile.lazy_idle_archiver() {
            // Spawn the single archiver worker on demand when the first sealed
            // run or overflow arrives, and exit it after idle timeout.
            return;
        }
        let n = self.profile.archive_workers();
        for i in 0..n {
            let store = self.arc_self();
            let handle = thread::Builder::new()
                .name(format!("minicrond-archiver-{i}"))
                .stack_size(self.profile.thread_stack_size())
                .spawn(move || store.archive_loop(None))
                .expect("spawn archiver worker");
            a.workers.push(handle);
        }
    }

    fn ensure_archiver_worker_locked(&self, a: &mut ArchiverState) {
        if !self.profile.lazy_idle_archiver() || !a.running || !a.workers.is_empty() {
            return;
        }
        let prev = a.prev_worker.take();
        let store = self.arc_self();
        match thread::Builder::new()
            .name("minicrond-archiver-0".to_string())
            .stack_size(self.profile.thread_stack_size())
            .spawn(move || store.archive_loop(prev))
        {
            Ok(handle) => a.workers.push(handle),
            Err(err) => {
                crate::log_error!(
                    "spawning lazy log archiver thread failed; buffers will be archived on the next pass",
                    "error" => err
                );
            }
        }
    }

    /// Drains queued archival, runs the final group sync, and stops workers.
    ///
    /// If `cancel` triggers before drain completes, aborts in-flight archive
    /// steps and joins workers before returning so nothing touches `LogDb` after return.
    pub fn stop_archiver(&self, cancel: Option<&CancellationToken>) -> Result<(), LogStoreError> {
        let mut sync_err: Option<LogStoreError> = None;
        if let Err(e) = self.sync_all_bounded(cancel) {
            sync_err = Some(e);
        }

        let (workers, archiver_cancel) = {
            let mut st = self.mu.lock();
            if !st.archiver.running {
                let prev = st.archiver.prev_worker.take();
                drop(st);
                if let Some(h) = prev {
                    let _ = join_workers_with_cancel(vec![h], cancel, || {});
                }
                self.stop_sync_timer(cancel);
                return match sync_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                };
            }
            if !st.archiver.queue.is_empty() && st.archiver.workers.is_empty() {
                self.ensure_archiver_worker_locked(&mut st.archiver);
            }
            st.archiver.running = false;
            st.archiver.sealed.clear();
            st.archiver.sealed_bytes = 0;
            let mut workers = std::mem::take(&mut st.archiver.workers);
            if let Some(prev) = st.archiver.prev_worker.take() {
                workers.push(prev);
            }
            let archiver_cancel = st.archiver.cancel.clone();
            self.archiver_cond.notify_all();
            (workers, archiver_cancel)
        };

        let timed_out = if workers.is_empty() {
            false
        } else {
            join_workers_with_cancel(workers, cancel, || {
                archiver_cancel.cancel();
                self.archiver_cond.notify_all();
                self.released.notify_all();
                self.archive_slots.notify_all();
            })
        };
        archiver_cancel.cancel();
        if timed_out {
            self.stop_sync_timer(cancel);
            return Err(LogStoreError::Canceled);
        }

        // Archiver workers draining above may have placed file chunks in
        // log-archive/ and deferred their directory fsyncs; flush them now.
        let need_final_sync = {
            let st = self.sync_mu.lock();
            !st.sealed.is_empty() || !st.dirty.is_empty()
        };
        if need_final_sync && !is_canceled(cancel) {
            if let Err(e) = self.sync_all_bounded(cancel) {
                sync_err = Some(e);
            }
        }
        self.stop_sync_timer(cancel);
        match sync_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn sync_all_bounded(&self, cancel: Option<&CancellationToken>) -> Result<(), LogStoreError> {
        let Some(tok) = cancel else {
            self.sync_all();
            return Ok(());
        };
        if tok.is_cancelled() {
            return Err(LogStoreError::Canceled);
        }
        let store = self.arc_self();
        let done = Arc::new((Mutex::new(false), Condvar::new()));
        let done_bg = Arc::clone(&done);
        let _ = thread::Builder::new()
            .name("minicrond-sync-shutdown".to_string())
            .spawn(move || {
                store.sync_all();
                let (m, cv) = &*done_bg;
                *m.lock() = true;
                cv.notify_all();
            });
        let (m, cv) = &*done;
        let mut finished = m.lock();
        while !*finished {
            if tok.is_cancelled() {
                return Err(LogStoreError::Canceled);
            }
            cv.wait_for(&mut finished, Duration::from_millis(20));
        }
        Ok(())
    }

    fn archive_linger(&self) -> Duration {
        if self.frame_sync.load(Ordering::Relaxed) {
            return Duration::ZERO;
        }
        self.sync_interval().saturating_mul(2)
    }

    fn flush_archive(&self, wait: bool) {
        {
            let mut st = self.mu.lock();
            let a = &mut st.archiver;
            if !a.running || (a.queue.is_empty() && a.busy == 0) {
                return;
            }
            self.ensure_archiver_worker_locked(a);
            a.flush = true;
            self.archiver_cond.notify_all();
        }
        if !wait {
            return;
        }
        let deadline = Instant::now() + ARCHIVE_FLUSH_WAIT;
        let mut st = self.mu.lock();
        while st.archiver.running && (!st.archiver.queue.is_empty() || st.archiver.busy > 0) {
            if self.archiver_idle_cond.wait_until(&mut st, deadline).timed_out() {
                break;
            }
        }
    }

    fn enqueue_sealed_locked(
        &self,
        a: &mut ArchiverState,
        run_id: &str,
        r: Option<SealedRun>,
    ) {
        let queued = self.enqueue_locked(a, run_id);
        if queued {
            if let Some(run) = r {
                let img_len = run.image.len() as i64;
                if !a.sealed.contains_key(run_id)
                    && a.sealed_bytes + img_len <= self.profile.max_sealed_images()
                {
                    a.sealed_bytes += img_len;
                    a.sealed.insert(run_id.to_string(), run);
                }
            }
        }
    }

    fn enqueue_locked(&self, a: &mut ArchiverState, run_id: &str) -> bool {
        let prev_len = a.queue.len();
        let mut queued = true;
        let mut overflow_triggered = false;
        if !a.queued.contains(run_id) {
            if a.queue.len() >= self.max_archive_queue() {
                a.overflow = true;
                a.overflow_total += 1;
                overflow_triggered = true;
                queued = false;
            } else {
                if prev_len == 0 {
                    a.oldest = Instant::now();
                }
                a.queued.insert(run_id.to_string());
                a.queue.push_back(run_id.to_string());
            }
        }
        self.ensure_archiver_worker_locked(a);
        // Only wake an archiver worker when transitioning empty -> non-empty,
        // reaching a full multi-run batch, flushing on group sync, handling
        // overflow, or operating in frame_sync mode (0 linger).
        if prev_len == 0
            || a.queue.len() >= ARCHIVE_RUN_BATCH
            || a.flush
            || overflow_triggered
            || self.frame_sync.load(Ordering::Relaxed)
        {
            self.archiver_cond.notify_one();
        }
        queued
    }

    fn archive_loop(&self, prev_worker: Option<JoinHandle<()>>) {
        if let Some(prev) = prev_worker {
            let _ = prev.join();
        }
        loop {
            let (batch, sweep, cancel) = {
                let mut st = self.mu.lock();
                loop {
                    let cancel = st.archiver.cancel.clone();
                    let canceled = cancel.is_cancelled();
                    let qlen = st.archiver.queue.len();
                    if qlen > 0 && !canceled {
                        let linger =
                            if st.archiver.running && !st.archiver.flush && qlen < ARCHIVE_RUN_BATCH
                            {
                                self.archive_linger()
                                    .saturating_sub(st.archiver.oldest.elapsed())
                            } else {
                                Duration::ZERO
                            };
                        if !linger.is_zero() {
                            self.archiver_cond.wait_for(&mut st, linger);
                            continue;
                        }
                        let n = qlen.min(ARCHIVE_RUN_BATCH);
                        let mut batch = Vec::with_capacity(n);
                        for _ in 0..n {
                            if let Some(id) = st.archiver.queue.pop_front() {
                                st.archiver.queued.remove(&id);
                                batch.push(id);
                            }
                        }
                        st.archiver.oldest = Instant::now();
                        st.archiver.busy += 1;
                        break (batch, false, cancel);
                    }
                    if st.archiver.overflow && !st.archiver.sweeping && !canceled && st.archiver.running
                    {
                        st.archiver.overflow = false;
                        st.archiver.sweeping = true;
                        break (Vec::new(), true, cancel);
                    }
                    if !st.archiver.running {
                        // Stopping: queue is empty or shutdown deadline passed.
                        return;
                    }
                    if self.profile.lazy_idle_archiver() {
                        let idle_wait = self.archiver_idle_exit();
                        let res = self.archiver_cond.wait_for(&mut st, idle_wait);
                        if res.timed_out()
                            && st.archiver.running
                            && st.archiver.queue.is_empty()
                            && !st.archiver.overflow
                            && !st.archiver.sweeping
                            && st.archiver.busy == 0
                        {
                            if let Some(h) = st.archiver.workers.pop() {
                                st.archiver.prev_worker = Some(h);
                            }
                            drop(st);
                            self.archive_enc_pool.lock().clear();
                            if let Some(db) = self.get_db_attached() {
                                db.shrink_idle();
                            }
                            self.profile.maybe_trim_allocator();
                            return;
                        }
                        continue;
                    }
                    // Completely idle: sleep on Condvar — zero polling, zero wakeups.
                    self.archiver_cond.wait(&mut st);
                }
            };

            if sweep {
                let res = fault::call(|| self.archive_orphans(Some(&cancel)));
                {
                    let mut st = self.mu.lock();
                    st.archiver.sweeping = false;
                }
                match res {
                    Err(panic_err) => {
                        crate::log_error!(
                            "log archive sweep after queue overflow panicked; the periodic sweep will retry",
                            "error" => panic_err
                        );
                    }
                    Ok(Err(err)) if !cancel.is_cancelled() => {
                        crate::log_error!(
                            "log archive sweep after queue overflow failed; the periodic sweep will retry",
                            "error" => err
                        );
                    }
                    _ => {}
                }
                continue;
            }

            if !batch.is_empty() {
                let batch_len = batch.len();
                let res = fault::call(|| -> Result<(), LogStoreError> {
                    self.archive_sealed_batch(&cancel, &batch);
                    Ok(())
                });
                if let Err(panic_err) = res {
                    crate::log_error!(
                        "log archival failed; the orphan sweep will retry",
                        "runs" => batch_len,
                        "error" => panic_err
                    );
                }
                let mut st = self.mu.lock();
                st.archiver.busy = st.archiver.busy.saturating_sub(1);
                if st.archiver.queue.is_empty() && st.archiver.busy == 0 {
                    st.archiver.flush = false;
                    self.archiver_idle_cond.notify_all();
                }
            }
        }
    }

    fn archive_sealed_batch(&self, cancel: &CancellationToken, ids: &[String]) {
        let (owned, single_has_sealed) = {
            let mut st = self.mu.lock();
            let mut owned = Vec::with_capacity(ids.len());
            for id in ids {
                if st.owners.contains(id) {
                    st.deferred.insert(id.clone());
                    continue;
                }
                st.owners.insert(id.clone());
                owned.push(id.clone());
            }
            let single_has_sealed =
                owned.len() == 1 && st.archiver.sealed.contains_key(&owned[0]);
            (owned, single_has_sealed)
        };
        let rest = if owned.len() > 1 || single_has_sealed {
            self.archive_short_runs(cancel, &owned)
        } else {
            owned.clone()
        };
        for id in &rest {
            let res = self.archive_owned(Some(cancel), id, &[]);
            self.record_orphan_result(id, res.as_ref().err());
            if let Err(err) = res {
                crate::log_error!(
                    "log archival failed; the orphan sweep will retry",
                    "run" => id,
                    "error" => err
                );
            }
        }
        self.release_many(&owned);
    }

    fn archive_short_runs(&self, cancel: &CancellationToken, ids: &[String]) -> Vec<String> {
        let Some(db) = self.ensure_db() else {
            return ids.to_vec();
        };
        let Ok(_slot) = self.archive_slots.acquire(Some(cancel)) else {
            return ids.to_vec();
        };

        let mut rest: Vec<String> = Vec::new();
        // Keep locks and `RunBatch`es in parallel vecs so `db.put_runs_at(&runs, ...)`
        // borrows `&runs` directly without deep-cloning 32 `RunBatch` blobs.
        let mut locks: Vec<RunLockGuard<'_>> = Vec::with_capacity(ids.len());
        let mut runs: Vec<RunBatch> = Vec::with_capacity(ids.len());
        let mut results: Vec<(String, Option<LogStoreError>)> = Vec::new();

        {
            let mut bytes = 0i64;
            let mut chunks = 0usize;
            for id in ids {
                let lock = self.lock_run(id, true);
                let (is_active, sealed) = {
                    let mut st = self.mu.lock();
                    let is_active = st.writers.contains_key(id);
                    let sealed = st.archiver.sealed.remove(id).map(|r| {
                        st.archiver.sealed_bytes -= r.image.len() as i64;
                        r
                    });
                    (is_active, sealed)
                };
                if is_active {
                    drop(lock);
                    continue;
                }
                let loaded = sealed
                    .and_then(|s| self.sealed_short_run(id, s))
                    .or_else(|| self.load_short_run(&self.base(id)));
                let Some((mut r, size)) = loaded else {
                    drop(lock);
                    rest.push(id.clone());
                    continue;
                };
                if !runs.is_empty()
                    && (bytes + size > ARCHIVE_BATCH_BYTES
                        || chunks + r.chunks.len() > ARCHIVE_BATCH_CHUNKS)
                {
                    drop(lock);
                    rest.push(id.clone());
                    continue;
                }
                r.run_id = id.clone();
                bytes += size;
                chunks += r.chunks.len();
                locks.push(lock);
                runs.push(r);
            }

            if !runs.is_empty() {
                match db.put_runs_at(Utc::now(), &runs, Some(cancel)) {
                    Err(err) => {
                        let msg = err.to_string();
                        if !cancel.is_cancelled() {
                            crate::log_error!(
                                "log archival failed; the orphan sweep will retry",
                                "runs" => runs.len(),
                                "error" => msg
                            );
                        }
                        for r in &runs {
                            results.push((
                                r.run_id.clone(),
                                Some(LogStoreError::ArchiveDb(msg.clone())),
                            ));
                        }
                    }
                    Ok(()) => {
                        let mut removed: HashSet<&str> = HashSet::with_capacity(runs.len());
                        for r in &runs {
                            match self.remove_short_buffer(&r.run_id, r) {
                                Ok(()) => {
                                    removed.insert(r.run_id.as_str());
                                    results.push((r.run_id.clone(), None));
                                }
                                Err(err) => {
                                    crate::log_error!(
                                        "removing an archived log buffer failed; the orphan sweep will retry",
                                        "run" => r.run_id,
                                        "error" => err
                                    );
                                    results.push((r.run_id.clone(), Some(LogStoreError::Io(err))));
                                }
                            }
                        }
                        self.drop_seals(&removed);
                    }
                }
            }
            // Release all run locks in one batched `Store::mu` acquisition before
            // orphan-failure handling (which may quarantine and acquire a run lock).
            self.drop_run_locks(locks);
        }

        // Batch orphan-failure updates under a single `Store::mu` lock.
        let mut to_quarantine: Vec<(String, String)> = Vec::new();
        if !results.is_empty() {
            let mut st = self.mu.lock();
            for (id, err) in &results {
                match err {
                    Some(e) if e.is_canceled() => {}
                    None => {
                        if !st.orphan_failures.is_empty() {
                            st.orphan_failures.remove(id);
                        }
                    }
                    Some(e) if e.is_archive_db() || e.is_chunk_quarantined() => {
                        if !st.orphan_failures.is_empty() {
                            st.orphan_failures.remove(id);
                        }
                    }
                    Some(e) => {
                        let count = st.orphan_failures.entry(id.clone()).or_insert(0);
                        *count += 1;
                        if *count >= ORPHAN_QUARANTINE_AFTER {
                            st.orphan_failures.remove(id);
                            to_quarantine.push((id.clone(), e.to_string()));
                        }
                    }
                }
            }
        }
        for (id, cause_str) in to_quarantine {
            self.quarantine_run(&id, &cause_str);
        }
        rest
    }

    fn sealed_short_run(&self, run_id: &str, sealed: SealedRun) -> Option<(RunBatch, i64)> {
        let m = sealed.meta;
        if !self.chunk_exists(run_id, m.number).unwrap_or(false) {
            return None;
        }
        let blob = self.archive_blob(&m, sealed.image);
        let size = blob.len() as i64;
        self.archived_from_image.fetch_add(1, Ordering::Relaxed);
        Some((
            RunBatch {
                run_id: String::new(),
                job: sealed.job,
                kind: sealed.kind,
                chunks: vec![DbChunk {
                    number: m.number,
                    first: m.first,
                    last: m.last,
                    raw_bytes: m.raw,
                    blob,
                    file_bytes: 0,
                }],
            },
            size,
        ))
    }

    fn load_short_run(&self, base: &Path) -> Option<(RunBatch, i64)> {
        let (idx, sealed) = read_orphan_index(base).ok()?;
        if sealed.is_empty() {
            return None;
        }
        let files = buffer_chunks_from(base, Some(&idx), &[]).ok()?;
        if files.len() != sealed.len() {
            return None;
        }
        let file_min = self.file_chunk_min();
        let mut chunks = Vec::with_capacity(files.len());
        let mut size = 0i64;
        for f in &files {
            let m = sealed.get(&f.number)?;
            if m.bytes >= file_min {
                return None;
            }
            let blob = fs::read(&f.path).ok()?;
            if (blob.len() as i64) >= file_min {
                return None;
            }
            let blob = self.archive_blob(m, blob);
            size += blob.len() as i64;
            chunks.push(DbChunk {
                number: f.number,
                first: m.first,
                last: m.last,
                raw_bytes: m.raw,
                blob,
                file_bytes: 0,
            });
        }
        Some((
            RunBatch {
                run_id: String::new(),
                job: idx.job,
                kind: idx.kind,
                chunks,
            },
            size,
        ))
    }

    /// Compresses a plain chunk once at archive time using the shared bulk
    /// compressor pool (`-1` fast level + reusable scratch buffer capped at
    /// `ZSTD_OUT_MAX`), storing compressed bytes only when smaller than the
    /// plain frame.
    fn archive_blob(&self, m: &ChunkMeta, blob: Vec<u8>) -> Vec<u8> {
        if !m.plain {
            return blob;
        }
        let Ok(records) = plain_records(&blob) else {
            return blob;
        };
        if records.is_empty() {
            return blob;
        }
        let mut entry = match self.archive_enc_pool.lock().pop() {
            Some(e) => e,
            None => match Compressor::new(ZSTD_FAST_LEVEL) {
                Ok(mut comp) => {
                    let _ = comp.set_parameter(CParameter::WindowLog(ENCODER_WINDOW_LOG));
                    ArchiveCompressor {
                        comp,
                        scratch: Vec::new(),
                    }
                }
                Err(_) => return blob,
            },
        };
        let bound = zstd_safe::compress_bound(records.len());
        entry.scratch.clear();
        if entry.scratch.capacity() < bound {
            entry.scratch.reserve(bound);
        }
        let out = match entry.comp.compress_to_buffer(&records, &mut entry.scratch) {
            Ok(n) if n < blob.len() => entry.scratch[..n].to_vec(),
            _ => blob,
        };
        entry.scratch.clear();
        if entry.scratch.capacity() > ZSTD_OUT_MAX {
            entry.scratch = Vec::new();
        }
        {
            let mut pool = self.archive_enc_pool.lock();
            if pool.len() < self.profile.archive_workers() {
                pool.push(entry);
            }
        }
        out
    }

    // ------------------------------------------------------------------------
    // File Chunks (ADR-20) & Archive Worker Transfers (archive.go)
    // ------------------------------------------------------------------------

    fn classify_moves(&self, run_id: &str, moves: &mut [MovedChunk]) -> io::Result<()> {
        {
            let st = self.sync_mu.lock();
            for m in moves.iter_mut() {
                if st
                    .unsynced_seals
                    .contains(&SealKey::BufferChunk(run_id.to_string(), m.number))
                {
                    m.queued = true;
                }
            }
        }
        for m in moves.iter_mut() {
            if m.queued {
                continue;
            }
            let info = fs::metadata(&m.src)?;
            m.foreign = info
                .modified()
                .map(|mt| mt < self.started)
                .unwrap_or(true);
        }
        Ok(())
    }

    fn sync_moves(&self, run_id: &str, moves: &mut [MovedChunk]) -> io::Result<()> {
        if moves.is_empty() {
            return Ok(());
        }
        self.classify_moves(run_id, moves)?;
        let foreign_paths: Vec<PathBuf> = moves
            .iter()
            .filter(|m| m.foreign)
            .map(|m| m.src.clone())
            .collect();
        if foreign_paths.is_empty() {
            return Ok(());
        }
        let job = self.sync_pool.run(SyncWork::ForeignMoves {
            store: self.arc_self(),
            items: foreign_paths,
            first_err: Mutex::new(None),
        });
        if let SyncWork::ForeignMoves { first_err, .. } = &job.work {
            if let Some(e) = first_err.lock().take() {
                return Err(e);
            }
        }
        Ok(())
    }

    fn rename_move(&self, db: &LogDb, run_id: &str, m: &MovedChunk) -> io::Result<()> {
        let dest = db.chunk_path(run_id, m.number);
        if !m.queued {
            return fs::rename(&m.src, &dest);
        }
        let mut st = self.sync_mu.lock();
        fs::rename(&m.src, &dest)?;
        st.unsynced_seals
            .remove(&SealKey::BufferChunk(run_id.to_string(), m.number));
        self.defer_seal_locked(&mut st, SealedChunk::ArchiveFile(dest));
        Ok(())
    }

    fn place_files(
        &self,
        db: &LogDb,
        cancel: Option<&CancellationToken>,
        run_id: &str,
        job: &str,
        kind: &str,
        at: DateTime<Utc>,
        chunks: &[DbChunk],
        moves: &[MovedChunk],
    ) -> Result<(), LogStoreError> {
        if moves.is_empty() {
            return Ok(());
        }
        let dir = db.run_files_dir(run_id);
        let mut foreign = false;
        let move_res = create_dir_0700(&dir).and_then(|()| {
            for m in moves {
                self.rename_move(db, run_id, m)?;
                foreign = foreign || m.foreign;
            }
            if !foreign {
                let mut st = self.sync_mu.lock();
                self.defer_seal_locked(&mut st, SealedChunk::Dir(dir.clone()));
                Ok(())
            } else {
                sync_dir(&dir)
            }
        });
        let err = match move_res {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        crate::log_warn!(
            "moving log chunks into the archive directory failed; storing them in the database instead",
            "run" => run_id,
            "error" => err
        );
        let src_map: HashMap<i32, &Path> = moves.iter().map(|m| (m.number, m.src.as_path())).collect();
        let mut blobs: Vec<DbChunk> = Vec::new();
        for c in chunks {
            let Some(path) = src_map.get(&c.number) else {
                continue;
            };
            match fs::read(path) {
                Ok(blob) => {
                    blobs.push(DbChunk {
                        number: c.number,
                        first: c.first,
                        last: c.last,
                        raw_bytes: c.raw_bytes,
                        blob,
                        file_bytes: 0,
                    });
                }
                Err(read_err) if read_err.kind() == ErrorKind::NotFound => continue,
                Err(read_err) => {
                    return Err(LogStoreError::Other(format!("{err}; {read_err}")));
                }
            }
        }
        if let Err(put_err) = db.put_chunks_at(run_id, job, kind, at, &blobs, cancel) {
            if put_err.is_canceled() {
                return Err(LogStoreError::Canceled);
            }
            return Err(LogStoreError::ArchiveDb(format!("{err}: {put_err}")));
        }
        Ok(())
    }

    fn archive_writer(
        &self,
        cancel: Option<&CancellationToken>,
        w: &Writer,
        through: i32,
    ) -> Result<(), LogStoreError> {
        loop {
            let slot = self.archive_slots.acquire(cancel)?;
            let lock = self.lock_run(&w.run_id, true);
            let more = {
                let mut inner = w.mu.lock();
                self.archive_batch_locked(cancel, w, &mut inner, through)?
            };
            drop(lock);
            drop(slot);
            if !more {
                return Ok(());
            }
        }
    }

    fn archive_batch_locked(
        &self,
        cancel: Option<&CancellationToken>,
        w: &Writer,
        inner: &mut WriterInner,
        through: i32,
    ) -> Result<bool, LogStoreError> {
        if is_canceled(cancel) {
            return Err(LogStoreError::Canceled);
        }
        let Some(db) = self.ensure_db() else {
            return Ok(false);
        };
        let file_min = self.file_chunk_min();
        let mut pending: Vec<DbChunk> = Vec::new();
        let mut moves: Vec<MovedChunk> = Vec::new();
        let mut size = 0i64;
        for m in &inner.idx.chunks {
            if m.number > through || pending.len() >= ARCHIVE_BATCH_CHUNKS {
                break;
            }
            let path = chunk_path(&w.base, m.number);
            if !m.plain && m.bytes >= file_min {
                pending.push(DbChunk {
                    number: m.number,
                    first: m.first,
                    last: m.last,
                    raw_bytes: m.raw,
                    blob: Vec::new(),
                    file_bytes: m.bytes,
                });
                moves.push(MovedChunk {
                    number: m.number,
                    src: path,
                    queued: false,
                    foreign: false,
                });
                continue;
            }
            if !pending.is_empty() && size + m.bytes > ARCHIVE_BATCH_BYTES {
                break;
            }
            let blob = fs::read(&path)?;
            let blob = self.archive_blob(m, blob);
            size += blob.len() as i64;
            pending.push(DbChunk {
                number: m.number,
                first: m.first,
                last: m.last,
                raw_bytes: m.raw,
                blob,
                file_bytes: 0,
            });
        }
        if pending.is_empty() {
            return Ok(false);
        }
        self.sync_moves(&w.run_id, &mut moves)?;
        let at = Utc::now();
        db.put_chunks_at(&w.run_id, &w.job, &w.kind, at, &pending, cancel)?;
        self.place_files(&db, cancel, &w.run_id, &w.job, &w.kind, at, &pending, &moves)?;
        let mut removed = 0usize;
        let mut remove_err: Option<io::Error> = None;
        for c in &pending {
            if let Err(err) = self.unlink_chunk_if_exists(&w.run_id, c.number) {
                remove_err = Some(err);
                break;
            }
            inner.buffered -= c.raw_bytes;
            removed += 1;
        }
        inner.idx.chunks.drain(0..removed);
        let idx_err = w.write_index_sync_locked(inner, true).err();
        let more = inner
            .idx
            .chunks
            .first()
            .is_some_and(|c| c.number <= through);
        match (remove_err, idx_err) {
            (None, None) => Ok(more),
            (Some(e), None) | (None, Some(e)) => Err(LogStoreError::Io(e)),
            (Some(e1), Some(e2)) => Err(LogStoreError::Other(format!("{e1}; {e2}"))),
        }
    }

    fn archive_owned(
        &self,
        cancel: Option<&CancellationToken>,
        run_id: &str,
        extra: &[ChunkFile],
    ) -> Result<(), LogStoreError> {
        let _slot = self.archive_slots.acquire(cancel)?;
        let _lock = self.lock_run(run_id, true);
        if self.active(run_id).is_some() {
            return Ok(());
        }
        self.archive_orphan(cancel, run_id, &self.base(run_id), extra)
    }

    fn archive_orphan(
        &self,
        cancel: Option<&CancellationToken>,
        run_id: &str,
        base: &Path,
        extra: &[ChunkFile],
    ) -> Result<(), LogStoreError> {
        let Some(db) = self.ensure_db() else {
            return Ok(());
        };
        let (idx, sealed) = read_orphan_index(base)?;
        let files = buffer_chunks_from(base, Some(&idx), extra)?;
        let file_min = self.file_chunk_min();

        let mut empty: Vec<PathBuf> = Vec::new();
        let stub = sealed.is_empty() && idx.open == 0;
        let mut chunks: Vec<DbChunk> = Vec::new();
        let mut paths: Vec<PathBuf> = Vec::new();
        let mut moves: Vec<MovedChunk> = Vec::new();
        let mut size = 0i64;

        let flush = |chunks: &mut Vec<DbChunk>,
                     paths: &mut Vec<PathBuf>,
                     moves: &mut Vec<MovedChunk>,
                     size: &mut i64,
                     resume_at: i32|
         -> Result<(), LogStoreError> {
            if chunks.is_empty() {
                return Ok(());
            }
            if is_canceled(cancel) {
                return Err(LogStoreError::Canceled);
            }
            self.sync_moves(run_id, moves)?;
            let at = Utc::now();
            if let Err(err) = db.put_chunks_at(run_id, &idx.job, &idx.kind, at, chunks, cancel) {
                if err.is_canceled() {
                    return Err(LogStoreError::Canceled);
                }
                return Err(LogStoreError::ArchiveDb(err.to_string()));
            }
            self.place_files(&db, cancel, run_id, &idx.job, &idx.kind, at, chunks, moves)?;
            for path in paths.iter() {
                remove_file_if_exists(path)?;
            }
            if stub && resume_at > 0 {
                write_stub_index(base, &idx, resume_at)?;
            }
            chunks.clear();
            paths.clear();
            moves.clear();
            *size = 0;
            Ok(())
        };

        let mut corrupt: Vec<String> = Vec::new();
        let mut quarantined: Vec<String> = Vec::new();

        for file in &files {
            if is_canceled(cancel) {
                return Err(LogStoreError::Canceled);
            }
            let resume_at = file.number;
            let info = fs::metadata(&file.path)?;
            let file_len = info.len() as i64;
            if let Some(m) = sealed.get(&file.number) {
                if !m.plain && file_len >= file_min {
                    if chunks.len() >= ARCHIVE_BATCH_CHUNKS {
                        flush(&mut chunks, &mut paths, &mut moves, &mut size, resume_at)?;
                    }
                    chunks.push(DbChunk {
                        number: file.number,
                        first: m.first,
                        last: m.last,
                        raw_bytes: m.raw,
                        blob: Vec::new(),
                        file_bytes: file_len,
                    });
                    paths.push(file.path.clone());
                    moves.push(MovedChunk {
                        number: file.number,
                        src: file.path.clone(),
                        queued: false,
                        foreign: false,
                    });
                    continue;
                }
            }
            if chunks.len() >= ARCHIVE_BATCH_CHUNKS
                || (!chunks.is_empty() && size + file_len > ARCHIVE_BATCH_BYTES)
            {
                flush(&mut chunks, &mut paths, &mut moves, &mut size, resume_at)?;
            }
            let blob = fs::read(&file.path)?;
            let c = if let Some(m) = sealed.get(&file.number) {
                DbChunk {
                    number: file.number,
                    first: m.first,
                    last: m.last,
                    raw_bytes: m.raw,
                    blob: self.archive_blob(m, blob),
                    file_bytes: 0,
                }
            } else {
                let (frames, salvage_err) = salvage_frames(&blob);
                if frames.is_empty() {
                    if let Some(serr) = salvage_err {
                        let cause = format!(
                            "log chunk {:06} has no decodable frames: {serr}",
                            file.number
                        );
                        if let Err(qerr) = self.preserve_corrupt(&file.path, &blob) {
                            corrupt.push(format!(
                                "{cause}; it could not be quarantined and was kept: {qerr}"
                            ));
                            continue;
                        }
                        if let Err(rerr) = fs::remove_file(&file.path) {
                            corrupt.push(format!(
                                "{cause}; its quarantine copy was made but the original could not be removed: {rerr}"
                            ));
                            continue;
                        }
                        crate::log_error!(
                            "undecodable log chunk moved to the quarantine",
                            "run" => run_id,
                            "chunk" => file.number,
                            "error" => serr
                        );
                        quarantined.push(format!(
                            "{cause}; the original was moved to the quarantine"
                        ));
                    } else {
                        empty.push(file.path.clone());
                    }
                    continue;
                }
                if let Some(serr) = salvage_err {
                    if serr.kind() == ErrorKind::UnexpectedEof {
                        crate::log_warn!(
                            "salvaged a torn log chunk up to its last intact frame",
                            "run" => run_id,
                            "chunk" => file.number,
                            "frames" => frames.len()
                        );
                    } else {
                        if let Err(qerr) = self.preserve_corrupt(&file.path, &blob) {
                            corrupt.push(format!(
                                "log chunk {:06} is partly corrupt and could not be preserved: {serr}; {qerr}",
                                file.number
                            ));
                            continue;
                        }
                        crate::log_error!(
                            "log chunk is partly corrupt; the readable prefix was archived and the original preserved in the quarantine",
                            "run" => run_id,
                            "chunk" => file.number,
                            "frames" => frames.len(),
                            "error" => serr
                        );
                    }
                }
                let raw: i64 = frames.iter().map(|f| (24 + f.payload.len()) as i64).sum();
                let reenc = encode_frames(&frames)?;
                DbChunk {
                    number: file.number,
                    first: frames[0].sequence,
                    last: frames[frames.len() - 1].sequence,
                    raw_bytes: raw,
                    blob: reenc,
                    file_bytes: 0,
                }
            };
            if !chunks.is_empty() && size + (c.blob.len() as i64) > ARCHIVE_BATCH_BYTES {
                flush(&mut chunks, &mut paths, &mut moves, &mut size, resume_at)?;
            }
            size += c.blob.len() as i64;
            chunks.push(c);
            paths.push(file.path.clone());
        }

        flush(&mut chunks, &mut paths, &mut moves, &mut size, 0)?;

        if !corrupt.is_empty() {
            corrupt.extend(quarantined);
            return Err(LogStoreError::Other(format!(
                "orphan log buffer kept: {}",
                corrupt.join("; ")
            )));
        }
        for path in &empty {
            remove_file_if_exists(path)?;
        }
        remove_file_if_exists(&index_tmp_path(base))?;
        remove_file_if_exists(&index_path(base))?;
        if !quarantined.is_empty() {
            return Err(LogStoreError::ChunkQuarantined(quarantined.join("; ")));
        }
        Ok(())
    }

    fn preserve_corrupt(&self, path: &Path, blob: &[u8]) -> io::Result<()> {
        let dir = self.root.join(QUARANTINE_DIR);
        create_dir_0700(&dir)?;
        let file_name = path
            .file_name()
            .map(|n| format!("{}.corrupt", n.to_string_lossy()))
            .unwrap_or_else(|| "unknown.corrupt".to_string());
        let mut f = open_0600_create_trunc(&dir.join(file_name))?;
        f.write_all(blob)?;
        f.sync_all()
    }

    /// Periodic checkpoint for all open writers (workers): seals & archives
    /// completed chunks and releases encoders back to plain mode.
    pub fn flush_active(&self, cancel: Option<&CancellationToken>) -> Result<(), LogStoreError> {
        if !self.has_db_configured() {
            return Ok(());
        }
        let ids: Vec<String> = self.mu.lock().writers.keys().cloned().collect();
        for id in ids {
            if is_canceled(cancel) {
                return Err(LogStoreError::Canceled);
            }
            let Some(w) = self.active(&id) else {
                continue;
            };
            if let Err(err) = w.flush(cancel) {
                if is_canceled(cancel) || err.is_canceled() {
                    return Err(LogStoreError::Canceled);
                }
                crate::log_error!("log archive flush failed", "run" => id, "error" => err);
            }
        }
        Ok(())
    }

    /// Sweeps inactive buffers into the archive, salvaging crash-orphaned chunks
    /// and quarantining corrupt chunks/buffers.
    pub fn archive_orphans(&self, cancel: Option<&CancellationToken>) -> Result<(), LogStoreError> {
        if !self.has_db_configured() {
            return Ok(());
        }
        let runs = self.list_buffers(false)?;
        if runs.is_empty() {
            return Ok(());
        }
        let mut errs: Vec<String> = Vec::new();
        for r in runs {
            if is_canceled(cancel) {
                errs.push(LogStoreError::Canceled.to_string());
                return Err(LogStoreError::Canceled);
            }
            if self.active(&r.id).is_some() || !self.claim(&r.id) {
                continue;
            }
            let res = self.archive_owned(cancel, &r.id, &r.chunks);
            self.record_orphan_result(&r.id, res.as_ref().err());
            self.release(&r.id);
            if let Err(err) = res {
                if err.is_canceled() {
                    return Err(LogStoreError::Canceled);
                }
                errs.push(format!("run {}: {err}", r.id));
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(LogStoreError::Other(errs.join("; ")))
        }
    }

    fn record_orphan_result(&self, run_id: &str, cause: Option<&LogStoreError>) {
        let should_quarantine = {
            let mut st = self.mu.lock();
            match cause {
                Some(e) if e.is_canceled() => return,
                None => {
                    if !st.orphan_failures.is_empty() {
                        st.orphan_failures.remove(run_id);
                    }
                    return;
                }
                Some(e) if e.is_archive_db() || e.is_chunk_quarantined() => {
                    if !st.orphan_failures.is_empty() {
                        st.orphan_failures.remove(run_id);
                    }
                    return;
                }
                Some(_) => {
                    let count = st.orphan_failures.entry(run_id.to_string()).or_insert(0);
                    *count += 1;
                    if *count >= ORPHAN_QUARANTINE_AFTER {
                        st.orphan_failures.remove(run_id);
                        true
                    } else {
                        false
                    }
                }
            }
        };
        if !should_quarantine {
            return;
        }
        let cause_str = cause.map(|e| e.to_string()).unwrap_or_default();
        self.quarantine_run(run_id, &cause_str);
    }

    fn quarantine_run(&self, run_id: &str, cause_str: &str) {
        let _lock = self.lock_run(run_id, true);
        let target = self.root.join(QUARANTINE_DIR).join(run_id);
        if let Err(err) = self.quarantine_buffer(run_id, &target) {
            crate::log_error!(
                "quarantining unarchivable log buffer failed",
                "run" => run_id,
                "error" => err
            );
            return;
        }
        crate::log_error!(
            "log buffer could not be archived and was quarantined for repair",
            "run" => run_id,
            "path" => target.display(),
            "attempts" => ORPHAN_QUARANTINE_AFTER,
            "error" => cause_str
        );
    }

    /// Removes archived external chunk files under `log-archive/` that no row
    /// references (left by a deletion that crashed after commit, ADR-20).
    pub fn sweep_archive_files(
        &self,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogStoreError> {
        let db = if let Some(db) = self.get_db_attached() {
            db
        } else if let Some(data_dir) = self.lazy_db_dir() {
            let files_dir = data_dir.join(logdb::FILES_DIR_NAME);
            let has_entries = fs::read_dir(&files_dir)
                .ok()
                .and_then(|mut it| it.next())
                .is_some();
            if !has_entries {
                return Ok(());
            }
            let Some(db) = self.ensure_db_if_exists() else {
                return Ok(());
            };
            db
        } else {
            return Ok(());
        };
        let runs = match fs::read_dir(db.files_dir()) {
            Ok(it) => it,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(LogStoreError::Io(e)),
        };
        let mut errs: Vec<String> = Vec::new();
        let mut removed = 0usize;
        for entry in runs {
            if is_canceled(cancel) {
                return Err(LogStoreError::Canceled);
            }
            let entry = match entry {
                Ok(e) => e,
                Err(e) => {
                    errs.push(e.to_string());
                    continue;
                }
            };
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if !ft.is_dir() {
                continue;
            }
            let run_id = entry.file_name().to_string_lossy().into_owned();
            if self.active(&run_id).is_some() || !self.claim(&run_id) {
                continue;
            }
            let res = self.sweep_run_files(&db, &run_id);
            self.release(&run_id);
            match res {
                Ok(n) => removed += n,
                Err(err) => errs.push(format!("run {run_id}: {err}")),
            }
        }
        if removed > 0 {
            crate::log_warn!(
                "removed archived log files left by an interrupted deletion",
                "files" => removed
            );
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(LogStoreError::Other(errs.join("; ")))
        }
    }

    fn sweep_run_files(&self, db: &LogDb, run_id: &str) -> Result<usize, LogStoreError> {
        let _lock = self.lock_run(run_id, true);
        let keep = db.file_chunks(run_id)?;
        let dir = db.run_files_dir(run_id);
        let files = list_archive_chunk_files(&dir)?;
        let mut removed = 0usize;
        for f in &files {
            if keep.contains(&f.number) {
                continue;
            }
            remove_file_if_exists(&f.path)?;
            removed += 1;
        }
        let _ = fs::remove_dir(&dir);
        Ok(removed)
    }

    // ------------------------------------------------------------------------
    // Quarantine Purge (quarantine.go)
    // ------------------------------------------------------------------------

    /// Applies `policy` once to `logs/.quarantine/`, deleting oldest entries first.
    pub fn purge_quarantine(
        &self,
        policy: QuarantinePolicy,
        now: SystemTime,
        cancel: Option<&CancellationToken>,
    ) -> Result<QuarantineResult, String> {
        let mut res = QuarantineResult::default();
        if !policy.enabled() {
            return Ok(res);
        }
        let list = list_quarantine(&self.root.join(QUARANTINE_DIR));
        let mut total: i64 = list.iter().map(|q| q.size).sum();
        let mut errs: Vec<String> = Vec::new();
        let mut logged = 0usize;

        let mut purge_one = |q: &QuarantineEntry, reason: &str| -> bool {
            let rm_res = if q.path.is_dir() {
                fs::remove_dir_all(&q.path)
            } else {
                fs::remove_file(&q.path)
            };
            if let Err(err) = rm_res {
                if err.kind() != ErrorKind::NotFound {
                    errs.push(format!("purge quarantined {}: {err}", q.name));
                    return false;
                }
            }
            res.entries += 1;
            res.bytes += q.size;
            if logged < MAX_PURGE_LOG_LINES {
                logged += 1;
                let age_s = now
                    .duration_since(q.mod_time)
                    .unwrap_or_default()
                    .as_secs();
                crate::log_warn!(
                    "quarantined log data purged by policy",
                    "entry" => q.name,
                    "bytes" => q.size,
                    "age" => format!("{age_s}s"),
                    "reason" => reason
                );
            }
            true
        };

        let mut remaining: Vec<QuarantineEntry> = Vec::new();
        for q in list {
            if is_canceled(cancel) {
                errs.push("operation canceled".to_string());
                return Err(errs.join("; "));
            }
            if !policy.keep_for.is_zero() {
                let age = now.duration_since(q.mod_time).unwrap_or_default();
                if age > policy.keep_for && purge_one(&q, "logs.quarantine_keep_for") {
                    total -= q.size;
                    res.by_age += 1;
                    continue;
                }
            }
            remaining.push(q);
        }
        for q in remaining {
            if policy.max_bytes <= 0 || total <= policy.max_bytes {
                break;
            }
            if is_canceled(cancel) {
                errs.push("operation canceled".to_string());
                return Err(errs.join("; "));
            }
            if purge_one(&q, "logs.quarantine_max_size") {
                total -= q.size;
                res.by_bytes += 1;
            }
        }
        if res.entries > 0 {
            self.quarantine_purged_entries
                .fetch_add(res.entries as i64, Ordering::Relaxed);
            self.quarantine_purged_bytes
                .fetch_add(res.bytes, Ordering::Relaxed);
            crate::log_warn!(
                "quarantined log data was purged by policy",
                "entries" => res.entries,
                "bytes" => res.bytes,
                "by_age" => res.by_age,
                "by_size" => res.by_bytes,
                "unlogged_entries" => res.entries.saturating_sub(logged)
            );
        }
        if errs.is_empty() {
            Ok(res)
        } else {
            Err(errs.join("; "))
        }
    }

    // ------------------------------------------------------------------------
    // Disk Budget & Pressure Enforcement (budget.go)
    // ------------------------------------------------------------------------

    /// Installs (or removes with `None`) the disk budget policy.
    pub fn set_disk_policy(&self, p: Option<DiskPolicy>) {
        *self.disk.policy.write() = p;
    }

    /// Registers a non-blocking callback raised when chunk rotation, sealing, or
    /// capture failure changes disk pressure.
    pub fn set_pressure_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.disk.hook.write() = hook;
    }

    fn signal_pressure(&self) {
        let hook = self.disk.hook.read().clone();
        if let Some(h) = hook {
            h();
        }
    }

    /// Returns the latest enforcement pass status.
    pub fn disk_status(&self) -> DiskStatus {
        self.disk.status_mu.lock().clone()
    }

    /// Reports whether the latest pass could not bring disk usage under watermarks.
    pub fn disk_pressure(&self) -> bool {
        self.disk.status_mu.lock().insufficient
    }

    fn set_disk_status(&self, st: DiskStatus) {
        *self.disk.status_mu.lock() = st;
    }

    fn probe(&self, p: &DiskPolicy, st: &mut DiskStatus) {
        st.checked_at = Some(SystemTime::now());
        st.budget_bytes = p.budget_bytes;
        let res = {
            let custom = self.disk.statfs.read().clone();
            match custom {
                Some(f) => f(&p.dir),
                None => statfs_bytes(&p.dir),
            }
        };
        match res {
            Err(err) => {
                st.statfs_error = err.to_string();
                st.free_bytes = 0;
                st.total_bytes = 0;
                st.min_free_bytes = p.min_free_bytes;
            }
            Ok((free, total)) => {
                st.statfs_error.clear();
                st.free_bytes = free;
                st.total_bytes = total;
                st.min_free_bytes = p.min_free_bytes;
                let limit = (total.min(1u64 << 62) as i64) / FREE_MAX_SHARE;
                if st.min_free_bytes > limit {
                    st.min_free_bytes = limit;
                }
            }
        }
    }

    /// Returns the installed policy after clamping `min_free_bytes` to 25% of
    /// the filesystem, plus filesystem total bytes.
    pub fn effective_disk_policy(&self) -> Option<(DiskPolicy, u64, Option<String>)> {
        let cur = self.disk.policy.read().clone()?;
        let mut st = DiskStatus::default();
        self.probe(&cur, &mut st);
        if !st.statfs_error.is_empty() {
            return Some((cur, 0, Some(st.statfs_error)));
        }
        let mut eff = cur;
        eff.min_free_bytes = st.min_free_bytes;
        Some((eff, st.total_bytes, None))
    }

    /// Walks all log tiers (archive DB + WAL + file chunks, hot/sealed buffers, quarantine).
    pub fn measure_disk_usage(
        &self,
        cancel: Option<&CancellationToken>,
    ) -> (DiskUsage, Option<String>) {
        let mut u = DiskUsage {
            measured_at: Some(SystemTime::now()),
            ..Default::default()
        };
        let mut errs: Vec<String> = Vec::new();
        if let Some(db) = self.get_db_attached() {
            match db.file_bytes() {
                Ok((db_b, wal_b)) => {
                    u.archive_bytes = db_b + wal_b + db.chunk_file_bytes();
                    u.archive_wal_bytes = wal_b;
                }
                Err(err) => {
                    errs.push(format!("measure log archive: {err}"));
                    u.archive_bytes = db.chunk_file_bytes();
                }
            }
        } else if let Some(data_dir) = self.lazy_db_dir() {
            let db_path = data_dir.join("minicrond-logs.db");
            let db_b = fs::metadata(&db_path).map_or(0, |m| m.len() as i64);
            let wal_b = fs::metadata(data_dir.join("minicrond-logs.db-wal"))
                .map_or(0, |m| m.len() as i64);
            let files_b = measure_dir_bytes(&data_dir.join(logdb::FILES_DIR_NAME));
            u.archive_bytes = db_b + wal_b + files_b;
            u.archive_wal_bytes = wal_b;
        }
        let (qb, qe, qo) = quarantine_usage(&self.root.join(QUARANTINE_DIR));
        u.quarantine_bytes = qb;
        u.quarantine_entries = qe;
        u.quarantine_oldest = qo;
        if is_canceled(cancel) {
            return (u, Some("operation canceled".to_string()));
        }
        match self.list_buffers(true) {
            Ok(runs) => {
                for r in runs {
                    if self.active(&r.id).is_some() {
                        u.hot_bytes += r.bytes;
                        u.hot_runs += 1;
                    } else {
                        u.sealed_bytes += r.bytes;
                        u.sealed_runs += 1;
                    }
                }
            }
            Err(err) => errs.push(err.to_string()),
        }
        let err = if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        };
        (u, err)
    }

    /// Coalesced, cached tier measurement for on-demand diagnostics (default TTL 5s).
    pub fn disk_usage_cached(
        &self,
        max_age: Duration,
        cancel: Option<&CancellationToken>,
    ) -> (DiskUsage, Option<String>) {
        let mut cache = self.disk.usage_mu.lock();
        if cache.valid && cache.at.elapsed() < max_age {
            return (cache.usage.clone(), cache.err.clone());
        }
        let (u, err) = self.measure_disk_usage(cancel);
        if !is_canceled(cancel) {
            cache.usage = u.clone();
            cache.err = err.clone();
            cache.valid = true;
            cache.at = Instant::now();
        }
        (u, err)
    }

    fn measure_into(
        &self,
        st: &mut DiskStatus,
        cancel: Option<&CancellationToken>,
    ) -> Option<String> {
        let (u, err) = self.measure_disk_usage(cancel);
        st.usage = u.clone();
        if err.is_none() {
            let mut cache = self.disk.usage_mu.lock();
            cache.usage = u;
            cache.err = None;
            cache.valid = true;
            cache.at = Instant::now();
        }
        err
    }

    fn reclaim_guard(
        &self,
        db: &LogDb,
        cancel: Option<&CancellationToken>,
    ) -> impl Fn(&str, i32) -> bool + '_ {
        let active: Vec<String> = self.mu.lock().writers.keys().cloned().collect();
        let keep_bytes = self.active_tail_bytes();
        let mut tails: HashMap<String, i32> = HashMap::with_capacity(active.len());
        for id in active {
            match db.tail_start(&id, keep_bytes, cancel) {
                Ok((start, true)) => {
                    tails.insert(id, start);
                }
                Ok((_, false)) => {}
                Err(err) => {
                    if !is_canceled(cancel) {
                        crate::log_warn!(
                            "log disk pressure: cannot measure a running run's archived tail; keeping all of its logs this pass",
                            "run" => id,
                            "error" => err
                        );
                    }
                }
            }
        }
        move |run_id: &str, number: i32| -> bool {
            let (live, owned) = {
                let st = self.mu.lock();
                (st.writers.contains_key(run_id), st.owners.contains(run_id))
            };
            if owned {
                return true;
            }
            if !live {
                return false;
            }
            match tails.get(run_id) {
                Some(&start) => number >= start,
                None => true,
            }
        }
    }

    /// Runs one disk-budget enforcement pass (Stage 1: archived chunks oldest-first
    /// with active-tail protection + compact; Stage 2: sealed buffers oldest-first).
    pub fn enforce_disk_budget(
        &self,
        cancel: Option<&CancellationToken>,
    ) -> (DiskStatus, Option<String>) {
        let Some(p) = self.disk.policy.read().clone() else {
            return (self.disk_status(), None);
        };
        let _run_guard = self.disk.run_mu.lock();
        let prev = self.disk_status();
        let mut st = prev.clone();
        st.enabled = true;
        st.pressure = false;
        st.insufficient = false;
        st.passes += 1;
        let mut errs: Vec<String> = Vec::new();

        let finalize_status = |st: &mut DiskStatus| {
            if is_canceled(cancel) {
                st.pressure = prev.pressure;
                st.insufficient = prev.insufficient;
            }
            self.set_disk_status(st.clone());
        };

        self.probe(&p, &mut st);
        if !st.statfs_error.is_empty() && prev.statfs_error.is_empty() {
            crate::log_error!(
                "log disk headroom cannot be checked: statfs failed; only the byte budget is enforced",
                "dir" => p.dir.display(),
                "error" => st.statfs_error
            );
        } else if st.statfs_error.is_empty() && !prev.statfs_error.is_empty() {
            crate::log_info!(
                "log disk headroom check works again",
                "dir" => p.dir.display()
            );
        }

        if !st.headroom_low() && p.budget_bytes <= 0 {
            // Common idle pass: one statfs, zero directory walks.
            self.finish_pass(&mut st, &prev, false);
            finalize_status(&mut st);
            return (st, None);
        }

        if let Some(err) = self.measure_into(&mut st, cancel) {
            if is_canceled(cancel) {
                finalize_status(&mut st);
                return (st, Some("operation canceled".to_string()));
            }
            errs.push(err);
        }
        let (mut trigger, mut want) = evaluate_pressure(&p, &st);
        if !trigger {
            self.finish_pass(&mut st, &prev, false);
            finalize_status(&mut st);
            return (st, join_errs(errs));
        }
        st.pressure = true;
        st.pressure_passes += 1;

        // Stage 1: archived chunks, oldest first, keeping running runs' recent tail.
        if let Some(db) = self.ensure_db_if_exists() {
            let guard = self.reclaim_guard(&db, cancel);
            let (res, err) = db.prune_oldest(want, guard, cancel);
            if let Some(err) = err {
                errs.push(format!("prune archived logs under disk pressure: {err}"));
            }
            if res.chunks > 0 {
                // Space returns to the filesystem only after the freed pages
                // are vacuumed and the WAL is truncated.
                if let Err(err) = db.compact(cancel) {
                    errs.push(format!("compact log archive after pressure prune: {err}"));
                }
                st.pruned_runs += res.runs;
                st.pruned_chunks += res.chunks;
                st.pruned_bytes += res.bytes;
                st.last_pruned_at = Some(SystemTime::now());
                crate::log_warn!(
                    "log disk pressure: deleted the oldest archived logs before their retention age",
                    "runs_removed" => res.runs,
                    "chunks" => res.chunks,
                    "bytes" => res.bytes,
                    "wanted_bytes" => want,
                    "free_bytes" => st.free_bytes,
                    "log_bytes" => st.usage.log_bytes(),
                    "budget_bytes" => p.budget_bytes,
                    "min_free_bytes" => st.min_free_bytes
                );
            }
        }
        if is_canceled(cancel) {
            errs.push("operation canceled".to_string());
            finalize_status(&mut st);
            return (st, join_errs(errs));
        }
        self.probe(&p, &mut st);
        if let Some(err) = self.measure_into(&mut st, cancel) {
            if !is_canceled(cancel) {
                errs.push(err);
            }
        }
        (trigger, want) = evaluate_pressure(&p, &st);

        // Stage 2: sealed buffers of completed runs still awaiting archival.
        if trigger {
            let (runs, bytes, err) = self.prune_sealed(want, cancel);
            if let Some(e) = err {
                errs.push(format!("delete sealed log buffers under disk pressure: {e}"));
            }
            if runs > 0 {
                st.sealed_runs_deleted += runs as i64;
                st.sealed_bytes_deleted += bytes;
                st.last_pruned_at = Some(SystemTime::now());
                crate::log_warn!(
                    "log disk pressure: deleted sealed log buffers of completed runs before they were archived",
                    "runs" => runs,
                    "bytes" => bytes,
                    "wanted_bytes" => want
                );
            }
            if is_canceled(cancel) {
                errs.push("operation canceled".to_string());
                finalize_status(&mut st);
                return (st, join_errs(errs));
            }
            self.probe(&p, &mut st);
            if let Some(err) = self.measure_into(&mut st, cancel) {
                if !is_canceled(cancel) {
                    errs.push(err);
                }
            }
            (trigger, _) = evaluate_pressure(&p, &st);
        }
        self.finish_pass(&mut st, &prev, trigger);
        finalize_status(&mut st);
        (st, join_errs(errs))
    }

    fn finish_pass(&self, st: &mut DiskStatus, prev: &DiskStatus, unresolved: bool) {
        st.insufficient = unresolved;
        if unresolved {
            st.insufficient_passes += 1;
            if !prev.insufficient {
                crate::log_error!(
                    "log disk pressure could not be relieved: nothing eligible is left to delete; running jobs will lose log output, new work may be refused (see docs/adr/0010-log-disk-budget.md)",
                    "free_bytes" => st.free_bytes,
                    "min_free_bytes" => st.min_free_bytes,
                    "log_bytes" => st.usage.log_bytes(),
                    "budget_bytes" => st.budget_bytes,
                    "hot_bytes" => st.usage.hot_bytes,
                    "sealed_bytes" => st.usage.sealed_bytes,
                    "quarantine_bytes" => st.usage.quarantine_bytes
                );
            }
        } else if prev.insufficient {
            crate::log_info!(
                "log disk pressure relieved",
                "free_bytes" => st.free_bytes,
                "log_bytes" => st.usage.log_bytes()
            );
        }
    }

    fn prune_sealed(
        &self,
        want: i64,
        cancel: Option<&CancellationToken>,
    ) -> (usize, i64, Option<String>) {
        let listed = match self.list_buffers(true) {
            Ok(l) => l,
            Err(err) => return (0, 0, Some(err.to_string())),
        };
        let mut candidates: Vec<RunFiles> = listed
            .into_iter()
            .filter(|r| self.active(&r.id).is_none())
            .collect();
        candidates.sort_by(|a, b| a.mod_time.cmp(&b.mod_time).then_with(|| a.id.cmp(&b.id)));
        let mut runs = 0usize;
        let mut freed = 0i64;
        let mut errs: Vec<String> = Vec::new();
        for c in candidates {
            if freed >= want {
                break;
            }
            if is_canceled(cancel) {
                errs.push("operation canceled".to_string());
                return (runs, freed, join_errs(errs));
            }
            if !self.claim(&c.id) {
                continue;
            }
            let res = self.remove_sealed(&c);
            self.release(&c.id);
            match res {
                Ok(Some(size)) => {
                    runs += 1;
                    freed += size;
                }
                Ok(None) => {}
                Err(err) => errs.push(format!("run {}: {err}", c.id)),
            }
        }
        (runs, freed, join_errs(errs))
    }

    fn remove_sealed(&self, r: &RunFiles) -> io::Result<Option<i64>> {
        let _lock = self.lock_run(&r.id, true);
        if self.active(&r.id).is_some() {
            return Ok(None);
        }
        remove_run(&self.base(&r.id), &r.chunks)?;
        Ok(Some(r.bytes))
    }

    // ------------------------------------------------------------------------
    // Diagnostics & Stats (diagnostics.go)
    // ------------------------------------------------------------------------

    /// Reports writer lock-wait statistics since creation.
    pub fn writer_lock_waits(&self) -> LockWaits {
        self.lock_waits.snapshot()
    }

    /// Records the duration of a named maintenance task.
    pub fn record_maintenance(&self, name: &str, d: Duration) {
        let ms = d.as_millis().min(i64::MAX as u128) as i64;
        let mut tasks = self.maint.lock();
        let entry = tasks.entry(name.to_string()).or_default();
        entry.runs += 1;
        entry.last_ms = ms;
        entry.total_ms += ms;
        entry.max_ms = entry.max_ms.max(ms);
        entry.last_at = Utc::now();
    }

    /// Returns a cloned copy of maintenance task statistics.
    pub fn maintenance_stats(&self) -> BTreeMap<String, MaintenanceStat> {
        self.maint.lock().clone()
    }

    /// Summarizes capture health without ever waiting on a busy writer.
    pub fn capture_diagnostics(&self) -> CaptureDiagnostics {
        let mut d = CaptureDiagnostics {
            failures_total: self.capture_failures.load(Ordering::Relaxed),
            dropped_frames: self.dropped_frames.load(Ordering::Relaxed),
            dropped_bytes: self.dropped_bytes.load(Ordering::Relaxed),
            sync_failures: self.sync_failures.load(Ordering::Relaxed),
            ..Default::default()
        };
        let writers: Vec<Arc<Writer>> = self.mu.lock().writers.values().cloned().collect();
        d.active_writers = writers.len();
        for w in writers {
            let Some(c) = w.capture_no_wait() else {
                d.unavailable += 1;
                continue;
            };
            if !c.degraded {
                continue;
            }
            d.degraded += 1;
            if d.degraded_runs.len() < MAX_DEGRADED_RUNS {
                d.degraded_runs.push(DegradedRun {
                    run_id: w.run_id.clone(),
                    dropped_frames: c.dropped_frames,
                    dropped_bytes: c.dropped_bytes,
                    error: c.err.unwrap_or_default(),
                });
            }
        }
        d
    }

    /// Reports queued IDs, overflow state, and sealed buffers awaiting archival.
    pub fn archive_stats(&self) -> ArchiveStats {
        let (mut st, active) = {
            let guard = self.mu.lock();
            let st = ArchiveStats {
                queued: guard.archiver.queue.len(),
                overflow: guard.archiver.overflow,
                overflow_total: guard.archiver.overflow_total,
                sealed_runs: 0,
                sealed_bytes: 0,
                truncated: false,
            };
            let active: HashSet<String> = guard.writers.keys().cloned().collect();
            (st, active)
        };
        let Ok(runs) = self.list_buffers(true) else {
            return st;
        };
        for r in runs {
            if active.contains(&r.id) {
                continue;
            }
            if st.sealed_runs >= MAX_ARCHIVE_STAT_DIRS {
                st.truncated = true;
                break;
            }
            st.sealed_runs += 1;
            st.sealed_bytes += r.chunk_bytes;
        }
        st
    }

    /// Gathers full log-storage diagnostics for `GET /api/v1/daemon`.
    pub fn diagnostics(&self, cancel: Option<&CancellationToken>) -> Diagnostics {
        let st = self.disk_status();
        let (u, err) = self.disk_usage_cached(USAGE_MAX_AGE, cancel);
        let oldest_s = u
            .quarantine_oldest
            .and_then(|o| SystemTime::now().duration_since(o).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let disk = DiskDiagnostics {
            budget_enabled: st.enabled,
            budget_bytes: st.budget_bytes,
            min_free_bytes: st.min_free_bytes,
            free_bytes: st.free_bytes,
            total_bytes: st.total_bytes,
            statfs_error: st.statfs_error,
            pressure: st.pressure,
            insufficient: st.insufficient,
            passes: st.passes,
            pressure_passes: st.pressure_passes,
            insufficient_passes: st.insufficient_passes,
            pruned_runs: st.pruned_runs,
            pruned_chunks: st.pruned_chunks,
            pruned_bytes: st.pruned_bytes,
            sealed_runs_deleted: st.sealed_runs_deleted,
            sealed_bytes_deleted: st.sealed_bytes_deleted,
            archive_bytes: u.archive_bytes,
            archive_wal_bytes: u.archive_wal_bytes,
            sealed_bytes: u.sealed_bytes,
            sealed_runs: u.sealed_runs,
            hot_bytes: u.hot_bytes,
            hot_runs: u.hot_runs,
            log_bytes: u.log_bytes(),
            quarantine_bytes: u.quarantine_bytes,
            quarantine_entries: u.quarantine_entries,
            quarantine_oldest_age_s: oldest_s,
            quarantine_purged_entries: self.quarantine_purged_entries.load(Ordering::Relaxed),
            quarantine_purged_bytes: self.quarantine_purged_bytes.load(Ordering::Relaxed),
            usage_error: err.unwrap_or_default(),
        };
        Diagnostics {
            disk,
            capture: self.capture_diagnostics(),
            maintenance: self.maintenance_stats(),
            writer_lock_waits: self.writer_lock_waits(),
        }
    }

    // ------------------------------------------------------------------------
    // Merged Tier Reads, StreamReader, Raw & Deletions
    // ------------------------------------------------------------------------

    /// Reads up to `limit` frames after `after` across archive + live buffer (16 MiB page cap).
    pub fn read(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
        cancel: Option<&CancellationToken>,
    ) -> Result<Vec<Frame>, LogStoreError> {
        let mut dctx: Option<zstd_safe::DCtx<'static>> = None;
        self.read_internal(run_id, after, limit, 16 << 20, &mut dctx, cancel)
    }

    /// Reads up to `limit` frames after `after` with a 1 MiB page cap for streaming consumers.
    pub fn read_stream(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
        cancel: Option<&CancellationToken>,
    ) -> Result<Vec<Frame>, LogStoreError> {
        let mut dctx: Option<zstd_safe::DCtx<'static>> = None;
        self.read_internal(run_id, after, limit, 1 << 20, &mut dctx, cancel)
    }

    /// Creates a reusable `StreamReader` (1 MiB page cap) that reuses its zstd
    /// decompression context across backlog pages.
    pub fn new_stream_reader(&self, run_id: impl Into<String>) -> StreamReader {
        StreamReader {
            store: self.arc_self(),
            run_id: run_id.into(),
            page_bytes: 1 << 20,
            dctx: None,
        }
    }

    /// Streams raw formatted lines (`[err] ` for stderr, `[minicrond] ` for system) into `w`.
    pub fn raw(
        &self,
        run_id: &str,
        w: &mut impl Write,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogStoreError> {
        let mut reader = StreamReader {
            store: self.arc_self(),
            run_id: run_id.to_string(),
            page_bytes: 4 << 20,
            dctx: None,
        };
        let mut after = 0u64;
        loop {
            let frames = reader.read(after, 5000, cancel)?;
            if frames.is_empty() {
                return Ok(());
            }
            for f in frames {
                if f.stream == STDERR {
                    w.write_all(b"[err] ")?;
                } else if f.stream == SYSTEM {
                    w.write_all(b"[minicrond] ")?;
                }
                w.write_all(&f.payload)?;
                w.write_all(b"\n")?;
                after = f.sequence;
            }
        }
    }

    fn open_file_chunk(&self, db: &LogDb, run_id: &str, number: i32) -> io::Result<File> {
        match File::open(db.chunk_path(run_id, number)) {
            Ok(f) => Ok(f),
            Err(e) if e.kind() == ErrorKind::NotFound => self.open_chunk_readonly(run_id, number),
            Err(e) => Err(e),
        }
    }

    fn read_internal(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
        max_response_bytes: usize,
        dctx_slot: &mut Option<zstd_safe::DCtx<'static>>,
        cancel: Option<&CancellationToken>,
    ) -> Result<Vec<Frame>, LogStoreError> {
        if !valid_run_id(run_id) {
            return Err(LogStoreError::InvalidRunId(run_id.to_string()));
        }
        // Pin tier layout for the entire page read.
        let _lock = self.lock_run(run_id, false);
        if is_canceled(cancel) {
            return Err(LogStoreError::Canceled);
        }
        let limit = limit.clamp(1, 5000);
        let mut out: Vec<Frame> = Vec::with_capacity(limit.min(100));
        let mut last = after;
        let mut response_bytes = 0usize;
        let mut header = [0u8; 24];

        let mut consume = |src: &mut dyn io::BufRead| -> Result<bool, LogStoreError> {
            if dctx_slot.is_none() {
                *dctx_slot = Some(new_dctx()?);
            }
            let dctx = dctx_slot.as_mut().unwrap();
            let mut dec = zread::Decoder::with_context(src, dctx);
            loop {
                if is_canceled(cancel) {
                    return Err(LogStoreError::Canceled);
                }
                let (mut frame, payload_size) = match decode_header_with_buf(&mut dec, &mut header) {
                    Ok(Some(pair)) => pair,
                    Ok(None) => return Ok(true),
                    Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(true),
                    Err(e) => return Err(LogStoreError::Io(e)),
                };
                if frame.sequence <= last {
                    match discard_exact(&mut dec, payload_size) {
                        Ok(()) => continue,
                        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(true),
                        Err(e) => return Err(LogStoreError::Io(e)),
                    }
                }
                // Stop after header before allocating payload that cannot fit in this page.
                if !out.is_empty() && response_bytes + payload_size + 24 > max_response_bytes {
                    return Ok(false);
                }
                frame.payload = vec![0u8; payload_size];
                if payload_size > 0 {
                    match read_full(&mut dec, &mut frame.payload) {
                        Ok(()) => {}
                        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(true),
                        Err(e) => return Err(LogStoreError::Io(e)),
                    }
                }
                response_bytes += payload_size + 24;
                last = frame.sequence;
                out.push(frame);
                if out.len() >= limit || response_bytes >= max_response_bytes {
                    return Ok(false);
                }
            }
        };

        if let Some(db) = self.ensure_db_if_exists() {
            let mut more = true;
            db.each_chunk::<LogStoreError, _>(run_id, after, cancel, |c| {
                if c.file_bytes > 0 {
                    let f = match self.open_file_chunk(&db, run_id, c.number) {
                        Ok(f) => f,
                        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(true),
                        Err(e) => return Err(LogStoreError::Io(e)),
                    };
                    let mut br = BufReader::with_capacity(zstd_safe::DCtx::in_size(), f);
                    more = consume(&mut br)?;
                    return Ok(more);
                }
                let mut cursor = Cursor::new(c.blob);
                more = consume(&mut cursor)?;
                Ok(more)
            })?;
            if !more {
                return Ok(out);
            }
        }

        let (entries, idx) = buffer_chunks(&self.base(run_id), &[])?;
        let mut sealed_last: HashMap<i32, u64> = HashMap::new();
        if after > 0 && entries.len() > 1 {
            if let Some(idx) = &idx {
                for chunk in &idx.chunks {
                    if chunk.number > 0 && chunk.first > 0 && chunk.last >= chunk.first {
                        sealed_last.insert(chunk.number, chunk.last);
                    }
                }
            }
        }
        for entry in &entries {
            if let Some(&last_seq) = sealed_last.get(&entry.number) {
                if last_seq <= after {
                    continue;
                }
            }
            let f = File::open(&entry.path)?;
            let mut br = BufReader::with_capacity(zstd_safe::DCtx::in_size(), f);
            let more = consume(&mut br)?;
            if !more {
                return Ok(out);
            }
        }
        Ok(out)
    }

    /// Removes a run's logs from both the archive DB and the live buffer.
    pub fn delete(
        &self,
        run_id: &str,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogStoreError> {
        if !valid_run_id(run_id) {
            return Err(LogStoreError::InvalidRunId(run_id.to_string()));
        }
        self.claim_wait(run_id, cancel)?;
        let res = (|| {
            let _lock = self.lock_run(run_id, true);
            if self.active(run_id).is_some() {
                return Err(LogStoreError::ActiveWriter);
            }
            if let Some(db) = self.ensure_db_if_exists() {
                db.delete_run(run_id, cancel)?;
            }
            remove_run(&self.base(run_id), &[])?;
            Ok(())
        })();
        self.release(run_id);
        res
    }

    /// Removes a retention page of inactive runs, returning the successfully
    /// deleted run IDs along with any error summary.
    pub fn delete_runs<S: AsRef<str>>(
        &self,
        run_ids: &[S],
        cancel: Option<&CancellationToken>,
    ) -> (Vec<String>, Option<String>) {
        let mut seen: HashSet<String> = HashSet::with_capacity(run_ids.len());
        let mut valid: Vec<String> = Vec::with_capacity(run_ids.len());
        let mut locks: Vec<RunLockGuard<'_>> = Vec::new();
        let mut errs: Vec<String> = Vec::new();

        for raw_id in run_ids {
            let id = raw_id.as_ref();
            if !seen.insert(id.to_string()) {
                continue;
            }
            if !valid_run_id(id) {
                errs.push(format!("invalid log run id {id:?}"));
                continue;
            }
            if is_canceled(cancel) {
                errs.push("operation canceled".to_string());
                break;
            }
            if !self.claim(id) {
                errs.push(format!("run {id}: logs are being archived"));
                continue;
            }
            let lock = self.lock_run(id, true);
            if self.active(id).is_some() {
                drop(lock);
                self.release(id);
                errs.push(format!("run {id}: cannot delete logs of an active writer"));
                continue;
            }
            locks.push(lock);
            valid.push(id.to_string());
        }

        let db = if valid.is_empty() {
            None
        } else {
            self.ensure_db_if_exists()
        };
        let mut batch_failed = false;
        if let (Some(ref db), false) = (&db, valid.is_empty()) {
            if let Err(err) = db.delete_runs(&valid, cancel) {
                batch_failed = true;
                errs.push(format!("archive batch deletion: {err}"));
            }
        }

        let mut deleted: Vec<String> = Vec::with_capacity(valid.len());
        for id in &valid {
            if batch_failed {
                if is_canceled(cancel) {
                    errs.push("operation canceled".to_string());
                    break;
                }
                if let Some(ref db) = db {
                    if let Err(err) = db.delete_run(id, cancel) {
                        errs.push(format!("run {id}: {err}"));
                        continue;
                    }
                }
            }
            if let Err(err) = remove_run(&self.base(id), &[]) {
                errs.push(format!("run {id}: {err}"));
                continue;
            }
            deleted.push(id.clone());
        }

        // Release run locks in reverse order, then release ownership.
        while let Some(lock) = locks.pop() {
            let id = lock.run_id.clone();
            drop(lock);
            self.release(&id);
        }

        (deleted, join_errs(errs))
    }
}

/// Reusable streaming log reader (1 MiB page budget) that reuses its zstd
/// decompression context across pages.
pub struct StreamReader {
    store: Arc<Store>,
    run_id: String,
    page_bytes: usize,
    dctx: Option<zstd_safe::DCtx<'static>>,
}

impl StreamReader {
    pub fn read(
        &mut self,
        after: u64,
        limit: usize,
        cancel: Option<&CancellationToken>,
    ) -> Result<Vec<Frame>, LogStoreError> {
        self.store.read_internal(
            &self.run_id,
            after,
            limit,
            self.page_bytes,
            &mut self.dctx,
            cancel,
        )
    }

    pub fn close(&mut self) {
        self.dctx = None;
    }
}

// ============================================================================
// Writer: Adaptive Plain -> Zstd Capture, Degraded Capture & PipeParser
// ============================================================================

/// Snapshot of a writer's capture health (ADR-8 2A).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CaptureStatus {
    pub degraded: bool,
    pub dropped_frames: i64,
    pub dropped_bytes: i64,
    pub sync_failures: i64,
    pub err: Option<String>,
}

/// Post-unlock follow-up action returned from `flush_locked` / `write_locked`
/// so neither `Store::mu` nor `Store::sync_mu` is ever touched while holding
/// `Writer::mu` or `OwnRunLockGuard`.
#[derive(Clone, Copy, Debug, Default)]
struct FlushOutcome {
    need_sync: bool,
    mark_dirty: bool,
}

impl FlushOutcome {
    #[inline]
    fn merge(&mut self, other: Self) {
        self.need_sync |= other.need_sync;
        self.mark_dirty |= other.mark_dirty;
    }
}

struct WriterInner {
    file: Option<Arc<File>>,
    enc: Option<StreamCCtx>,
    /// Retained encoder context reused across compressed chunk rotations while
    /// `promoted == true`; dropped on plain mode / checkpoint / close.
    saved_enc: Option<StreamCCtx>,
    chunk: i32,
    chunk_raw: usize,
    chunk_first: u64,
    seq: u64,
    last_stored: u64,
    pend_frames: i64,
    pend_raw: usize,

    plain: bool,
    /// In plain mode, holds the full plain zstd frame image (for write-through
    /// and 8 MiB in-memory sealed handoff). In compressed mode, reused as the
    /// batch staging buffer fed to `StreamCCtx::compress_stream_to_file`.
    plain_img: Vec<u8>,
    plain_out: usize,
    plain_blk: isize,
    promoted: bool,

    total: i64,
    buffered: i64,
    unsynced: usize,
    truncated: bool,
    idx: Index,
    /// Tracks whether `<run>.json` has already been created on disk so the very
    /// first non-synced write can use direct `O_CREAT | O_EXCL` instead of
    /// `.json.tmp` + `renameat`.
    index_written: bool,
    /// Reusable JSON serialization scratch buffer for `write_index_sync_locked`.
    index_buf: Vec<u8>,
    closed: bool,
    lock_ref_released: bool,
    close_err: Option<String>,
    chunk_err: Option<String>,
    chunk_index_only: bool,

    // Degraded capture (ADR-8 2A).
    degraded: bool,
    degraded_err: Option<String>,
    retry_at: Option<Instant>,
    retry_delay: Duration,
    episode_frames: i64,
    episode_bytes: i64,
    dropped_frames: i64,
    dropped_bytes: i64,
    sync_failures: i64,
}

/// Live run log writer.
pub struct Writer {
    self_weak: Weak<Writer>,
    store: Arc<Store>,
    run_id: String,
    job: String,
    kind: String,
    base: PathBuf,
    max_bytes: i64,
    max_line: usize,
    drop_new: bool,
    frame_sync: bool,
    lock_ref: Arc<RunLock>,
    /// Mirror of membership in `store.sync_mu.dirty`, mutated strictly under
    /// `store.sync_mu` so repeated flushes skip locking `sync_mu` altogether.
    dirty_registered: AtomicBool,
    /// Copy of `WriterInner::seq` for readers that must not wait for `mu`.
    seq: AtomicU64,
    mu: Mutex<WriterInner>,
    syncs: AtomicI64,
    sync_failing: AtomicBool,
    /// Serializes `sync()` without holding `mu`. Lock order: `sync_mu`, then `mu`.
    sync_mu: Mutex<Option<String>>,
}

fn writer_key(w: &Arc<Writer>) -> usize {
    Arc::as_ptr(w) as usize
}

impl Writer {
    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        self_weak: Weak<Writer>,
        store: Arc<Store>,
        run_id: &str,
        job: &str,
        kind: &str,
        base: PathBuf,
        opt: WriterOptions,
        frame_sync: bool,
        lock_ref: Arc<RunLock>,
    ) -> Self {
        let idx = Index {
            job: job.to_string(),
            kind: kind.to_string(),
            version: VERSION as i32,
            ..Default::default()
        };
        Self {
            self_weak,
            store,
            run_id: run_id.to_string(),
            job: job.to_string(),
            kind: kind.to_string(),
            base,
            max_bytes: opt.max_bytes,
            max_line: opt.max_line,
            drop_new: opt.drop_new,
            frame_sync,
            lock_ref,
            dirty_registered: AtomicBool::new(false),
            seq: AtomicU64::new(0),
            mu: Mutex::new(WriterInner {
                file: None,
                enc: None,
                saved_enc: None,
                chunk: 0,
                chunk_raw: 0,
                chunk_first: 0,
                seq: 0,
                last_stored: 0,
                pend_frames: 0,
                pend_raw: 0,
                plain: false,
                plain_img: Vec::new(),
                plain_out: 0,
                plain_blk: -1,
                promoted: false,
                total: 0,
                buffered: 0,
                unsynced: 0,
                truncated: false,
                idx,
                index_written: false,
                index_buf: Vec::new(),
                closed: false,
                lock_ref_released: false,
                close_err: None,
                chunk_err: None,
                chunk_index_only: false,
                degraded: false,
                degraded_err: None,
                retry_at: None,
                retry_delay: DEFAULT_CAPTURE_RETRY_MIN,
                episode_frames: 0,
                episode_bytes: 0,
                dropped_frames: 0,
                dropped_bytes: 0,
                sync_failures: 0,
            }),
            syncs: AtomicI64::new(0),
            sync_failing: AtomicBool::new(false),
            sync_mu: Mutex::new(None),
        }
    }

    /// Reports whether this writer was opened in per-frame fsync durability mode.
    #[inline]
    pub fn is_frame_sync(&self) -> bool {
        self.frame_sync
    }

    /// Takes the writer's own run-lock reference exclusively with zero heap
    /// allocations, timing any contention.
    #[inline]
    fn lock_run_timed(&self) -> OwnRunLockGuard<'_> {
        let g = match self.lock_ref.raw.try_lock_exclusive() {
            Some(g) => g,
            None => {
                let start = Instant::now();
                let g = self.lock_ref.raw.lock_exclusive();
                self.store.lock_waits.observe(start.elapsed());
                g
            }
        };
        OwnRunLockGuard {
            lock: &self.lock_ref,
            guard: Some(g),
        }
    }

    #[inline]
    fn lock_mu_timed(&self) -> parking_lot::MutexGuard<'_, WriterInner> {
        match self.mu.try_lock() {
            Some(g) => g,
            None => {
                let start = Instant::now();
                let g = self.mu.lock();
                self.store.lock_waits.observe(start.elapsed());
                g
            }
        }
    }

    /// Registers this writer with the group-sync dirty set via `self_weak`
    /// (avoiding any `Store::mu` lock) when not already registered.
    #[inline]
    fn register_dirty(&self) {
        if self.dirty_registered.load(Ordering::Acquire) {
            return;
        }
        if let Some(w_arc) = self.self_weak.upgrade() {
            self.store.mark_dirty(w_arc);
        }
    }

    /// Sequence number of the last accepted frame (0 if none).
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Makes further writes to the open chunk go to `file`.
    #[cfg(test)]
    pub(crate) fn replace_file(&self, file: File) -> bool {
        let mut inner = self.mu.lock();
        let open = inner.file.is_some();
        if open {
            inner.file = Some(Arc::new(file));
        }
        open
    }

    /// Last captured sequence. Lock-free: `mu` is held for as long as a write
    /// to a stalled disk takes, and async code calls this.
    pub fn sequence(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Returns `(total_raw_bytes, truncated)`.
    pub fn stats(&self) -> (i64, bool) {
        let inner = self.mu.lock();
        (inner.total, inner.truncated)
    }

    /// Creates the first chunk of a writer from [`Store::open_deferred`]. When
    /// that fails, the writer discards output until log storage recovers
    /// (ADR-8 2A / ADR-16: it never blocks execution).
    pub fn start(&self) {
        let _run_guard = self.lock_run_timed();
        let mut inner = self.lock_mu_timed();
        if inner.chunk > 0 || inner.closed || inner.degraded {
            return;
        }
        let res = if valid_run_id(&self.run_id) {
            self.rotate_locked(&mut inner)
        } else {
            Err(LogStoreError::InvalidRunId(self.run_id.clone()))
        };
        if let Err(err) = res {
            crate::log_error!(
                "opening run logs failed; the run executes and its output is discarded until log storage recovers",
                "run" => self.run_id,
                "job" => self.job,
                "error" => err
            );
            self.enter_degraded_locked(&mut inner, err.to_string());
        }
    }

    /// Reports the writer's capture health.
    pub fn capture_status(&self) -> CaptureStatus {
        let inner = self.mu.lock();
        CaptureStatus {
            degraded: inner.degraded,
            dropped_frames: inner.dropped_frames,
            dropped_bytes: inner.dropped_bytes,
            sync_failures: inner.sync_failures,
            err: inner.degraded_err.clone(),
        }
    }

    fn capture_no_wait(&self) -> Option<CaptureStatus> {
        let inner = self.mu.try_lock()?;
        Some(CaptureStatus {
            degraded: inner.degraded,
            dropped_frames: inner.dropped_frames,
            dropped_bytes: inner.dropped_bytes,
            sync_failures: inner.sync_failures,
            err: inner.degraded_err.clone(),
        })
    }

    /// Seals the current chunk (if non-empty) and archives all sealed chunks
    /// (worker checkpoint). Resets adaptive mode back to plain and releases encoder.
    pub fn flush(&self, cancel: Option<&CancellationToken>) -> Result<(), LogStoreError> {
        self.store.claim_wait(&self.run_id, cancel)?;
        let res = (|| {
            let through = self.seal_for_archive()?;
            if through == 0 || !self.store.has_db_configured() {
                return Ok(());
            }
            self.store.archive_writer(cancel, self, through)
        })();
        self.store.release(&self.run_id);
        res
    }

    fn seal_for_archive(&self) -> Result<i32, LogStoreError> {
        let _lock = self.lock_run_timed();
        let mut inner = self.mu.lock();
        if inner.closed || !self.store.has_db_configured() {
            return Ok(0);
        }
        // ADR-21: worker checkpoint resets capture mode to plain and releases encoder.
        inner.promoted = false;
        inner.saved_enc = None;
        if inner.chunk_raw > 0 {
            self.rotate_locked(&mut inner)?;
        } else if inner.file.is_some() && !inner.plain {
            let _ = self.start_chunk_locked(&mut inner, false);
        }
        Ok(inner.chunk - 1)
    }

    fn rotate_locked(&self, inner: &mut WriterInner) -> Result<(), LogStoreError> {
        if let Some(ref e) = inner.chunk_err {
            return Err(LogStoreError::Other(e.clone()));
        }
        let next = inner.chunk + 1;
        let f = self
            .store
            .open_chunk_create_excl(&self.run_id, next)
            .map_err(|e| LogStoreError::Other(format!("open log chunk {next}: {e}")))?;
        let f = Arc::new(f);
        let prev_open = inner.idx.open;
        inner.idx.open = next;
        if inner.file.is_some() {
            if let Err(err) = self.finish_chunk_locked(inner) {
                inner.idx.open = prev_open;
                drop(f);
                let rm_err = self.store.unlink_chunk_if_exists(&self.run_id, next).err();
                let msg = match rm_err {
                    Some(re) => format!("{err}; {re}"),
                    None => err.to_string(),
                };
                inner.chunk_err = Some(msg.clone());
                return Err(LogStoreError::Other(msg));
            }
        }
        let compressed = inner.promoted;
        if let Err(err) = self.start_chunk_locked(inner, compressed) {
            drop(f);
            let _ = self.store.unlink_chunk_if_exists(&self.run_id, next);
            return Err(LogStoreError::Io(err));
        }
        inner.chunk = next;
        inner.file = Some(f);
        inner.chunk_raw = 0;
        inner.chunk_first = inner.seq + 1;
        inner.unsynced = 0;
        self.store.signal_pressure();
        Ok(())
    }

    fn start_chunk_locked(&self, inner: &mut WriterInner, compressed: bool) -> io::Result<()> {
        if !compressed {
            inner.enc = None;
            inner.saved_enc = None;
            inner.plain = true;
            if inner.plain_img.capacity() < 1024 || inner.plain_img.capacity() > ZSTD_OUT_MAX {
                inner.plain_img = Vec::with_capacity(1024);
            } else {
                inner.plain_img.clear();
            }
            inner.plain_img.extend_from_slice(&PLAIN_FRAME_HEADER);
            inner.plain_out = 0;
            inner.plain_blk = -1;
            return Ok(());
        }
        inner.plain = false;
        inner.plain_img.clear();
        if inner.plain_img.capacity() > ZSTD_OUT_MAX {
            inner.plain_img = Vec::new();
        }
        inner.plain_out = 0;
        inner.plain_blk = -1;
        let enc = if let Some(mut enc) = inner.saved_enc.take() {
            enc.reset_session()?;
            enc
        } else {
            StreamCCtx::new()?
        };
        inner.enc = Some(enc);
        Ok(())
    }

    fn flush_plain_locked(&self, inner: &mut WriterInner, last: bool) -> io::Result<()> {
        if inner.plain_blk >= 0 {
            let blk = inner.plain_blk as usize;
            let payload_len = inner.plain_img.len() - blk - 3;
            put_raw_block_header(&mut inner.plain_img[blk..blk + 3], payload_len, false);
            inner.plain_blk = -1;
        }
        if last {
            if inner.plain_img.len() == PLAIN_FRAME_HEADER.len() {
                return Ok(());
            }
            inner.plain_img.extend_from_slice(&[1, 0, 0]); // empty last raw block
        }
        if inner.plain_out == inner.plain_img.len() {
            return Ok(());
        }
        let Some(ref f) = inner.file else {
            return Err(io::Error::other("no open chunk file"));
        };
        (&**f).write_all(&inner.plain_img[inner.plain_out..])?;
        inner.plain_out = inner.plain_img.len();
        Ok(())
    }

    fn finish_chunk_locked(&self, inner: &mut WriterInner) -> Result<(), LogStoreError> {
        let Some(file) = inner.file.clone() else {
            if inner.chunk_err.is_none() && inner.chunk > 0 {
                if let Err(err) = self.write_index_sync_locked(inner, true) {
                    let msg = format!("index log chunk {}: {err}", inner.chunk);
                    inner.chunk_err = Some(msg.clone());
                    inner.chunk_index_only = true;
                    return Err(LogStoreError::Other(msg));
                }
            }
            return match inner.chunk_err {
                Some(ref e) => Err(LogStoreError::Other(e.clone())),
                None => Ok(()),
            };
        };

        let enc_err = if inner.plain {
            self.flush_plain_locked(inner, true).err()
        } else if let Some(mut enc) = inner.enc.take() {
            let res = enc.compress_stream_to_file(
                &inner.plain_img,
                zstd_safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_end,
                &file,
            );
            inner.plain_img.clear();
            if inner.plain_img.capacity() > ZSTD_OUT_MAX {
                inner.plain_img = Vec::new();
            }
            if res.is_ok() && !inner.closed && inner.promoted {
                inner.saved_enc = Some(enc);
            }
            res.err()
        } else {
            None
        };

        let deferred = !self.frame_sync && self.store.defer_seal_room();
        let sync_err = if !deferred {
            self.store.fsync_file(&file).err()
        } else {
            None
        };

        let (size, stat_err) = if inner.plain {
            (inner.plain_out as i64, None)
        } else {
            match file.metadata() {
                Ok(m) => (m.len() as i64, None),
                Err(e) => (0, Some(e)),
            }
        };

        inner.file = None;
        drop(file);

        let mut errs = Vec::new();
        if let Some(e) = enc_err {
            errs.push(e.to_string());
        }
        if let Some(e) = sync_err {
            errs.push(e.to_string());
        }
        if let Some(e) = stat_err {
            errs.push(e.to_string());
        }
        if !errs.is_empty() {
            let msg = format!("finalize log chunk {}: {}", inner.chunk, errs.join("; "));
            inner.chunk_err = Some(msg.clone());
            inner.chunk_index_only = false;
            return Err(LogStoreError::Other(msg));
        }

        inner.last_stored = inner.seq;
        inner.pend_frames = 0;
        inner.pend_raw = 0;
        if inner.seq >= inner.chunk_first {
            inner.idx.chunks.push(ChunkMeta {
                number: inner.chunk,
                first: inner.chunk_first,
                last: inner.seq,
                bytes: size,
                raw: inner.chunk_raw as i64,
                archived: false,
                plain: inner.plain,
            });
        }
        let idx_res = self.write_index_sync_locked(inner, !deferred);
        if deferred {
            let clear_dirty = if inner.closed {
                Some((self as *const Writer as usize, &self.dirty_registered))
            } else {
                None
            };
            self.store
                .defer_seal_buffer(&self.run_id, inner.chunk, clear_dirty);
        }
        if let Err(err) = idx_res {
            let msg = format!("index log chunk {}: {err}", inner.chunk);
            inner.chunk_err = Some(msg.clone());
            inner.chunk_index_only = true;
            return Err(LogStoreError::Other(msg));
        }
        Ok(())
    }

    fn write_index_sync_locked(&self, inner: &mut WriterInner, do_sync: bool) -> io::Result<()> {
        inner.idx.truncated = inner.truncated;
        inner.idx.dropped_frames = inner.dropped_frames;
        inner.idx.dropped_bytes = inner.dropped_bytes;
        inner.idx.sync_failures = inner.sync_failures;
        inner.index_buf.clear();
        serde_json::to_writer(&mut inner.index_buf, &inner.idx)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;

        // Direct first-create of `<run>.json` in non-synced batch mode (still
        // writes the full index file, preserving ADR-24 crash-recovery contracts
        // while eliminating `.json.tmp` creation + `renameat` on short runs).
        if !inner.index_written && !do_sync {
            match self.store.open_index_create_excl(&self.run_id) {
                Ok(mut f) => {
                    if let Err(err) = f.write_all(&inner.index_buf) {
                        drop(f);
                        let _ = self.store.unlink_index_if_exists(&self.run_id);
                        return Err(err);
                    }
                    inner.index_written = true;
                    return Ok(());
                }
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                    // Index already exists on disk: fall back cleanly to tmp + rename.
                }
                Err(err) => return Err(err),
            }
        }

        {
            let mut f = self.store.open_index_tmp_create_trunc(&self.run_id)?;
            f.write_all(&inner.index_buf)?;
            if do_sync {
                f.sync_all()?;
            }
        }
        self.store.rename_index_tmp(&self.run_id)?;
        inner.index_written = true;
        if do_sync {
            self.store.sync_root_dir()?;
        }
        Ok(())
    }

    /// Appends one frame (primarily for daemon system lines) and returns storage
    /// errors to the caller.
    pub fn write(&self, stream: Stream, payload: &[u8], flags: Flags) -> Result<(), LogStoreError> {
        let ts_us = now_unix_us();
        let (out, res) = {
            let _run_guard = self.lock_run_timed();
            let mut inner = self.lock_mu_timed();
            match self.write_locked(&mut inner, stream, payload, flags, true, ts_us) {
                Ok(o) => (o, Ok(())),
                Err(e) => (FlushOutcome::default(), Err(e)),
            }
        };
        if out.need_sync {
            if let Err(sync_err) = self.sync() {
                if res.is_ok() && self.frame_sync {
                    return Err(sync_err);
                }
            }
        } else if out.mark_dirty {
            self.register_dirty();
        }
        res
    }

    /// Stores one line of child output. Storage failures enter degraded mode
    /// instead of returning an error (ADR-8 2A); only `WriterClosed` is returned.
    pub fn capture(
        &self,
        stream: Stream,
        payload: &[u8],
        flags: Flags,
        flush: bool,
    ) -> Result<(), LogStoreError> {
        let ts_us = now_unix_us();
        let (out, res) = {
            let _run_guard = self.lock_run_timed();
            let mut inner = self.lock_mu_timed();
            match self.capture_locked(&mut inner, stream, payload, flags, flush, ts_us) {
                Ok(o) => (o, Ok(())),
                Err(e) => (FlushOutcome::default(), Err(e)),
            }
        };
        if out.need_sync {
            let _ = self.sync();
        } else if out.mark_dirty {
            self.register_dirty();
        }
        res
    }

    fn capture_locked(
        &self,
        inner: &mut WriterInner,
        stream: Stream,
        payload: &[u8],
        flags: Flags,
        flush: bool,
        ts_us: i64,
    ) -> Result<FlushOutcome, LogStoreError> {
        if inner.closed {
            return Err(LogStoreError::WriterClosed);
        }
        let mut out = FlushOutcome::default();
        if inner.degraded {
            let now = Instant::now();
            if inner.retry_at.is_some_and(|at| now < at) {
                self.discard_locked(inner, payload.len());
                return Ok(out);
            }
            match self.recover_locked(inner, now) {
                Some(rec_out) => out.merge(rec_out),
                None => {
                    self.discard_locked(inner, payload.len());
                    return Ok(out);
                }
            }
        }
        match self.write_locked(inner, stream, payload, flags, flush, ts_us) {
            Ok(w_out) => {
                out.merge(w_out);
                Ok(out)
            }
            Err(err) => {
                self.enter_degraded_locked(inner, err.to_string());
                self.discard_locked(inner, payload.len());
                Ok(out)
            }
        }
    }

    fn discard_locked(&self, inner: &mut WriterInner, payload_len: usize) {
        self.discard_frames_locked(inner, 1, (payload_len + 24) as i64);
    }

    fn discard_frames_locked(&self, inner: &mut WriterInner, frames: i64, size: i64) {
        inner.dropped_frames += frames;
        inner.dropped_bytes += size;
        inner.episode_frames += frames;
        inner.episode_bytes += size;
        inner.truncated = true;
        self.store.dropped_frames.fetch_add(frames, Ordering::Relaxed);
        self.store.dropped_bytes.fetch_add(size, Ordering::Relaxed);
    }

    fn drop_pending_locked(&self, inner: &mut WriterInner) {
        if inner.pend_frames > 0 {
            let pf = inner.pend_frames;
            let pr = inner.pend_raw;
            self.discard_frames_locked(inner, pf, pr as i64);
            inner.chunk_raw = inner.chunk_raw.saturating_sub(pr);
            inner.total -= pr as i64;
            inner.buffered -= pr as i64;
        }
        inner.pend_frames = 0;
        inner.pend_raw = 0;
        if inner.plain {
            let keep = inner.plain_out.max(PLAIN_FRAME_HEADER.len());
            if inner.plain_img.len() > keep {
                inner.plain_img.truncate(keep);
            }
            inner.plain_blk = -1;
        } else {
            inner.plain_img.clear();
        }
    }

    fn flush_pending(&self) {
        let out = {
            let _run_guard = self.lock_run_timed();
            let mut inner = self.lock_mu_timed();
            if inner.pend_frames > 0 && !inner.closed {
                match self.flush_locked(&mut inner, 0) {
                    Ok(o) => o,
                    Err(err) => {
                        self.enter_degraded_locked(&mut inner, err.to_string());
                        FlushOutcome::default()
                    }
                }
            } else {
                FlushOutcome::default()
            }
        };
        if out.need_sync {
            let _ = self.sync();
        } else if out.mark_dirty {
            self.register_dirty();
        }
    }

    fn enter_degraded_locked(&self, inner: &mut WriterInner, err: String) {
        let now = Instant::now();
        if !inner.degraded {
            inner.degraded = true;
            inner.retry_delay = self.store.capture_retry_min();
            self.store.capture_failures.fetch_add(1, Ordering::Relaxed);
            crate::log_error!(
                "log storage failed; run output is discarded until capture recovers",
                "run" => self.run_id,
                "error" => err
            );
            self.store.signal_pressure();
        }
        inner.degraded_err = Some(err);
        inner.truncated = true;
        inner.retry_at = Some(now + inner.retry_delay);
        let max_delay = self.store.capture_retry_max();
        inner.retry_delay = (inner.retry_delay.saturating_mul(2)).min(max_delay);
    }

    fn recover_locked(&self, inner: &mut WriterInner, now: Instant) -> Option<FlushOutcome> {
        if let Err(err) = self.reopen_chunk_locked(inner) {
            inner.degraded_err = Some(err.to_string());
            inner.retry_at = Some(now + inner.retry_delay);
            let max_delay = self.store.capture_retry_max();
            inner.retry_delay = (inner.retry_delay.saturating_mul(2)).min(max_delay);
            return None;
        }
        let cause = inner.degraded_err.as_deref().unwrap_or("unknown error");
        let summary = format!(
            "log capture recovered: {} lines ({} bytes) of output were not stored: {}",
            inner.episode_frames, inner.episode_bytes, cause
        );
        let rec_out = match self.write_locked(
            inner,
            SYSTEM,
            summary.as_bytes(),
            FLAG_TRUNCATED,
            true,
            now_unix_us(),
        ) {
            Ok(o) => o,
            Err(err) => {
                self.enter_degraded_locked(inner, err.to_string());
                return None;
            }
        };
        crate::log_warn!(
            "log capture recovered",
            "run" => self.run_id,
            "discarded_lines" => inner.episode_frames,
            "discarded_bytes" => inner.episode_bytes
        );
        inner.degraded = false;
        inner.degraded_err = None;
        inner.retry_at = None;
        inner.episode_frames = 0;
        inner.episode_bytes = 0;
        Some(rec_out)
    }

    fn reopen_chunk_locked(&self, inner: &mut WriterInner) -> Result<(), LogStoreError> {
        if let Some(ref orig_err) = inner.chunk_err.clone() {
            if inner.chunk_index_only {
                if self.write_index_sync_locked(inner, true).is_err() {
                    return Err(LogStoreError::Other(orig_err.clone()));
                }
            }
            inner.chunk_err = None;
            inner.chunk_index_only = false;
        }
        inner.enc = None;
        inner.file = None;
        self.index_abandoned_chunk_locked(inner);
        self.rotate_locked(inner)
    }

    fn index_abandoned_chunk_locked(&self, inner: &mut WriterInner) {
        if inner.chunk == 0 || inner.chunk_raw == 0 || inner.last_stored < inner.chunk_first {
            return;
        }
        if inner
            .idx
            .chunks
            .last()
            .is_some_and(|c| c.number == inner.chunk)
        {
            return;
        }
        let size = fs::metadata(chunk_path(&self.base, inner.chunk))
            .map(|m| m.len() as i64)
            .unwrap_or(0);
        inner.idx.chunks.push(ChunkMeta {
            number: inner.chunk,
            first: inner.chunk_first,
            last: inner.last_stored,
            bytes: size,
            raw: inner.chunk_raw as i64,
            archived: false,
            plain: inner.plain,
        });
        inner.chunk_raw = 0;
    }

    fn write_locked(
        &self,
        inner: &mut WriterInner,
        stream: Stream,
        mut payload: &[u8],
        mut flags: Flags,
        flush: bool,
        ts_us: i64,
    ) -> Result<FlushOutcome, LogStoreError> {
        if inner.closed {
            return Err(LogStoreError::WriterClosed);
        }
        if let Some(ref e) = inner.chunk_err {
            return Err(LogStoreError::Other(e.clone()));
        }
        if inner.file.is_none() || (!inner.plain && inner.enc.is_none()) {
            return Err(LogStoreError::NoChunk);
        }
        if flags & FLAG_TRUNCATED != 0 {
            inner.truncated = true;
        }
        if self.max_line > 0 && payload.len() > self.max_line {
            payload = &payload[..self.max_line];
            flags |= FLAG_TRUNCATED;
            inner.truncated = true;
        }
        let frame_size = 24 + payload.len();
        if self.max_bytes > 0 && inner.buffered + (frame_size as i64) > self.max_bytes {
            if self.drop_new || (frame_size as i64) > self.max_bytes {
                inner.truncated = true;
                if (flush || self.frame_sync) && inner.pend_frames > 0 {
                    return self.flush_locked(inner, 0);
                }
                return Ok(FlushOutcome::default());
            }
            if inner.chunk_raw > 0 {
                if let Err(err) = self.rotate_locked(inner) {
                    self.drop_pending_locked(inner);
                    return Err(err);
                }
            }
            inner.truncated = true;
            let mut evicted = 0usize;
            while evicted < inner.idx.chunks.len()
                && inner.buffered + (frame_size as i64) > self.max_bytes
            {
                let oldest = &inner.idx.chunks[evicted];
                if let Err(err) = self
                    .store
                    .unlink_chunk_if_exists(&self.run_id, oldest.number)
                {
                    if evicted > 0 {
                        inner.idx.chunks.drain(0..evicted);
                    }
                    return Err(LogStoreError::Io(err));
                }
                inner.total -= oldest.raw;
                inner.buffered -= oldest.raw;
                evicted += 1;
            }
            if evicted > 0 {
                inner.idx.chunks.drain(0..evicted);
            }
        }

        let plain_limit = self.store.plain_limit();
        if inner.plain && inner.chunk_raw + frame_size > plain_limit {
            // ADR-21: promote from plain to compressed chunk.
            inner.promoted = true;
            if inner.chunk_raw > 0 {
                if let Err(err) = self.rotate_locked(inner) {
                    self.drop_pending_locked(inner);
                    return Err(err);
                }
            } else if inner.file.is_some() {
                self.start_chunk_locked(inner, true)?;
            }
        }
        if inner.chunk_raw + frame_size > CHUNK_LIMIT && inner.chunk_raw > 0 {
            if let Err(err) = self.rotate_locked(inner) {
                self.drop_pending_locked(inner);
                return Err(err);
            }
        }

        inner.seq += 1;
        let seq = inner.seq;
        self.seq.store(seq, Ordering::Release);
        if inner.plain && inner.plain_blk < 0 {
            inner.plain_blk = inner.plain_img.len() as isize;
            inner.plain_img.extend_from_slice(&[0, 0, 0]);
        }
        let mut h = [0u8; 24];
        h[0] = VERSION;
        h[1] = stream;
        h[2] = flags;
        h[3] = 0;
        h[4..12].copy_from_slice(&seq.to_be_bytes());
        h[12..20].copy_from_slice(&ts_us.to_be_bytes());
        h[20..24].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        inner.plain_img.reserve(frame_size);
        inner.plain_img.extend_from_slice(&h);
        inner.plain_img.extend_from_slice(payload);

        inner.chunk_raw += frame_size;
        inner.total += frame_size as i64;
        inner.buffered += frame_size as i64;
        if !flush && !self.frame_sync {
            inner.pend_frames += 1;
            inner.pend_raw += frame_size;
            return Ok(FlushOutcome::default());
        }
        self.flush_locked(inner, frame_size)
    }

    fn flush_locked(
        &self,
        inner: &mut WriterInner,
        frame_size: usize,
    ) -> Result<FlushOutcome, LogStoreError> {
        let res = if inner.plain {
            self.flush_plain_locked(inner, false)
        } else if inner.plain_img.is_empty() {
            Ok(())
        } else if let (Some(enc), Some(file)) = (inner.enc.as_mut(), inner.file.as_ref()) {
            let r = enc.compress_stream_to_file(
                &inner.plain_img,
                zstd_safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_flush,
                file,
            );
            inner.plain_img.clear();
            if inner.plain_img.capacity() > ZSTD_OUT_MAX {
                inner.plain_img = Vec::new();
            }
            r
        } else {
            Err(io::Error::other("no active encoder"))
        };
        if let Err(err) = res {
            self.drop_pending_locked(inner);
            if frame_size > 0 {
                inner.chunk_raw = inner.chunk_raw.saturating_sub(frame_size);
                inner.total -= frame_size as i64;
                inner.buffered -= frame_size as i64;
            }
            // The file may hold part of a block, and the encoder has moved past
            // output that was never stored: nothing may follow in this chunk.
            // Capture continues in a new one.
            inner.enc = None;
            inner.file = None;
            self.index_abandoned_chunk_locked(inner);
            return Err(LogStoreError::Io(err));
        }
        inner.last_stored = inner.seq;
        let before = inner.unsynced;
        inner.unsynced += inner.pend_raw + frame_size;
        inner.pend_frames = 0;
        inner.pend_raw = 0;
        if self.frame_sync {
            return Ok(FlushOutcome {
                need_sync: true,
                mark_dirty: false,
            });
        }
        let need_sync = (inner.unsynced as i64) >= self.store.sync_max_dirty();
        let mark_dirty =
            !need_sync && (before == 0 || !self.dirty_registered.load(Ordering::Acquire));
        Ok(FlushOutcome {
            need_sync,
            mark_dirty,
        })
    }

    /// Fsyncs the open chunk file without holding `Writer::mu`.
    pub fn sync(&self) -> Result<(), LogStoreError> {
        let mut last_err = self.sync_mu.lock();
        let file = {
            let mut inner = self.mu.lock();
            if inner.closed || inner.file.is_none() || inner.unsynced == 0 {
                return match last_err.as_ref() {
                    Some(e) => Err(LogStoreError::Other(e.clone())),
                    None => Ok(()),
                };
            }
            let f = inner.file.clone().unwrap();
            inner.unsynced = 0;
            f
        };
        self.syncs.fetch_add(1, Ordering::Relaxed);
        match self.store.fsync_file(&file) {
            Ok(()) => {
                *last_err = None;
                self.sync_failing.store(false, Ordering::Relaxed);
                Ok(())
            }
            Err(err) => {
                let msg = err.to_string();
                *last_err = Some(msg.clone());
                {
                    let mut inner = self.mu.lock();
                    inner.sync_failures += 1;
                    inner.truncated = true;
                }
                self.store.sync_failures.fetch_add(1, Ordering::Relaxed);
                if !self.sync_failing.swap(true, Ordering::Relaxed) {
                    crate::log_error!(
                        "log fsync failed; recent output may not be durable",
                        "run" => self.run_id,
                        "error" => msg
                    );
                }
                Err(LogStoreError::Io(err))
            }
        }
    }

    fn close_inner(&self, take_sealed: bool) -> (Result<(), LogStoreError>, Option<SealedRun>, bool) {
        let mut inner = self.mu.lock();
        if inner.closed {
            let res = match inner.close_err.as_ref() {
                Some(e) => Err(LogStoreError::Other(e.clone())),
                None => Ok(()),
            };
            let sealed = if take_sealed && res.is_ok() {
                self.take_sealed_plain_locked(&mut inner)
            } else {
                None
            };
            let release_ref = !inner.lock_ref_released;
            inner.lock_ref_released = true;
            return (res, sealed, release_ref);
        }
        if inner.degraded {
            let _ = self.recover_locked(&mut inner, Instant::now());
            if inner.degraded {
                crate::log_error!(
                    "run finished with log output missing",
                    "run" => self.run_id,
                    "discarded_lines" => inner.dropped_frames,
                    "discarded_bytes" => inner.dropped_bytes,
                    "error" => inner.degraded_err.as_deref().unwrap_or("")
                );
            }
        }
        inner.closed = true;
        inner.saved_enc = None;
        inner.idx.final_flag = true;
        inner.idx.open = 0;
        let res = self.finish_chunk_locked(&mut inner);
        if let Err(ref e) = res {
            inner.close_err = Some(e.to_string());
        }
        let sealed = if take_sealed && res.is_ok() {
            self.take_sealed_plain_locked(&mut inner)
        } else {
            None
        };
        let release_ref = !inner.lock_ref_released;
        inner.lock_ref_released = true;
        (res, sealed, release_ref)
    }

    /// Closes this writer, writing the final index and releasing the writer's
    /// run-lock reference.
    pub fn close(&self) -> Result<(), LogStoreError> {
        let _lock = self.lock_run_timed();
        let (res, _, release_ref) = self.close_inner(false);
        if release_ref {
            let mut st = self.store.mu.lock();
            if let Some(entry) = st.run_locks.get_mut(&self.run_id) {
                entry.refs = entry.refs.saturating_sub(1);
                if entry.refs == 0 {
                    st.run_locks.remove(&self.run_id);
                }
            }
        }
        res
    }

    fn take_sealed_plain_locked(&self, inner: &mut WriterInner) -> Option<SealedRun> {
        if !inner.closed
            || inner.close_err.is_some()
            || inner.degraded
            || inner.dropped_frames > 0
            || inner.idx.chunks.len() != 1
        {
            return None;
        }
        let m = inner.idx.chunks[0].clone();
        if !m.plain || m.number != inner.chunk || inner.plain_out != inner.plain_img.len() {
            return None;
        }
        let image = std::mem::take(&mut inner.plain_img);
        Some(SealedRun {
            job: self.job.clone(),
            kind: self.kind.clone(),
            meta: m,
            image,
        })
    }

    /// Creates an incremental [`PipeParser`] for non-blocking / async pipe reads
    /// (`AsyncFd` in `executor.rs`, zero per-child OS threads).
    pub fn new_pipe_parser(&self, stream: Stream) -> PipeParser {
        PipeParser::new(stream, self.max_line)
    }

    /// Feeds one read chunk (and optional EOF) into `parser` and captures frames
    /// into this writer, flushing once per pipe read (or every
    /// `min(16 KiB, sync_max_dirty)` or per-frame in `frame_sync` mode).
    pub fn write_pipe_chunk(
        &self,
        parser: &mut PipeParser,
        chunk: &[u8],
        eof: bool,
    ) -> Result<(), LogStoreError> {
        if !chunk.is_empty() {
            parser.feed(self, chunk)?;
        }
        if eof {
            parser.finish(self)?;
        }
        Ok(())
    }

    /// Synchronously drains `r` into the log line by line (for tests & sync callers).
    pub fn pipe_from_reader(&self, stream: Stream, r: &mut impl Read) -> Result<(), LogStoreError> {
        let mut parser = self.new_pipe_parser(stream);
        let buf_len = if parser.limit + 1 < PIPE_READ_BUFFER {
            parser.limit + 1
        } else {
            PIPE_READ_BUFFER
        };
        let mut buf = vec![0u8; buf_len];
        loop {
            match r.read(&mut buf) {
                Ok(0) => {
                    parser.finish(self)?;
                    return Ok(());
                }
                Ok(n) => {
                    if let Err(err) = parser.feed(self, &buf[..n]) {
                        parser.flush_pending_on_err(self);
                        return Err(err);
                    }
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    parser.flush_pending_on_err(self);
                    return Err(LogStoreError::Io(e));
                }
            }
        }
    }

    /// Alias matching Go's `Writer.Pipe`.
    pub fn pipe(&self, stream: Stream, r: &mut impl Read) -> Result<(), LogStoreError> {
        self.pipe_from_reader(stream, r)
    }
}

/// Incremental line-framing accumulator for one pipe (stdout or stderr).
///
/// Designed for both Tokio `AsyncFd` non-blocking reads (zero per-child OS threads)
/// and synchronous `Writer::pipe_from_reader`. Splits on `\n`, strips trailing `\r`,
/// enforces `max_line` (`FLAG_TRUNCATED`), flags invalid UTF-8 (`FLAG_INVALID_UTF8`),
/// flags non-empty trailing partial lines on EOF (`FLAG_PARTIAL`), and batches
/// lock acquisitions, timestamps, and flushes per pipe read chunk.
pub struct PipeParser {
    stream: Stream,
    limit: usize,
    line: Vec<u8>,
    truncated: bool,
    /// `true` while every byte currently buffered in `self.line` is ASCII (<= 0x7f).
    /// Reset to `true` whenever `self.line` is cleared.
    line_ascii: bool,
    batched: usize,
}

impl PipeParser {
    pub fn new(stream: Stream, max_line: usize) -> Self {
        let limit = if max_line == 0 || max_line > MAX_FRAME_PAYLOAD {
            MAX_FRAME_PAYLOAD
        } else {
            max_line
        };
        Self {
            stream,
            limit,
            line: Vec::new(),
            truncated: false,
            line_ascii: true,
            batched: 0,
        }
    }

    #[inline]
    fn buffer_fragment(&mut self, frag: &[u8], chunk_ascii: bool) {
        if self.truncated || frag.is_empty() {
            return;
        }
        let remaining = self.limit.saturating_sub(self.line.len());
        if frag.len() > remaining {
            let slice = &frag[..remaining];
            self.line.extend_from_slice(slice);
            if !chunk_ascii && self.line_ascii {
                self.line_ascii = slice.is_ascii();
            }
            self.truncated = true;
        } else {
            self.line.extend_from_slice(frag);
            if !chunk_ascii && self.line_ascii {
                self.line_ascii = frag.is_ascii();
            }
        }
    }

    /// Processes an incoming chunk of bytes from the pipe.
    ///
    /// Acquires `OwnRunLockGuard` + `Writer::mu` ONCE per read chunk (releasing
    /// cleanly only if `frame_sync` or `sync_max_dirty` requires a mid-chunk
    /// `w.sync()`), scans `\n` with SIMD `memchr`, skips `from_utf8` on ASCII
    /// inputs, and captures Unix epoch microseconds once per batch.
    pub fn feed(&mut self, w: &Writer, data: &[u8]) -> Result<(), LogStoreError> {
        if data.is_empty() {
            return Ok(());
        }
        let chunk_ascii = data.is_ascii();
        let Some(mut next_nl) = memchr::memchr(b'\n', data) else {
            // No complete line in this chunk: buffer without locking `w`.
            self.buffer_fragment(data, chunk_ascii);
            return Ok(());
        };

        let max_dirty = w.store.sync_max_dirty().max(1) as usize;
        let batch_limit = PIPE_READ_BUFFER.min(max_dirty);
        let ts_us = now_unix_us();
        let frame_sync = w.frame_sync;
        let mut rem = data;

        loop {
            let (out, err, resume_nl) = {
                let _run_guard = w.lock_run_timed();
                let mut inner = w.lock_mu_timed();
                let mut out = FlushOutcome::default();
                let mut err: Option<LogStoreError> = None;
                let mut resume_nl: Option<usize> = None;

                loop {
                    let frag = &rem[..next_nl];
                    rem = &rem[next_nl + 1..];
                    let after_nl = memchr::memchr(b'\n', rem);
                    let more_lines_in_chunk = after_nl.is_some();

                    let capture_res = if self.line.is_empty()
                        && !self.truncated
                        && frag.len() <= self.limit
                    {
                        // Fast path: whole line is inside `data` without copying.
                        let payload = frag.strip_suffix(b"\r").unwrap_or(frag);
                        let mut flags: Flags = 0;
                        if !chunk_ascii
                            && !payload.is_ascii()
                            && std::str::from_utf8(payload).is_err()
                        {
                            flags |= FLAG_INVALID_UTF8;
                        }
                        self.batched += payload.len() + 24;
                        let flush =
                            frame_sync || !more_lines_in_chunk || self.batched >= batch_limit;
                        if flush {
                            self.batched = 0;
                        }
                        w.capture_locked(&mut inner, self.stream, payload, flags, flush, ts_us)
                    } else {
                        self.buffer_fragment(frag, chunk_ascii);
                        if self.line.last() == Some(&b'\r') {
                            self.line.pop();
                        }
                        let mut flags: Flags = 0;
                        if self.truncated {
                            flags |= FLAG_TRUNCATED;
                        }
                        if !self.line_ascii && std::str::from_utf8(&self.line).is_err() {
                            flags |= FLAG_INVALID_UTF8;
                        }
                        self.batched += self.line.len() + 24;
                        let flush =
                            frame_sync || !more_lines_in_chunk || self.batched >= batch_limit;
                        if flush {
                            self.batched = 0;
                        }
                        let r = w.capture_locked(
                            &mut inner,
                            self.stream,
                            &self.line,
                            flags,
                            flush,
                            ts_us,
                        );
                        self.line.clear();
                        if self.line.capacity() > PIPE_READ_BUFFER {
                            self.line = Vec::new();
                        }
                        self.truncated = false;
                        self.line_ascii = true;
                        r
                    };

                    match capture_res {
                        Ok(o) => {
                            out.merge(o);
                            if let Some(pos) = after_nl {
                                if out.need_sync {
                                    // Release locks before running `w.sync()`, then resume `rem`.
                                    resume_nl = Some(pos);
                                    break;
                                }
                                next_nl = pos;
                            } else {
                                break;
                            }
                        }
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                }

                (out, err, resume_nl)
            };

            if out.need_sync {
                let _ = w.sync();
            } else if out.mark_dirty {
                w.register_dirty();
            }
            if let Some(e) = err {
                return Err(e);
            }
            if let Some(pos) = resume_nl {
                next_nl = pos;
                continue;
            }
            break;
        }

        // Trailing fragment without newline: buffer up to `limit` for next read or EOF.
        self.buffer_fragment(rem, chunk_ascii);
        Ok(())
    }

    /// Completes the pipe at EOF, emitting any buffered partial line with `FLAG_PARTIAL`
    /// and flushing any pending frames.
    pub fn finish(&mut self, w: &Writer) -> Result<(), LogStoreError> {
        if !self.line.is_empty() {
            if self.line.last() == Some(&b'\r') {
                self.line.pop();
            }
            let mut flags: Flags = FLAG_PARTIAL;
            if self.truncated {
                flags |= FLAG_TRUNCATED;
            }
            if !self.line_ascii && std::str::from_utf8(&self.line).is_err() {
                flags |= FLAG_INVALID_UTF8;
            }
            self.batched = 0;
            let res = w.capture(self.stream, &self.line, flags, true);
            self.line.clear();
            if self.line.capacity() > PIPE_READ_BUFFER {
                self.line = Vec::new();
            }
            self.truncated = false;
            self.line_ascii = true;
            return res;
        }
        if self.batched > 0 {
            self.batched = 0;
            w.flush_pending();
        }
        Ok(())
    }

    /// Flushes any buffered pending frames when the underlying pipe fails mid-read.
    pub fn flush_pending_on_err(&mut self, w: &Writer) {
        if self.batched > 0 {
            self.batched = 0;
            w.flush_pending();
        }
    }
}

// ============================================================================
// Helpers & Lazy Idle-Reaping SyncPool
// ============================================================================

enum SyncWork {
    Writers {
        items: Vec<Arc<Writer>>,
    },
    SealedFiles {
        store: Arc<Store>,
        items: Vec<SealedFileItem>,
        root_dirty: AtomicBool,
        extra_dirs: Mutex<HashSet<PathBuf>>,
        first_err: Mutex<Option<String>>,
    },
    Dirs {
        store: Arc<Store>,
        items: Vec<SyncDirTarget>,
        first_err: Mutex<Option<String>>,
    },
    ForeignMoves {
        store: Arc<Store>,
        items: Vec<PathBuf>,
        first_err: Mutex<Option<io::Error>>,
    },
}

impl SyncWork {
    fn len(&self) -> usize {
        match self {
            SyncWork::Writers { items } => items.len(),
            SyncWork::SealedFiles { items, .. } => items.len(),
            SyncWork::Dirs { items, .. } => items.len(),
            SyncWork::ForeignMoves { items, .. } => items.len(),
        }
    }

    fn execute(&self, idx: usize) {
        match self {
            SyncWork::Writers { items } => {
                let _ = items[idx].sync();
            }
            SyncWork::SealedFiles {
                store,
                items,
                root_dirty,
                extra_dirs,
                first_err,
            } => {
                let item = &items[idx];
                let ok = match store.open_sealed_file(item) {
                    Ok(f) => {
                        if let Err(err) = store.fsync_file(&f) {
                            store.record_seal_sync_fail(first_err, err);
                            false
                        } else {
                            true
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => false,
                    Err(err) => {
                        store.record_seal_sync_fail(first_err, err);
                        false
                    }
                };
                match item {
                    SealedFileItem::BufferChunk { run_id, number } => {
                        store
                            .sync_mu
                            .lock()
                            .unsynced_seals
                            .remove(&SealKey::BufferChunk(run_id.clone(), *number));
                        if ok {
                            root_dirty.store(true, Ordering::Relaxed);
                        }
                    }
                    SealedFileItem::BufferIndex(_) => {
                        if ok {
                            root_dirty.store(true, Ordering::Relaxed);
                        }
                    }
                    SealedFileItem::ArchiveFile(path) => {
                        store
                            .sync_mu
                            .lock()
                            .unsynced_seals
                            .remove(&SealKey::ArchiveFile(path.clone()));
                        if ok {
                            if let Some(parent) = path.parent() {
                                extra_dirs.lock().insert(parent.to_path_buf());
                            }
                        }
                    }
                }
            }
            SyncWork::Dirs {
                store,
                items,
                first_err,
            } => {
                let res = match &items[idx] {
                    SyncDirTarget::Root => store.sync_root_dir(),
                    SyncDirTarget::Dir(dir) => sync_dir(dir),
                };
                if let Err(err) = res {
                    if err.kind() != ErrorKind::NotFound {
                        store.record_seal_sync_fail(first_err, err);
                    }
                }
            }
            SyncWork::ForeignMoves {
                store,
                items,
                first_err,
            } => {
                let res = File::open(&items[idx]).and_then(|f| store.fsync_file(&f));
                if let Err(e) = res {
                    let mut g = first_err.lock();
                    if g.is_none() {
                        *g = Some(e);
                    }
                }
            }
        }
    }
}

struct SyncJob {
    work: SyncWork,
    next: AtomicUsize,
    remaining: AtomicUsize,
    done_mu: Mutex<bool>,
    done_cond: Condvar,
}

impl SyncJob {
    fn new(work: SyncWork) -> Arc<Self> {
        let len = work.len();
        Arc::new(Self {
            work,
            next: AtomicUsize::new(0),
            remaining: AtomicUsize::new(len),
            done_mu: Mutex::new(len == 0),
            done_cond: Condvar::new(),
        })
    }

    /// Steals and executes items until none remain. An RAII guard decrements
    /// `remaining` per item so an unwinding panic can never hang `wait_done()`.
    fn drain(&self) {
        let len = self.work.len();
        loop {
            let idx = self.next.fetch_add(1, Ordering::Relaxed);
            if idx >= len {
                return;
            }
            struct ItemGuard<'a>(&'a SyncJob);
            impl Drop for ItemGuard<'_> {
                fn drop(&mut self) {
                    if self.0.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                        let mut done = self.0.done_mu.lock();
                        *done = true;
                        self.0.done_cond.notify_all();
                    }
                }
            }
            let _guard = ItemGuard(self);
            self.work.execute(idx);
        }
    }

    fn wait_done(&self) {
        let mut done = self.done_mu.lock();
        while !*done {
            self.done_cond.wait(&mut done);
        }
    }
}

struct SyncPoolState {
    jobs: VecDeque<Arc<SyncJob>>,
    live_helpers: usize,
    idle_helpers: usize,
    stopped: bool,
    handles: Vec<JoinHandle<()>>,
}

struct SyncPoolInner {
    max_helpers: usize,
    stack_size: usize,
    mu: Mutex<SyncPoolState>,
    cond: Condvar,
}

/// 100%-safe, lazy, idle-reaping thread pool for parallel group-sync fsyncs.
///
/// Replaces per-pass `std::thread::scope` thread creation:
/// - Caller thread always acts as worker #0, so `items.len() <= 1` executes
///   inline with zero mutex locks and zero helper wakeups.
/// - Up to `max_helpers` helper threads spawn lazily on multi-item
///   passes and automatically exit after `SYNC_POOL_IDLE_TIMEOUT` idle,
///   preserving zero idle threads and 0 ctxsw/s on idle daemons.
struct SyncPool {
    inner: Arc<SyncPoolInner>,
}

impl SyncPool {
    fn new(max_helpers: usize, stack_size: usize) -> Self {
        Self {
            inner: Arc::new(SyncPoolInner {
                max_helpers,
                stack_size,
                mu: Mutex::new(SyncPoolState {
                    jobs: VecDeque::new(),
                    live_helpers: 0,
                    idle_helpers: 0,
                    stopped: false,
                    handles: Vec::new(),
                }),
                cond: Condvar::new(),
            }),
        }
    }

    fn run(&self, work: SyncWork) -> Arc<SyncJob> {
        let len = work.len();
        let job = SyncJob::new(work);
        if len <= 1 {
            if len == 1 {
                job.drain();
            }
            return job;
        }

        let max_helpers = self.inner.max_helpers;
        let helpers_wanted = (len - 1).min(max_helpers);
        let mut submitted = false;
        {
            let mut st = self.inner.mu.lock();
            if !st.stopped {
                st.handles.retain(|h| !h.is_finished());
                st.jobs.push_back(Arc::clone(&job));
                submitted = true;
                let need_spawn = helpers_wanted
                    .saturating_sub(st.idle_helpers)
                    .min(max_helpers.saturating_sub(st.live_helpers));
                for _ in 0..need_spawn {
                    let inner = Arc::clone(&self.inner);
                    if let Ok(handle) = thread::Builder::new()
                        .name("minicrond-log-fsync".to_string())
                        .stack_size(self.inner.stack_size)
                        .spawn(move || sync_pool_worker(inner))
                    {
                        st.live_helpers += 1;
                        st.handles.push(handle);
                    } else {
                        break;
                    }
                }
                if helpers_wanted == 1 {
                    self.inner.cond.notify_one();
                } else {
                    self.inner.cond.notify_all();
                }
            }
        }

        // Caller always participates as worker #0.
        job.drain();
        job.wait_done();

        if submitted {
            let mut st = self.inner.mu.lock();
            st.jobs.retain(|j| !Arc::ptr_eq(j, &job));
        }
        job
    }

    /// Tells the helpers to exit and returns them for joining.
    fn stop(&self) -> Vec<JoinHandle<()>> {
        let mut st = self.inner.mu.lock();
        st.stopped = true;
        self.inner.cond.notify_all();
        std::mem::take(&mut st.handles)
    }
}

/// Joins `threads`, or detaches the ones still running when `cancel` triggers.
fn join_unless_canceled(
    threads: impl IntoIterator<Item = JoinHandle<()>>,
    cancel: Option<&CancellationToken>,
) {
    for handle in threads {
        while cancel.is_some() && !handle.is_finished() {
            if is_canceled(cancel) {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        if cancel.is_none() || handle.is_finished() {
            let _ = handle.join();
        }
    }
}

fn sync_pool_worker(inner: Arc<SyncPoolInner>) {
    struct HelperGuard<'a>(&'a SyncPoolInner);
    impl Drop for HelperGuard<'_> {
        fn drop(&mut self) {
            let mut st = self.0.mu.lock();
            st.live_helpers = st.live_helpers.saturating_sub(1);
        }
    }
    let _guard = HelperGuard(&inner);

    loop {
        let job = {
            let mut st = inner.mu.lock();
            loop {
                while let Some(front) = st.jobs.front() {
                    if front.next.load(Ordering::Relaxed) >= front.work.len() {
                        st.jobs.pop_front();
                    } else {
                        break;
                    }
                }
                if let Some(front) = st.jobs.front() {
                    break Arc::clone(front);
                }
                if st.stopped {
                    return;
                }
                st.idle_helpers += 1;
                let wait_res = inner.cond.wait_for(&mut st, SYNC_POOL_IDLE_TIMEOUT);
                st.idle_helpers = st.idle_helpers.saturating_sub(1);
                if wait_res.timed_out() && st.jobs.is_empty() {
                    return;
                }
            }
        };
        job.drain();
    }
}

fn measure_dir_bytes(dir: &Path) -> i64 {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0i64;
    let mut dirs_seen = 0usize;
    for entry in entries.flatten() {
        if dirs_seen >= MAX_ARCHIVE_STAT_DIRS {
            break;
        }
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_file() {
            if let Ok(m) = entry.metadata() {
                total += m.len() as i64;
            }
        } else if ft.is_dir() {
            dirs_seen += 1;
            if let Ok(sub) = fs::read_dir(entry.path()) {
                for f in sub.flatten() {
                    if let Ok(m) = f.metadata() {
                        if m.is_file() {
                            total += m.len() as i64;
                        }
                    }
                }
            }
        }
    }
    total
}

fn sync_timer_loop(weak: Weak<Store>, prev: Option<JoinHandle<()>>) {
    if let Some(h) = prev {
        let _ = h.join();
    }
    loop {
        let Some(store) = weak.upgrade() else {
            return;
        };
        {
            let mut st = store.sync_mu.lock();
            loop {
                if st.stopped {
                    return;
                }
                match st.deadline {
                    None => {
                        if let Some(idle_exit) = store.sync_timer_idle_exit() {
                            let res = store.sync_cond.wait_for(&mut st, idle_exit);
                            if res.timed_out()
                                && !st.stopped
                                && st.deadline.is_none()
                                && st.dirty.is_empty()
                                && st.sealed.is_empty()
                            {
                                st.timer_spawned = false;
                                return;
                            }
                        } else {
                            // Idle: sleep indefinitely on Condvar — zero CPU, zero wakeups.
                            store.sync_cond.wait(&mut st);
                        }
                    }
                    Some(dl) => {
                        if Instant::now() >= dl {
                            st.deadline = None;
                            break;
                        }
                        store.sync_cond.wait_until(&mut st, dl);
                    }
                }
            }
        }
        store.timer_flush();
    }
}

fn join_workers_with_cancel(
    workers: Vec<JoinHandle<()>>,
    cancel: Option<&CancellationToken>,
    on_cancel: impl Fn(),
) -> bool {
    let Some(tok) = cancel else {
        for h in workers {
            let _ = h.join();
        }
        return false;
    };
    let done = Arc::new((Mutex::new(false), Condvar::new()));
    let done_bg = Arc::clone(&done);
    let joiner = thread::Builder::new()
        .name("minicrond-archiver-join".to_string())
        .spawn(move || {
            for h in workers {
                let _ = h.join();
            }
            let (m, cv) = &*done_bg;
            *m.lock() = true;
            cv.notify_all();
        })
        .expect("spawn archiver joiner");

    let (m, cv) = &*done;
    let mut finished = m.lock();
    let mut timed_out = false;
    while !*finished {
        if tok.is_cancelled() {
            timed_out = true;
            drop(finished);
            on_cancel();
            break;
        }
        cv.wait_for(&mut finished, Duration::from_millis(20));
    }
    let _ = joiner.join();
    timed_out
}

fn read_orphan_index(base: &Path) -> Result<(Index, HashMap<i32, ChunkMeta>), LogStoreError> {
    let mut sealed = HashMap::new();
    let b = match fs::read(index_path(base)) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok((Index::default(), sealed)),
        Err(e) => return Err(LogStoreError::Other(format!("read orphan log index: {e}"))),
    };
    if b.is_empty() {
        return Ok((Index::default(), sealed));
    }
    let idx: Index = serde_json::from_slice(&b)
        .map_err(|e| LogStoreError::Other(format!("decode orphan log index: {e}")))?;
    if idx.version != VERSION as i32 {
        return Err(LogStoreError::Other(format!(
            "unsupported orphan log index version {}",
            idx.version
        )));
    }
    for m in &idx.chunks {
        if m.number <= 0 || m.first == 0 || m.last < m.first || m.bytes < 0 || m.raw < 0 {
            return Err(LogStoreError::Other(format!(
                "invalid orphan log chunk {} metadata",
                m.number
            )));
        }
        if sealed.insert(m.number, m.clone()).is_some() {
            return Err(LogStoreError::Other(format!(
                "duplicate orphan log chunk {}",
                m.number
            )));
        }
    }
    Ok((idx, sealed))
}

fn write_stub_index(base: &Path, orig: &Index, open: i32) -> io::Result<()> {
    let mut idx = orig.clone();
    idx.version = VERSION as i32;
    idx.chunks.clear();
    idx.open = open;
    let b = serde_json::to_vec(&idx).map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
    let tmp = index_tmp_path(base);
    {
        let mut f = open_0600_create_trunc(&tmp)?;
        f.write_all(&b)?;
    }
    fs::rename(&tmp, index_path(base))
}

fn join_errs(errs: Vec<String>) -> Option<String> {
    if errs.is_empty() {
        None
    } else {
        Some(errs.join("; "))
    }
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store").field("root", &self.root).finish()
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{KIND_JOB, KIND_WORKER};
    use crate::sqlite;
    use chrono::TimeZone;
    use tempfile::TempDir;

    fn open_store_with_db() -> (TempDir, Arc<Store>, Arc<LogDb>) {
        let dir = TempDir::new().unwrap();
        let ldb = LogDb::open(dir.path(), sqlite::Options::default()).unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        store.attach_db(Some(Arc::clone(&ldb)));
        (dir, store, ldb)
    }

    fn payload_bytes(n: usize) -> Vec<u8> {
        // Pseudo-incompressible-ish mixed ASCII pattern that still compresses nicely.
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(b'a' + ((i.wrapping_mul(31) ^ (i >> 3)) % 26) as u8);
        }
        out
    }

    fn random_incompressible(n: usize, seed: u64) -> Vec<u8> {
        let mut x = seed | 1;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push((x & 0xff) as u8);
        }
        out
    }

    #[test]
    fn binary_frame_encode_decode_and_json_format() {
        let ts = Utc
            .with_ymd_and_hms(2026, 11, 15, 12, 34, 56)
            .unwrap()
            + chrono::Duration::microseconds(123_456);
        let frame = Frame {
            sequence: 42,
            timestamp: ts,
            stream: STDERR,
            flags: FLAG_PARTIAL | FLAG_TRUNCATED,
            payload: b"hello world".to_vec(),
        };

        let mut raw = Vec::new();
        encode_frame(&mut raw, &frame).unwrap();
        assert_eq!(raw.len(), 24 + 11);
        assert_eq!(raw[0], VERSION);
        assert_eq!(raw[1], STDERR);
        assert_eq!(raw[2], FLAG_PARTIAL | FLAG_TRUNCATED);
        assert_eq!(raw[3], 0);
        assert_eq!(u64::from_be_bytes(raw[4..12].try_into().unwrap()), 42);
        assert_eq!(
            i64::from_be_bytes(raw[12..20].try_into().unwrap()),
            ts.timestamp_micros()
        );
        assert_eq!(u32::from_be_bytes(raw[20..24].try_into().unwrap()), 11);
        assert_eq!(&raw[24..], b"hello world");

        let mut appended = Vec::new();
        append_frame(&mut appended, &frame);
        assert_eq!(raw, appended);

        let mut cur = Cursor::new(&raw);
        let decoded = decode_frame(&mut cur).unwrap().unwrap();
        assert_eq!(decoded, frame);
        assert!(decode_frame(&mut cur).unwrap().is_none());

        // Torn header -> UnexpectedEof.
        let mut torn_hdr = Cursor::new(&raw[..10]);
        let err = decode_frame(&mut torn_hdr).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);

        // Torn payload -> UnexpectedEof.
        let mut torn_pay = Cursor::new(&raw[..27]);
        let err = decode_frame(&mut torn_pay).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);

        // JSON format must match Go logstore.Frame exactly.
        let json = serde_json::to_string(&frame).unwrap();
        assert_eq!(
            json,
            r#"{"sequence":42,"timestamp":"2026-11-15T12:34:56.123456Z","stream":2,"flags":5,"payload":"aGVsbG8gd29ybGQ="}"#
        );
        let roundtrip: Frame = serde_json::from_str(&json).unwrap();
        assert_eq!(roundtrip, frame);

        // Empty payload marshals as "" (not null), matching Go non-nil empty []byte.
        let empty = Frame {
            sequence: 1,
            timestamp: ts,
            stream: STDOUT,
            flags: 0,
            payload: Vec::new(),
        };
        let ej = serde_json::to_string(&empty).unwrap();
        assert!(ej.contains(r#""payload":"""#), "got {ej}");
    }

    #[test]
    fn valid_run_id_and_flat_layout_discovery() {
        assert!(valid_run_id("run-123_abc"));
        assert!(!valid_run_id(""));
        assert!(!valid_run_id("a.b"));
        assert!(!valid_run_id("a/b"));
        assert!(!valid_run_id("a\\b"));
        assert!(!valid_run_id(".quarantine"));

        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        assert!(store.open("bad.id", "j", KIND_JOB, WriterOptions::default()).is_err());

        let w = store
            .open("run1", "job1", KIND_JOB, WriterOptions::default())
            .unwrap();
        w.write(STDOUT, b"line 1", 0).unwrap();
        w.write(STDERR, b"line 2", 0).unwrap();
        store.close("run1").unwrap();

        // Flat layout: logs/run1.json and logs/run1.000001.zst, NO directory logs/run1/.
        let base = store.base("run1");
        assert!(!base.is_dir());
        assert!(index_path(&base).is_file());
        assert!(chunk_path(&base, 1).is_file());

        // Plain chunk is valid zstd decodable by standard zstd::decode_all!
        let plain_bytes = fs::read(chunk_path(&base, 1)).unwrap();
        assert!(plain_bytes.starts_with(&PLAIN_FRAME_HEADER));
        let decoded_stream = zstd::decode_all(Cursor::new(&plain_bytes)).unwrap();
        let mut cur = Cursor::new(&decoded_stream);
        let f1 = decode_frame(&mut cur).unwrap().unwrap();
        let f2 = decode_frame(&mut cur).unwrap().unwrap();
        assert!(decode_frame(&mut cur).unwrap().is_none());
        assert_eq!(f1.payload, b"line 1");
        assert_eq!(f2.payload, b"line 2");
        assert_eq!(plain_records(&plain_bytes).unwrap().as_ref(), decoded_stream.as_slice());

        // Index JSON matches Go schema.
        let idx_raw: serde_json::Value =
            serde_json::from_slice(&fs::read(index_path(&base)).unwrap()).unwrap();
        assert_eq!(idx_raw["version"], 1);
        assert_eq!(idx_raw["job"], "job1");
        assert_eq!(idx_raw["kind"], KIND_JOB);
        assert_eq!(idx_raw["final"], true);
        assert_eq!(idx_raw["chunks"][0]["plain"], true);

        // Raw output formatting.
        let mut raw_out = Vec::new();
        store.raw("run1", &mut raw_out, None).unwrap();
        assert_eq!(String::from_utf8(raw_out).unwrap(), "line 1\n[err] line 2\n");

        // Delete removes chunk and index cleanly.
        store.delete("run1", None).unwrap();
        assert!(!index_path(&base).exists());
        assert!(!chunk_path(&base, 1).exists());
    }

    #[test]
    fn adaptive_plain_to_zstd_promotion_and_checkpoint_encoder_release() {
        let (_dir, store, ldb) = open_store_with_db();
        store.plain_limit.store(512, Ordering::Relaxed);

        let w = store
            .open("worker1", "w", KIND_WORKER, WriterOptions::default())
            .unwrap();
        // Under 512 bytes: stays plain with NO zstd encoder allocated.
        w.write(STDOUT, &vec![b'a'; 100], 0).unwrap();
        {
            let inner = w.mu.lock();
            assert!(inner.plain);
            assert!(inner.enc.is_none());
            assert!(!inner.promoted);
            assert_eq!(inner.chunk, 1);
        }

        // Crossing plain_limit promotes to compressed chunk 2 and allocates encoder.
        w.write(STDOUT, &vec![b'b'; 500], 0).unwrap();
        {
            let inner = w.mu.lock();
            assert!(!inner.plain);
            assert!(inner.enc.is_some());
            assert!(inner.promoted);
            assert_eq!(inner.chunk, 2);
            assert_eq!(inner.idx.chunks.len(), 1);
            assert!(inner.idx.chunks[0].plain);
        }

        // Worker checkpoint (`flush_active`) archives chunks 1..=2, resets promoted=false,
        // switches chunk 3 back to plain, and releases the zstd encoder!
        store.flush_active(None).unwrap();
        {
            let inner = w.mu.lock();
            assert!(inner.plain);
            assert!(inner.enc.is_none());
            assert!(inner.saved_enc.is_none());
            assert!(!inner.promoted);
            assert_eq!(inner.chunk, 3);
            assert!(inner.idx.chunks.is_empty());
        }

        // Both archived chunks are readable merged with new live chunk 3 output!
        w.write(STDOUT, b"after checkpoint", 0).unwrap();
        let frames = store.read("worker1", 0, 100, None).unwrap();
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0].payload, vec![b'a'; 100]);
        assert_eq!(frames[1].payload, vec![b'b'; 500]);
        assert_eq!(frames[2].payload, b"after checkpoint");

        // Verify chunk 1 was compressed at archive time (plain -> zstd smaller than plain).
        let mut archived_count = 0;
        ldb.each_chunk::<LogDbError, _>("worker1", 0, None, |c| {
            archived_count += 1;
            if c.number == 1 {
                assert!(c.blob.len() < 100 + 24 + 9); // compressed 100 'a's is tiny!
            }
            Ok(true)
        })
        .unwrap();
        assert_eq!(archived_count, 2);

        store.close("worker1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn pipe_parser_batching_flags_truncation_invalid_utf8_and_partial() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        let w = store
            .open(
                "pipe1",
                "j",
                KIND_JOB,
                WriterOptions {
                    max_line: 10,
                    ..Default::default()
                },
            )
            .unwrap();

        // Feed incremental chunks simulating non-blocking AsyncFd pipe reads.
        let mut parser = w.new_pipe_parser(STDOUT);
        // Line 1: CRLF, Line 2: >10 bytes truncated, Line 3: invalid UTF-8, Line 4: split across reads + partial EOF
        w.write_pipe_chunk(&mut parser, b"hello\r\n0123456789abcdef\n", false)
            .unwrap();
        w.write_pipe_chunk(&mut parser, &[0xff, 0xfe, b'\n', b'p', b'a'], false)
            .unwrap();
        w.write_pipe_chunk(&mut parser, b"rt", true).unwrap();

        let frames = store.read("pipe1", 0, 100, None).unwrap();
        assert_eq!(frames.len(), 4);
        assert_eq!(frames[0].payload, b"hello");
        assert_eq!(frames[0].flags, 0);
        assert_eq!(frames[1].payload, b"0123456789");
        assert_eq!(frames[1].flags, FLAG_TRUNCATED);
        assert_eq!(frames[2].payload, vec![0xff, 0xfe]);
        assert_eq!(frames[2].flags, FLAG_INVALID_UTF8);
        assert_eq!(frames[3].payload, b"part");
        assert_eq!(frames[3].flags, FLAG_PARTIAL);

        // Also test synchronous `pipe_from_reader`.
        let mut reader = Cursor::new(b"sync1\nsync2\r\ntail".as_slice());
        w.pipe_from_reader(STDERR, &mut reader).unwrap();
        let after4 = store.read("pipe1", 4, 100, None).unwrap();
        assert_eq!(after4.len(), 3);
        assert_eq!(after4[0].stream, STDERR);
        assert_eq!(after4[0].payload, b"sync1");
        assert_eq!(after4[1].payload, b"sync2");
        assert_eq!(after4[2].payload, b"tail");
        assert_eq!(after4[2].flags, FLAG_PARTIAL);

        let (_bytes, truncated) = w.stats();
        assert!(truncated);
        store.close("pipe1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn degraded_capture_and_lazy_recovery() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        store
            .capture_retry_min_ns
            .store(Duration::from_millis(10).as_nanos() as i64, Ordering::Relaxed);
        store
            .capture_retry_max_ns
            .store(Duration::from_millis(20).as_nanos() as i64, Ordering::Relaxed);

        // A file in the way of the first chunk makes opening the log fail.
        let in_the_way = store.root.join("deg1.000001.zst");
        fs::write(&in_the_way, b"").unwrap();
        let w = store.open_deferred("deg1", "j", KIND_JOB, WriterOptions::default());
        assert!(store.active("deg1").is_some());
        assert_eq!(store.capture_failures(), 0);
        w.start();
        fs::remove_file(&in_the_way).unwrap();
        assert_eq!(store.capture_failures(), 1);
        assert!(w.capture_status().degraded);

        // Writes while degraded before retry window are discarded without returning error.
        w.capture(STDOUT, b"lost 1", 0, true).unwrap();
        w.capture(STDOUT, b"lost 2", 0, true).unwrap();
        let st = w.capture_status();
        assert_eq!(st.dropped_frames, 2);
        assert_eq!(st.dropped_bytes, (6 + 24) * 2);

        // Direct `write` while degraded returns NoChunk.
        assert!(w.write(SYSTEM, b"sys", 0).unwrap_err().is_no_chunk());

        // Diagnostics sees the degraded run.
        let cap_diag = store.capture_diagnostics();
        assert_eq!(cap_diag.degraded, 1);
        assert_eq!(cap_diag.degraded_runs.len(), 1);
        assert_eq!(cap_diag.degraded_runs[0].run_id, "deg1");
        assert_eq!(cap_diag.dropped_frames, 2);

        // After retry delay elapses, next capture recovers, emits system summary frame,
        // and stores the new line!
        thread::sleep(Duration::from_millis(25));
        w.capture(STDOUT, b"recovered line", 0, true).unwrap();
        let st = w.capture_status();
        assert!(!st.degraded);
        assert_eq!(st.dropped_frames, 2);

        let frames = store.read("deg1", 0, 100, None).unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].stream, SYSTEM);
        assert_eq!(frames[0].flags, FLAG_TRUNCATED);
        assert!(
            String::from_utf8_lossy(&frames[0].payload)
                .contains("log capture recovered: 2 lines (60 bytes)"),
            "got {:?}",
            String::from_utf8_lossy(&frames[0].payload)
        );
        assert_eq!(frames[1].stream, STDOUT);
        assert_eq!(frames[1].payload, b"recovered line");

        store.close("deg1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn log_max_drop_new_and_drop_old() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();

        // drop_new
        let w_new = store
            .open(
                "dn",
                "j",
                KIND_JOB,
                WriterOptions {
                    max_bytes: 100,
                    drop_new: true,
                    ..Default::default()
                },
            )
            .unwrap();
        w_new.write(STDOUT, b"0123456789", 0).unwrap(); // 34 bytes
        w_new.write(STDOUT, b"0123456789", 0).unwrap(); // 68 bytes
        w_new.write(STDOUT, b"0123456789", 0).unwrap(); // 102 > 100 -> dropped!
        let (total, trunc) = w_new.stats();
        assert_eq!(total, 68);
        assert!(trunc);
        let frames = store.read("dn", 0, 100, None).unwrap();
        assert_eq!(frames.len(), 2);
        store.close("dn").unwrap();

        // drop_old
        let w_old = store
            .open(
                "do",
                "j",
                KIND_JOB,
                WriterOptions {
                    max_bytes: 100,
                    drop_new: false,
                    ..Default::default()
                },
            )
            .unwrap();
        w_old.write(STDOUT, b"first_line_payload_1", 0).unwrap(); // 44 bytes (chunk 1)
        w_old.write(STDOUT, b"second_line_payload2", 0).unwrap(); // 88 bytes (chunk 1)
        w_old.write(STDOUT, b"third_line_payload_3", 0).unwrap(); // rotates & evicts chunk 1!
        let (_total, trunc) = w_old.stats();
        assert!(trunc);
        let frames = store.read("do", 0, 100, None).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, b"third_line_payload_3");
        assert_eq!(frames[0].sequence, 3);
        store.close("do").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn group_sync_and_archive_on_group_sync_in_memory_handoff() {
        let (_dir, store, ldb) = open_store_with_db();
        let sync_count = Arc::new(AtomicI64::new(0));
        let sc = Arc::clone(&sync_count);
        *store.sync_file_hook.write() = Some(Arc::new(move |f: &File| {
            sc.fetch_add(1, Ordering::Relaxed);
            f.sync_all()
        }));
        store.set_group_sync(Duration::from_millis(80), 1 << 20);
        store.start_archiver();

        // Seal 5 short plain runs: archiver lingers, then group sync wakes
        // archiver FIRST, archives all 5 in one multi-run tx from memory images,
        // deletes their buffers, and calls drop_seals so 0 buffer fsyncs happen!
        for i in 0..5 {
            let id = format!("short{i}");
            let w = store.open(&id, "j", KIND_JOB, WriterOptions::default()).unwrap();
            w.write(STDOUT, format!("hello {i}").as_bytes(), 0).unwrap();
            store.seal(&id).unwrap();
        }

        // Wait for group-sync pass to trigger archive-on-group-sync.
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if ldb.stats().unwrap().runs == 5 && store.archive_backlog() == 0 {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }

        assert_eq!(ldb.stats().unwrap().runs, 5);
        assert_eq!(store.archived_from_image.load(Ordering::Relaxed), 5);
        // Because archiver committed & deleted all 5 buffers before group sync fsynced,
        // ZERO sealed buffer files were fsynced!
        assert_eq!(sync_count.load(Ordering::Relaxed), 0);

        for i in 0..5 {
            let frames = store.read(&format!("short{i}"), 0, 10, None).unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].payload, format!("hello {i}").as_bytes());
        }

        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn file_chunk_archive_commit_before_rename_and_sweep() {
        let (_dir, store, ldb) = open_store_with_db();
        // Shrink plain_limit and file_chunk_min so a small incompressible chunk
        // takes the ADR-20 external file path under `log-archive/<run>/`.
        store.plain_limit.store(256, Ordering::Relaxed);
        store.file_chunk_min.store(1024, Ordering::Relaxed);

        let w = store
            .open("big1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        // First write promotes immediately to compressed chunk 1 with >1 KiB incompressible data.
        let data = random_incompressible(4096, 12345);
        w.write(STDOUT, &data, 0).unwrap();
        store.close("big1").unwrap();

        // Archived as an external file chunk!
        let file_chunks = ldb.file_chunks("big1").unwrap();
        assert!(file_chunks.contains(&1), "expected chunk 1 in log-archive/");
        assert!(ldb.chunk_path("big1", 1).is_file());
        // Buffer files were removed.
        assert!(!chunk_path(&store.base("big1"), 1).exists());
        assert!(!index_path(&store.base("big1")).exists());

        // Merged read reads from log-archive/ seamlessly.
        let frames = store.read("big1", 0, 10, None).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, data);

        // Leave an unreferenced stray file in log-archive/big1/ and verify sweep removes it.
        let stray = ldb.chunk_path("big1", 99);
        fs::write(&stray, b"stray").unwrap();
        assert!(stray.is_file());
        store.sweep_archive_files(None).unwrap();
        assert!(!stray.exists());
        assert!(ldb.chunk_path("big1", 1).is_file());

        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn orphan_salvage_torn_and_corrupt_quarantine_and_purge() {
        let (_dir, store, ldb) = open_store_with_db();

        // 1. Torn unindexed chunk: write 2 frames, then simulate crash (drop without Close,
        //    no index file, append truncated garbage tail to raw frame).
        let base_torn = store.base("torn1");
        let f1 = Frame {
            sequence: 1,
            timestamp: Utc::now(),
            stream: STDOUT,
            flags: 0,
            payload: b"intact 1".to_vec(),
        };
        let f2 = Frame {
            sequence: 2,
            timestamp: Utc::now(),
            stream: STDOUT,
            flags: 0,
            payload: b"intact 2".to_vec(),
        };
        let mut raw_stream = Vec::new();
        append_frame(&mut raw_stream, &f1);
        append_frame(&mut raw_stream, &f2);
        // Append a torn 10-byte partial header of frame 3.
        raw_stream.extend_from_slice(&[VERSION, STDOUT, 0, 0, 0, 0, 0, 0, 0, 3]);
        // Build an unclosed plain zstd chunk with raw block holding raw_stream.
        let mut torn_chunk = Vec::from(PLAIN_FRAME_HEADER);
        let mut blk_hdr = [0u8; 3];
        put_raw_block_header(&mut blk_hdr, raw_stream.len(), false);
        torn_chunk.extend_from_slice(&blk_hdr);
        torn_chunk.extend_from_slice(&raw_stream);
        fs::write(chunk_path(&base_torn, 1), &torn_chunk).unwrap();

        // 2. Completely corrupt undecodable chunk -> moved to .quarantine immediately.
        let base_bad = store.base("badchunk1");
        fs::write(chunk_path(&base_bad, 1), b"not valid zstd at all").unwrap();

        // 3. Buffer with corrupt index -> quarantined as whole buffer after 3 sweeps.
        let base_badidx = store.base("badidx1");
        fs::write(index_path(&base_badidx), b"{broken json").unwrap();
        fs::write(chunk_path(&base_badidx, 1), b"some data").unwrap();

        let _ = store.archive_orphans(None);
        // torn1 salvaged cleanly (2 intact frames in archive, buffer removed).
        let frames = store.read("torn1", 0, 10, None).unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].payload, b"intact 1");
        assert_eq!(frames[1].payload, b"intact 2");
        assert!(!chunk_path(&base_torn, 1).exists());

        // badchunk1 chunk was moved into logs/.quarantine/badchunk1.000001.zst.corrupt.
        let q_file = store
            .root()
            .join(QUARANTINE_DIR)
            .join("badchunk1.000001.zst.corrupt");
        assert!(q_file.is_file());
        assert!(!chunk_path(&base_bad, 1).exists());

        // Two more sweeps hit ORPHAN_QUARANTINE_AFTER (3) for badidx1 -> whole buffer quarantined.
        let _ = store.archive_orphans(None);
        assert!(index_path(&base_badidx).is_file());
        let _ = store.archive_orphans(None);
        assert!(!index_path(&base_badidx).exists());
        assert!(store
            .root()
            .join(QUARANTINE_DIR)
            .join("badidx1")
            .join("badidx1.json")
            .is_file());

        // Purge quarantine by max_bytes.
        let res = store
            .purge_quarantine(
                QuarantinePolicy {
                    keep_for: Duration::ZERO,
                    max_bytes: 1,
                },
                SystemTime::now() + Duration::from_secs(10),
                None,
            )
            .unwrap();
        assert_eq!(res.entries, 2);
        assert_eq!(res.by_bytes, 2);
        assert!(res.bytes > 0);
        let _ = ldb.stats().unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn disk_budget_pressure_prunes_oldest_archive_and_protects_active_tail() {
        let (dir, store, ldb) = open_store_with_db();
        store.active_tail_bytes.store(2048, Ordering::Relaxed);
        // Mock statfs so headroom never interferes with the byte budget test.
        *store.disk.statfs.write() = Some(Arc::new(|_| Ok((10 << 30, 20 << 30))));

        // Create 3 archived runs with incompressible payloads so DB grows past budget.
        for i in 0..3 {
            let id = format!("old{i}");
            let w = store.open(&id, "j", KIND_JOB, WriterOptions::default()).unwrap();
            w.write(STDOUT, &random_incompressible(40 << 10, 100 + i), 0)
                .unwrap();
            store.close(&id).unwrap();
        }

        // Also create an active worker with 2 archived chunks (chunk 1 older, chunk 2 newest tail).
        let worker = store
            .open("activew", "w", KIND_WORKER, WriterOptions::default())
            .unwrap();
        worker
            .write(STDOUT, &random_incompressible(20 << 10, 500), 0)
            .unwrap();
        store.flush_active(None).unwrap();
        worker
            .write(STDOUT, &random_incompressible(20 << 10, 501), 0)
            .unwrap();
        store.flush_active(None).unwrap();

        let (usage_before, _) = store.measure_disk_usage(None);
        assert!(usage_before.archive_bytes > 100 << 10);

        // Set budget below current usage to force Stage 1 pruning + compaction.
        store.set_disk_policy(Some(DiskPolicy {
            dir: dir.path().to_path_buf(),
            budget_bytes: 70 << 10,
            min_free_bytes: 0,
        }));
        let (st, err) = store.enforce_disk_budget(None);
        assert!(err.is_none(), "unexpected error: {err:?}");
        assert!(st.pressure);
        assert!(st.pruned_chunks > 0);
        assert!(st.pruned_bytes > 0);

        // Active worker's newest chunk (chunk 2) MUST still be readable!
        let worker_frames = store.read("activew", 0, 10, None).unwrap();
        assert!(
            worker_frames.iter().any(|f| f.sequence == 2),
            "active worker's recent tail must be protected"
        );

        // Diagnostics JSON includes all expected keys.
        let diag = store.diagnostics(None);
        let json = serde_json::to_string(&diag).unwrap();
        for key in [
            r#""hot_bytes""#,
            r#""sealed_bytes""#,
            r#""quarantine_bytes""#,
            r#""archive_bytes""#,
            r#""maintenance""#,
            r#""writer_lock_waits""#,
            r#""capture""#,
            r#""pruned_chunks""#,
        ] {
            assert!(json.contains(key), "missing {key} in {json}");
        }

        store.close("activew").unwrap();
        let _ = ldb.stats().unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn merged_archive_and_live_cursor_pagination_and_delete_runs() {
        let (_dir, store, _ldb) = open_store_with_db();
        let w = store
            .open("cursor1", "w", KIND_WORKER, WriterOptions::default())
            .unwrap();
        for i in 1..=20 {
            w.write(STDOUT, format!("msg-{i:03}").as_bytes(), 0).unwrap();
        }
        // Checkpoint first 20 frames into SQLite archive.
        store.flush_active(None).unwrap();
        // Write 10 more frames into the live buffer chunk.
        for i in 21..=30 {
            w.write(STDERR, format!("msg-{i:03}").as_bytes(), 0).unwrap();
        }

        // Paginate across both tiers using StreamReader with limit=7.
        let mut reader = store.new_stream_reader("cursor1");
        let mut all = Vec::new();
        let mut after = 0u64;
        loop {
            let page = reader.read(after, 7, None).unwrap();
            if page.is_empty() {
                break;
            }
            for f in page {
                assert!(f.sequence > after);
                after = f.sequence;
                all.push(f);
            }
        }
        reader.close();
        assert_eq!(all.len(), 30);
        assert_eq!(all[0].payload, b"msg-001");
        assert_eq!(all[0].stream, STDOUT);
        assert_eq!(all[29].payload, b"msg-030");
        assert_eq!(all[29].stream, STDERR);

        // DeleteRuns skips active writers and deletes inactive runs.
        let w2 = store.open("done1", "j", KIND_JOB, WriterOptions::default()).unwrap();
        w2.write(STDOUT, b"bye", 0).unwrap();
        store.close("done1").unwrap();

        let (deleted, err) = store.delete_runs(&["cursor1", "done1", "done1"], None);
        assert_eq!(deleted, vec!["done1".to_string()]);
        assert!(err.is_some());
        assert!(store.read("done1", 0, 10, None).unwrap().is_empty());

        store.close("cursor1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn writer_lock_waits_and_maintenance_stats() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        let w = store
            .open("lw1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        for _ in 0..10 {
            w.write(STDOUT, b"x", 0).unwrap();
        }
        assert_eq!(store.writer_lock_waits().count, 0);

        // Hold run lock to force a timed wait.
        let lock = store.lock_run("lw1", true);
        let w2 = Arc::clone(&w);
        let t = thread::spawn(move || {
            w2.write(STDOUT, b"blocked", 0).unwrap();
        });
        thread::sleep(Duration::from_millis(40));
        drop(lock);
        t.join().unwrap();

        let waits = store.writer_lock_waits();
        assert_eq!(waits.count, 1);
        assert!(waits.max_ms >= 30);

        // Maintenance stats.
        store.record_maintenance("retention", Duration::from_millis(30));
        store.record_maintenance("retention", Duration::from_millis(10));
        let m = store.maintenance_stats();
        let r = &m["retention"];
        assert_eq!(r.runs, 2);
        assert_eq!(r.last_ms, 10);
        assert_eq!(r.max_ms, 30);
        assert_eq!(r.total_ms, 40);

        store.close("lw1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn frame_sync_mode_fsyncs_every_write_and_seal() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        store.set_frame_sync(true);
        let syncs = Arc::new(AtomicI64::new(0));
        let s2 = Arc::clone(&syncs);
        *store.sync_file_hook.write() = Some(Arc::new(move |f: &File| {
            s2.fetch_add(1, Ordering::Relaxed);
            f.sync_all()
        }));

        let w = store
            .open("fsync1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        w.write(STDOUT, b"one", 0).unwrap();
        w.write(STDOUT, b"two", 0).unwrap();
        assert_eq!(syncs.load(Ordering::Relaxed), 2);
        store.close("fsync1").unwrap();
        // Close fsyncs the sealed chunk inline as well!
        assert_eq!(syncs.load(Ordering::Relaxed), 3);
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn oversized_single_frame_still_makes_progress_in_read_stream() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        let w = store
            .open("huge1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        let big = payload_bytes((1 << 20) + 100);
        w.write(STDOUT, &big, 0).unwrap();
        w.write(STDOUT, b"next", 0).unwrap();
        store.close("huge1").unwrap();

        // ReadStream has 1 MiB page cap, yet must return the >1 MiB frame alone on page 1.
        let p1 = store.read_stream("huge1", 0, 100, None).unwrap();
        assert_eq!(p1.len(), 1);
        assert_eq!(p1[0].payload.len(), big.len());
        let p2 = store.read_stream("huge1", p1[0].sequence, 100, None).unwrap();
        assert_eq!(p2.len(), 1);
        assert_eq!(p2[0].payload, b"next");
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn capture_diagnostics_never_waits_for_busy_writer() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        let w = store
            .open("busy1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        let _guard = w.mu.lock();
        let c = store.capture_diagnostics();
        assert_eq!(c.active_writers, 1);
        assert_eq!(c.unavailable, 1);
        drop(_guard);
        store.close("busy1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn partly_corrupt_chunk_archives_prefix_and_preserves_original_in_quarantine() {
        let (_dir, store, _ldb) = open_store_with_db();
        let base = store.base("partcorrupt1");

        let f1 = Frame {
            sequence: 1,
            timestamp: Utc::now(),
            stream: STDOUT,
            flags: 0,
            payload: b"good prefix".to_vec(),
        };
        let mut raw_stream = Vec::new();
        append_frame(&mut raw_stream, &f1);
        // Append a frame header with an invalid version byte (99) so decode_frame
        // fails with InvalidData (corruption, not UnexpectedEof) after f1!
        raw_stream.extend_from_slice(&[99, STDOUT, 0, 0]);
        raw_stream.extend_from_slice(&[0u8; 20]);

        let mut chunk_bytes = Vec::from(PLAIN_FRAME_HEADER);
        let mut blk_hdr = [0u8; 3];
        put_raw_block_header(&mut blk_hdr, raw_stream.len(), true);
        chunk_bytes.extend_from_slice(&blk_hdr);
        chunk_bytes.extend_from_slice(&raw_stream);
        fs::write(chunk_path(&base, 1), &chunk_bytes).unwrap();

        store.archive_orphans(None).unwrap();
        // Readable prefix was archived.
        let frames = store.read("partcorrupt1", 0, 10, None).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, b"good prefix");
        // Original corrupt chunk was preserved in .quarantine and buffer removed.
        assert!(!chunk_path(&base, 1).exists());
        let q = store
            .root()
            .join(QUARANTINE_DIR)
            .join("partcorrupt1.000001.zst.corrupt");
        assert_eq!(fs::read(q).unwrap(), chunk_bytes);
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn file_chunk_fallback_to_inline_blob_and_buffer_read_fallback() {
        let (_dir, store, ldb) = open_store_with_db();
        store.plain_limit.store(256, Ordering::Relaxed);
        store.file_chunk_min.store(1024, Ordering::Relaxed);

        // Block creation of log-archive/ by placing a regular file there.
        fs::write(ldb.files_dir(), b"not a directory").unwrap();

        let w = store
            .open("fallback1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        let data = random_incompressible(4096, 777);
        w.write(STDOUT, &data, 0).unwrap();
        store.close("fallback1").unwrap();

        // Fell back to inline blob in SQLite; buffer removed; readable!
        assert!(ldb.file_chunks("fallback1").unwrap().is_empty());
        assert!(!chunk_path(&store.base("fallback1"), 1).exists());
        let frames = store.read("fallback1", 0, 10, None).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, data);

        // Restore log-archive path before testing open_file_chunk ENOENT fallback.
        fs::remove_file(ldb.files_dir()).unwrap();

        // Now test open_file_chunk fallback: DB row says file_bytes > 0, archive file missing,
        // buffer file still present at logs/<run>.000001.zst.
        let encoded = encode_frames(&[Frame {
            sequence: 1,
            timestamp: Utc::now(),
            stream: STDOUT,
            flags: 0,
            payload: b"pre-rename".to_vec(),
        }])
        .unwrap();
        fs::write(chunk_path(&store.base("unrenamed"), 1), &encoded).unwrap();
        ldb.put_chunks(
            "unrenamed",
            "j",
            KIND_JOB,
            &[DbChunk {
                number: 1,
                first: 1,
                last: 1,
                raw_bytes: 34,
                blob: Vec::new(),
                file_bytes: encoded.len() as i64,
            }],
            None,
        )
        .unwrap();
        let frames = store.read("unrenamed", 0, 10, None).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, b"pre-rename");

        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn disk_budget_stage2_prunes_sealed_and_reports_insufficient_and_clamps_headroom() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        // Fake filesystem: 100 MiB total, 10 MiB free.
        *store.disk.statfs.write() = Some(Arc::new(|_| Ok((10 << 20, 100 << 20))));

        // Headroom larger than 25% of filesystem is clamped to 25 MiB.
        store.set_disk_policy(Some(DiskPolicy {
            dir: dir.path().to_path_buf(),
            budget_bytes: 10 << 10,
            min_free_bytes: 60 << 20,
        }));
        let (eff, total, err) = store.effective_disk_policy().unwrap();
        assert!(err.is_none());
        assert_eq!(total, 100 << 20);
        assert_eq!(eff.min_free_bytes, 25 << 20);

        // Create two sealed buffers (no DB attached) and one active hot writer.
        for id in ["sealed1", "sealed2"] {
            let w = store.open(id, "j", KIND_JOB, WriterOptions::default()).unwrap();
            w.write(STDOUT, &random_incompressible(8 << 10, 42), 0).unwrap();
            store.close(id).unwrap();
        }
        let hot = store
            .open("hot1", "w", KIND_WORKER, WriterOptions::default())
            .unwrap();
        hot.write(STDOUT, &random_incompressible(12 << 10, 99), 0).unwrap();

        // Enforce: Stage 2 deletes both sealed buffers, leaves hot buffer untouched,
        // and reports insufficient because hot buffer alone exceeds 10 KiB budget (and headroom is low).
        let (st, err) = store.enforce_disk_budget(None);
        assert!(err.is_none());
        assert_eq!(st.sealed_runs_deleted, 2);
        assert!(st.sealed_bytes_deleted > 0);
        assert!(st.insufficient);
        assert!(store.disk_pressure());
        assert!(!index_path(&store.base("sealed1")).exists());
        assert!(!index_path(&store.base("sealed2")).exists());
        // Hot writer is untouched and readable!
        assert_eq!(store.read("hot1", 0, 10, None).unwrap().len(), 1);

        // Canceled DiskUsageCached must NOT populate cache.
        store.disk.usage_mu.lock().valid = false;
        let cancel = CancellationToken::new();
        cancel.cancel();
        let (_, cerr) = store.disk_usage_cached(Duration::from_secs(60), Some(&cancel));
        assert!(cerr.is_some());
        assert!(!store.disk.usage_mu.lock().valid);

        store.close("hot1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn archiver_queue_overflow_rediscovers_sealed_buffers() {
        let (_dir, store, ldb) = open_store_with_db();
        store.max_archive_queue.store(2, Ordering::Relaxed);
        store.set_group_sync(Duration::from_millis(30), 1 << 20);
        store.start_archiver();

        for i in 0..8 {
            let id = format!("ov{i}");
            let w = store.open(&id, "j", KIND_JOB, WriterOptions::default()).unwrap();
            w.write(STDOUT, format!("run {i}").as_bytes(), 0).unwrap();
            store.seal(&id).unwrap();
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if ldb.stats().unwrap().runs == 8 {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(ldb.stats().unwrap().runs, 8);
        for i in 0..8 {
            let frames = store.read(&format!("ov{i}"), 0, 10, None).unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].payload, format!("run {i}").as_bytes());
        }
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn buffer_chunks_probes_downward_and_upward_without_readdir() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        let base = store.base("probe1");
        // Write chunks 1, 2, 3, 4 and an index mentioning ONLY chunk 3.
        for n in 1..=4 {
            fs::write(chunk_path(&base, n), b"x").unwrap();
        }
        let idx = Index {
            version: VERSION as i32,
            chunks: vec![ChunkMeta {
                number: 3,
                first: 3,
                last: 3,
                bytes: 1,
                raw: 25,
                archived: false,
                plain: true,
            }],
            ..Default::default()
        };
        fs::write(index_path(&base), serde_json::to_vec(&idx).unwrap()).unwrap();

        let (found, loaded_idx) = buffer_chunks(&base, &[]).unwrap();
        assert!(loaded_idx.is_some());
        let nums: Vec<i32> = found.iter().map(|c| c.number).collect();
        assert_eq!(nums, vec![1, 2, 3, 4]);
    }

    #[test]
    fn sync_failure_records_capture_evidence_and_age_quarantine_purge() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        store.set_frame_sync(true);
        *store.sync_file_hook.write() = Some(Arc::new(|_| {
            Err(io::Error::new(ErrorKind::Other, "injected EIO"))
        }));

        let w = store
            .open("sf1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        assert!(w.write(STDOUT, b"line", 0).is_err());
        assert_eq!(w.capture_status().sync_failures, 1);
        assert!(w.stats().1); // truncated
        assert_eq!(store.capture_diagnostics().sync_failures, 1);

        // Quarantine age purge.
        let qdir = store.root().join(QUARANTINE_DIR);
        create_dir_0700(&qdir).unwrap();
        fs::write(qdir.join("old.corrupt"), b"12345").unwrap();
        let res = store
            .purge_quarantine(
                QuarantinePolicy {
                    keep_for: Duration::from_secs(60),
                    max_bytes: 0,
                },
                SystemTime::now() + Duration::from_secs(120),
                None,
            )
            .unwrap();
        assert_eq!(res.entries, 1);
        assert_eq!(res.by_age, 1);
        assert_eq!(res.bytes, 5);

        *store.sync_file_hook.write() = None;
        store.close("sf1").unwrap();
        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn stream_cctx_large_frames_rotation_and_sync_pool_multi_writer() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        store.plain_limit.store(256, Ordering::Relaxed);
        store.set_group_sync(Duration::from_millis(50), 1 << 20);

        // Multi-writer batch exercising SyncPool (parallel writer syncs + sealed
        // file syncs + root_fd dir fsync) and StreamCCtx large-frame (>64 KiB)
        // streaming + saved_enc reuse across chunk rotations.
        let mut writers = Vec::new();
        for i in 0..6 {
            let id = format!("pool{i}");
            let w = store
                .open(&id, "j", KIND_JOB, WriterOptions::default())
                .unwrap();
            assert!(!w.is_frame_sync());
            writers.push((id, w));
        }

        // Write large compressible + incompressible payloads (>64 KiB) to pool0
        // so StreamCCtx loops over multiple 32 KiB scratch chunks and reuses saved_enc.
        let big_ascii = payload_bytes(96 << 10);
        let big_rand = random_incompressible(96 << 10, 4242);
        writers[0].1.write(STDOUT, &big_ascii, 0).unwrap();
        writers[0].1.write(STDOUT, &big_rand, 0).unwrap();
        for (id, w) in &writers[1..] {
            w.write(STDOUT, format!("msg-{id}").as_bytes(), 0).unwrap();
        }
        store.sync_all();

        for (id, _) in &writers {
            store.close(id).unwrap();
        }
        store.sync_all();

        let frames0 = store.read("pool0", 0, 10, None).unwrap();
        assert_eq!(frames0.len(), 2);
        assert_eq!(frames0[0].payload, big_ascii);
        assert_eq!(frames0[1].payload, big_rand);

        for (id, _) in &writers[1..] {
            let fs = store.read(id, 0, 10, None).unwrap();
            assert_eq!(fs.len(), 1);
            assert_eq!(fs[0].payload, format!("msg-{id}").as_bytes());
        }

        // Direct first-create index EEXIST fallback: pre-create <run>.json before
        // closing a fresh writer and confirm tmp+rename overwrites it cleanly.
        let w_ex = store
            .open("eexist1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        fs::write(index_path(&store.base("eexist1")), b"stale").unwrap();
        w_ex.write(STDOUT, b"fresh", 0).unwrap();
        store.close("eexist1").unwrap();
        let idx_raw: serde_json::Value =
            serde_json::from_slice(&fs::read(index_path(&store.base("eexist1"))).unwrap()).unwrap();
        assert_eq!(idx_raw["final"], true);
        assert_eq!(store.read("eexist1", 0, 10, None).unwrap()[0].payload, b"fresh");

        store.stop_archiver(None).unwrap();
    }

    #[test]
    fn pipe_parser_batch_locked_mid_chunk_sync_and_utf8_edge_cases() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        // Tiny sync_max_dirty forces mid-chunk lock release + sync + resume inside PipeParser::feed.
        store.set_group_sync(Duration::from_secs(60), 64);
        let syncs = Arc::new(AtomicI64::new(0));
        let s2 = Arc::clone(&syncs);
        *store.sync_file_hook.write() = Some(Arc::new(move |f: &File| {
            s2.fetch_add(1, Ordering::Relaxed);
            f.sync_all()
        }));

        let w = store
            .open("mid1", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        let mut p = w.new_pipe_parser(STDOUT);
        // Mix of valid ASCII, valid multibyte UTF-8, invalid UTF-8, split CRLF, and trailing partial.
        let mut chunk = Vec::new();
        chunk.extend_from_slice(b"ascii-line-1-padding-padding\n");
        chunk.extend_from_slice("café-valid-utf8-line-2\n".as_bytes());
        chunk.extend_from_slice(&[b'b', b'a', b'd', 0xff, b'\n']);
        chunk.extend_from_slice(b"split-cr\r");
        w.write_pipe_chunk(&mut p, &chunk, false).unwrap();
        w.write_pipe_chunk(&mut p, b"\nlast-part", true).unwrap();

        assert!(syncs.load(Ordering::Relaxed) >= 2);
        let frames = store.read("mid1", 0, 20, None).unwrap();
        assert_eq!(frames.len(), 5);
        assert_eq!(frames[0].payload, b"ascii-line-1-padding-padding");
        assert_eq!(frames[0].flags, 0);
        assert_eq!(frames[1].payload, "café-valid-utf8-line-2".as_bytes());
        assert_eq!(frames[1].flags, 0);
        assert_eq!(frames[2].payload, &[b'b', b'a', b'd', 0xff]);
        assert_eq!(frames[2].flags, FLAG_INVALID_UTF8);
        assert_eq!(frames[3].payload, b"split-cr");
        assert_eq!(frames[3].flags, 0);
        assert_eq!(frames[4].payload, b"last-part");
        assert_eq!(frames[4].flags, FLAG_PARTIAL);

        // Also check frame_sync mode returns `is_frame_sync() == true` and fsyncs every line in a multi-line feed.
        store.set_frame_sync(true);
        let wf = store
            .open("fs_pipe", "j", KIND_JOB, WriterOptions::default())
            .unwrap();
        assert!(wf.is_frame_sync());
        let before = syncs.load(Ordering::Relaxed);
        let mut pf = wf.new_pipe_parser(STDOUT);
        wf.write_pipe_chunk(&mut pf, b"a\nb\nc\n", true).unwrap();
        assert_eq!(syncs.load(Ordering::Relaxed) - before, 3);

        store.close("mid1").unwrap();
        store.close("fs_pipe").unwrap();
        store.stop_archiver(None).unwrap();
    }

    /// A failed write can leave part of a block in the file, or a gap in the
    /// zstd stream. Output that follows must not go into that chunk, or
    /// everything already stored in it becomes unreadable.
    #[test]
    fn failed_system_write_keeps_earlier_output_readable() {
        for lines in [20usize, 2000] {
            let dir = TempDir::new().unwrap();
            let store = Store::new(dir.path().join("logs")).unwrap();
            let w = store
                .open("torn", "j", KIND_JOB, WriterOptions::default())
                .unwrap();
            let mut parser = w.new_pipe_parser(STDOUT);
            for i in 0..lines {
                let line = format!("before {i}\n");
                w.write_pipe_chunk(&mut parser, line.as_bytes(), false).unwrap();
            }

            // One write fails after storing a few bytes; the next would work.
            let good = {
                let mut inner = w.mu.lock();
                let path = chunk_path(&w.base, inner.chunk);
                inner.file.replace(Arc::new(File::open(path).unwrap())).unwrap()
            };
            assert!(w.write(SYSTEM, b"stop requested", 0).is_err());
            (&*good).write_all(&[0x54, 0x01]).unwrap();
            {
                let mut inner = w.mu.lock();
                if inner.file.is_some() {
                    inner.file = Some(good);
                }
            }
            for i in 0..50 {
                let line = format!("after {i}\n");
                w.write_pipe_chunk(&mut parser, line.as_bytes(), false).unwrap();
            }
            store.close("torn").unwrap();

            let frames = store.read("torn", 0, lines + 100, None).unwrap();
            let before = frames.iter().filter(|f| f.payload.starts_with(b"before")).count();
            assert_eq!(before, lines, "earlier output lost");
        }
    }

    /// The deadline bounds the whole stop, also when the disk never answers an
    /// fsync: a hung shutdown ends in SIGKILL.
    #[test]
    fn stop_archiver_honors_deadline_with_stalled_fsync() {
        for (writers, timer_running) in [(1usize, true), (4, false)] {
            let dir = TempDir::new().unwrap();
            let store = Store::new(dir.path().join("logs")).unwrap();
            let released = Arc::new(AtomicBool::new(false));
            let entered = Arc::new(AtomicBool::new(false));
            let (rel, ent) = (Arc::clone(&released), Arc::clone(&entered));
            *store.sync_file_hook.write() = Some(Arc::new(move |_: &File| {
                ent.store(true, Ordering::SeqCst);
                while !rel.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(5));
                }
                Ok(())
            }));
            if timer_running {
                store.set_group_sync(Duration::from_millis(100), 1 << 20);
            }
            for i in 0..writers {
                let w = store
                    .open(&format!("run{i}"), "j", KIND_JOB, WriterOptions::default())
                    .unwrap();
                let mut parser = w.new_pipe_parser(STDOUT);
                w.write_pipe_chunk(&mut parser, b"line\n", false).unwrap();
            }
            while timer_running && !entered.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(5));
            }

            let cancel = CancellationToken::new();
            let (stop_store, stop_cancel) = (Arc::clone(&store), cancel.clone());
            let stop = thread::spawn(move || stop_store.stop_archiver(Some(&stop_cancel)));
            thread::sleep(Duration::from_millis(200));
            cancel.cancel();
            let deadline = Instant::now() + Duration::from_secs(2);
            while !stop.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
            let in_time = stop.is_finished();
            released.store(true, Ordering::SeqCst);
            let res = stop.join().unwrap();
            assert!(in_time, "stop waited for the disk ({writers} writers)");
            assert!(matches!(res, Err(LogStoreError::Canceled)), "res={res:?}");
        }
    }

    #[test]
    fn io_thread_mismatch_reports_only_after_runtime_starts() {
        let dir = TempDir::new().unwrap();
        let store = Store::new(dir.path().join("logs")).unwrap();
        assert_eq!(store.io_thread_mismatch(false), None);
        assert_eq!(store.io_thread_mismatch(true), None);

        store.set_io(LogIo::with(
            4,
            Duration::from_millis(30),
            Duration::from_millis(80),
        ));
        assert_eq!(store.io_thread_mismatch(false), Some((4, 1)));

        let dir2 = TempDir::new().unwrap();
        let store2 = Store::new(dir2.path().join("logs")).unwrap();
        store2.set_io(LogIo::with(
            1,
            Duration::from_millis(30),
            Duration::from_millis(80),
        ));
        assert_eq!(store2.io_thread_mismatch(false), None);
    }

    #[test]
    fn minimal_profile_lazy_logdb_idle_archiver_and_sync_timer() {
        let dir = TempDir::new().unwrap();
        let data_dir = dir.path().to_path_buf();
        let logs = Store::new_with_profile(data_dir.join("logs"), Profile::Minimal).unwrap();
        logs.set_lazy_db(
            data_dir.clone(),
            sqlite::Options::with_profile("full", Profile::Minimal),
        );
        logs.set_group_sync(Duration::from_millis(50), 1 << 20);
        logs.set_archiver_idle_exit(Duration::from_millis(80));
        logs.set_sync_timer_idle_exit(Some(Duration::from_millis(80)));
        logs.start_archiver();

        // At boot under Profile::Minimal: no LogDb opened, no LogIo started,
        // no archiver workers, no sync timer.
        assert!(!logs.has_db_attached());
        assert!(!logs.has_io());
        assert_eq!(logs.archiver_worker_count(), 0);
        assert!(!logs.sync_timer_running());
        assert!(!data_dir.join("minicrond-logs.db").exists());
        assert!(logs.archive_pool_stats().is_some());
        assert!(!logs.has_db_attached(), "pool stats must not open LogDb");

        // Reading when minicrond-logs.db doesn't exist must not create it.
        let empty = logs.read("missing", 0, 10, None).unwrap();
        assert!(empty.is_empty());
        assert!(!data_dir.join("minicrond-logs.db").exists());

        // Write and seal a short run: lazily spawns archiver + opens LogDb.
        let w = logs
            .open("run-lazy-1", "job-a", "job", WriterOptions::default())
            .unwrap();
        w.write(STDOUT, b"hello minimal\n", 0).unwrap();
        logs.seal("run-lazy-1").unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if logs.has_db_attached()
                && logs.archive_backlog() == 0
                && !logs.has_buffer_files()
            {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert!(logs.has_db_attached(), "LogDb must open lazily on first archive");
        assert!(data_dir.join("minicrond-logs.db").exists());

        // After idle timeout, archiver worker exits, encoder pool clears, and
        // sync timer exits back to 0 background threads.
        let idle_deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < idle_deadline {
            if logs.archiver_worker_count() == 0 && !logs.sync_timer_running() {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(logs.archiver_worker_count(), 0);
        assert_eq!(logs.archive_enc_pool_len(), 0);
        assert!(!logs.sync_timer_running());

        // Archived frame is readable even after archiver exited.
        let frames = logs.read("run-lazy-1", 0, 10, None).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, b"hello minimal\n");

        logs.stop_archiver(None).unwrap();
        if let Some(db) = logs.take_db() {
            db.close();
        }

        // Reopen fresh Store with lazy DB against the existing minicrond-logs.db:
        // 8 concurrent readers must all observe the lazily-opened LogDb without
        // racing past `db_opener` and returning empty frames.
        let logs2 = Store::new_with_profile(data_dir.join("logs"), Profile::Minimal).unwrap();
        logs2.set_lazy_db(
            data_dir,
            sqlite::Options::with_profile("full", Profile::Minimal),
        );
        assert!(!logs2.has_db_attached());
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut readers = Vec::new();
        for _ in 0..8 {
            let l = Arc::clone(&logs2);
            let b = Arc::clone(&barrier);
            readers.push(thread::spawn(move || {
                b.wait();
                l.read("run-lazy-1", 0, 10, None).unwrap()
            }));
        }
        for r in readers {
            let frames2 = r.join().unwrap();
            assert_eq!(frames2.len(), 1);
            assert_eq!(frames2[0].payload, b"hello minimal\n");
        }
        assert!(logs2.has_db_attached());
        // Verify LogIo blocking threads can drop a minimal ReaderGuard (arms
        // idle reaper on LogIo's timer driver without panicking).
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let l_io = Arc::clone(&logs2);
        let io_frames = rt.block_on(async move {
            let l_bg = Arc::clone(&l_io);
            l_io.io()
                .spawn_blocking(move || l_bg.read("run-lazy-1", 0, 10, None).unwrap())
                .await
                .unwrap()
        });
        assert_eq!(io_frames.len(), 1);
        if let Some(db) = logs2.take_db() {
            db.close();
        }
    }
}
