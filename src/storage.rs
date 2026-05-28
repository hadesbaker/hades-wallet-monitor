//! JSONL append-only storage helpers + atomic state checkpointing.
//!
//! Two write patterns:
//! - `append_jsonl` for event streams (trades, price ticks, token metadata)
//!   — one serialized JSON object per line, append-only, crash-safe in the
//!   "lose the last in-flight line" sense. Order matches write order.
//! - `write_state_atomic` for the resume-cursor file (`state.json`) — full
//!   rewrite via temp file + rename so a mid-write crash leaves the previous
//!   state intact instead of a truncated file.
//!
//! Sync IO. In Phase 1 the bot is single-threaded and write volume is low;
//! when the live feed lands we will reassess and wrap with `spawn_blocking`
//! if profile data shows the writes blocking the executor.

use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Monotonic counter for unique temp filenames. Combined with the process
/// id, it gives every `write_state_atomic` call its own private temp path,
/// so concurrent writers from spawned tasks can't race on the same
/// `<path>.tmp` (one writer's rename then ENOENTs the other).
static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Ensure every directory in `path` exists. No-op if already present.
pub fn ensure_dir(path: impl AsRef<Path>) -> std::io::Result<()> {
    std::fs::create_dir_all(path)
}

/// Append one JSON-serialized `value` plus a `\n` to `path`. The file (and
/// any missing parent directories) is created on demand. Does NOT fsync —
/// the kernel buffer is enough for an append-only stream; losing the very
/// last line in a crash is acceptable for an event log.
pub fn append_jsonl<T: Serialize>(path: impl AsRef<Path>, value: &T) -> Result<(), BoxError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    f.write_all(&line)?;
    Ok(())
}

/// Write `value` to `path` atomically: serialize, write to a per-call unique
/// temp file in the same directory, fsync, then rename over `path`. Either
/// the old file or the new file is present at any instant — never a torn
/// write. The temp name includes the process id and a monotonic counter so
/// concurrent writers from different tasks don't share a temp path (which
/// would race: writer A renames first, writer B's rename then fails with
/// ENOENT).
pub fn write_state_atomic<T: Serialize>(
    path: impl AsRef<Path>,
    value: &T,
) -> Result<(), BoxError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let stem = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "state".to_string());
    let counter = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let mut tmp = path.to_path_buf();
    tmp.set_file_name(format!("{stem}.tmp.{pid}.{counter}"));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(&serde_json::to_vec_pretty(value)?)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}
