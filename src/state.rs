//! Run-state bookkeeping.
//!
//! Three responsibilities, kept together because they all key off the
//! per-wallet trades.jsonl file:
//!
//! 1. **Dedup.** `seen_sigs` is a global `HashSet<signature>` primed from
//!    every wallet's existing trades.jsonl at startup. A restart never
//!    double-records the same trade; a signature seen in any earlier run is
//!    rejected before enrichment so we don't burn an RPC call on it.
//!
//! 2. **First-touch.** `seen_mints[wallet_label]` is the set of mints this
//!    wallet has already traded (across all prior runs). The orchestrator
//!    consults it before writing, then inserts. `first_touch = true` is the
//!    sentinel for "this wallet just entered a token it has never touched
//!    before" — a high-signal flag for downstream analysis.
//!
//! 3. **Resume cursors.** `data/state.json` carries one record per wallet
//!    with the most recent signature/slot/block_time we've recorded plus
//!    the backfill watermark. Written atomically (temp + rename) after each
//!    persisted trade so a crash never leaves the file torn.
//!
//! Concurrency: the orchestrator spawns one enrichment task per WS frame
//! and they all funnel writes through `Persistence`. A single `Mutex` is
//! enough — writes are sub-millisecond and trade rate is bounded by
//! PumpPortal's emit rate (≪1k/s in aggregate).

use crate::config::WalletConfig;
use crate::parse::TradeEvent;
use crate::storage::{BoxError, append_jsonl, write_state_atomic};
use chrono::Utc;
use log::{debug, info, warn};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Per-wallet resume cursor. Persisted as a value in `data/state.json` under
/// the wallet's label.
#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct WalletCursor {
    pub address: String,
    /// Most recent signature we've recorded for this wallet, irrespective of
    /// whether it came from backfill or live.
    pub last_seen_signature: Option<String>,
    pub last_seen_slot: u64,
    pub last_seen_block_time: i64,
    /// Unix seconds when the live listener first emitted a trade we recorded
    /// for this wallet in this run. Useful for "live since" filtering.
    pub live_started_at: Option<i64>,
    /// Slot through which backfill has covered. Phase 5 will populate this;
    /// Phase 2 leaves it `None`.
    pub backfill_done_through_slot: Option<u64>,
    /// Total trades recorded for this wallet across all runs. Convenience
    /// counter — re-derivable from trades.jsonl but cheap to maintain.
    pub trades_recorded: u64,
}

/// Top-level shape of `data/state.json`.
#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct PersistedState {
    /// Schema version for forward compatibility. Bump on incompatible changes.
    pub version: u32,
    pub wallets: HashMap<String, WalletCursor>,
}

const STATE_SCHEMA_VERSION: u32 = 1;

struct Inner {
    seen_sigs: HashSet<String>,
    seen_mints: HashMap<String, HashSet<String>>,
    state: PersistedState,
}

pub struct Persistence {
    data_root: PathBuf,
    inner: Mutex<Inner>,
}

impl Persistence {
    /// Build a `Persistence` by scanning existing trades.jsonl for each
    /// configured wallet (to prime dedup + first-touch sets) and loading the
    /// cursor file. Missing files are not errors — a fresh data dir starts
    /// from empty state.
    pub fn load(data_root: PathBuf, wallets: &[WalletConfig]) -> Result<Self, BoxError> {
        let mut seen_sigs: HashSet<String> = HashSet::new();
        let mut seen_mints: HashMap<String, HashSet<String>> = HashMap::new();

        for w in wallets {
            let path = trades_path(&data_root, &w.label);
            seen_mints.entry(w.label.clone()).or_default();
            if !path.exists() {
                continue;
            }
            let mut count: u64 = 0;
            let mut bad: u64 = 0;
            let f = File::open(&path)?;
            for line in BufReader::new(f).lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<TradeEvent>(&line) {
                    Ok(ev) => {
                        seen_sigs.insert(ev.signature);
                        seen_mints
                            .entry(w.label.clone())
                            .or_default()
                            .insert(ev.mint);
                        count += 1;
                    }
                    Err(e) => {
                        bad += 1;
                        debug!(
                            "state: skipping bad line in {}: {e}",
                            path.display()
                        );
                    }
                }
            }
            if bad > 0 {
                warn!(
                    "state: {} bad line(s) in {} (kept {} good)",
                    bad,
                    path.display(),
                    count
                );
            } else if count > 0 {
                info!(
                    "state: primed {} sig(s) from {}",
                    count,
                    path.display()
                );
            }
        }

        // Load state.json, or start fresh.
        let state_path = state_path(&data_root);
        let state: PersistedState = if state_path.exists() {
            let raw = std::fs::read_to_string(&state_path)?;
            match serde_json::from_str::<PersistedState>(&raw) {
                Ok(s) => s,
                Err(e) => {
                    warn!(
                        "state.json present but unparseable ({e}); starting from empty state"
                    );
                    PersistedState {
                        version: STATE_SCHEMA_VERSION,
                        wallets: HashMap::new(),
                    }
                }
            }
        } else {
            PersistedState {
                version: STATE_SCHEMA_VERSION,
                wallets: HashMap::new(),
            }
        };
        // Ensure every configured wallet has a cursor entry (so
        // `cursor_mut(...)` calls don't have to handle a missing key).
        let mut state = state;
        for w in wallets {
            state
                .wallets
                .entry(w.label.clone())
                .or_insert_with(|| WalletCursor {
                    address: w.address.clone(),
                    ..Default::default()
                });
        }

        Ok(Self {
            data_root,
            inner: Mutex::new(Inner {
                seen_sigs,
                seen_mints,
                state,
            }),
        })
    }

    /// Atomically claim a signature for processing. Returns `true` if this
    /// is the first time we've seen it (caller proceeds), `false` if a
    /// previous run or earlier event in this run already covered it (caller
    /// drops it).
    pub fn try_claim_signature(&self, sig: &str) -> bool {
        let mut g = self.inner.lock().expect("Persistence::inner poisoned");
        g.seen_sigs.insert(sig.to_string())
    }

    /// Append `event` to `data/wallets/<label>/trades.jsonl`, update the
    /// in-memory first-touch + signature sets, refresh this wallet's cursor,
    /// and rewrite `state.json` atomically.
    pub fn record_trade(&self, wallet_label: &str, event: &TradeEvent) -> Result<(), BoxError> {
        // Append the event line — do this BEFORE mutating the cursor so a
        // failure here doesn't bump the cursor past an event we never wrote.
        let path = trades_path(&self.data_root, wallet_label);
        append_jsonl(&path, event)?;

        // Then update in-memory state and write state.json. We keep the lock
        // for both so a concurrent recorder can't interleave writes that
        // produce an inconsistent on-disk state.
        let state_clone;
        {
            let mut g = self.inner.lock().expect("Persistence::inner poisoned");
            g.seen_mints
                .entry(wallet_label.to_string())
                .or_default()
                .insert(event.mint.clone());

            let cursor = g
                .state
                .wallets
                .entry(wallet_label.to_string())
                .or_insert_with(|| WalletCursor {
                    address: event.wallet.clone(),
                    ..Default::default()
                });
            cursor.last_seen_signature = Some(event.signature.clone());
            if event.slot > cursor.last_seen_slot {
                cursor.last_seen_slot = event.slot;
            }
            if event.block_time > cursor.last_seen_block_time {
                cursor.last_seen_block_time = event.block_time;
            }
            if cursor.live_started_at.is_none() {
                cursor.live_started_at = Some(Utc::now().timestamp());
            }
            cursor.trades_recorded += 1;
            state_clone = g.state.clone();
        }
        write_state_atomic(state_path(&self.data_root), &state_clone)?;
        Ok(())
    }

    /// Has this wallet already traded this mint in any recorded history?
    /// `false` means the event we're about to write should be flagged
    /// `first_touch = true`.
    pub fn has_seen_mint(&self, wallet_label: &str, mint: &str) -> bool {
        let g = self.inner.lock().expect("Persistence::inner poisoned");
        g.seen_mints
            .get(wallet_label)
            .map(|set| set.contains(mint))
            .unwrap_or(false)
    }

    /// Stamp this wallet's `backfill_done_through_slot` and flush state.json.
    /// Called by the backfill module when it finishes walking a wallet's
    /// history. The slot is informational (resume safety lives in the
    /// per-signature dedup) — it lets you see at a glance how far back the
    /// last backfill went.
    pub fn set_backfill_done(&self, wallet_label: &str, top_slot: u64) -> Result<(), BoxError> {
        let state_clone;
        {
            let mut g = self.inner.lock().expect("Persistence::inner poisoned");
            if let Some(cursor) = g.state.wallets.get_mut(wallet_label) {
                cursor.backfill_done_through_slot = Some(top_slot);
            }
            state_clone = g.state.clone();
        }
        write_state_atomic(state_path(&self.data_root), &state_clone)?;
        Ok(())
    }
}

fn trades_path(data_root: &Path, wallet_label: &str) -> PathBuf {
    data_root
        .join("wallets")
        .join(wallet_label)
        .join("trades.jsonl")
}

fn state_path(data_root: &Path) -> PathBuf {
    data_root.join("state.json")
}
