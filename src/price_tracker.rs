//! Reactive per-mint price tracker.
//!
//! Spawned the first time a live trade event from any watched wallet hits a
//! mint we haven't already tracked. Reads the PumpSwap pool every
//! `monitor.price_poll_interval_ms` and appends price + liquidity ticks to
//! `data/price_ticks/<mint>.jsonl`.
//!
//! Lifecycle per mint:
//!   - Spawn (one-time RPC pool discovery via `pumpswap::find_pool`).
//!   - Poll loop: on every interval, read both vaults via
//!     `fetch_pool_state` and emit a `PriceTick`. RPC errors are logged and
//!     skipped, not propagated — a transient blip doesn't kill the tracker.
//!   - Exit when *any* of:
//!       - Hard cap from spawn time (`tracker_hard_cap_secs`).
//!       - The set of watched holders for this mint has been empty for
//!         `tracker_exit_grace_secs` continuously (position closed; grace
//!         period captured to see immediate post-exit action).
//!
//! Holders are tracked across all watched wallets — when alpha1 exits but
//! alpha3 is still in the same mint, the tracker keeps polling. This makes
//! per-mint a natural unit rather than per-(wallet, mint).
//!
//! Concurrency is capped by `monitor.max_concurrent_trackers` via a
//! `Semaphore`. When the cap is hit, new mints are NOT tracked but the
//! trade events themselves are still recorded — a WARN logs the skip so
//! the cap is observable.
//!
//! Backfill events do not spawn trackers — historical pool state is
//! meaningless, and trying to retroactively reconstruct price would require
//! a much heavier per-pool tx walk.

use crate::config::MonitorConfig;
use crate::parse::{TradeEvent, Venue};
use crate::storage::{BoxError, append_jsonl};
use chrono::Utc;
use log::{debug, info, warn};
use serde::{Deserialize, Serialize};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::pubkey::Pubkey;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PriceTick {
    /// Unix seconds when we wrote this tick.
    pub ts: i64,
    pub mint: String,
    /// Always `"pump_swap"` for now; BC support will widen this when added.
    pub venue: &'static str,
    /// SOL per UI-token.
    pub price_sol_per_token: f64,
    /// Pool's quote-vault WSOL balance in SOL.
    pub pool_sol: f64,
    /// Wallet labels currently holding the mint, snapshot at this tick.
    /// Empty list means we're in the post-exit grace window.
    pub holders: Vec<String>,
}

/// Per-mint live state: who's holding it, when the holder set last emptied,
/// when this tracker spawned. The poll loop reads these fields each tick to
/// decide whether to exit.
struct TrackerHandle {
    mint: String,
    started_at: Instant,
    holders: Mutex<HashSet<String>>,
    /// `Some(t)` while the holder set has been continuously empty since `t`.
    /// Reset to `None` whenever a holder re-enters.
    last_empty_at: Mutex<Option<Instant>>,
}

pub struct PriceTracker {
    rpc: Arc<RpcClient>,
    data_root: PathBuf,
    poll_interval: Duration,
    read_timeout: Duration,
    exit_grace: Duration,
    hard_cap: Duration,
    semaphore: Arc<Semaphore>,
    max_concurrent: u32,
    registry: Mutex<HashMap<String, Arc<TrackerHandle>>>,
}

impl PriceTracker {
    pub fn new(rpc: Arc<RpcClient>, data_root: PathBuf, cfg: &MonitorConfig) -> Arc<Self> {
        // max_concurrent == 0 means "no cap" per config docs; encode as a
        // very large semaphore so try_acquire never fails.
        let max_concurrent = if cfg.max_concurrent_trackers == 0 {
            u32::MAX / 2
        } else {
            cfg.max_concurrent_trackers
        };
        Arc::new(Self {
            rpc,
            data_root,
            poll_interval: Duration::from_millis(cfg.price_poll_interval_ms),
            read_timeout: Duration::from_millis(cfg.pumpswap_read_timeout_ms),
            exit_grace: Duration::from_secs(cfg.tracker_exit_grace_secs),
            hard_cap: Duration::from_secs(cfg.tracker_hard_cap_secs),
            semaphore: Arc::new(Semaphore::new(max_concurrent as usize)),
            max_concurrent: cfg.max_concurrent_trackers,
            registry: Mutex::new(HashMap::new()),
        })
    }

    /// React to a recorded live trade event. PumpSwap-only for now; pump.fun
    /// BC venue gets a debug log and is skipped.
    pub fn on_trade(self: &Arc<Self>, event: &TradeEvent) {
        if !matches!(event.venue, Venue::PumpSwap) {
            debug!(
                "price_tracker: skipping non-PumpSwap venue ({:?}) for {}",
                event.venue, event.mint
            );
            return;
        }
        let Some(handle) = self.clone().ensure_tracker(&event.mint) else {
            return;
        };

        // Update holder set based on post-trade balance. Our enrichment fix
        // ensures `wallet_token_after_raw` is `Some(0)` even when the ATA
        // was closed; missing-value would be unusual but we treat it as
        // "presumed still holding" rather than dropping the wallet.
        let after = event.wallet_token_after_raw;
        {
            let mut holders = handle.holders.lock().expect("holders poisoned");
            let mut last_empty = handle.last_empty_at.lock().expect("last_empty poisoned");
            match after {
                Some(0) => {
                    holders.remove(&event.wallet_label);
                }
                Some(_) => {
                    holders.insert(event.wallet_label.clone());
                }
                None => {
                    holders.insert(event.wallet_label.clone());
                }
            }
            if holders.is_empty() {
                if last_empty.is_none() {
                    *last_empty = Some(Instant::now());
                }
            } else {
                *last_empty = None;
            }
            debug!(
                "price_tracker[{}]: holders={:?} empty_since={:?}",
                event.mint, *holders, *last_empty
            );
        }
    }

    /// Look up or spawn the tracker for `mint`. Returns `None` only when the
    /// global concurrency cap is hit (logged as a WARN so it's observable).
    /// Holds the registry mutex across the try_acquire + insert to prevent
    /// two concurrent calls from racing on the same mint.
    fn ensure_tracker(self: Arc<Self>, mint: &str) -> Option<Arc<TrackerHandle>> {
        let mut reg = self.registry.lock().expect("registry poisoned");
        if let Some(h) = reg.get(mint) {
            return Some(h.clone());
        }
        let permit = match self.semaphore.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!(
                    "price_tracker: concurrency cap ({}) reached; skipping tracker for {}",
                    self.max_concurrent, mint
                );
                return None;
            }
        };
        let handle = Arc::new(TrackerHandle {
            mint: mint.to_string(),
            started_at: Instant::now(),
            holders: Mutex::new(HashSet::new()),
            last_empty_at: Mutex::new(None),
        });
        reg.insert(mint.to_string(), handle.clone());
        drop(reg);

        let this = self.clone();
        let h = handle.clone();
        let mint_for_task = mint.to_string();
        tokio::spawn(async move {
            this.clone().run_tracker(h, permit).await;
            this.registry
                .lock()
                .expect("registry poisoned")
                .remove(&mint_for_task);
        });
        Some(handle)
    }

    async fn run_tracker(
        self: Arc<Self>,
        handle: Arc<TrackerHandle>,
        _permit: tokio::sync::OwnedSemaphorePermit,
    ) {
        let mint_pk = match Pubkey::from_str(&handle.mint) {
            Ok(p) => p,
            Err(e) => {
                warn!(
                    "price_tracker[{}]: invalid mint pubkey: {e}",
                    handle.mint
                );
                return;
            }
        };
        let pool = match crate::pumpswap::find_pool(&self.rpc, &mint_pk).await {
            Ok(p) => p,
            Err(e) => {
                warn!(
                    "price_tracker[{}]: pool discovery failed: {e}",
                    handle.mint
                );
                return;
            }
        };
        info!(
            "price_tracker[{}]: started (pool={})",
            handle.mint, pool.pool_id
        );
        let ticks_path = self
            .data_root
            .join("price_ticks")
            .join(format!("{}.jsonl", handle.mint));

        let mut ticker = tokio::time::interval(self.poll_interval);
        // The first interval fires immediately on construction; consume it
        // so we wait one poll_interval before our first read (matches what
        // a user expects when reading the bot startup log).
        ticker.tick().await;

        let mut tick_count: u64 = 0;
        let exit_reason: &str;
        loop {
            ticker.tick().await;
            // Termination check before each fetch — saves a wasted RPC call
            // when we're about to exit anyway.
            let now = Instant::now();
            if now.duration_since(handle.started_at) > self.hard_cap {
                exit_reason = "hard_cap";
                break;
            }
            let empty_at_opt = *handle
                .last_empty_at
                .lock()
                .expect("last_empty poisoned");
            if let Some(empty_at) = empty_at_opt {
                if now.duration_since(empty_at) > self.exit_grace {
                    exit_reason = "post_exit_grace";
                    break;
                }
            }

            match crate::pumpswap::fetch_pool_state(&self.rpc, &pool, self.read_timeout).await {
                Ok(state) => {
                    let holders: Vec<String> = handle
                        .holders
                        .lock()
                        .expect("holders poisoned")
                        .iter()
                        .cloned()
                        .collect();
                    let tick = PriceTick {
                        ts: Utc::now().timestamp(),
                        mint: handle.mint.clone(),
                        venue: "pump_swap",
                        price_sol_per_token: state.price_sol,
                        pool_sol: state.pool_sol,
                        holders,
                    };
                    if let Err(e) = append_jsonl::<PriceTick>(&ticks_path, &tick) {
                        warn!(
                            "price_tracker[{}]: append failed: {e}",
                            handle.mint
                        );
                    } else {
                        tick_count += 1;
                    }
                }
                Err(e) => {
                    debug!(
                        "price_tracker[{}]: fetch_pool_state: {e}",
                        handle.mint
                    );
                }
            }
        }
        let elapsed = handle.started_at.elapsed();
        info!(
            "price_tracker[{}]: exiting reason={exit_reason} ticks={tick_count} elapsed={:.1}s",
            handle.mint,
            elapsed.as_secs_f64()
        );
        // _permit drops here, releasing the concurrency slot.
    }
}

// Silence unused-import warning on `BoxError` while we have no fallible API
// surface on this module — the storage helpers we call return `BoxError` and
// the import is required for the type to resolve.
#[allow(dead_code)]
fn _box_error_marker(_: BoxError) {}
