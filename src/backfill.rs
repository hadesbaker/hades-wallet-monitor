//! Historical backfill. On startup (when `backfill.enabled = true`), walks
//! `getSignaturesForAddress` backwards for each watched wallet, filters to
//! confirmed pump.fun BC + PumpSwap trades, and persists them to
//! `data/wallets/<label>/trades.jsonl`.
//!
//! Idempotent across runs: the in-memory `seen_sigs` set is primed from
//! disk by `Persistence::load`, so a signature recorded in any prior run is
//! skipped before we even ask the RPC for the tx. That means re-running the
//! bot after a crash, or after extending `backfill.days`, never
//! double-records and always picks up the gap.
//!
//! Order of operations per wallet:
//!   1. Paginate `getSignaturesForAddress` with a `before` cursor.
//!   2. For each page: drop failed txs, drop already-seen sigs, then fetch
//!      and decode the rest in parallel (concurrency cap = 5).
//!   3. Stop when block_time falls below `now - days*86400` OR pagination
//!      returns a short page (we've reached end of history) OR the
//!      `max_sigs_per_wallet` cap is hit.
//!   4. Stamp `backfill_done_through_slot` on the wallet's cursor.
//!
//! Wallets are processed sequentially — backfill is RPC-bound and we want
//! predictable load on the endpoint rather than 4× concurrent walks.

use crate::config::WalletConfig;
use crate::parse::{decode_trade_from_tx, trade_event_from_decoded};
use crate::rpc::fetch_transaction;
use crate::state::Persistence;
use crate::storage::BoxError;
use chrono::Utc;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use log::{debug, info, warn};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_client::GetConfirmedSignaturesForAddress2Config;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

const PAGE_SIZE: usize = 1000;
const TX_FETCH_CONCURRENCY: usize = 5;
const SIG_PAGE_TIMEOUT_SECS: u64 = 30;

/// Run backfill for every wallet sequentially. `days` and
/// `max_sigs_per_wallet` are the config tunables (0 = unbounded sig cap).
/// Returns `Ok(())` even on per-wallet errors — backfill is best-effort and
/// errors are logged; the bot still proceeds to live monitoring.
pub async fn run(
    rpc: Arc<RpcClient>,
    persistence: Arc<Persistence>,
    wallets: &[WalletConfig],
    days: u32,
    max_sigs_per_wallet: u32,
) -> Result<(), BoxError> {
    if days == 0 || wallets.is_empty() {
        return Ok(());
    }
    let cutoff_unix = Utc::now().timestamp() - (days as i64) * 86_400;
    info!(
        "backfill: starting for {} wallet(s); cutoff={} ({}d back); max_sigs_per_wallet={}",
        wallets.len(),
        cutoff_unix,
        days,
        if max_sigs_per_wallet == 0 {
            "unbounded".to_string()
        } else {
            max_sigs_per_wallet.to_string()
        }
    );

    for w in wallets {
        let started = std::time::Instant::now();
        match backfill_wallet(&rpc, &persistence, w, cutoff_unix, max_sigs_per_wallet).await {
            Ok((scanned, recorded, top_slot)) => {
                if let Err(e) = persistence.set_backfill_done(&w.label, top_slot) {
                    warn!("backfill[{}]: set_backfill_done failed: {e}", w.label);
                }
                info!(
                    "backfill[{}]: done — {} sigs scanned, {} trades recorded, top_slot={} ({:.1}s)",
                    w.label,
                    scanned,
                    recorded,
                    top_slot,
                    started.elapsed().as_secs_f64()
                );
            }
            Err(e) => {
                warn!("backfill[{}]: aborted with error: {e}", w.label);
            }
        }
    }
    info!("backfill: all wallets done");
    Ok(())
}

/// Backfill a single wallet. Returns (signatures scanned, trades recorded,
/// top slot seen). Errors propagate up only for unrecoverable conditions
/// (unparseable pubkey/signature, RPC totally unreachable); per-tx
/// fetch/decode failures are logged and skipped.
async fn backfill_wallet(
    rpc: &Arc<RpcClient>,
    persistence: &Arc<Persistence>,
    w: &WalletConfig,
    cutoff_unix: i64,
    max_sigs_per_wallet: u32,
) -> Result<(usize, usize, u64), BoxError> {
    let pubkey = Pubkey::from_str(&w.address)?;
    let mut before: Option<Signature> = None;
    let mut scanned: usize = 0;
    let mut recorded: usize = 0;
    let mut top_slot: u64 = 0;

    info!(
        "backfill[{}]: walking history (pubkey {})",
        w.label, w.address
    );

    loop {
        if max_sigs_per_wallet > 0 && scanned >= max_sigs_per_wallet as usize {
            debug!(
                "backfill[{}]: hit max_sigs_per_wallet={}, stopping pagination",
                w.label, max_sigs_per_wallet
            );
            break;
        }

        let cfg = GetConfirmedSignaturesForAddress2Config {
            before,
            until: None,
            limit: Some(PAGE_SIZE),
            commitment: Some(CommitmentConfig::confirmed()),
        };
        let sigs = match tokio::time::timeout(
            Duration::from_secs(SIG_PAGE_TIMEOUT_SECS),
            rpc.get_signatures_for_address_with_config(&pubkey, cfg),
        )
        .await
        {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => return Err(format!("getSignaturesForAddress: {e}").into()),
            Err(_) => return Err("getSignaturesForAddress timed out".into()),
        };
        if sigs.is_empty() {
            break;
        }
        let page_len = sigs.len();
        if let Some(first) = sigs.first() {
            top_slot = top_slot.max(first.slot);
        }
        let last_sig_str = sigs.last().unwrap().signature.clone();

        // Filter pass: classify each sig — count it toward `scanned`, drop
        // failed/cutoff-past/already-seen, and collect what's left for fetch.
        let mut to_fetch: Vec<String> = Vec::new();
        let mut hit_cutoff = false;
        for s in &sigs {
            scanned += 1;
            if max_sigs_per_wallet > 0 && scanned > max_sigs_per_wallet as usize {
                break;
            }
            if let Some(bt) = s.block_time {
                if bt < cutoff_unix {
                    hit_cutoff = true;
                    break;
                }
            }
            if s.err.is_some() {
                continue;
            }
            if !persistence.try_claim_signature(&s.signature) {
                continue;
            }
            to_fetch.push(s.signature.clone());
        }

        // Fetch + decode + record in parallel, capped at TX_FETCH_CONCURRENCY.
        let mut fut = FuturesUnordered::new();
        for sig_str in to_fetch {
            let rpc2 = rpc.clone();
            let persistence2 = persistence.clone();
            let label = w.label.clone();
            let address = w.address.clone();
            fut.push(async move {
                fetch_and_record_one(rpc2, persistence2, sig_str, label, address).await
            });
            if fut.len() >= TX_FETCH_CONCURRENCY {
                if let Some(rec) = fut.next().await {
                    if rec {
                        recorded += 1;
                    }
                }
            }
        }
        while let Some(rec) = fut.next().await {
            if rec {
                recorded += 1;
            }
        }

        if scanned % 500 == 0 {
            info!(
                "backfill[{}]: progress — {} scanned, {} recorded so far",
                w.label, scanned, recorded
            );
        }

        if hit_cutoff {
            debug!(
                "backfill[{}]: reached block_time cutoff, stopping",
                w.label
            );
            break;
        }
        if page_len < PAGE_SIZE {
            // End of history.
            break;
        }
        before = Some(Signature::from_str(&last_sig_str)?);
    }

    Ok((scanned, recorded, top_slot))
}

async fn fetch_and_record_one(
    rpc: Arc<RpcClient>,
    persistence: Arc<Persistence>,
    signature: String,
    wallet_label: String,
    wallet_address: String,
) -> bool {
    let sig = match Signature::from_str(&signature) {
        Ok(s) => s,
        Err(e) => {
            warn!("backfill[{wallet_label}]: invalid signature {signature}: {e}");
            return false;
        }
    };
    let tx = match fetch_transaction(&rpc, &sig).await {
        Ok(t) => t,
        Err(e) => {
            debug!("backfill[{wallet_label}]: tx fetch skip {signature}: {e}");
            return false;
        }
    };
    let decoded = match decode_trade_from_tx(&tx, &wallet_address) {
        Ok(Some(d)) => d,
        Ok(None) => return false,
        Err(e) => {
            warn!("backfill[{wallet_label}]: decode error on {signature}: {e}");
            return false;
        }
    };
    let first_touch = !persistence.has_seen_mint(&wallet_label, &decoded.mint);
    let captured_at = Utc::now().timestamp();
    let event = trade_event_from_decoded(decoded, &wallet_label, first_touch, captured_at);
    if let Err(e) = persistence.record_trade(&wallet_label, &event) {
        warn!(
            "backfill[{wallet_label}]: record_trade failed for {signature}: {e}"
        );
        return false;
    }
    true
}
