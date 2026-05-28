mod backfill;
mod bonding_curve;
mod config;
mod discord;
mod metadata;
mod parse;
mod price_tracker;
mod pumpportal;
mod pumpswap;
mod rpc;
mod state;
mod storage;

use crate::config::Config;
use crate::price_tracker::PriceTracker;
use crate::pumpportal::{RawTrade, spawn_account_trade_listener};
use crate::state::Persistence;
use crate::storage::BoxError;
use chrono::Utc;
use clap::Parser;
use log::{debug, error, info, warn};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::signature::Signature;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(version, about = "hades wallet monitor — log pump.fun/PumpSwap trades for a watchlist")]
struct Args {
    /// Path to config TOML.
    #[arg(long, default_value = "config.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    dotenvy::dotenv().ok();
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let args = Args::parse();
    let cfg = Arc::new(Config::load(&args.config)?);
    match serde_json::to_string(&*cfg) {
        Ok(json) => info!("config: {json}"),
        Err(e) => warn!("config: could not serialize to JSON ({e}); proceeding"),
    }

    let rpc_url =
        std::env::var("SOLANA_RPC_URL").map_err(|_| "SOLANA_RPC_URL not set in env (.env)")?;
    let webhook_url = std::env::var("MONITOR_DISCORD_WEBHOOK_URL").ok();
    match (&webhook_url, cfg.discord.enabled) {
        (Some(u), true) if !u.is_empty() => info!("discord notifications enabled"),
        (_, false) => info!("discord notifications disabled (config.discord.enabled = false)"),
        _ => info!("discord notifications disabled (MONITOR_DISCORD_WEBHOOK_URL not set)"),
    }

    let data_root = PathBuf::from(&cfg.data_dir);
    storage::ensure_dir(data_root.join("wallets"))?;
    storage::ensure_dir(data_root.join("tokens"))?;
    storage::ensure_dir(data_root.join("price_ticks"))?;
    for w in &cfg.wallets {
        storage::ensure_dir(data_root.join("wallets").join(&w.label))?;
    }

    info!("monitoring {} wallet(s):", cfg.wallets.len());
    for w in &cfg.wallets {
        info!("  - {} ({})", w.label, w.address);
    }
    info!(
        "backfill: enabled={} days={} max_sigs_per_wallet={}",
        cfg.backfill.enabled, cfg.backfill.days, cfg.backfill.max_sigs_per_wallet
    );
    info!(
        "tracker: poll_ms={} exit_grace={}s hard_cap={}s max_concurrent={}",
        cfg.monitor.price_poll_interval_ms,
        cfg.monitor.tracker_exit_grace_secs,
        cfg.monitor.tracker_hard_cap_secs,
        cfg.monitor.max_concurrent_trackers,
    );

    // "confirmed" everywhere — finalized would add ~13s of lag, which is
    // pointless when our WS source itself ships confirmed events.
    let rpc = Arc::new(RpcClient::new_with_commitment(
        rpc_url,
        CommitmentConfig::confirmed(),
    ));

    // Lookup map for the orchestrator: PumpPortal frames carry the trader's
    // pubkey, we want our human-readable label for log lines + file paths.
    let label_by_pubkey: Arc<HashMap<String, String>> = Arc::new(
        cfg.wallets
            .iter()
            .map(|w| (w.address.clone(), w.label.clone()))
            .collect(),
    );

    // Prime dedup + first-touch state from existing trades.jsonl. This is
    // the resume-safety mechanism: a restart never double-records.
    let persistence = Arc::new(Persistence::load(data_root.clone(), &cfg.wallets)?);

    // Historical backfill (if enabled). Idempotent — already-recorded sigs
    // are skipped via the same dedup set that protects live recording.
    if cfg.backfill.enabled {
        if let Err(e) = backfill::run(
            rpc.clone(),
            persistence.clone(),
            &cfg.wallets,
            cfg.backfill.days,
            cfg.backfill.max_sigs_per_wallet,
        )
        .await
        {
            warn!("backfill: top-level error: {e}");
        }
    } else {
        info!("backfill: disabled in config; skipping");
    }

    // Price tracker. Stays idle until the first live trade event hits a
    // mint — backfill does NOT spawn trackers (historical pool state is
    // meaningless).
    let price_tracker = PriceTracker::new(rpc.clone(), data_root.clone(), &cfg.monitor);

    let ws_url = match std::env::var("PUMPPORTAL_API_KEY") {
        Ok(k) if !k.is_empty() => format!("wss://pumpportal.fun/api/data?api-key={k}"),
        _ => "wss://pumpportal.fun/api/data".to_string(),
    };
    let wallet_pubkeys: Vec<String> = cfg.wallets.iter().map(|w| w.address.clone()).collect();
    let mut rx = spawn_account_trade_listener(ws_url, wallet_pubkeys);

    info!("live monitor running. Waiting for trades…");

    while let Some(raw) = rx.recv().await {
        // Subscription should ensure only watched wallets surface here, but
        // a stale resubscribe or PumpPortal-side filtering oddity could leak
        // an unknown wallet; drop it rather than panic.
        let label = match label_by_pubkey.get(&raw.trader_public_key) {
            Some(l) => l.clone(),
            None => {
                debug!(
                    "received trade for non-watched wallet {}; ignoring",
                    raw.trader_public_key
                );
                continue;
            }
        };

        // Atomic dedup: if another emit already claimed this signature
        // (re-emission from PumpPortal under reconnect, or a duplicate
        // frame), skip without burning an RPC call.
        if !persistence.try_claim_signature(&raw.signature) {
            debug!("duplicate signature {}; skipping", raw.signature);
            continue;
        }

        let rpc2 = rpc.clone();
        let persistence2 = persistence.clone();
        let tracker2 = price_tracker.clone();
        tokio::spawn(async move {
            handle_trade(rpc2, persistence2, tracker2, label, raw).await;
        });
    }

    error!("PumpPortal listener channel closed; exiting.");
    Ok(())
}

async fn handle_trade(
    rpc: Arc<RpcClient>,
    persistence: Arc<Persistence>,
    price_tracker: Arc<PriceTracker>,
    label: String,
    raw: RawTrade,
) {
    let captured_at = Utc::now().timestamp();
    let signature = match Signature::from_str(&raw.signature) {
        Ok(s) => s,
        Err(e) => {
            warn!(
                "trade {}: invalid signature ({e}); skipping",
                raw.signature
            );
            return;
        }
    };

    // Enrichment is best-effort: if the RPC can't see the tx yet or the
    // parser can't make sense of the encoding, we still record the trade
    // with what we have from the WS frame, marked `enriched: false`. Losing
    // a captured trade because the RPC blinked is the worse failure mode.
    let enrichment = match rpc::fetch_transaction(&rpc, &signature).await {
        Ok(tx) => match parse::enrich(&raw.trader_public_key, &raw.mint, &tx) {
            Ok(e) => Some(e),
            Err(err) => {
                warn!(
                    "trade {}: enrichment parse failed ({err}); recording WS-only",
                    raw.signature
                );
                None
            }
        },
        Err(err) => {
            warn!(
                "trade {}: getTransaction failed ({err}); recording WS-only",
                raw.signature
            );
            None
        }
    };

    let first_touch = !persistence.has_seen_mint(&label, &raw.mint);
    let Some(event) = parse::build_trade_event(
        &raw,
        &label,
        enrichment.as_ref(),
        first_touch,
        captured_at,
    ) else {
        warn!(
            "trade {}: could not build TradeEvent (unknown venue or txType?); skipping",
            raw.signature
        );
        return;
    };

    if let Err(e) = persistence.record_trade(&label, &event) {
        error!("trade {}: record_trade failed: {e}", event.signature);
        return;
    }

    // Hand the event to the price tracker. It will spawn a per-mint poller
    // on first touch and update the holder set on every subsequent trade.
    price_tracker.on_trade(&event);

    let venue_str = match event.venue {
        parse::Venue::PumpfunBc => "BC",
        parse::Venue::PumpSwap => "AMM",
    };
    let side_str = match event.side {
        parse::Side::Buy => "BUY",
        parse::Side::Sell => "SELL",
    };
    let sol_ui = event.sol_amount_lamports as f64 / 1_000_000_000.0;
    let prio_fee = event
        .priority_fee_microlamports_per_cu
        .map(|v| format!(" prio={v}µL/CU"))
        .unwrap_or_default();
    let tip = event
        .jito_tip_lamports
        .map(|v| format!(" jito={v}lam"))
        .unwrap_or_default();
    info!(
        "[{label}] {side_str} {venue_str} {sol_ui:.4} SOL {} sig={}{}{}{}",
        event.mint,
        event.signature,
        prio_fee,
        tip,
        if event.first_touch { " [first_touch]" } else { "" }
    );
}
