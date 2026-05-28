//! PumpPortal `subscribeAccountTrade` WebSocket feed.
//!
//! Subscribes to live trade events for all watched wallets on a single
//! connection. PumpPortal emits one frame per trade with most of the data
//! we need (mint, side, amounts, pool reserves at trade time, venue), so the
//! WS feed alone is enough to record an unenriched event. The RPC-side
//! enrichment in `parse::enrich` fills in priority fee, compute units, jito
//! tip, and pre/post balances.
//!
//! Reconnect strategy mirrors `hades-ps-trader/src/pumpportal.rs`: on any
//! error or clean close, sleep with exponential backoff (capped at 30s) and
//! resubscribe. Pings from the server are answered with pongs.
//!
//! Frame parsing is defensive: PumpPortal's exact field set varies (e.g.
//! `pool` was added later, `bondingCurveKey` is BC-only) so every optional
//! field is `Option<...>` and the parser drops frames missing the absolute
//! essentials (`signature`, `mint`, `traderPublicKey`, `txType`) without
//! erroring.

use crate::storage::BoxError;
use futures::{SinkExt, StreamExt};
use log::{debug, error, info, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::{Duration, sleep};
use tokio_tungstenite::{connect_async, tungstenite::Message};

/// Discriminator value PumpPortal uses for the `pool` field on BC trades.
const POOL_PUMP_BC: &str = "pump";
/// Discriminator value PumpPortal uses for the `pool` field on PumpSwap trades.
const POOL_PUMP_AMM: &str = "pump-amm";

/// Raw trade event as observed on the WS. Field set is the union of what we
/// reliably see across BC and AMM frames; absent fields stay `None`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawTrade {
    pub signature: String,
    pub mint: String,
    pub trader_public_key: String,
    /// `"buy"` or `"sell"` as emitted by PumpPortal.
    pub tx_type: String,
    /// UI token amount (float). Authoritative raw amount is recomputed
    /// from the tx pre/post token balance diff in `parse::enrich`.
    pub token_amount_ui: Option<f64>,
    /// UI SOL amount (float).
    pub sol_amount_ui: Option<f64>,
    /// `"pump"` (BC) or `"pump-amm"` (PumpSwap) — venue discriminator. If
    /// missing we infer from the presence of `bondingCurveKey` (BC) vs not.
    pub pool: Option<String>,
    /// Wallet's new UI token balance after the trade, if PumpPortal supplies it.
    pub new_token_balance_ui: Option<f64>,
    pub v_tokens_in_bonding_curve: Option<f64>,
    pub v_sol_in_bonding_curve: Option<f64>,
    pub market_cap_sol: Option<f64>,
    pub bonding_curve_key: Option<String>,
    /// Token symbol if PumpPortal echoes it on this frame; cached separately
    /// via metadata lookups when missing.
    pub name: Option<String>,
    pub symbol: Option<String>,
}

impl RawTrade {
    /// Best-effort venue inference. `pool` is preferred; we fall back to the
    /// presence of a `bondingCurveKey` (BC) when `pool` is missing.
    pub fn infer_venue(&self) -> Option<crate::parse::Venue> {
        match self.pool.as_deref() {
            Some(POOL_PUMP_BC) => Some(crate::parse::Venue::PumpfunBc),
            Some(POOL_PUMP_AMM) => Some(crate::parse::Venue::PumpSwap),
            _ => {
                if self.bonding_curve_key.is_some() {
                    Some(crate::parse::Venue::PumpfunBc)
                } else {
                    None
                }
            }
        }
    }
}

/// Spawn the WS listener task. Returns a receiver fed with one `RawTrade`
/// per parseable trade frame. The task lives until the channel receiver is
/// dropped (the orchestrator owns the receiver for the bot's lifetime).
pub fn spawn_account_trade_listener(
    ws_url: String,
    wallet_keys: Vec<String>,
) -> mpsc::UnboundedReceiver<RawTrade> {
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        if wallet_keys.is_empty() {
            warn!("pumpportal: no wallets to subscribe; listener exiting");
            return;
        }
        let mut backoff = 1u64;
        loop {
            match run(&ws_url, &wallet_keys, &tx).await {
                Ok(()) => {
                    info!("pumpportal ws closed; reconnecting in {backoff}s");
                }
                Err(e) => {
                    error!("pumpportal ws error: {e}; reconnecting in {backoff}s");
                }
            }
            sleep(Duration::from_secs(backoff)).await;
            backoff = backoff.saturating_mul(2).min(30);
        }
    });
    rx
}

async fn run(
    ws_url: &str,
    wallet_keys: &[String],
    tx: &mpsc::UnboundedSender<RawTrade>,
) -> Result<(), BoxError> {
    let (ws, _) = connect_async(ws_url).await?;
    let (mut write, mut read) = ws.split();

    let sub = json!({
        "method": "subscribeAccountTrade",
        "keys": wallet_keys,
    })
    .to_string();
    write.send(Message::Text(sub)).await?;
    info!(
        "pumpportal: subscribed subscribeAccountTrade for {} wallet(s)",
        wallet_keys.len()
    );

    while let Some(msg) = read.next().await {
        match msg? {
            Message::Text(text) => {
                let v: Value = match serde_json::from_str(&text) {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("pumpportal: non-JSON frame: {e} :: {text}");
                        continue;
                    }
                };
                // Subscription ack / error frames — log and continue.
                if v.get("message").is_some() || v.get("errors").is_some() {
                    debug!("pumpportal control frame: {v}");
                    continue;
                }
                match parse_frame(&v) {
                    Some(raw) => {
                        if tx.send(raw).is_err() {
                            // Receiver dropped — orchestrator went away.
                            return Ok(());
                        }
                    }
                    None => {
                        debug!("pumpportal frame missing required fields, skipping: {v}");
                    }
                }
            }
            Message::Ping(p) => write.send(Message::Pong(p)).await?,
            Message::Close(_) => break,
            _ => {}
        }
    }
    Ok(())
}

fn parse_frame(v: &Value) -> Option<RawTrade> {
    let signature = v.get("signature")?.as_str()?.to_string();
    let mint = v.get("mint")?.as_str()?.to_string();
    let trader_public_key = v.get("traderPublicKey")?.as_str()?.to_string();
    let tx_type = v.get("txType")?.as_str()?.to_string();
    if tx_type != "buy" && tx_type != "sell" {
        return None;
    }
    Some(RawTrade {
        signature,
        mint,
        trader_public_key,
        tx_type,
        token_amount_ui: v.get("tokenAmount").and_then(Value::as_f64),
        sol_amount_ui: v.get("solAmount").and_then(Value::as_f64),
        pool: v.get("pool").and_then(Value::as_str).map(str::to_string),
        new_token_balance_ui: v.get("newTokenBalance").and_then(Value::as_f64),
        v_tokens_in_bonding_curve: v
            .get("vTokensInBondingCurve")
            .and_then(Value::as_f64),
        v_sol_in_bonding_curve: v.get("vSolInBondingCurve").and_then(Value::as_f64),
        market_cap_sol: v.get("marketCapSol").and_then(Value::as_f64),
        bonding_curve_key: v
            .get("bondingCurveKey")
            .and_then(Value::as_str)
            .map(str::to_string),
        name: v.get("name").and_then(Value::as_str).map(str::to_string),
        symbol: v.get("symbol").and_then(Value::as_str).map(str::to_string),
    })
}
