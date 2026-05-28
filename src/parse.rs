//! Trade event schema + on-chain decoding.
//!
//! Three responsibilities, kept together because they share the `TradeEvent`
//! schema and the tx layout knowledge:
//! 1. `TradeEvent` — the canonical, fully-enriched record persisted to
//!    `data/wallets/<label>/trades.jsonl`.
//! 2. `enrich(trader, mint, tx)` — given a tx and the trader+mint we already
//!    know, extract priority fee, CU, jito tip, total tx fee, pre/post SOL +
//!    token balances. Used by the live path which already has venue/side/mint
//!    from the PumpPortal WS frame.
//! 3. `decode_trade_from_tx(trader, tx)` — given only a tx and a trader, decide
//!    whether this is a pump.fun BC or PumpSwap trade by that wallet, and if
//!    so emit a `DecodedTrade` with venue, side, mint, and amounts derived
//!    purely from chain data. Used by the backfill path which has no WS frame.
//!
//! Both decoders end up calling `enrich` internally so every produced
//! `TradeEvent` has the same set of fields populated regardless of whether
//! it came from live or backfill.

use crate::pumpportal::RawTrade;
use crate::storage::BoxError;
use serde::{Deserialize, Serialize};
use solana_transaction_status::option_serializer::OptionSerializer;
use solana_transaction_status::{
    EncodedConfirmedTransactionWithStatusMeta, EncodedTransaction, UiCompiledInstruction,
    UiInstruction, UiMessage,
};

/// Solana ComputeBudget program. Hosts SetComputeUnitPrice / SetComputeUnitLimit.
pub const COMPUTE_BUDGET_PROGRAM_ID: &str = "ComputeBudget111111111111111111111111111111";

/// pump.fun bonding-curve program.
pub const PUMPFUN_PROGRAM_ID: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";

/// PumpSwap AMM program.
pub const PUMPSWAP_PROGRAM_ID: &str = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA";

/// WSOL mint. Excluded when identifying the trader's "real" token delta —
/// most pump trades wrap/unwrap WSOL in the same tx, so WSOL balance deltas
/// are not the signal we want.
pub const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";

const SYSTEM_PROGRAM_ID: &str = "11111111111111111111111111111111";

/// Jito tip accounts. A tx that pays MEV via Jito sends a SystemProgram::Transfer
/// to exactly one of these. We treat any transfer FROM the trader TO one of
/// these as the jito tip for the trade. List is the eight published Jito tip
/// receivers.
pub const JITO_TIP_ACCOUNTS: &[&str] = &[
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pivKeVBBjNs1XnWdF2qB",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
];

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    /// pump.fun bonding-curve trade, pre-graduation.
    PumpfunBc,
    /// PumpSwap AMM trade, post-graduation.
    PumpSwap,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

/// One trade by a watched wallet on pump.fun BC or PumpSwap.
///
/// Field provenance:
/// - `wallet`, `wallet_label`, `signature`, `slot`, `block_time`, `mint`,
///   `venue`, `side`, `token_amount_raw`, `sol_amount_lamports`,
///   `price_sol_per_token`, `pool_sol_after`, `pool_tokens_after`,
///   `market_cap_sol` — all sourced from the PumpPortal WS frame.
/// - `priority_fee_microlamports_per_cu`, `compute_unit_limit`,
///   `compute_units_consumed`, `jito_tip_lamports`, `tx_fee_lamports`,
///   `wallet_sol_before_lamports`, `wallet_sol_after_lamports`,
///   `wallet_token_before_raw`, `wallet_token_after_raw`, `token_decimals`
///   — extracted from the fetched confirmed transaction.
/// - `first_touch` — set by the orchestrator from the in-memory
///   `seen_mints` set, computed against this wallet's existing trade
///   history at process start.
/// - `enriched` — `true` if the tx fetch + parse succeeded; `false` means
///   we recorded the WS frame data only because enrichment failed (RPC
///   error, parse error, etc.). Downstream analysis should be tolerant of
///   `Option` fields being `None` when `enriched` is false.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TradeEvent {
    // ---- Identity ----
    pub wallet: String,
    pub wallet_label: String,
    pub signature: String,
    pub slot: u64,
    /// Unix seconds. 0 if the WS frame lacked one and the tx meta didn't have it.
    pub block_time: i64,
    /// Unix seconds — when this process observed the trade.
    pub captured_at: i64,

    // ---- Trade core ----
    pub venue: Venue,
    pub side: Side,
    pub mint: String,
    pub token_amount_raw: u64,
    /// Filled by enrichment from the tx's pre/post token balances; 0 if
    /// enrichment failed.
    pub token_decimals: u8,
    pub sol_amount_lamports: u64,
    /// SOL per UI-token, computed from the WS frame's `sol_amount` /
    /// `token_amount`. Null if the WS frame's amounts were missing or zero.
    pub price_sol_per_token: Option<f64>,

    // ---- Pool state at trade time (from WS frame) ----
    /// WSOL liquidity in the BC / PumpSwap pool after this trade, in SOL.
    pub pool_sol_after: Option<f64>,
    /// Token reserves after the trade, in UI units.
    pub pool_tokens_after: Option<f64>,
    /// Market cap in SOL at trade time, as reported by PumpPortal.
    pub market_cap_sol: Option<f64>,

    // ---- Enrichment (from getTransaction) ----
    pub priority_fee_microlamports_per_cu: Option<u64>,
    pub compute_unit_limit: Option<u32>,
    pub compute_units_consumed: Option<u64>,
    pub jito_tip_lamports: Option<u64>,
    pub tx_fee_lamports: Option<u64>,
    /// Slippage tolerance the trader set on the swap, in basis points.
    /// Reserved for a later phase that parses pump.fun / PumpSwap
    /// instruction data layouts. `None` for now.
    pub slippage_bps: Option<u64>,
    pub wallet_sol_before_lamports: Option<u64>,
    pub wallet_sol_after_lamports: Option<u64>,
    pub wallet_token_before_raw: Option<u64>,
    pub wallet_token_after_raw: Option<u64>,

    // ---- Derived flags ----
    /// True iff this is the first time the bot has seen this wallet trade
    /// this mint (across the wallet's entire on-disk history at process
    /// start, plus any prior live events this run).
    pub first_touch: bool,
    /// True iff `enrich` ran successfully.
    pub enriched: bool,
}

/// Extracted fields from a confirmed tx. Returned by `enrich` and folded
/// into a `TradeEvent` by the orchestrator.
#[derive(Debug, Default, Clone)]
pub struct Enrichment {
    pub block_time: Option<i64>,
    pub slot: Option<u64>,
    pub priority_fee_microlamports_per_cu: Option<u64>,
    pub compute_unit_limit: Option<u32>,
    pub compute_units_consumed: Option<u64>,
    pub jito_tip_lamports: Option<u64>,
    pub tx_fee_lamports: Option<u64>,
    pub wallet_sol_before_lamports: Option<u64>,
    pub wallet_sol_after_lamports: Option<u64>,
    pub wallet_token_before_raw: Option<u64>,
    pub wallet_token_after_raw: Option<u64>,
    pub token_decimals: Option<u8>,
}

/// Inspect the confirmed tx and pull out everything we can't get from the
/// PumpPortal WS frame. Best-effort — any missing piece becomes `None`. The
/// returned `Enrichment` is composed with the WS-sourced fields by the
/// orchestrator to produce the final `TradeEvent`.
pub fn enrich(
    trader_pubkey: &str,
    mint: &str,
    tx: &EncodedConfirmedTransactionWithStatusMeta,
) -> Result<Enrichment, BoxError> {
    let mut out = Enrichment {
        block_time: tx.block_time,
        slot: Some(tx.slot),
        ..Default::default()
    };

    let Some(meta) = tx.transaction.meta.as_ref() else {
        return Ok(out);
    };

    out.tx_fee_lamports = Some(meta.fee);
    out.compute_units_consumed = unwrap_opt(&meta.compute_units_consumed);

    // Account keys: needed to (a) find the trader's index for pre/post
    // balance reads, (b) resolve instruction program IDs by index, (c)
    // identify Jito tip transfer destinations.
    let (account_keys, instructions) = match &tx.transaction.transaction {
        EncodedTransaction::Json(ui_tx) => match &ui_tx.message {
            UiMessage::Raw(raw_msg) => {
                (raw_msg.account_keys.clone(), raw_msg.instructions.clone())
            }
            UiMessage::Parsed(_) => {
                // We deliberately request JsonParsed=false in rpc.rs; if this
                // branch ever fires the RPC returned a different encoding
                // than we asked for. Skip the instruction-dependent fields
                // rather than blowing up — `enriched: true` still gets set
                // because fee/balances came through.
                return Ok(out);
            }
        },
        _ => return Ok(out),
    };

    let trader_index = account_keys.iter().position(|k| k == trader_pubkey);

    // SOL balances at the trader's account index.
    if let Some(i) = trader_index {
        out.wallet_sol_before_lamports = meta.pre_balances.get(i).copied();
        out.wallet_sol_after_lamports = meta.post_balances.get(i).copied();
    }

    // Token balances for this mint owned by the trader. Walk pre/post token
    // balances, match on (mint == mint) AND (owner == trader). The amount
    // strings are decimal-formatted raw values; parse to u64.
    //
    // Interpretation rules for "entry absent":
    //   - Pre absent, post present  → ATA was created in this tx → before = 0.
    //   - Pre present, post absent  → ATA was closed in this tx → after = 0.
    //     (Pump.fun sells with `closeAccount` reclaim rent on full exits;
    //     skipping this leaves PnL/position analysis blind to those exits.)
    //   - Both absent                → entry not present at all; we leave
    //     both `None` so downstream knows we couldn't read this trade.
    let mut pre_present = false;
    let mut post_present = false;
    if let OptionSerializer::Some(pre) = &meta.pre_token_balances {
        for tb in pre {
            if tb.mint == mint && opt_str(&tb.owner) == Some(trader_pubkey) {
                pre_present = true;
                if let Ok(raw_amt) = tb.ui_token_amount.amount.parse::<u64>() {
                    out.wallet_token_before_raw = Some(raw_amt);
                }
                out.token_decimals = Some(tb.ui_token_amount.decimals);
                break;
            }
        }
    }
    if let OptionSerializer::Some(post) = &meta.post_token_balances {
        for tb in post {
            if tb.mint == mint && opt_str(&tb.owner) == Some(trader_pubkey) {
                post_present = true;
                if let Ok(raw_amt) = tb.ui_token_amount.amount.parse::<u64>() {
                    out.wallet_token_after_raw = Some(raw_amt);
                }
                if out.token_decimals.is_none() {
                    out.token_decimals = Some(tb.ui_token_amount.decimals);
                }
                break;
            }
        }
    }
    if pre_present && !post_present {
        out.wallet_token_after_raw = Some(0);
    } else if post_present && !pre_present {
        out.wallet_token_before_raw = Some(0);
    }

    // Compute budget + jito tip walk. Inner instructions can also carry
    // ComputeBudget calls but in practice CU price/limit are set in top-level
    // instructions, so iterate the outer ones only.
    let mut jito_tip_total: u64 = 0;
    for ix in &instructions {
        let Some(program_id) = account_keys.get(ix.program_id_index as usize) else {
            continue;
        };
        if program_id == COMPUTE_BUDGET_PROGRAM_ID {
            if let Some((kind, value)) = decode_compute_budget(&ix.data) {
                match kind {
                    ComputeBudgetIx::SetComputeUnitPrice => {
                        out.priority_fee_microlamports_per_cu = Some(value);
                    }
                    ComputeBudgetIx::SetComputeUnitLimit => {
                        out.compute_unit_limit = Some(value as u32);
                    }
                }
            }
        } else if program_id == SYSTEM_PROGRAM_ID {
            // SystemProgram::Transfer is variant 2 in little-endian u32. Data
            // layout for Transfer: [2,0,0,0, lamports:u64].
            if let Some((dest_index, lamports)) = decode_system_transfer(ix) {
                if let Some(dest_key) = account_keys.get(dest_index) {
                    if JITO_TIP_ACCOUNTS.iter().any(|t| *t == dest_key.as_str()) {
                        // Sum in case a tx had multiple tip transfers.
                        jito_tip_total = jito_tip_total.saturating_add(lamports);
                    }
                }
            }
        }
    }
    if jito_tip_total > 0 {
        out.jito_tip_lamports = Some(jito_tip_total);
    }

    Ok(out)
}

/// Detected trade extracted purely from chain data. Backfill produces these
/// and the orchestrator wraps each one into a `TradeEvent` (filling in
/// `first_touch`, `captured_at`, and `wallet_label` from its own state).
#[derive(Debug, Clone)]
pub struct DecodedTrade {
    pub signature: String,
    pub slot: u64,
    pub block_time: i64,
    pub trader_pubkey: String,
    pub venue: Venue,
    pub side: Side,
    pub mint: String,
    pub token_amount_raw: u64,
    pub token_decimals: u8,
    pub sol_amount_lamports: u64,
    pub price_sol_per_token: Option<f64>,
    pub enrichment: Enrichment,
}

/// Inspect a confirmed tx and decide whether it represents a pump.fun BC or
/// PumpSwap trade by `trader_pubkey`. Returns `Ok(None)` for any tx that
/// isn't a trade we care about — failed, signed by someone else, doesn't
/// touch a pump program, or doesn't move a non-WSOL token in/out of the
/// trader. Returns `Ok(Some(_))` with full trade details derived purely
/// from the tx itself when it is a trade.
///
/// This is the backfill counterpart of the live path's `build_trade_event`
/// (which composes from a PumpPortal frame + enrichment). Both produce the
/// same `TradeEvent` shape downstream.
pub fn decode_trade_from_tx(
    tx: &EncodedConfirmedTransactionWithStatusMeta,
    trader_pubkey: &str,
) -> Result<Option<DecodedTrade>, BoxError> {
    let meta = match tx.transaction.meta.as_ref() {
        Some(m) => m,
        None => return Ok(None),
    };
    // Failed txs aren't trades.
    if meta.err.is_some() {
        return Ok(None);
    }

    let (account_keys, instructions, signature) = match &tx.transaction.transaction {
        EncodedTransaction::Json(ui_tx) => match &ui_tx.message {
            UiMessage::Raw(raw_msg) => (
                raw_msg.account_keys.clone(),
                raw_msg.instructions.clone(),
                ui_tx.signatures.first().cloned().unwrap_or_default(),
            ),
            UiMessage::Parsed(_) => return Ok(None),
        },
        _ => return Ok(None),
    };

    // Trader must be the fee payer (account_keys[0]). `getSignaturesForAddress`
    // includes txs where the wallet was merely referenced, but we only want
    // trades the wallet itself signed.
    if account_keys.first().map(String::as_str) != Some(trader_pubkey) {
        return Ok(None);
    }

    // Identify venue by scanning top-level + inner instructions for a pump
    // program touch. Inner instructions matter because some wallets route
    // through a custom program that CPIs into pump.fun.
    let mut saw_bc = false;
    let mut saw_amm = false;
    let mut scan = |program_id_index: u8| {
        if let Some(prog) = account_keys.get(program_id_index as usize) {
            if prog == PUMPFUN_PROGRAM_ID {
                saw_bc = true;
            } else if prog == PUMPSWAP_PROGRAM_ID {
                saw_amm = true;
            }
        }
    };
    for ix in &instructions {
        scan(ix.program_id_index);
    }
    if let OptionSerializer::Some(inner) = &meta.inner_instructions {
        for group in inner {
            for ix in &group.instructions {
                if let UiInstruction::Compiled(c) = ix {
                    scan(c.program_id_index);
                }
            }
        }
    }
    let venue = match (saw_bc, saw_amm) {
        (true, _) => Venue::PumpfunBc, // BC takes precedence — if both fire it's a graduation-adjacent tx
        (false, true) => Venue::PumpSwap,
        (false, false) => return Ok(None),
    };

    // Find the trader's non-WSOL token balance delta. That's the mint, the
    // side (positive = buy), and the raw token amount.
    let pre = collect_trader_token_balances(&meta.pre_token_balances, trader_pubkey);
    let post = collect_trader_token_balances(&meta.post_token_balances, trader_pubkey);
    let (mint, side, token_amount_raw, token_decimals) =
        match find_token_delta(&pre, &post) {
            Some(t) => t,
            None => return Ok(None),
        };

    // SOL amount: trader's lamports delta corrected for tx fee + jito tip.
    // Buy:  pre_sol - post_sol = sol_for_tokens + tx_fee + jito_tip
    //       → sol_for_tokens = (pre_sol - post_sol) - tx_fee - jito_tip
    // Sell: post_sol - pre_sol = sol_received - tx_fee - jito_tip
    //       → sol_received = (post_sol - pre_sol) + tx_fee + jito_tip
    let tx_fee = meta.fee;
    let jito_tip = sum_jito_tips(&account_keys, &instructions, trader_pubkey);
    let pre_sol = *meta.pre_balances.first().unwrap_or(&0);
    let post_sol = *meta.post_balances.first().unwrap_or(&0);
    let sol_amount_lamports = match side {
        Side::Buy => pre_sol
            .saturating_sub(post_sol)
            .saturating_sub(tx_fee)
            .saturating_sub(jito_tip),
        Side::Sell => post_sol
            .saturating_sub(pre_sol)
            .saturating_add(tx_fee)
            .saturating_add(jito_tip),
    };

    let token_ui = token_amount_raw as f64 / 10f64.powi(token_decimals as i32);
    let sol_ui = sol_amount_lamports as f64 / 1_000_000_000.0;
    let price_sol_per_token = if token_ui > 0.0 { Some(sol_ui / token_ui) } else { None };

    // Enrich with the same extractor the live path uses. We already know the
    // trader and the mint, so `enrich` only fills priority fee + CU + jito
    // tip (again, idempotently) + pre/post balances + token decimals.
    let enrichment = enrich(trader_pubkey, &mint, tx)?;

    Ok(Some(DecodedTrade {
        signature,
        slot: tx.slot,
        block_time: tx.block_time.unwrap_or(0),
        trader_pubkey: trader_pubkey.to_string(),
        venue,
        side,
        mint,
        token_amount_raw,
        token_decimals,
        sol_amount_lamports,
        price_sol_per_token,
        enrichment,
    }))
}

/// Build a `TradeEvent` from a `DecodedTrade` produced by backfill. Mirrors
/// `build_trade_event` but sources venue/side/mint/amounts from the decoder
/// instead of the WS frame.
pub fn trade_event_from_decoded(
    d: DecodedTrade,
    wallet_label: &str,
    first_touch: bool,
    captured_at: i64,
) -> TradeEvent {
    let e = &d.enrichment;
    TradeEvent {
        wallet: d.trader_pubkey,
        wallet_label: wallet_label.to_string(),
        signature: d.signature,
        slot: d.slot,
        block_time: d.block_time,
        captured_at,
        venue: d.venue,
        side: d.side,
        mint: d.mint,
        token_amount_raw: d.token_amount_raw,
        token_decimals: d.token_decimals,
        sol_amount_lamports: d.sol_amount_lamports,
        price_sol_per_token: d.price_sol_per_token,
        // Pool reserves at trade time aren't recoverable from the tx alone
        // for AMM; for BC we could parse them from the BC account's data
        // delta but that's a Phase 4 concern.
        pool_sol_after: None,
        pool_tokens_after: None,
        market_cap_sol: None,
        priority_fee_microlamports_per_cu: e.priority_fee_microlamports_per_cu,
        compute_unit_limit: e.compute_unit_limit,
        compute_units_consumed: e.compute_units_consumed,
        jito_tip_lamports: e.jito_tip_lamports,
        tx_fee_lamports: e.tx_fee_lamports,
        slippage_bps: None,
        wallet_sol_before_lamports: e.wallet_sol_before_lamports,
        wallet_sol_after_lamports: e.wallet_sol_after_lamports,
        wallet_token_before_raw: e.wallet_token_before_raw,
        wallet_token_after_raw: e.wallet_token_after_raw,
        first_touch,
        enriched: true,
    }
}

/// Collect (mint → raw_amount, decimals) for token balances owned by
/// `trader_pubkey`, ignoring WSOL. Used by the trader-side delta math.
fn collect_trader_token_balances(
    list: &OptionSerializer<Vec<solana_transaction_status::UiTransactionTokenBalance>>,
    trader_pubkey: &str,
) -> std::collections::HashMap<String, (u64, u8)> {
    let mut out = std::collections::HashMap::new();
    if let OptionSerializer::Some(items) = list {
        for tb in items {
            if opt_str(&tb.owner) != Some(trader_pubkey) {
                continue;
            }
            if tb.mint == WSOL_MINT {
                continue;
            }
            if let Ok(raw) = tb.ui_token_amount.amount.parse::<u64>() {
                out.insert(tb.mint.clone(), (raw, tb.ui_token_amount.decimals));
            }
        }
    }
    out
}

/// Given the trader's pre and post non-WSOL token balances, find the mint
/// whose balance changed and return (mint, side, |delta|, decimals). Returns
/// `None` if no mint changed — i.e. this wasn't actually a trade for this
/// wallet. Picks the largest absolute delta when several mints changed (a
/// rare case: e.g. a multi-leg swap routed through a custom aggregator). The
/// `decimals` come from whichever of pre/post had this mint listed.
fn find_token_delta(
    pre: &std::collections::HashMap<String, (u64, u8)>,
    post: &std::collections::HashMap<String, (u64, u8)>,
) -> Option<(String, Side, u64, u8)> {
    let mut all_mints: std::collections::HashSet<&String> = pre.keys().collect();
    all_mints.extend(post.keys());

    let mut best: Option<(String, Side, u64, u8)> = None;
    for mint in all_mints {
        let (pre_amt, pre_dec) = pre.get(mint).copied().unwrap_or((0, 0));
        let (post_amt, post_dec) = post.get(mint).copied().unwrap_or((0, 0));
        let decimals = if pre_dec > 0 { pre_dec } else { post_dec };
        let (side, delta) = if post_amt > pre_amt {
            (Side::Buy, post_amt - pre_amt)
        } else if pre_amt > post_amt {
            (Side::Sell, pre_amt - post_amt)
        } else {
            continue;
        };
        let take = match &best {
            None => true,
            Some((_, _, d, _)) => delta > *d,
        };
        if take {
            best = Some((mint.clone(), side, delta, decimals));
        }
    }
    best
}

/// Sum SystemProgram::Transfer amounts FROM trader TO any of the eight Jito
/// tip accounts. Mirrors the same logic in `enrich` so the decoder can
/// compute the fee-adjusted SOL amount before calling `enrich` (avoids two
/// passes over the instruction list).
fn sum_jito_tips(
    account_keys: &[String],
    instructions: &[UiCompiledInstruction],
    trader_pubkey: &str,
) -> u64 {
    let mut total = 0u64;
    for ix in instructions {
        let Some(program_id) = account_keys.get(ix.program_id_index as usize) else {
            continue;
        };
        if program_id != SYSTEM_PROGRAM_ID {
            continue;
        }
        let Some((dest_index, lamports)) = decode_system_transfer(ix) else {
            continue;
        };
        // Verify the source (account_keys[ix.accounts[0]]) is the trader,
        // not some intermediate account paying its own tip.
        let from_index = match ix.accounts.first() {
            Some(i) => *i as usize,
            None => continue,
        };
        let Some(from_key) = account_keys.get(from_index) else {
            continue;
        };
        if from_key != trader_pubkey {
            continue;
        }
        let Some(dest_key) = account_keys.get(dest_index) else {
            continue;
        };
        if JITO_TIP_ACCOUNTS.iter().any(|t| *t == dest_key.as_str()) {
            total = total.saturating_add(lamports);
        }
    }
    total
}

fn unwrap_opt<T: Copy>(o: &OptionSerializer<T>) -> Option<T> {
    match o {
        OptionSerializer::Some(v) => Some(*v),
        _ => None,
    }
}

fn opt_str(o: &OptionSerializer<String>) -> Option<&str> {
    match o {
        OptionSerializer::Some(s) => Some(s.as_str()),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy)]
enum ComputeBudgetIx {
    SetComputeUnitPrice,
    SetComputeUnitLimit,
}

/// ComputeBudget instruction data layout (post-discriminator borsh):
///   1: SetComputeUnitLimit(u32)
///   2: RequestHeapFrame(u32)   (ignored)
///   3: SetComputeUnitPrice(u64 micro-lamports)
///   4: SetLoadedAccountsDataSizeLimit(u32) (ignored)
fn decode_compute_budget(data_b58: &str) -> Option<(ComputeBudgetIx, u64)> {
    let bytes = solana_sdk::bs58::decode(data_b58).into_vec().ok()?;
    if bytes.is_empty() {
        return None;
    }
    match bytes[0] {
        1 if bytes.len() >= 5 => {
            let v = u32::from_le_bytes(bytes[1..5].try_into().ok()?);
            Some((ComputeBudgetIx::SetComputeUnitLimit, v as u64))
        }
        3 if bytes.len() >= 9 => {
            let v = u64::from_le_bytes(bytes[1..9].try_into().ok()?);
            Some((ComputeBudgetIx::SetComputeUnitPrice, v))
        }
        _ => None,
    }
}

/// SystemProgram::Transfer data layout: u32 variant (=2) || u64 lamports.
/// Accounts: [from, to]. Returns (to_index, lamports) on a Transfer.
fn decode_system_transfer(ix: &UiCompiledInstruction) -> Option<(usize, u64)> {
    let bytes = solana_sdk::bs58::decode(&ix.data).into_vec().ok()?;
    if bytes.len() < 12 {
        return None;
    }
    let variant = u32::from_le_bytes(bytes[0..4].try_into().ok()?);
    if variant != 2 {
        return None;
    }
    let lamports = u64::from_le_bytes(bytes[4..12].try_into().ok()?);
    // Accounts is a list of indices into account_keys. For Transfer:
    //   accounts[0] = from, accounts[1] = to.
    let to_index = *ix.accounts.get(1)? as usize;
    Some((to_index, lamports))
}

/// Compose a `TradeEvent` from a `RawTrade` plus an optional `Enrichment`.
///
/// The two sources are deliberately combined here (not in the orchestrator)
/// so the precedence rules — "use the tx's pre/post delta if available, else
/// fall back to the WS frame's float-derived value" — live next to the
/// `TradeEvent` schema. If the WS frame can't even be classified as a buy or
/// sell on a known venue, returns `None` and the caller should skip the
/// trade.
pub fn build_trade_event(
    raw: &RawTrade,
    wallet_label: &str,
    enrichment: Option<&Enrichment>,
    first_touch: bool,
    captured_at: i64,
) -> Option<TradeEvent> {
    let venue = raw.infer_venue()?;
    let side = match raw.tx_type.as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        _ => return None,
    };

    // Pump.fun mints are always 6 decimals; AMM trades inherit the mint's
    // decimals. If enrichment gave us a value, prefer it.
    let token_decimals = enrichment
        .and_then(|e| e.token_decimals)
        .unwrap_or(6);

    // Authoritative token amount comes from the tx pre/post balance delta
    // when we have both readings — that is what actually moved between the
    // trader's account and the pool/BC. Fall back to converting the WS
    // frame's UI float to raw if enrichment is missing.
    let token_amount_raw = match enrichment {
        Some(e) => match (e.wallet_token_before_raw, e.wallet_token_after_raw) {
            (Some(b), Some(a)) => match side {
                Side::Buy => a.saturating_sub(b),
                Side::Sell => b.saturating_sub(a),
            },
            _ => ui_to_raw(raw.token_amount_ui, token_decimals),
        },
        None => ui_to_raw(raw.token_amount_ui, token_decimals),
    };

    let sol_amount_lamports = raw
        .sol_amount_ui
        .map(|f| (f * 1_000_000_000.0).round() as u64)
        .unwrap_or(0);

    let price_sol_per_token = match (raw.sol_amount_ui, raw.token_amount_ui) {
        (Some(s), Some(t)) if t > 0.0 => Some(s / t),
        _ => None,
    };

    let slot = enrichment.and_then(|e| e.slot).unwrap_or(0);
    let block_time = enrichment.and_then(|e| e.block_time).unwrap_or(0);

    // BC frames carry `vSolInBondingCurve` / `vTokensInBondingCurve` for
    // post-trade reserves. AMM frames don't, so those stay `None` here —
    // the per-mint price tracker (Phase 4) fills in pool state for AMM.
    let (pool_sol_after, pool_tokens_after) = match venue {
        Venue::PumpfunBc => (raw.v_sol_in_bonding_curve, raw.v_tokens_in_bonding_curve),
        Venue::PumpSwap => (None, None),
    };

    Some(TradeEvent {
        wallet: raw.trader_public_key.clone(),
        wallet_label: wallet_label.to_string(),
        signature: raw.signature.clone(),
        slot,
        block_time,
        captured_at,
        venue,
        side,
        mint: raw.mint.clone(),
        token_amount_raw,
        token_decimals,
        sol_amount_lamports,
        price_sol_per_token,
        pool_sol_after,
        pool_tokens_after,
        market_cap_sol: raw.market_cap_sol,
        priority_fee_microlamports_per_cu: enrichment
            .and_then(|e| e.priority_fee_microlamports_per_cu),
        compute_unit_limit: enrichment.and_then(|e| e.compute_unit_limit),
        compute_units_consumed: enrichment.and_then(|e| e.compute_units_consumed),
        jito_tip_lamports: enrichment.and_then(|e| e.jito_tip_lamports),
        tx_fee_lamports: enrichment.and_then(|e| e.tx_fee_lamports),
        slippage_bps: None,
        wallet_sol_before_lamports: enrichment.and_then(|e| e.wallet_sol_before_lamports),
        wallet_sol_after_lamports: enrichment.and_then(|e| e.wallet_sol_after_lamports),
        wallet_token_before_raw: enrichment.and_then(|e| e.wallet_token_before_raw),
        wallet_token_after_raw: enrichment.and_then(|e| e.wallet_token_after_raw),
        first_touch,
        enriched: enrichment.is_some(),
    })
}

fn ui_to_raw(ui: Option<f64>, decimals: u8) -> u64 {
    let Some(ui) = ui else {
        return 0;
    };
    let scale = 10f64.powi(decimals as i32);
    (ui * scale).round().max(0.0) as u64
}

// Inner instructions reference (kept for future use when we parse PumpSwap's
// CPI-emitted swap details). Suppress unused warning.
#[allow(dead_code)]
fn _inner_instructions_marker(_: &UiInstruction) {}
