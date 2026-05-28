//! Async RPC helpers. Today: a single `getTransaction` wrapper that handles
//! the most common transient failure mode (the slot isn't visible yet on our
//! RPC when the PumpPortal frame arrives) with bounded retries. Phase 5 adds
//! `getSignaturesForAddress` pagination for the backfill walk; both share
//! the same retry idiom.

use crate::storage::BoxError;
use log::debug;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_config::RpcTransactionConfig;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::signature::Signature;
use solana_transaction_status::{
    EncodedConfirmedTransactionWithStatusMeta, UiTransactionEncoding,
};
use tokio::time::{Duration, sleep};

/// Max attempts on a single `getTransaction` call before giving up. Each
/// attempt sleeps `backoff_ms * 2^attempt` before retrying, capped at 5s.
const FETCH_ATTEMPTS: u32 = 6;
const INITIAL_BACKOFF_MS: u64 = 500;
const MAX_BACKOFF_MS: u64 = 5_000;

/// Fetch a confirmed transaction by signature. Uses JSON encoding (not
/// JsonParsed) — the enrichment code in `parse::enrich` needs raw account
/// keys and instruction data, not the human-readable parsed form. Supports
/// versioned transactions (v0). Retries on any RPC error, since the common
/// failure mode for live monitoring is "PumpPortal saw the trade before our
/// RPC indexed the slot", which resolves in <1s typically.
pub async fn fetch_transaction(
    rpc: &RpcClient,
    signature: &Signature,
) -> Result<EncodedConfirmedTransactionWithStatusMeta, BoxError> {
    let cfg = RpcTransactionConfig {
        encoding: Some(UiTransactionEncoding::Json),
        commitment: Some(CommitmentConfig::confirmed()),
        max_supported_transaction_version: Some(0),
    };
    let mut delay = INITIAL_BACKOFF_MS;
    let mut last_err: Option<String> = None;
    for i in 0..FETCH_ATTEMPTS {
        match rpc.get_transaction_with_config(signature, cfg).await {
            Ok(tx) => {
                if i > 0 {
                    debug!("getTransaction {signature}: succeeded on attempt {}", i + 1);
                }
                return Ok(tx);
            }
            Err(e) => {
                last_err = Some(e.to_string());
                debug!(
                    "getTransaction {signature}: attempt {}/{} failed: {}",
                    i + 1,
                    FETCH_ATTEMPTS,
                    last_err.as_deref().unwrap_or("")
                );
                if i + 1 < FETCH_ATTEMPTS {
                    sleep(Duration::from_millis(delay)).await;
                    delay = delay.saturating_mul(2).min(MAX_BACKOFF_MS);
                }
            }
        }
    }
    Err(format!(
        "getTransaction {signature} failed after {FETCH_ATTEMPTS} attempts: {}",
        last_err.unwrap_or_default()
    )
    .into())
}
