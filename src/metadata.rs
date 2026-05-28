//! Token metadata fetch: Metaplex Token Metadata account, with a Token-2022
//! TLV-extensions fallback for newer mints. Results are cached on disk in
//! `data/tokens/metadata.jsonl` so a token seen across many wallets is only
//! fetched once.
//!
//! Phase 3 lifts the lookup logic from `hades-ps-trader/src/onchain.rs`
//! (`fetch_token_metadata`) and wraps it with the on-disk cache.
