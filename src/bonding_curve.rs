//! pump.fun bonding-curve helpers. For a pre-graduation token we derive the
//! BC PDA from the mint, read its on-chain account to extract virtual and
//! real reserves, and compute the implied SOL/token price.
//!
//! `hades-ps-trader` doesn't touch BC math (it trades post-graduation pools
//! only) so this is net-new. Phase 2 introduces it once we confirm the live
//! feed actually emits BC trades for watched wallets — wallet pre-grad
//! activity is one of the most valuable signals to capture.
