//! Discord webhook notifier for live watched-wallet trade events. Posts a
//! compact embed per buy/sell containing wallet label, venue, mint
//! (with symbol if cached), side, SOL size, implied price, and
//! seconds-since-graduation if applicable.
//!
//! Notifications are suppressed during the startup backfill — historical
//! events shouldn't ping a live channel. Phase 6.
