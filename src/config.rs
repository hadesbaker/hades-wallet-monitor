//! Typed loader for `config.toml`.
//!
//! The bot is configured by:
//! - the list of wallets to monitor (`[[wallets]]`),
//! - tunables for the live price tracker that follows each wallet onto the
//!   tokens it trades (`[monitor]`),
//! - the historical backfill window applied on startup (`[backfill]`),
//! - Discord notifier opt-in (`[discord]`).
//!
//! Secrets (RPC URL, PumpPortal API key, Discord webhook) live in `.env`, not
//! here, because `config.toml` is checked into the user's workflow and may be
//! shared while `.env` is gitignored.

use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;
use std::path::Path;
use std::str::FromStr;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Deserialize, Serialize)]
pub struct Config {
    /// Root directory for all JSONL output. Subdirs `wallets/`, `tokens/`,
    /// `price_ticks/` and the `state.json` checkpoint live underneath. Created
    /// at startup if missing.
    #[serde(default = "default_data_dir")]
    pub data_dir: String,

    /// Wallets to monitor. The bot subscribes to live trade events for each
    /// and (optionally) backfills their history on startup. Order is not
    /// significant; labels are used purely for human-readable logging and
    /// filenames.
    pub wallets: Vec<WalletConfig>,

    #[serde(default)]
    pub monitor: MonitorConfig,

    #[serde(default)]
    pub backfill: BackfillConfig,

    #[serde(default)]
    pub discord: DiscordConfig,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct WalletConfig {
    /// Base58 Solana pubkey. Validated at load time.
    pub address: String,
    /// Short human-readable tag, used in logs and as the directory name
    /// (`data/wallets/<label>/...`). Must be filesystem-safe and unique.
    pub label: String,
}

/// Tunables for the reactive per-(wallet, mint) price tracker. When a watched
/// wallet first touches a mint, a poller is spawned that reads the PumpSwap
/// pool (or pump.fun bonding-curve reserves) every `price_poll_interval_ms`
/// and records ticks to `data/price_ticks/<mint>.jsonl`. The poller exits when
/// the wallet's net token balance has returned to ~0 (position closed) plus
/// `tracker_exit_grace_secs`, or after `tracker_hard_cap_secs`, whichever
/// comes first.
#[derive(Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct MonitorConfig {
    /// How often the price tracker reads pool/BC reserves. 500-1000ms is the
    /// sweet spot — finer captures more chart detail at proportionally higher
    /// RPC cost.
    pub price_poll_interval_ms: u64,
    /// Per-call deadline for one `getMultipleAccounts` vault read. Calls
    /// slower than this are killed and counted as failures. 1500-2000ms is
    /// safe; tighter risks self-induced failure storms under concurrent load.
    pub pumpswap_read_timeout_ms: u64,
    /// Seconds to keep polling AFTER the wallet's position on a tracked mint
    /// has closed (token balance returned to ~0). Captures the immediate
    /// post-exit price action so we can see what they avoided / missed.
    pub tracker_exit_grace_secs: u64,
    /// Absolute hard cap on a single tracker's lifetime, regardless of
    /// position state. Bounds worst-case RPC consumption for one mint.
    pub tracker_hard_cap_secs: u64,
    /// Maximum concurrent price trackers across all watched wallets. New
    /// touches above this cap are dropped with a `WARN` (the trade event is
    /// still recorded — only the price context is skipped). 0 disables the
    /// cap.
    pub max_concurrent_trackers: u32,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            price_poll_interval_ms: 1000,
            pumpswap_read_timeout_ms: 2000,
            tracker_exit_grace_secs: 600,
            tracker_hard_cap_secs: 7200,
            max_concurrent_trackers: 30,
        }
    }
}

/// Historical trade backfill applied on startup. Walks
/// `getSignaturesForAddress` for each wallet back `days` days (or until
/// `max_sigs_per_wallet` is reached, whichever comes first), filters to
/// signatures touching the pump.fun or PumpSwap programs, fetches each tx,
/// and persists the parsed events to `trades.jsonl`. State is checkpointed
/// after each wallet so a restart resumes rather than re-pulling.
#[derive(Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct BackfillConfig {
    /// Master switch. `false` skips backfill entirely; only live events are
    /// recorded.
    pub enabled: bool,
    /// How many days of history to pull per wallet on first run.
    pub days: u32,
    /// Hard cap on signatures pulled per wallet during backfill. Safety
    /// bound on RPC cost; the `days` window is the primary stop condition.
    /// 0 = no cap (use `days` only).
    pub max_sigs_per_wallet: u32,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            days: 30,
            max_sigs_per_wallet: 0,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct DiscordConfig {
    /// Master switch independent of `MONITOR_DISCORD_WEBHOOK_URL`. With
    /// `enabled = false`, notifications are skipped even if a webhook URL
    /// is set. Useful for muting during backfill or local development.
    pub enabled: bool,
}

impl Default for DiscordConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

fn default_data_dir() -> String {
    "data".to_string()
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, BoxError> {
        let raw = std::fs::read_to_string(path)?;
        let cfg: Config = toml::from_str(&raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reject the config rather than letting bad values blow up deep in a
    /// network task hours later. Cheap checks only — anything that needs an
    /// RPC call goes elsewhere.
    fn validate(&self) -> Result<(), BoxError> {
        if self.wallets.is_empty() {
            return Err("config.toml: at least one [[wallets]] entry is required".into());
        }
        for w in &self.wallets {
            Pubkey::from_str(&w.address).map_err(|e| {
                format!("config.toml: wallet '{}' has invalid address: {e}", w.label)
            })?;
            if w.label.is_empty() {
                return Err(format!("config.toml: wallet '{}' has empty label", w.address).into());
            }
            if w.label.contains('/') || w.label.contains('\\') || w.label.contains('.') {
                return Err(format!(
                    "config.toml: wallet label '{}' contains '/', '\\' or '.' — keep it filesystem-safe",
                    w.label
                )
                .into());
            }
        }
        // Reject duplicate labels (would collide on disk) and duplicate addresses
        // (would cause double subscription).
        let mut labels: Vec<&str> = self.wallets.iter().map(|w| w.label.as_str()).collect();
        labels.sort_unstable();
        for pair in labels.windows(2) {
            if pair[0] == pair[1] {
                return Err(format!("config.toml: duplicate wallet label '{}'", pair[0]).into());
            }
        }
        let mut addrs: Vec<&str> = self.wallets.iter().map(|w| w.address.as_str()).collect();
        addrs.sort_unstable();
        for pair in addrs.windows(2) {
            if pair[0] == pair[1] {
                return Err(format!("config.toml: duplicate wallet address '{}'", pair[0]).into());
            }
        }

        if self.monitor.price_poll_interval_ms == 0 {
            return Err("config.toml: monitor.price_poll_interval_ms must be > 0".into());
        }
        if self.monitor.pumpswap_read_timeout_ms == 0 {
            return Err("config.toml: monitor.pumpswap_read_timeout_ms must be > 0".into());
        }
        if self.monitor.tracker_hard_cap_secs == 0 {
            return Err("config.toml: monitor.tracker_hard_cap_secs must be > 0 (use a large value to effectively disable)".into());
        }

        if self.backfill.enabled && self.backfill.days == 0 {
            return Err("config.toml: backfill.enabled = true but backfill.days = 0".into());
        }

        Ok(())
    }
}
