# hades-wallet-monitor

A Rust bot that observes a configured list of Solana wallets — typically known-profitable pump.fun / PumpSwap traders — and persists every one of their trades, the on-chain enrichment around each trade, and the price action on each mint they touch. Designed as the upstream signal-source for [hades-ps-trader](https://github.com/hadesbaker/hades-ps-trader): rather than tune entry indicators in isolation, study what real wallets that have empirically survived a year of pumpfun trading actually do.

The bot makes **no trades**. It only reads — RPC, PumpPortal WebSocket, on-chain accounts. The data lands on disk as JSONL for offline analysis (Python script included).

> **⚠️ Educational use only — see the [Disclaimer](#disclaimer) before running this software.**

## Features

- Live trade capture via PumpPortal `subscribeAccountTrade` (one WS connection, all watched wallets)
- Per-trade RPC enrichment: priority fee, compute units consumed, Jito tip, total tx fee, pre/post SOL + token balances
- Historical backfill on startup via `getSignaturesForAddress` (default 30 days), idempotent across restarts
- Reactive per-mint price tracker spawned the first time any watched wallet touches a mint — captures PumpSwap pool price + WSOL liquidity ticks until the position closes + a configurable grace window, with a global concurrency cap
- Append-only JSONL storage under `data/`, atomic resume-cursor checkpoints
- First-touch detection per (wallet, mint), primed from existing trade history on startup
- Dedup across live + backfill paths so a restart never double-records
- Python analysis script that stitches trades into positions and reports win-rate, hold time, PnL distributions per wallet
- Auto-reconnect on WS drops with exponential backoff

## Prerequisites

| Tool                   | Version                                                         | Why                                                                  |
| ---------------------- | --------------------------------------------------------------- | -------------------------------------------------------------------- |
| Rust                   | 1.85+ (edition 2024)                                            | Required by `edition = "2024"` in `Cargo.toml`                       |
| A Solana mainnet RPC   | any HTTP endpoint that supports `getSignaturesForAddress` paging | QuickNode, Helius, Triton, etc. The free public RPC will not work well — backfill is signature-heavy and the public endpoint will rate-limit. |
| A funded PumpPortal API key | ≥ 0.02 SOL deposited                                       | Required for `subscribeAccountTrade`. The deposit is an access gate, not a fee — withdrawable. See [PumpPortal funding](#pumpportal-funding) below. |
| Python                 | 3.9+                                                            | For the analysis script (`analysis/positions.py`). Stdlib only — no pip deps. |
| A Discord webhook URL  | optional                                                        | Live trade notifications, off when blank                             |

## Setup

```bash
# 1. Clone
git clone <your-fork-url> hades-wallet-monitor
cd hades-wallet-monitor

# 2. Environment
cp .env.example .env
# edit .env:
#   SOLANA_RPC_URL=https://...your-rpc...        (required)
#   PUMPPORTAL_API_KEY=...                       (required, must be funded ≥0.02 SOL)
#   MONITOR_DISCORD_WEBHOOK_URL=https://discord… (optional)
#   RUST_LOG=info                                (set "debug" for per-poll detail)

# 3. Config
cp config.toml.example config.toml
# edit config.toml — add one [[wallets]] block per address you want to monitor.
# See the "Configuration" section below for the full schema.

# 4. Build
cargo build --release
```

### PumpPortal funding

PumpPortal's `subscribeAccountTrade` (and `subscribeTokenTrade`) require the API key's Lightning Wallet to hold ≥ 0.02 SOL. This is an access gate — the deposit is not spent on subscriptions and can be withdrawn at any time.

To fund:

1. Go to **https://pumpportal.fun/** and connect the Solana wallet you originally used to create the API key.
2. On the Lightning Transaction API dashboard, find the API key's associated Lightning Wallet deposit address (NOT your personal wallet).
3. Send ≥ 0.02 SOL to that address.
4. Once confirmed, the WS subscription unlocks immediately.

If you skip this step, the WS connects but PumpPortal replies with `{"errors":"Minimum balance not met for PumpSwap websocket data."}` and no trade frames are delivered.

## Running

```bash
# First run: runs backfill (~30 days by default) then transitions to live monitoring.
cargo run --release

# Subsequent runs: backfill is idempotent — already-recorded signatures are
# skipped via the in-memory dedup set, so a restart resumes cleanly.
cargo run --release
```

To capture logs to a file:

```bash
cargo run --release 2>&1 | tee logs/run.log
```

To capture colored logs to a file (strips ANSI from the file, keeps colors on stdout):

```bash
RUST_LOG_STYLE=always cargo run --release 2>&1 \
    | tee >(awk '{gsub(/\x1b\[[0-9;]*m/, ""); print; fflush()}' > logs/run.log)
```

CLI flags:

- `--config <path>` — alternate config file (default `config.toml`)

Logs are controlled by `RUST_LOG` (defaults to `info`, set in `.env`). Use `RUST_LOG=debug` to see per-tick price polls, holder-set updates, and frame skips; use `RUST_LOG=hades_wallet_monitor=debug` to keep upstream crates (`solana-client`, `reqwest`) quiet.

## Configuration

`config.toml`:

Top-level:

| Key        | Example  | Purpose                                                                                          |
| ---------- | -------- | ------------------------------------------------------------------------------------------------ |
| `data_dir` | `"data"` | Root directory for all JSONL output. Subdirs `wallets/`, `tokens/`, `price_ticks/` and the `state.json` checkpoint live underneath. Created at startup if missing. |

### `[[wallets]]` (one block per wallet)

| Key       | Example                                            | Purpose                                                                                            |
| --------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `address` | `"REPLACE_WITH_BASE58_PUBKEY"`                     | Base58 Solana pubkey. Validated at startup; the process refuses to start on any invalid key.       |
| `label`   | `"alpha1"`                                         | Short, filesystem-safe tag used in log lines and as the directory name (`data/wallets/<label>/`). Must be unique within the file. No `/`, `\`, or `.` allowed. |

Duplicate labels or duplicate addresses cause the loader to fail before any RPC call.

### `[monitor]`

Tunables for the reactive per-(wallet, mint) price tracker. When a watched wallet first touches a mint, a poller is spawned that reads the PumpSwap pool and persists ticks to `data/price_ticks/<mint>.jsonl`. The poller exits when the wallet's net token balance has returned to 0 and `tracker_exit_grace_secs` has elapsed, OR after `tracker_hard_cap_secs`, whichever comes first.

| Key                         | Example | Purpose                                                                                                                                                                          |
| --------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `price_poll_interval_ms`    | `1000`  | How often the tracker reads pool reserves. 500–1000ms is the sweet spot.                                                                                                         |
| `pumpswap_read_timeout_ms`  | `2000`  | Per-call deadline for one `getMultipleAccounts` vault read. 1500–2000ms is safe; tighter risks self-induced failure storms when many trackers run concurrently.                  |
| `tracker_exit_grace_secs`   | `600`   | Seconds to keep polling AFTER the wallet's position has closed (token balance returned to 0). Captures the immediate post-exit price action so we can see what they avoided or missed. |
| `tracker_hard_cap_secs`     | `7200`  | Absolute hard cap on one tracker's lifetime, regardless of position state. Bounds worst-case RPC consumption for one mint.                                                       |
| `max_concurrent_trackers`   | `30`    | Maximum concurrent trackers across all watched wallets. Trade events above this cap are still recorded — only the price context is skipped (logged as WARN). `0` disables the cap. |

### `[backfill]`

Historical scan applied on startup. Walks `getSignaturesForAddress` backwards per wallet, filters to confirmed pump.fun BC + PumpSwap signatures, fetches each tx, parses, and persists. Idempotent — already-recorded signatures are skipped via the same dedup set that protects live recording.

| Key                   | Example | Purpose                                                                                              |
| --------------------- | ------- | ---------------------------------------------------------------------------------------------------- |
| `enabled`             | `true`  | Master switch. `false` skips backfill entirely and the bot starts straight in live mode.            |
| `days`                | `30`    | How many days of history to pull per wallet on first run.                                            |
| `max_sigs_per_wallet` | `0`     | Hard cap on signatures scanned per wallet during backfill. Safety bound on RPC cost; `0` = no cap (use `days` only). |

### `[discord]`

| Key       | Example | Purpose                                                                                                                                |
| --------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `enabled` | `true`  | Master switch independent of `MONITOR_DISCORD_WEBHOOK_URL`. With `enabled = false`, no webhook calls are made even if the URL is set.   |

## How it works

```
startup
  -> load config.toml (validate wallets, sanity-check tunables)
  -> ensure data/{wallets,tokens,price_ticks} exist
  -> Persistence::load — scan existing trades.jsonl per wallet, prime
       in-memory seen_sigs (dedup) and seen_mints (first_touch) sets

BACKFILL (if cfg.backfill.enabled)
  -> for each wallet sequentially:
       walk getSignaturesForAddress with `before` cursor pages of 1000;
       stop on: block_time < now - days*86400, max_sigs_per_wallet hit,
                or end-of-history (short page)
       for each page: drop failed (err != None), dedup against seen_sigs,
                      fetch + decode in parallel (concurrency cap = 5):
         getTransaction → decode_trade_from_tx (identifies pump program
         touch + trader = fee payer + mint = trader's non-WSOL token
         balance delta + side from delta sign + sol_amount from
         trader's SOL delta corrected for tx_fee + jito_tip)
       → append TradeEvent to data/wallets/<label>/trades.jsonl
       → checkpoint data/state.json (atomic temp-rename)

LIVE MONITOR
  -> open PumpPortal WS, subscribeAccountTrade with all configured wallet pubkeys
  -> reconnect with exponential backoff (cap 30s) on any drop
  -> for each trade frame:
       lookup wallet's label; drop if not in our roster
       try_claim_signature against seen_sigs (dedup)
       spawn enrichment task:
         getTransaction → parse::enrich (priority fee, CU, jito tip, tx fee,
         pre/post balances, ATA-close semantics)
         build_trade_event composes WS frame + enrichment
         persistence.record_trade appends JSONL + checkpoints state.json
         price_tracker.on_trade — spawn or update the per-mint poller:
           - first touch on this mint? ensure_tracker spawns a per-mint task
             subject to the global concurrency Semaphore
           - update holder set: add on positive balance, remove on zero
           - when holders empty: start the grace timer
           - per-tick: read PumpSwap vault state → append PriceTick to
             data/price_ticks/<mint>.jsonl
           - exit when: (holders empty AND now - empty_at > exit_grace)
                       OR (now - started > hard_cap)
```

Notes:

- **No backfill trackers.** Backfill writes trade events but does not spawn price trackers — historical pool reads at startup don't reflect what the chart was doing at the historical block_time. Trackers are forward-looking only.
- **ATA close on full exit.** Some wallets reclaim ATA rent by closing their token account on a full sell. The enrichment recognises "pre has the entry, post doesn't" as a clean exit (balance = 0). Same for ATA creation on first buy.
- **First-touch flag** is per (wallet, mint) across the wallet's entire on-disk history at process start plus any prior live events this run. When `first_touch = true` and the first trade we see is a sell, it means the wallet entered the mint before our recorded window.
- **PumpSwap-only trackers for now.** pump.fun BC trades are captured and recorded with `venue = "pumpfun_bc"`, but the price tracker currently only follows PumpSwap pools. Most wallets we've observed trade post-graduation, so BC tracking has been deferred.
- **Concurrency cap.** When `max_concurrent_trackers` is hit, a new mint's tracker is skipped with a WARN — the trade event itself is still recorded; only the price context is missing.

## Project structure

```
src/
  main.rs            orchestrator + CLI
  config.rs          typed loader for config.toml
  pumpportal.rs      subscribeAccountTrade WS feed
  rpc.rs             getTransaction wrapper with bounded retries
  parse.rs           TradeEvent schema, enrich(), decode_trade_from_tx()
  pumpswap.rs        PumpSwap pool discovery + vault price math (read-only)
  bonding_curve.rs   (stub — pump.fun BC support deferred)
  metadata.rs        (stub — Metaplex / Token-2022 metadata cache deferred)
  price_tracker.rs   reactive per-mint poller + registry + Semaphore
  backfill.rs        getSignaturesForAddress walk + parse + persist
  state.rs           dedup, first-touch, cursor persistence
  storage.rs         append_jsonl, atomic write_state_atomic
  discord.rs         (stub — webhook notifier deferred)

analysis/
  positions.py       trades.jsonl → positions.jsonl + wallet_stats.json
  output/            (gitignored) generated analysis output

data/                (gitignored)
  state.json                                  per-wallet resume cursor
  wallets/<label>/trades.jsonl                one trade event per line
  tokens/                                     reserved for metadata cache
  price_ticks/<mint>.jsonl                    one price tick per line
```

## Analysis

The bot writes raw events. Higher-level inference (position stitching, PnL, win rate, hold-time distributions) lives in Python under `analysis/`.

```bash
# Stitch every wallet's trades into positions and dump aggregate stats.
python3 analysis/positions.py

# Or point at a non-default data dir / output dir.
python3 analysis/positions.py --data-dir ./data --out-dir ./analysis/output
```

`analysis/output/positions.jsonl` contains one position per line. A position is one cycle of a wallet's token balance on a single mint going from zero, through any number of scale-ups / partial sells, back to zero. Positions where we don't see a clean zero on one side are flagged `is_open` or `left_open` and excluded from the win-rate / median PnL aggregates.

`analysis/output/wallet_stats.json` is keyed by wallet label. Each entry includes:
- position counts (total, closed-and-not-left-open, open, left-open)
- net + gross PnL (sum, mean, median, in SOL and percent)
- win rate (over closed-and-not-left-open positions only)
- hold-time distribution (mean, median, p25, p75)
- mean buys + sells per position

Net PnL subtracts `tx_fee_lamports` and `jito_tip_lamports`. Solana's tx_fee already includes the priority-fee component, so don't subtract priority fees again.

## Disclaimer

**This software is provided for educational and informational purposes only.**

- **Observational, not predictive.** The bot records what wallets do; it does not constitute trading or financial advice. Past trading behavior is not predictive of future performance, and a wallet that profited yesterday may lose tomorrow.
- **No warranty.** This software is provided "AS IS", without warranty of any kind, express or implied. It may contain bugs, may misinterpret on-chain data, may miss trades, and may produce incorrect analysis output.
- **No liability.** To the maximum extent permitted by law, the author(s) and contributors shall not be liable for any claim, damages, or other liability arising from or in connection with the use of, or inability to use, this software — including losses incurred by acting on insights derived from its output.
- **RPC + service costs.** Backfill and live monitoring consume RPC quota and PumpPortal subscription credits. You are responsible for any associated costs.
- **You are solely responsible** for how you use this software and the data it produces, for securing your `.env` and credentials, and for complying with all laws, regulations, and third-party terms of service (including those of pump.fun, PumpSwap, PumpPortal, and your RPC provider) applicable in your jurisdiction.

By using, running, modifying, or distributing this software, you acknowledge that you have read and understood this disclaimer and accept full responsibility for the outcomes.

## Author

**Taki Hades Baker Alyasri**

## License

MIT — see the [Disclaimer](#disclaimer) above. The MIT license's "AS IS", no-warranty, and no-liability terms apply to all use of this software.
