#!/usr/bin/env python3
"""Stitch raw trade events into positions and compute per-wallet stats.

A position is one cycle of a wallet's token balance on a single mint: from
zero to non-zero (one or more buys), through any number of scale-ups or
partial sells, back to zero (one or more sells). When the trade-history
window doesn't see a clean balance=0 boundary on either side, the position
is flagged `left_open` (we entered with tokens already held) or `is_open`
(we never exited within the window). Open / left-open positions are kept in
the output for completeness but excluded from the win-rate, PnL, and
hold-time aggregates because their PnL isn't yet realized.

Inputs:
    data/wallets/<label>/trades.jsonl   — produced by the Rust bot.

Outputs (both under analysis/output/):
    positions.jsonl     — one position per line (across all wallets)
    wallet_stats.json   — aggregate stats keyed by wallet label

Run from the project root:
    python3 analysis/positions.py

Stdlib only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean, median

ROOT = Path(__file__).resolve().parent.parent

LAMPORTS_PER_SOL = 1_000_000_000


def load_trades(wallets_dir: Path, label: str) -> list[dict]:
    """Read one wallet's trades.jsonl into a list of dicts. Skips blank and
    malformed lines silently so a corrupted tail line never poisons the run."""
    path = wallets_dir / label / "trades.jsonl"
    if not path.exists():
        return []
    out = []
    with path.open() as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def priority_fee_lamports(trade: dict) -> int:
    """Lamports paid as priority fee for one trade.

    Solana's tx_fee already INCLUDES the priority fee component, so this is
    informational only — don't subtract it again when computing net PnL.
    """
    cu = trade.get("compute_units_consumed") or 0
    micro_per_cu = trade.get("priority_fee_microlamports_per_cu") or 0
    return (cu * micro_per_cu) // 1_000_000


def stitch_positions(trades: list[dict]) -> list[dict]:
    """Group `trades` by mint, sort each group by (block_time, slot), then
    walk to emit one position per balance cycle. The walk uses the per-trade
    `wallet_token_before_raw` / `wallet_token_after_raw` fields written by
    enrichment; trades missing both are skipped (they can't be placed on the
    balance trajectory)."""
    by_mint: dict[str, list[dict]] = defaultdict(list)
    for t in trades:
        if t.get("wallet_token_before_raw") is None and t.get("wallet_token_after_raw") is None:
            continue
        by_mint[t["mint"]].append(t)

    positions: list[dict] = []
    for mint, mint_trades in by_mint.items():
        mint_trades.sort(key=lambda t: (t.get("block_time") or 0, t.get("slot") or 0))
        current: dict | None = None
        for t in mint_trades:
            before = t.get("wallet_token_before_raw")
            after = t.get("wallet_token_after_raw")
            if current is None:
                # Start a new position. If we joined the wallet's history
                # mid-stream (i.e. the first trade we see already had tokens
                # held before it), flag the position left-open.
                current = _new_position(t, left_open=(before is not None and before > 0))
            _apply_trade(current, t)
            if after == 0:
                current["is_open"] = False
                current["close_block_time"] = t.get("block_time")
                positions.append(_finalize(current))
                current = None
        if current is not None:
            positions.append(_finalize(current))
    return positions


def _new_position(trade: dict, left_open: bool) -> dict:
    return {
        "wallet": trade["wallet"],
        "wallet_label": trade["wallet_label"],
        "mint": trade["mint"],
        "venue": trade["venue"],
        "left_open": left_open,
        "is_open": True,
        "open_block_time": trade.get("block_time"),
        "close_block_time": None,
        "n_buys": 0,
        "n_sells": 0,
        "total_buy_sol_lamports": 0,
        "total_sell_sol_lamports": 0,
        "total_tx_fee_lamports": 0,
        "total_jito_tip_lamports": 0,
        "total_priority_fee_lamports": 0,
        "max_token_balance_raw": 0,
        "first_buy_block_time": None,
        "last_sell_block_time": None,
        "first_trade_first_touch": trade.get("first_touch"),
        "trade_signatures": [],
    }


def _apply_trade(p: dict, t: dict) -> None:
    p["trade_signatures"].append(t["signature"])
    side = t.get("side")
    sol = t.get("sol_amount_lamports") or 0
    if side == "buy":
        p["n_buys"] += 1
        p["total_buy_sol_lamports"] += sol
        if p["first_buy_block_time"] is None:
            p["first_buy_block_time"] = t.get("block_time")
    elif side == "sell":
        p["n_sells"] += 1
        p["total_sell_sol_lamports"] += sol
        p["last_sell_block_time"] = t.get("block_time")
    p["total_tx_fee_lamports"] += t.get("tx_fee_lamports") or 0
    p["total_jito_tip_lamports"] += t.get("jito_tip_lamports") or 0
    p["total_priority_fee_lamports"] += priority_fee_lamports(t)
    after = t.get("wallet_token_after_raw")
    if after is not None and after > p["max_token_balance_raw"]:
        p["max_token_balance_raw"] = after


def _finalize(p: dict) -> dict:
    gross = p["total_sell_sol_lamports"] - p["total_buy_sol_lamports"]
    # Solana's tx_fee includes the priority-fee component, so subtracting
    # tx_fee + jito_tip gives the wallet's actual net PnL on the position.
    net = gross - p["total_tx_fee_lamports"] - p["total_jito_tip_lamports"]
    p["gross_pnl_lamports"] = gross
    p["net_pnl_lamports"] = net
    p["gross_pnl_pct"] = (
        (gross / p["total_buy_sol_lamports"]) * 100
        if p["total_buy_sol_lamports"] > 0
        else None
    )
    p["net_pnl_pct"] = (
        (net / p["total_buy_sol_lamports"]) * 100
        if p["total_buy_sol_lamports"] > 0
        else None
    )
    if (
        not p["is_open"]
        and p["first_buy_block_time"] is not None
        and p["last_sell_block_time"] is not None
    ):
        p["hold_secs"] = p["last_sell_block_time"] - p["first_buy_block_time"]
    else:
        p["hold_secs"] = None
    return p


def wallet_stats(positions: list[dict]) -> dict:
    """Aggregate the closed-and-not-left-open positions into one stat block.
    Open and left-open positions contribute counts only — their PnL isn't
    realized yet (or we missed the entry), so including them would bias the
    win-rate and median-hold figures."""
    closed_full = [p for p in positions if not p["is_open"] and not p["left_open"]]
    out = {
        "total_positions": len(positions),
        "closed_full_positions": len(closed_full),
        "open_positions": sum(1 for p in positions if p["is_open"]),
        "left_open_positions": sum(1 for p in positions if p["left_open"]),
    }
    if not closed_full:
        return out
    gross_sol = [p["gross_pnl_lamports"] / LAMPORTS_PER_SOL for p in closed_full]
    net_sol = [p["net_pnl_lamports"] / LAMPORTS_PER_SOL for p in closed_full]
    gross_pct = [p["gross_pnl_pct"] for p in closed_full if p["gross_pnl_pct"] is not None]
    net_pct = [p["net_pnl_pct"] for p in closed_full if p["net_pnl_pct"] is not None]
    holds = [p["hold_secs"] for p in closed_full if p["hold_secs"] is not None]
    wins = sum(1 for p in closed_full if p["net_pnl_lamports"] > 0)
    out.update(
        {
            "win_rate_net": wins / len(closed_full),
            "sum_net_pnl_sol": sum(net_sol),
            "sum_gross_pnl_sol": sum(gross_sol),
            "mean_net_pnl_sol": mean(net_sol),
            "median_net_pnl_sol": median(net_sol),
            "mean_gross_pnl_pct": mean(gross_pct) if gross_pct else None,
            "median_gross_pnl_pct": median(gross_pct) if gross_pct else None,
            "mean_net_pnl_pct": mean(net_pct) if net_pct else None,
            "median_net_pnl_pct": median(net_pct) if net_pct else None,
            "mean_hold_secs": mean(holds) if holds else None,
            "median_hold_secs": median(holds) if holds else None,
            "p25_hold_secs": _percentile(holds, 25),
            "p75_hold_secs": _percentile(holds, 75),
            "mean_n_buys_per_position": mean(p["n_buys"] for p in closed_full),
            "mean_n_sells_per_position": mean(p["n_sells"] for p in closed_full),
        }
    )
    return out


def _percentile(values: list[int], pct: float) -> float | None:
    """Linear-interpolation percentile, stdlib only. Returns None on empty."""
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return float(s[0])
    k = (len(s) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    frac = k - lo
    return s[lo] * (1 - frac) + s[hi] * frac


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--data-dir",
        default=str(ROOT / "data"),
        help="Root of the bot's data dir (default: ./data). Reads "
        "<data-dir>/wallets/<label>/trades.jsonl per wallet.",
    )
    ap.add_argument(
        "--out-dir",
        default=str(ROOT / "analysis" / "output"),
        help="Where to write positions.jsonl + wallet_stats.json "
        "(default: ./analysis/output).",
    )
    args = ap.parse_args()

    wallets_dir = Path(args.data_dir) / "wallets"
    out_dir = Path(args.out_dir)
    if not wallets_dir.exists():
        print(f"error: {wallets_dir} does not exist — run the bot first", file=sys.stderr)
        return 1
    out_dir.mkdir(parents=True, exist_ok=True)

    labels = sorted(p.name for p in wallets_dir.iterdir() if p.is_dir())
    if not labels:
        print(f"no wallet dirs under {wallets_dir}", file=sys.stderr)
        return 1

    all_positions: list[dict] = []
    stats_by_wallet: dict[str, dict] = {}

    for label in labels:
        trades = load_trades(wallets_dir, label)
        if not trades:
            print(f"[{label}] 0 trades — skipping")
            continue
        positions = stitch_positions(trades)
        all_positions.extend(positions)
        stats = wallet_stats(positions)
        stats_by_wallet[label] = stats

        wr = stats.get("win_rate_net")
        med_pct = stats.get("median_net_pnl_pct")
        med_hold = stats.get("median_hold_secs")
        net_sum = stats.get("sum_net_pnl_sol")
        line = (
            f"[{label}] {len(trades):>4} trades → {len(positions):>3} positions "
            f"(closed_full={stats['closed_full_positions']}, "
            f"open={stats['open_positions']}, left_open={stats['left_open_positions']})"
        )
        print(line)
        if stats["closed_full_positions"] > 0:
            print(
                f"        win_rate={wr:.1%}  net_pnl_sum={net_sum:+.3f} SOL  "
                f"median_net_pnl={med_pct:+.2f}%  median_hold={med_hold:.0f}s"
            )

    positions_path = out_dir / "positions.jsonl"
    with positions_path.open("w") as f:
        for p in all_positions:
            f.write(json.dumps(p, sort_keys=True) + "\n")
    stats_path = out_dir / "wallet_stats.json"
    with stats_path.open("w") as f:
        json.dump(stats_by_wallet, f, indent=2, sort_keys=True)

    print()
    print(f"wrote {len(all_positions)} positions → {positions_path}")
    print(f"wrote stats → {stats_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
