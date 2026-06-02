#!/usr/bin/env python3
"""Compute entry-quality features per position and classify entry archetype.

For each closed_full PumpSwap position in positions.jsonl, joins:
  - trade-level fields from trades.jsonl
      buy size, fees, priority fee aggressiveness, wallet SOL at entry
  - pool-context fields from pre_entry_ticks/<entry_sig>.jsonl  (when present)
      pre-entry price drawdown, quantile, velocity, TVL drain, vol, activity
  - secs_since_graduation from graduation_times.json  (only when reliable)

Outputs:
  analysis/output/entry_quality.jsonl
      One JSON row per position with original fields + new feature fields +
      `archetype` classification.
  analysis/output/archetype_stats.json
      Per-archetype aggregate stats and per-wallet archetype distribution.

Archetypes:
  young_pool    — entered close to graduation OR on a sparsely-traded pool
  dip_buy       — entered near a local low after a meaningful drawdown
  momentum      — entered with rising price velocity near a local high
  unclassified  — no pre-entry chart features available (no reconstruction)

Stdlib only.

Run from the repo root:
    python3 analysis/entry_quality.py
    python3 analysis/entry_quality.py --limit 100   # smoke test
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, median, stdev

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = ROOT / "data"
DEFAULT_OUT_DIR = ROOT / "analysis" / "output"

LAMPORTS_PER_SOL = 1_000_000_000

# Archetype thresholds derived from the Phase B eyeball pass — tunable.
DIP_QUANTILE_MAX = 0.30
DIP_DRAWDOWN_MIN = 0.30
YOUNG_SECS_MAX = 30
YOUNG_TICKS_MAX = 20
MOMENTUM_QUANTILE_MIN = 0.70
MOMENTUM_VELOCITY_MIN = 0.0


def load_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out: list[dict] = []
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


def load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text())
    except json.JSONDecodeError:
        return {}


def build_trade_index(wallets_dir: Path) -> dict[str, dict]:
    """Build sig → trade-dict index across all wallets."""
    idx: dict[str, dict] = {}
    if not wallets_dir.exists():
        return idx
    for sub in wallets_dir.iterdir():
        if not sub.is_dir():
            continue
        path = sub / "trades.jsonl"
        if not path.exists():
            continue
        for t in load_jsonl(path):
            sig = t.get("signature")
            if sig:
                idx[sig] = t
    return idx


def linreg_slope(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 2:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((xs[i] - mx) * (ys[i] - my) for i in range(n))
    den = sum((xs[i] - mx) ** 2 for i in range(n))
    if den == 0:
        return None
    return num / den


def tick_features(ticks: list[dict], entry_bt: int) -> dict:
    """Compute chart-shape features from pre-entry ticks. The entry tick is
    the last tick in the file (oldest→newest order); the 60s window is
    [entry_bt - 60, entry_bt]."""
    out: dict = {"n_ticks": len(ticks)}
    if not ticks:
        return out

    cutoff_60 = entry_bt - 60
    cutoff_5 = entry_bt - 5
    w60 = [t for t in ticks if t["ts"] >= cutoff_60]
    w5 = [t for t in ticks if t["ts"] >= cutoff_5]
    out["n_ticks_60s"] = len(w60)
    out["n_ticks_5s"] = len(w5)

    if len(w60) < 2:
        return out

    prices_60 = [t["price_sol_per_token"] for t in w60]
    pool_sols_60 = [t["pool_sol"] for t in w60]
    entry_price = ticks[-1]["price_sol_per_token"]
    entry_pool_sol = ticks[-1]["pool_sol"]

    max_p = max(prices_60)
    min_p = min(prices_60)
    max_ps = max(pool_sols_60)

    if max_p > 0:
        out["price_drawdown_pct_60s"] = (max_p - entry_price) / max_p
    if max_p != min_p:
        out["entry_price_quantile_60s"] = (entry_price - min_p) / (max_p - min_p)
    if min_p > 0:
        out["wick_amplitude_60s"] = (max_p - min_p) / min_p
    if max_ps > 0:
        out["pool_sol_drawdown_60s"] = (max_ps - entry_pool_sol) / max_ps

    # Realized vol — stdev of log returns over the 60s window
    log_returns: list[float] = []
    for i in range(1, len(w60)):
        p0 = w60[i - 1]["price_sol_per_token"]
        p1 = w60[i]["price_sol_per_token"]
        if p0 > 0 and p1 > 0:
            log_returns.append(math.log(p1 / p0))
    if len(log_returns) >= 2:
        out["price_realized_vol_60s"] = stdev(log_returns)

    # Velocity last 5s — OLS slope of log(price) on ts
    if len(w5) >= 2:
        xs: list[float] = []
        ys: list[float] = []
        for t in w5:
            p = t["price_sol_per_token"]
            if p > 0:
                xs.append(float(t["ts"]))
                ys.append(math.log(p))
        slope = linreg_slope(xs, ys)
        if slope is not None:
            out["price_velocity_last5s"] = slope

    out["entry_pool_sol"] = entry_pool_sol
    return out


def classify_archetype(feats: dict) -> str:
    """Honest classifier: if we don't have chart features we can't say."""
    secs_grad = feats.get("secs_since_graduation")
    n_ticks = feats.get("n_ticks")
    has_recon = n_ticks is not None
    quantile = feats.get("entry_price_quantile_60s")
    drawdown = feats.get("price_drawdown_pct_60s")
    velocity = feats.get("price_velocity_last5s")

    if secs_grad is not None and secs_grad < YOUNG_SECS_MAX:
        return "young_pool"
    if has_recon and n_ticks < YOUNG_TICKS_MAX:
        return "young_pool"

    if not has_recon:
        return "unclassified"

    if (
        quantile is not None
        and quantile < DIP_QUANTILE_MAX
        and drawdown is not None
        and drawdown > DIP_DRAWDOWN_MIN
    ):
        return "dip_buy"

    if (
        quantile is not None
        and quantile > MOMENTUM_QUANTILE_MIN
        and velocity is not None
        and velocity > MOMENTUM_VELOCITY_MIN
    ):
        return "momentum"

    return "unclassified"


def enrich_position(
    pos: dict,
    trade_idx: dict[str, dict],
    ticks_dir: Path,
    grad_cache: dict,
) -> dict:
    sigs = pos.get("trade_signatures") or []
    entry_sig = sigs[0] if sigs else None
    out = dict(pos)

    # Trade-level: features from the entry buy + aggregate fees across all
    # trades in the position.
    entry_trade = trade_idx.get(entry_sig) if entry_sig else None
    if entry_trade:
        bt = entry_trade.get("block_time")
        out["entry_block_time"] = bt
        if bt:
            dt = datetime.fromtimestamp(bt, tz=timezone.utc)
            out["entry_hour_utc"] = dt.hour
            out["entry_dow_utc"] = dt.weekday()
        first_buy = entry_trade.get("sol_amount_lamports") or 0
        out["first_buy_sol"] = first_buy / LAMPORTS_PER_SOL
        wallet_sol_before = entry_trade.get("wallet_sol_before_lamports")
        if wallet_sol_before and wallet_sol_before > 0:
            out["entry_pct_of_wallet"] = first_buy / wallet_sol_before
        out["entry_price_sol_per_token"] = entry_trade.get("price_sol_per_token")
        out["entry_priority_fee_microlamports_per_cu"] = entry_trade.get(
            "priority_fee_microlamports_per_cu"
        )
        out["entry_jito_tip_lamports"] = entry_trade.get("jito_tip_lamports")
        out["entry_first_touch"] = entry_trade.get("first_touch")

    pos_trades = [trade_idx[s] for s in sigs if s in trade_idx]
    if pos_trades:
        pfees = [t.get("priority_fee_microlamports_per_cu") or 0 for t in pos_trades]
        jtips = [t.get("jito_tip_lamports") or 0 for t in pos_trades]
        out["mean_priority_fee_microlamports_per_cu"] = mean(pfees) if pfees else None
        out["mean_jito_tip_lamports"] = mean(jtips) if jtips else None

    # Graduation timing — only trust the value when not capped and no error.
    mint = pos.get("mint")
    grad = grad_cache.get(mint) if mint else None
    if grad and not grad.get("error") and not grad.get("capped"):
        grad_t = grad.get("graduation_time_unix")
        entry_bt = out.get("entry_block_time") or pos.get("first_buy_block_time")
        if grad_t and entry_bt:
            out["secs_since_graduation"] = entry_bt - grad_t

    # Tick-based features — only when we have a reconstruction.
    if entry_sig:
        tick_path = ticks_dir / f"{entry_sig}.jsonl"
        if tick_path.exists():
            ticks = load_jsonl(tick_path)
            entry_bt = out.get("entry_block_time") or pos.get("first_buy_block_time")
            if entry_bt is None and ticks:
                entry_bt = ticks[-1]["ts"]
            if entry_bt:
                out.update(tick_features(ticks, entry_bt))

    out["archetype"] = classify_archetype(out)
    return out


def _percentile(values: list[float], pct: float) -> float | None:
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


def _summarize(values: list[float]) -> dict | None:
    vals = [v for v in values if v is not None]
    if not vals:
        return None
    return {
        "n": len(vals),
        "mean": mean(vals),
        "median": median(vals),
        "p25": _percentile(vals, 25),
        "p75": _percentile(vals, 75),
        "min": min(vals),
        "max": max(vals),
    }


def aggregate(rows: list[dict]) -> dict:
    by_archetype: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_archetype[r["archetype"]].append(r)

    archetypes: dict[str, dict] = {}
    feature_keys = [
        "net_pnl_pct",
        "hold_secs",
        "n_buys",
        "n_sells",
        "first_buy_sol",
        "entry_pct_of_wallet",
        "entry_priority_fee_microlamports_per_cu",
        "entry_jito_tip_lamports",
        "secs_since_graduation",
        "price_drawdown_pct_60s",
        "entry_price_quantile_60s",
        "wick_amplitude_60s",
        "pool_sol_drawdown_60s",
        "price_realized_vol_60s",
        "price_velocity_last5s",
        "n_ticks_60s",
        "entry_pool_sol",
    ]
    for arch, items in by_archetype.items():
        wins = sum(1 for r in items if (r.get("net_pnl_pct") or 0) > 0)
        feat_summaries: dict[str, dict | None] = {}
        for k in feature_keys:
            feat_summaries[k] = _summarize([r.get(k) for r in items])
        archetypes[arch] = {
            "n_positions": len(items),
            "win_rate_net": wins / len(items) if items else 0.0,
            "features": feat_summaries,
        }

    by_wallet: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    by_wallet_pnl: dict[str, dict[str, list[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for r in rows:
        w = r.get("wallet_label", "?")
        a = r["archetype"]
        by_wallet[w][a] += 1
        if r.get("net_pnl_pct") is not None:
            by_wallet_pnl[w][a].append(r["net_pnl_pct"])

    wallet_dist: dict[str, dict] = {}
    for w, dist in by_wallet.items():
        total = sum(dist.values())
        wallet_dist[w] = {
            "n_positions": total,
            "archetype_counts": dict(dist),
            "archetype_share": {k: v / total for k, v in dist.items()},
            "archetype_median_pnl_pct": {
                k: median(by_wallet_pnl[w][k]) for k in dist if by_wallet_pnl[w][k]
            },
        }

    return {"archetypes": archetypes, "by_wallet": wallet_dist}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    ap.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    ap.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Process only first N positions (0 = all). Useful for smoke tests.",
    )
    args = ap.parse_args()

    data_dir = Path(args.data_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    print("loading positions…", flush=True)
    positions = load_jsonl(out_dir / "positions.jsonl")
    print(f"  {len(positions)} positions loaded")

    candidates = [
        p
        for p in positions
        if not p.get("is_open")
        and not p.get("left_open")
        and p.get("venue") == "pump_swap"
        and (p.get("n_buys") or 0) >= 1
        and p.get("trade_signatures")
    ]
    print(f"  {len(candidates)} closed_full PumpSwap candidates")

    if args.limit > 0:
        candidates = candidates[: args.limit]
        print(f"  limited to first {len(candidates)} for this run")

    print("loading graduation cache…", flush=True)
    grad_cache = load_json(out_dir / "graduation_times.json")
    n_reliable = sum(
        1 for v in grad_cache.values() if not v.get("error") and not v.get("capped")
    )
    print(
        f"  {len(grad_cache)} mints cached, {n_reliable} with reliable graduation times"
    )

    print("building trade index…", flush=True)
    trade_idx = build_trade_index(data_dir / "wallets")
    print(f"  {len(trade_idx)} trades indexed")

    ticks_dir = out_dir / "pre_entry_ticks"
    n_ticks_files = (
        len([p for p in ticks_dir.glob("*.jsonl")]) if ticks_dir.exists() else 0
    )
    print(f"  {n_ticks_files} pre-entry tick files available")

    print("enriching positions…", flush=True)
    rows: list[dict] = []
    for i, pos in enumerate(candidates):
        rows.append(enrich_position(pos, trade_idx, ticks_dir, grad_cache))
        if (i + 1) % 5000 == 0:
            print(f"  {i + 1}/{len(candidates)}", flush=True)

    out_path = out_dir / "entry_quality.jsonl"
    with out_path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r, sort_keys=True) + "\n")
    print(f"wrote {len(rows)} rows → {out_path}")

    print("aggregating…", flush=True)
    agg = aggregate(rows)
    stats_path = out_dir / "archetype_stats.json"
    with stats_path.open("w") as f:
        json.dump(agg, f, indent=2, sort_keys=True)
    print(f"wrote stats → {stats_path}")

    print()
    print("=" * 70)
    print("ARCHETYPE SUMMARY")
    print("=" * 70)
    for arch in sorted(agg["archetypes"].keys()):
        s = agg["archetypes"][arch]
        wr = s["win_rate_net"] * 100
        print(f"\n[{arch}]  n={s['n_positions']}  win_rate_net={wr:.1f}%")
        feats = s["features"]
        for k in (
            "net_pnl_pct",
            "hold_secs",
            "first_buy_sol",
            "entry_pct_of_wallet",
            "entry_priority_fee_microlamports_per_cu",
            "secs_since_graduation",
            "entry_price_quantile_60s",
            "price_drawdown_pct_60s",
            "price_velocity_last5s",
            "n_ticks_60s",
        ):
            f = feats.get(k)
            if f is None:
                continue
            print(
                f"  {k:>40}  n={f['n']:>5}  med={f['median']:>10.4g}  "
                f"p25={f['p25']:>10.4g}  p75={f['p75']:>10.4g}"
            )

    print()
    print("BY WALLET (count/total, median PnL%)")
    print("=" * 70)
    for wallet in sorted(agg["by_wallet"].keys()):
        d = agg["by_wallet"][wallet]
        total = d["n_positions"]
        counts = d["archetype_counts"]
        pnl = d["archetype_median_pnl_pct"]
        parts = []
        for a in ("dip_buy", "young_pool", "momentum", "unclassified"):
            if a in counts:
                count = counts[a]
                p = pnl.get(a)
                tag = f"{a}={count}"
                if p is not None:
                    tag += f"(med{p:+.1f}%)"
                parts.append(tag)
        print(f"[{wallet:>10}]  n={total:>5}  " + "  ".join(parts))

    return 0


if __name__ == "__main__":
    sys.exit(main())
