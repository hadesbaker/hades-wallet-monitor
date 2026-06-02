#!/usr/bin/env python3
"""Validate the dip_buy hypothesis against the reconstructed sample.

The dip_buy archetype was identified from top-PnL reconstructions only.
This script answers: among ALL reconstructed positions (including losers
from the stratified sample), do positions matching dip_buy criteria
discriminate from those that don't?

The criteria, from the strategy draft:
  price_drawdown_pct_60s > 0.30 AND entry_price_quantile_60s < 0.30

Interpretation:
  - Match rate among LOSERS < 5%  → SIGNAL CONFIRMED
  - Match rate among LOSERS 5-20% → PROCEED WITH CAUTION
  - Match rate among LOSERS > 20% → SIGNAL DEAD

Run after each pre_entry_history pass + entry_quality.py refresh:
    python3 analysis/validate_dip_buy.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent.parent
EQ_PATH = ROOT / "analysis" / "output" / "entry_quality.jsonl"

DRAWDOWN_THRESHOLD = 0.30
QUANTILE_THRESHOLD = 0.30


def matches_dip_buy(r: dict) -> bool:
    dd = r.get("price_drawdown_pct_60s")
    q = r.get("entry_price_quantile_60s")
    return (
        dd is not None
        and dd > DRAWDOWN_THRESHOLD
        and q is not None
        and q < QUANTILE_THRESHOLD
    )


def main() -> int:
    if not EQ_PATH.exists():
        print(f"error: {EQ_PATH} missing — run entry_quality.py first", file=sys.stderr)
        return 1
    rows = [json.loads(l) for l in EQ_PATH.read_text().splitlines() if l.strip()]

    # Only positions with tick reconstructions can be evaluated against the
    # chart-shape thresholds — others can't be classified either way.
    recon = [r for r in rows if r.get("n_ticks") is not None and r["n_ticks"] > 0]
    if not recon:
        print("no positions with tick reconstructions — nothing to validate")
        return 0

    matches = [r for r in recon if matches_dip_buy(r)]
    non_matches = [r for r in recon if not matches_dip_buy(r)]

    print(f"reconstructed positions:            {len(recon)}")
    print(
        f"  matching (drawdown>{DRAWDOWN_THRESHOLD}, quantile<{QUANTILE_THRESHOLD}):"
        f"  {len(matches)}"
    )
    print(f"  non-matching:                     {len(non_matches)}")
    print()

    buckets = [
        ("big_loss",   -10000, -50),
        ("med_loss",   -50,    -20),
        ("small_loss", -20,    0),
        ("small_win",  0,      20),
        ("med_win",    20,     100),
        ("big_win",    100,    100000),
    ]

    print(
        f"{'bucket':<12} {'n_recon':>9} {'matching':>10} {'match%':>8} "
        f"{'med_pnl%(M)':>13} {'med_pnl%(N)':>13}"
    )
    print("-" * 72)
    for name, lo, hi in buckets:
        in_bucket = [r for r in recon if lo <= (r.get("net_pnl_pct") or 0) < hi]
        n = len(in_bucket)
        if n == 0:
            print(
                f"{name:<12} {'-':>9} {'-':>10} {'-':>8} {'-':>13} {'-':>13}"
            )
            continue
        m = [r for r in in_bucket if matches_dip_buy(r)]
        nm = [r for r in in_bucket if not matches_dip_buy(r)]
        match_rate = len(m) / n * 100
        med_pnl_m = median(r["net_pnl_pct"] for r in m) if m else None
        med_pnl_nm = median(r["net_pnl_pct"] for r in nm) if nm else None
        m_str = f"{med_pnl_m:+.2f}" if med_pnl_m is not None else "-"
        nm_str = f"{med_pnl_nm:+.2f}" if med_pnl_nm is not None else "-"
        print(
            f"{name:<12} {n:>9} {len(m):>10} {match_rate:>7.1f}% "
            f"{m_str:>13} {nm_str:>13}"
        )

    print()
    if matches:
        match_wr = sum(1 for r in matches if r["net_pnl_pct"] > 0) / len(matches) * 100
        match_med = median(r["net_pnl_pct"] for r in matches)
        print(
            f"All matches:     n={len(matches):>4}  "
            f"win_rate={match_wr:>5.1f}%  median_pnl={match_med:+.2f}%"
        )
    if non_matches:
        nm_wr = (
            sum(1 for r in non_matches if r["net_pnl_pct"] > 0) / len(non_matches) * 100
        )
        nm_med = median(r["net_pnl_pct"] for r in non_matches)
        print(
            f"All non-matches: n={len(non_matches):>4}  "
            f"win_rate={nm_wr:>5.1f}%  median_pnl={nm_med:+.2f}%"
        )

    print()
    print("=" * 60)
    print("VERDICT")
    print("=" * 60)
    losers_recon = [r for r in recon if (r.get("net_pnl_pct") or 0) < 0]
    if not losers_recon:
        print(
            "No reconstructed losers — current sample is still PnL-biased.\n"
            "Run `pre_entry_history.py --strategy stratified --per-bucket 10`\n"
            "to validate. Without losers in the reconstructed set, this\n"
            "test cannot distinguish 'real edge' from 'selection artifact'."
        )
        return 0

    matching_losers = [r for r in losers_recon if matches_dip_buy(r)]
    loser_match_rate = len(matching_losers) / len(losers_recon) * 100
    print(
        f"Match rate among LOSERS: {loser_match_rate:.1f}% "
        f"({len(matching_losers)}/{len(losers_recon)})"
    )
    print()
    if loser_match_rate < 5:
        print("→ Criteria are RARE among losers. SIGNAL CONFIRMED.")
        print("  dip_buy thresholds discriminate winners. Proceed to integration.")
    elif loser_match_rate < 20:
        print("→ Criteria appear among some losers. PROCEED WITH CAUTION.")
        print("  Consider tighter thresholds before integration. Inspect the")
        print("  matching losers — what made them fail despite the dip shape?")
    else:
        print("→ Criteria appear in many losers. SIGNAL DEAD.")
        print("  dip_buy as currently defined does not discriminate. Look at")
        print("  unclassified-with-ticks (shallow_dip candidates) or revisit")
        print("  feature definitions.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
