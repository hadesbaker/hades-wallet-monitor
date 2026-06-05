#!/usr/bin/env python3
"""Offline per-wallet copyability backtest.

For every PumpSwap BUY a followed wallet made, simulate copying it: enter at the
first recorded price tick at/after their buy (models our entry latency), then
apply our live exit rules (-20% SL, trailing tiers, 900s time-stop, 70%-drawdown
rug guard) over the forward price-tick path. Aggregate net PnL per wallet so we
can rank who is actually copyable. No RPC — uses data/wallets + data/price_ticks.

Net subtracts a flat round-trip cost (default 6.8%, the measured copy-run-1
all-in cost) so the ranking reflects reality, not gross fantasy.
"""
import json, os, sys, glob
from collections import defaultdict

DATA = os.path.join(os.path.dirname(__file__), "..", "data")
MAX_HOLD = 900
SL_PCT = 20.0
TP_PCT = 300.0
TRAIL = [(20, 6), (40, 10), (75, 15), (100, 20), (150, 25), (200, 30)]
RUG_DD = 0.70                # exit if price falls 70% from in-trade high
REENTRY_COOLDOWN = 300       # mirror live per-mint dedup
COST_RT_PCT = float(sys.argv[1]) if len(sys.argv) > 1 else 6.8

def load_ticks():
    """mint -> sorted list of (ts, price)."""
    ticks = {}
    for f in glob.glob(os.path.join(DATA, "price_ticks", "*.jsonl")):
        rows = []
        for ln in open(f):
            try:
                d = json.loads(ln)
                p = d.get("price_sol_per_token")
                if p and p > 0:
                    rows.append((d["ts"], p))
            except Exception:
                pass
        if rows:
            rows.sort()
            ticks[os.path.basename(f)[:-6]] = rows
    return ticks

def simulate(entry_ts, path):
    """path: list of (ts, price) with ts>=entry_ts. Returns gross pnl% or None."""
    # entry = first tick at/after the alpha's buy (our latency-adjusted fill)
    seg = [(t, p) for (t, p) in path if entry_ts <= t <= entry_ts + MAX_HOLD]
    if len(seg) < 2:
        return None
    entry = seg[0][1]
    high = entry
    peak_pct = 0.0
    for (t, p) in seg[1:]:
        elapsed = t - entry_ts
        pct = (p - entry) / entry * 100.0
        if p > high:
            high = p
        # rug guard
        if p <= high * (1 - RUG_DD):
            return pct
        if elapsed >= MAX_HOLD:
            return pct
        if pct <= -SL_PCT:
            return pct
        if pct > peak_pct:
            peak_pct = pct
        tier = None
        for g, tr in TRAIL:
            if peak_pct >= g:
                tier = (g, tr)
        if tier and pct <= peak_pct - tier[1]:
            return pct
        if pct >= TP_PCT:
            return pct
    return (seg[-1][1] - entry) / entry * 100.0   # ran out of ticks -> time-stop

def main():
    ticks = load_ticks()
    print(f"loaded forward price paths for {len(ticks)} mints; cost model = {COST_RT_PCT}% round-trip\n")
    results = {}
    for wdir in sorted(glob.glob(os.path.join(DATA, "wallets", "*"))):
        label = os.path.basename(wdir)
        tj = os.path.join(wdir, "trades.jsonl")
        if not os.path.isfile(tj):
            continue
        buys = []
        for ln in open(tj):
            try:
                d = json.loads(ln)
            except Exception:
                continue
            if d.get("side") == "buy" and d.get("venue") == "pump_swap":
                buys.append((d["block_time"], d["mint"]))
        buys.sort()
        last_entry = {}
        grosses, covered = [], 0
        for bt, mint in buys:
            if mint in last_entry and bt - last_entry[mint] < REENTRY_COOLDOWN:
                continue
            path = ticks.get(mint)
            if not path:
                continue
            g = simulate(bt, path)
            if g is None:
                continue
            last_entry[mint] = bt
            grosses.append(g)
            covered += 1
        if covered >= 1:
            nets = [g - COST_RT_PCT for g in grosses]
            results[label] = {
                "n": covered, "n_buys": len(buys),
                "gross_mean": sum(grosses) / covered,
                "net_mean": sum(nets) / covered,
                "net_sum": sum(nets),
                "win": 100 * sum(1 for g in grosses if g > COST_RT_PCT) / covered,
            }
    print(f"{'wallet':10} {'n':>4} {'net_mean%':>10} {'net_sum%':>10} {'gross_mean%':>12} {'win%':>6}")
    for label, r in sorted(results.items(), key=lambda x: -x[1]["net_mean"]):
        print(f"{label:10} {r['n']:>4} {r['net_mean']:>10.1f} {r['net_sum']:>10.0f} {r['gross_mean']:>12.1f} {r['win']:>6.0f}")
    prof = [l for l, r in results.items() if r["net_mean"] > 0 and r["n"] >= 5]
    print(f"\nprofitable (net_mean>0, n>=5): {len(prof)} wallets")
    print(",".join(prof))

if __name__ == "__main__":
    main()
