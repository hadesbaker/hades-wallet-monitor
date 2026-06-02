#!/usr/bin/env python3
"""Reconstruct each entry's pre-fill chart context from on-chain history.

For every selected position's *entry buy* (first signature in the position),
walks the PumpSwap pool's signature history backward, fetches each tx in the
`--window-secs` window, and extracts the pool's (price, pool_sol) state at
the moment of that tx by reading the pool's base+quote vault balances out of
`postTokenBalances`. The resulting time series is the chart the wallet was
looking at when they decided to buy.

This is the script that answers the question that started the project:
"What did the chart look like in the N seconds before the wallet entered?"

Inputs:
    analysis/output/positions.jsonl       — produced by positions.py
    analysis/output/graduation_times.json — produced by graduation_times.py
                                            (optional — pool will be discovered
                                            on demand if absent for a mint)

Outputs (under analysis/output/pre_entry_ticks/):
    <entry_signature>.jsonl
        - one tick per swap in the pre-entry window, oldest first:
          {ts, slot, signature, price_sol_per_token, pool_sol}
    _index.json
        - { entry_sig: { mint, wallet_label, entry_block_time, window_secs,
                         n_ticks, first_tick_ts, last_tick_ts } }

Idempotent across runs — entries already in `_index.json` are skipped.

Run:
    # Process the top 20 closed positions by net PnL %, 10-minute pre-entry
    # window (default).
    python3 analysis/pre_entry_history.py --limit 20

    # Custom window + more entries.
    python3 analysis/pre_entry_history.py --limit 100 --window-secs 300

    # One specific entry.
    python3 analysis/pre_entry_history.py --signature <sig>

    # Re-process even cached entries.
    python3 analysis/pre_entry_history.py --limit 20 --force
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from _solana import (
    discover_pool,
    get_signatures_paged,
    get_transaction,
    pool_state_from_tx_meta,
)

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR_DEFAULT = ROOT / "analysis" / "output"


def load_positions(path: Path) -> list[dict]:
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


def load_graduation_cache(out_dir: Path) -> dict:
    """Pool info cache from graduation_times.py — used to skip pool
    discovery when we've already done it."""
    path = out_dir / "graduation_times.json"
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text())
    except json.JSONDecodeError:
        return {}


def load_index(index_path: Path) -> dict:
    if not index_path.exists():
        return {}
    try:
        return json.loads(index_path.read_text())
    except json.JSONDecodeError:
        return {}


def save_index(index_path: Path, index: dict) -> None:
    tmp = index_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(index, indent=2, sort_keys=True))
    tmp.replace(index_path)


def reconstruct_pre_entry(
    pool: dict,
    entry_sig: str,
    entry_block_time: int,
    window_secs: int,
    max_sigs: int = 3000,
) -> list[dict]:
    """Walk `pool_id`'s signature history backward starting at `entry_sig`,
    pulling each tx and extracting pool state. Stops on the first signature
    older than (`entry_block_time` - `window_secs`) or after `max_sigs`
    signatures. Returns ticks in chronological order (oldest first)."""
    cutoff = entry_block_time - window_secs
    ticks: list[dict] = []
    sigs_seen = 0
    done = False
    for page in get_signatures_paged(pool["pool_id"], before=entry_sig, max_pages=50):
        for s in page:
            sigs_seen += 1
            if sigs_seen > max_sigs:
                done = True
                break
            ts = s.get("blockTime")
            if ts is None:
                # Solana very rarely omits blockTime on confirmed sigs; skip
                # but don't stop — we don't know if we've passed cutoff.
                continue
            if ts < cutoff:
                done = True
                break
            if s.get("err") is not None:
                # Failed tx; pool state didn't change, no informative tick.
                continue
            sig = s["signature"]
            tx = get_transaction(sig)
            if not tx or not tx.get("meta"):
                continue
            state = pool_state_from_tx_meta(tx["meta"], pool)
            if state is None:
                # Not all pool-touching txs change vault state in a way we
                # can read — but for swaps both vaults appear in
                # postTokenBalances, so this branch is rare.
                continue
            ticks.append(
                {
                    "ts": ts,
                    "slot": s.get("slot"),
                    "signature": sig,
                    "price_sol_per_token": state["price_sol_per_token"],
                    "pool_sol": state["pool_sol"],
                }
            )
        if done:
            break
    ticks.reverse()  # oldest → newest
    return ticks


def _eligible(positions: list[dict]) -> list[dict]:
    """Filter to closed-and-not-left-open PumpSwap-venue positions with at
    least one buy. BC-only positions are excluded: there's no PumpSwap pool
    to walk back from, so reconstruction would just produce `no pool found`
    skips."""
    return [
        p
        for p in positions
        if not p.get("is_open")
        and not p.get("left_open")
        and p.get("venue") == "pump_swap"
        and (p.get("n_buys") or 0) >= 1
        and p.get("trade_signatures")
    ]


def pick_entries(positions: list[dict]) -> list[dict]:
    """Top-PnL strategy (default). Highest-edge entries first."""
    closed = _eligible(positions)
    closed.sort(key=lambda p: (p.get("net_pnl_pct") or 0), reverse=True)
    return closed


def pick_entries_stratified(
    positions: list[dict],
    per_bucket: int,
    n_buckets: int = 5,
) -> list[dict]:
    """Stratified strategy: sample `per_bucket` positions from each of
    `n_buckets` PnL quantile buckets, so the reconstructed set spans the
    PnL distribution (winners ↔ losers) rather than only the top tail.

    Required for testing whether dip_buy / young_pool feature signatures
    discriminate winners from losers, vs. merely describing winners."""
    closed = _eligible(positions)
    if not closed:
        return []
    closed.sort(key=lambda p: (p.get("net_pnl_pct") or 0))

    n = len(closed)
    out: list[dict] = []
    for b in range(n_buckets):
        lo = (b * n) // n_buckets
        hi = ((b + 1) * n) // n_buckets
        bucket = closed[lo:hi]
        if not bucket:
            continue
        # Even spacing within the bucket avoids picking only the extreme
        # tail of each bucket, which would just be quintile boundaries.
        if len(bucket) <= per_bucket:
            out.extend(bucket)
        else:
            step = len(bucket) / per_bucket
            for i in range(per_bucket):
                idx = int(i * step + step / 2)
                if idx < len(bucket):
                    out.append(bucket[idx])
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--positions",
        default=str(OUT_DIR_DEFAULT / "positions.jsonl"),
        help="Path to positions.jsonl (default: analysis/output/positions.jsonl)",
    )
    ap.add_argument(
        "--out-dir",
        default=str(OUT_DIR_DEFAULT),
        help="Output root (default: analysis/output)",
    )
    ap.add_argument(
        "--window-secs",
        type=int,
        default=600,
        help="Seconds of pre-entry history to reconstruct (default 600 = 10min)",
    )
    ap.add_argument(
        "--limit",
        type=int,
        default=20,
        help="Maximum number of new entries to process (default 20). Sorted by "
        "net PnL %% desc so the highest-edge entries are covered first.",
    )
    ap.add_argument(
        "--max-sigs",
        type=int,
        default=3000,
        help="Hard cap on signatures walked per entry. Bounds RPC for one entry.",
    )
    ap.add_argument(
        "--signature",
        default=None,
        help="Process only this entry signature (must exist in positions.jsonl).",
    )
    ap.add_argument(
        "--strategy",
        choices=("top", "stratified"),
        default="top",
        help="Candidate-picking strategy. `top` = by net_pnl_pct desc (default). "
        "`stratified` = sample from PnL quantile buckets to span winners↔losers; "
        "use with --per-bucket.",
    )
    ap.add_argument(
        "--per-bucket",
        type=int,
        default=10,
        help="With --strategy stratified: positions sampled per PnL quintile "
        "(5 buckets fixed). 10 per bucket = 50 total. Default 10.",
    )
    ap.add_argument(
        "--force",
        action="store_true",
        help="Re-process even entries already in _index.json.",
    )
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    ticks_dir = out_dir / "pre_entry_ticks"
    ticks_dir.mkdir(parents=True, exist_ok=True)
    index_path = ticks_dir / "_index.json"
    index = load_index(index_path)

    positions = load_positions(Path(args.positions))
    if not positions:
        print(
            f"error: {args.positions} is empty or missing — run "
            f"`python3 analysis/positions.py` first.",
            file=sys.stderr,
        )
        return 1

    grad_cache = load_graduation_cache(out_dir)

    if args.strategy == "stratified":
        candidates = pick_entries_stratified(positions, args.per_bucket)
        print(
            f"loaded {len(positions)} positions, {len(candidates)} stratified "
            f"candidates ({args.per_bucket}/bucket × 5 buckets)"
        )
    else:
        candidates = pick_entries(positions)
        print(
            f"loaded {len(positions)} positions, {len(candidates)} closed_full "
            f"candidates eligible for pre-entry reconstruction"
        )

    if args.signature:
        candidates = [
            p for p in candidates if args.signature in p.get("trade_signatures", [])
        ]
        if not candidates:
            print(f"error: signature {args.signature} not found in any position", file=sys.stderr)
            return 1
    else:
        if not args.force:
            candidates = [
                p for p in candidates if p["trade_signatures"][0] not in index
            ]
        if args.limit > 0:
            candidates = candidates[: args.limit]

    if not candidates:
        print("no new entries to process (use --force to re-process cached).")
        return 0
    print(f"will process {len(candidates)} entries, window={args.window_secs}s")

    # In-run discovery cache so multiple entries on the same mint share one
    # pool lookup.
    discovered: dict[str, dict] = {}

    processed = 0
    started = time.time()
    try:
        for pos in candidates:
            entry_sig = pos["trade_signatures"][0]
            mint = pos["mint"]
            label = pos.get("wallet_label", "?")

            # Resolve pool: graduation cache → in-run discovered → fresh RPC.
            pool = None
            cached = grad_cache.get(mint)
            if cached and not cached.get("error"):
                pool = {
                    "pool_id": cached["pool_id"],
                    "base_vault": cached["base_vault"],
                    "quote_vault": cached["quote_vault"],
                }
            if pool is None:
                pool = discovered.get(mint)
            if pool is None:
                try:
                    pool = discover_pool(mint)
                except Exception as e:
                    print(f"  {entry_sig} [{label}] mint={mint}: discover_pool error: {e}")
                    pool = None
                if pool is not None:
                    discovered[mint] = pool
            if pool is None:
                print(f"  {entry_sig} [{label}] mint={mint}: no pool found, skip")
                continue

            # Need entry tx for its block_time (positions.jsonl carries
            # first_buy_block_time but it can be 0 if enrichment lacked it;
            # the on-chain value is always authoritative).
            entry_bt = pos.get("first_buy_block_time") or pos.get("open_block_time") or 0
            if not entry_bt:
                tx = get_transaction(entry_sig)
                if tx:
                    entry_bt = tx.get("blockTime") or 0
            if not entry_bt:
                print(f"  {entry_sig} [{label}] mint={mint}: no block_time, skip")
                continue

            try:
                ticks = reconstruct_pre_entry(
                    pool,
                    entry_sig,
                    entry_bt,
                    args.window_secs,
                    args.max_sigs,
                )
            except Exception as e:
                print(f"  {entry_sig} [{label}] mint={mint}: reconstruct error: {e}")
                continue

            out_path = ticks_dir / f"{entry_sig}.jsonl"
            with out_path.open("w") as f:
                for t in ticks:
                    f.write(json.dumps(t) + "\n")

            index[entry_sig] = {
                "mint": mint,
                "wallet_label": label,
                "pool_id": pool["pool_id"],
                "entry_block_time": entry_bt,
                "window_secs": args.window_secs,
                "n_ticks": len(ticks),
                "first_tick_ts": ticks[0]["ts"] if ticks else None,
                "last_tick_ts": ticks[-1]["ts"] if ticks else None,
                "net_pnl_pct": pos.get("net_pnl_pct"),
                "hold_secs": pos.get("hold_secs"),
            }
            save_index(index_path, index)
            processed += 1
            elapsed = time.time() - started
            print(
                f"  [{processed}/{len(candidates)}] {entry_sig} [{label}] "
                f"mint={mint[:8]}…  ticks={len(ticks)}  pnl%={pos.get('net_pnl_pct'):+.2f}  "
                f"elapsed={elapsed:.0f}s"
            )
    finally:
        save_index(index_path, index)

    print(
        f"\ndone. processed {processed} entries, "
        f"{len(index)} total in {index_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
