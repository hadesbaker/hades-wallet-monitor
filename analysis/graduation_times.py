#!/usr/bin/env python3
"""Find each mint's graduation time (= PumpSwap pool creation block_time).

A mint's PumpSwap pool's earliest signature is the `create_pool` tx that
fires when pump.fun migrates the token. The block_time of that tx is the
graduation moment. From there, every trade event's
`seconds_since_graduation` is `trade.block_time - graduation_time`.

Inputs:
    data/wallets/<label>/trades.jsonl   — produced by the Rust bot.

Outputs (under analysis/output/):
    graduation_times.json
        {
          "<mint>": {
            "pool_id": "...",
            "base_vault": "...",
            "quote_vault": "...",
            "graduation_signature": "...",
            "graduation_time_unix": 1779884123,
            "graduation_slot": 422700000,
            "n_sigs_walked": 18432,
            "capped": false
          },
          "...": {"error": "..."}
        }

Idempotent — mints already in the cache (including those with an `error`)
are skipped unless `--force` is passed.

Run:
    python3 analysis/graduation_times.py             # process all new mints
    python3 analysis/graduation_times.py --limit 10  # only process 10 new mints
    python3 analysis/graduation_times.py --force     # re-fetch even cached mints
    python3 analysis/graduation_times.py --mint <addr>  # one mint only
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path

from _solana import (
    discover_pool,
    get_signatures_paged,
    get_transaction,
)

ROOT = Path(__file__).resolve().parent.parent
WALLETS_DIR_DEFAULT = ROOT / "data" / "wallets"
OUT_DIR_DEFAULT = ROOT / "analysis" / "output"
CACHE_FILENAME = "graduation_times.json"


def load_cache(out_dir: Path) -> dict:
    path = out_dir / CACHE_FILENAME
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text())
    except json.JSONDecodeError:
        print(
            f"warning: {path} exists but is unparseable; starting empty cache",
            file=sys.stderr,
        )
        return {}


def save_cache(out_dir: Path, cache: dict) -> None:
    """Write atomically via temp+rename so a Ctrl-C mid-write doesn't leave
    a corrupted cache file."""
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / CACHE_FILENAME
    tmp = out_dir / (CACHE_FILENAME + ".tmp")
    tmp.write_text(json.dumps(cache, indent=2, sort_keys=True))
    tmp.replace(final)


def collect_mints(wallets_dir: Path) -> Counter:
    """Walk every wallet's trades.jsonl and count occurrences per mint.
    Counts let us prioritise mints the watched wallets traded most — those
    are the highest-value lookups."""
    counts: Counter = Counter()
    if not wallets_dir.exists():
        return counts
    for sub in wallets_dir.iterdir():
        if not sub.is_dir():
            continue
        path = sub / "trades.jsonl"
        if not path.exists():
            continue
        with path.open() as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                # Only PumpSwap mints can graduate; BC-only trades have no pool yet.
                if row.get("venue") != "pump_swap":
                    continue
                mint = row.get("mint")
                if mint:
                    counts[mint] += 1
    return counts


def find_graduation(
    mint: str,
    max_pages: int = 30,
    resume_before: str | None = None,
    prior_walked: int = 0,
) -> dict:
    """Find graduation info for one mint. Returns a dict with either the
    expected fields or an `error` key. Heavy work — many RPC calls.

    If `resume_before` is set, continue an earlier walk from that signature
    instead of starting at the pool's newest sig. Used to resume capped
    entries across runs without re-paying for sigs already walked.
    `prior_walked` is added to the cumulative `n_sigs_walked` returned."""
    pool = discover_pool(mint)
    if pool is None:
        return {"error": "no PumpSwap pool found"}

    # Walk the pool's signature history newest→oldest until we hit a short
    # page (= end of history). The last sig of that short page is the pool's
    # earliest signature = the create_pool tx.
    earliest_sig = resume_before
    earliest_slot = 0
    earliest_block_time = 0
    sigs_walked = 0
    capped = True
    pages = 0
    for page in get_signatures_paged(
        pool["pool_id"], before=resume_before, max_pages=max_pages
    ):
        sigs_walked += len(page)
        pages += 1
        last = page[-1]
        earliest_sig = last["signature"]
        earliest_slot = last.get("slot") or 0
        earliest_block_time = last.get("blockTime") or 0
        if len(page) < 1000:
            capped = False
            break
    if earliest_sig is None:
        return {"error": "pool has no signatures"}

    # Verify with a direct getTransaction in case the page's blockTime was null.
    # Only meaningful when the walk completed — when capped, `earliest_sig`
    # is still mid-history and its block_time is NOT the graduation time.
    if not capped and earliest_block_time == 0:
        tx = get_transaction(earliest_sig)
        if tx and tx.get("blockTime"):
            earliest_block_time = tx["blockTime"]

    return {
        "pool_id": pool["pool_id"],
        "base_vault": pool["base_vault"],
        "quote_vault": pool["quote_vault"],
        "graduation_signature": earliest_sig,
        # Only meaningful when capped is false. Capped entries are partial:
        # downstream code MUST check `capped` before trusting this value.
        "graduation_time_unix": earliest_block_time if not capped else None,
        "graduation_slot": earliest_slot if not capped else None,
        "n_sigs_walked": sigs_walked + prior_walked,
        "n_pages": pages,
        "capped": capped,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-dir", default=str(ROOT / "data"))
    ap.add_argument("--out-dir", default=str(OUT_DIR_DEFAULT))
    ap.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Only process the first N new mints (0 = no limit). Sorted by "
        "trade count desc so most-relevant mints land first.",
    )
    ap.add_argument(
        "--force",
        action="store_true",
        help="Re-fetch even cached mints (including ones with prior errors).",
    )
    ap.add_argument(
        "--mint",
        default=None,
        help="Process only this one mint; ignores --limit and skips cache check.",
    )
    ap.add_argument(
        "--max-pages",
        type=int,
        default=30,
        help="Cap on signature pages walked per mint (1000 sigs each). "
        "Pools that exceed the cap have `capped: true` in the cache.",
    )
    ap.add_argument(
        "--flush-every",
        type=int,
        default=10,
        help="Save cache to disk every N successful lookups.",
    )
    args = ap.parse_args()

    wallets_dir = Path(args.data_dir) / "wallets"
    out_dir = Path(args.out_dir)
    cache = load_cache(out_dir)

    if args.mint:
        targets = [(args.mint, 0)]
    else:
        counts = collect_mints(wallets_dir)
        print(f"found {len(counts)} unique mints with PumpSwap trades")
        # Most-traded first so the high-value lookups land before --limit cuts off.
        sorted_mints = counts.most_common()
        if not args.force:
            # Skip mints we've already resolved cleanly. Re-process mints
            # whose prior walk was capped — they need another chunk of pages
            # to reach the create_pool tx.
            sorted_mints = [
                (m, c)
                for m, c in sorted_mints
                if m not in cache or cache[m].get("capped") is True
            ]
        if args.limit > 0:
            sorted_mints = sorted_mints[: args.limit]
        targets = sorted_mints

    if not targets:
        print("no new mints to process (use --force to re-fetch).")
        return 0
    print(f"processing {len(targets)} mints…")

    processed = 0
    started = time.time()
    last_flush = 0
    try:
        for mint, n_trades in targets:
            elapsed = time.time() - started
            # Resume context: if this mint was capped on a prior run, walk
            # from where we left off instead of starting at the pool's tip.
            cached = cache.get(mint)
            resume_before = None
            prior_walked = 0
            if cached and cached.get("capped") is True:
                resume_before = cached.get("graduation_signature")
                prior_walked = cached.get("n_sigs_walked") or 0
            print(
                f"[{processed+1}/{len(targets)}] {mint}  ({n_trades} trades)  "
                f"elapsed={elapsed:.1f}s"
                f"{f' (resume @ {prior_walked} sigs walked)' if resume_before else ''}",
                flush=True,
            )
            try:
                info = find_graduation(
                    mint,
                    max_pages=args.max_pages,
                    resume_before=resume_before,
                    prior_walked=prior_walked,
                )
            except Exception as e:
                info = {"error": str(e)}
            cache[mint] = info
            processed += 1
            if "error" in info:
                print(f"        error: {info['error']}")
            elif info.get("capped"):
                print(
                    f"        pool={info['pool_id']}  "
                    f"walked={info['n_sigs_walked']} sigs (CAPPED — re-run to continue)"
                )
            else:
                grad_ts = info["graduation_time_unix"]
                print(
                    f"        pool={info['pool_id']}  "
                    f"grad={grad_ts}  walked={info['n_sigs_walked']} sigs"
                )
            if processed - last_flush >= args.flush_every:
                save_cache(out_dir, cache)
                last_flush = processed
    finally:
        save_cache(out_dir, cache)

    print(f"\ndone. processed {processed}, cache now has {len(cache)} entries.")
    print(f"  → {out_dir / CACHE_FILENAME}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
