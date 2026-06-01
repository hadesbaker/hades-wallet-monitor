#!/usr/bin/env python3
"""Render a grid of pre-entry charts from pre_entry_ticks/*.jsonl.

For each reconstructed entry, one subplot:
  - price_sol_per_token (left Y, solid blue)
  - pool_sol (right Y, dotted orange)
  - vertical dashed line at t=0 (the entry moment)

Sorted by net_pnl_pct desc — strongest winners top-left.

Run from the repo root:
    pip3 install matplotlib       # if not already installed
    python3 analysis/plot_pre_entry.py
    open analysis/output/charts/pre_entry_grid.png
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TICKS_DIR = ROOT / "analysis" / "output" / "pre_entry_ticks"
DEFAULT_OUT_DIR = ROOT / "analysis" / "output" / "charts"


def load_ticks(path: Path) -> list[dict]:
    out: list[dict] = []
    if not path.exists():
        return out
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


def main() -> int:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed:  pip3 install matplotlib", file=sys.stderr)
        return 1

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ticks-dir", default=str(DEFAULT_TICKS_DIR))
    ap.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    args = ap.parse_args()

    ticks_dir = Path(args.ticks_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    index_path = ticks_dir / "_index.json"
    if not index_path.exists():
        print(
            f"error: {index_path} not found — run pre_entry_history.py first.",
            file=sys.stderr,
        )
        return 1
    index = json.loads(index_path.read_text())
    if not index:
        print(f"error: {index_path} is empty", file=sys.stderr)
        return 1

    items = sorted(
        index.items(),
        key=lambda kv: (kv[1].get("net_pnl_pct") or 0),
        reverse=True,
    )

    n = len(items)
    ncols = min(4, n)
    nrows = (n + ncols - 1) // ncols
    fig, axes = plt.subplots(
        nrows, ncols, figsize=(ncols * 4, nrows * 3), squeeze=False
    )
    axes = axes.flatten()

    for ax, (sig, meta) in zip(axes, items):
        ticks = load_ticks(ticks_dir / f"{sig}.jsonl")
        entry_bt = meta["entry_block_time"]
        label = meta.get("wallet_label", "?")
        mint = (meta.get("mint") or "")[:6]
        pnl = meta.get("net_pnl_pct") or 0
        n_ticks = meta.get("n_ticks", 0)
        title = f"{label} {mint}..  {pnl:+.0f}%  n={n_ticks}"

        if not ticks:
            ax.set_title(title + " (no ticks)", fontsize=9)
            ax.text(
                0.5, 0.5, "no pre-entry ticks",
                ha="center", va="center",
                transform=ax.transAxes, color="gray", fontsize=8,
            )
            ax.set_xticks([])
            ax.set_yticks([])
            continue

        rel_t = [t["ts"] - entry_bt for t in ticks]
        price = [t["price_sol_per_token"] for t in ticks]
        pool_sol = [t["pool_sol"] for t in ticks]

        ax.plot(rel_t, price, color="C0", linewidth=1.2)
        ax.axvline(0, color="black", linestyle="--", linewidth=0.7)
        ax.set_ylabel("price", color="C0", fontsize=8)
        ax.tick_params(axis="y", labelcolor="C0", labelsize=7)
        ax.tick_params(axis="x", labelsize=7)

        ax2 = ax.twinx()
        ax2.plot(rel_t, pool_sol, color="C1", linewidth=1.0, linestyle=":")
        ax2.set_ylabel("pool SOL", color="C1", fontsize=8)
        ax2.tick_params(axis="y", labelcolor="C1", labelsize=7)

        ax.set_title(title, fontsize=9)

    for ax in axes[n:]:
        ax.set_visible(False)

    fig.suptitle(
        "Pre-entry price (blue, left) + pool_sol (orange dotted, right) — entry at t=0",
        fontsize=11,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    out_path = out_dir / "pre_entry_grid.png"
    fig.savefig(out_path, dpi=120)
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
