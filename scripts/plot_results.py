#!/usr/bin/env python3
"""Summarize results/benchmark.csv and plot empirical vs. Kurose & Ross §2.5 curves."""

from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean


def load_summary(csv_path: Path) -> dict[tuple[str, int], dict[str, float]]:
    grouped: dict[tuple[str, int], list[dict[str, str]]] = defaultdict(list)
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            key = (row["mode"].strip().lower(), int(row["num_peers"]))
            grouped[key].append(row)

    summary: dict[tuple[str, int], dict[str, float]] = {}
    for key, rows in sorted(grouped.items()):
        summary[key] = {
            "runs": float(len(rows)),
            "dist_mean": mean(float(r["dist_time_sec"]) for r in rows),
            "dist_min": min(float(r["dist_time_sec"]) for r in rows),
            "dist_max": max(float(r["dist_time_sec"]) for r in rows),
            "theory": float(rows[0]["theory_time_sec"]),
            "peer_share_pct": mean(float(r["inter_peer_share_pct"]) for r in rows),
        }
    return summary


def print_markdown_table(summary: dict[tuple[str, int], dict[str, float]]) -> None:
    ns = sorted({n for _, n in summary})
    print("| N Peers | CS Theory (s) | CS Empirical (s) | P2P Theory (s) | P2P Empirical (s) | Speedup | Inter-Peer Share (%) |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for n in ns:
        cs = summary.get(("cs", n))
        p2p = summary.get(("p2p", n))
        cs_th = f"{cs['theory']:.2f}" if cs else "-"
        cs_em = f"{cs['dist_mean']:.2f}" if cs else "-"
        p2p_th = f"{p2p['theory']:.2f}" if p2p else "-"
        p2p_em = f"{p2p['dist_mean']:.2f}" if p2p else "-"
        speedup = (
            f"{cs['dist_mean'] / p2p['dist_mean']:.2f}x"
            if (cs and p2p and p2p["dist_mean"] > 0)
            else "-"
        )
        share = f"{p2p['peer_share_pct']:.1f}%" if p2p else "-"
        print(f"| {n} | {cs_th} | {cs_em} | {p2p_th} | {p2p_em} | {speedup} | {share} |")


def try_plot(summary: dict[tuple[str, int], dict[str, float]], out_path: Path) -> None:
    try:
        import matplotlib.pyplot as plt  # type: ignore
    except ImportError:
        print("\nNote: matplotlib is not installed; skipping PNG plot generation.")
        print("Install with: pip install matplotlib (or sudo apt-get install python3-matplotlib)")
        return

    cs_ns = sorted(n for m, n in summary if m == "cs")
    p2p_ns = sorted(n for m, n in summary if m == "p2p")

    fig, ax = plt.subplots(figsize=(8, 5))
    if cs_ns:
        ax.plot(cs_ns, [summary[("cs", n)]["theory"] for n in cs_ns], "--", label="Client-Server (Theory §2.5)", color="#d62728")
        ax.plot(cs_ns, [summary[("cs", n)]["dist_mean"] for n in cs_ns], "o-", label="Client-Server (Empirical)", color="#ff7f0e")
    if p2p_ns:
        ax.plot(p2p_ns, [summary[("p2p", n)]["theory"] for n in p2p_ns], "--", label="P2P (Theory §2.5)", color="#1f77b4")
        ax.plot(p2p_ns, [summary[("p2p", n)]["dist_mean"] for n in p2p_ns], "s-", label="P2P (Empirical)", color="#2ca02c")

    ax.set_xlabel("Number of Peers (N)")
    ax.set_ylabel("Total Distribution Time D (seconds)")
    ax.set_title("File Distribution Time: Client-Server vs. P2P (Kurose & Ross §2.5)")
    ax.grid(True, linestyle=":", alpha=0.6)
    ax.legend()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out_path, dpi=180)
    print(f"\nSaved scaling plot to: {out_path}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Plot and tabulate P2PTorrent benchmark results.")
    parser.add_argument("--csv", default="results/benchmark.csv", help="Path to benchmark.csv")
    parser.add_argument("--out", default="results/scaling_comparison.png", help="Output PNG path")
    args = parser.parse_args()

    csv_path = Path(args.csv)
    if not csv_path.is_file():
        raise SystemExit(f"Benchmark CSV not found: {csv_path}")

    summary = load_summary(csv_path)
    print_markdown_table(summary)
    try_plot(summary, Path(args.out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
