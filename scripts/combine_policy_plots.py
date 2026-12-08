#!/usr/bin/env python3
"""Combine the three strict isolation policy comparisons into one 6-line chart."""
import csv
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

LABELS = ["no-wait", "wait-die", "wound-wait"]
COLORS = ["#2563a6", "#d16b22", "#2e8b57"]


def main():
    folders = [Path(arg).resolve() for arg in sys.argv[1:4]]
    if len(folders) != 3:
        raise SystemExit("usage: combine_policy_plots.py <no-wait-dir> <wait-die-dir> <wound-wait-dir>")
    plt.rcParams["font.sans-serif"] = ["DejaVu Sans"]
    plt.rcParams["axes.unicode_minus"] = False
    fig, ax = plt.subplots(figsize=(10, 5.8), constrained_layout=True)
    for folder, label, color in zip(folders, LABELS, COLORS):
        with (folder / "单线程与32线程对比.csv").open(encoding="utf-8-sig") as handle:
            rows = list(csv.DictReader(handle))
        x = [float(row["theta"]) for row in rows]
        ax.plot(x, [float(row["t1_tps"]) for row in rows], "--o", color=color,
                linewidth=1.6, markersize=4, label=f"{label}, 1 thread")
        ax.plot(x, [float(row["t32_tps"]) for row in rows], "-o", color=color,
                linewidth=2, markersize=5, label=f"{label}, 32 threads")
    ax.set_xticks([0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5],
                  ["0", "0.1", "0.3", "0.5", "0.7", "0.9", "1.1", "1.3", "1.5"])
    ax.set_xlabel("Zipf skew theta")
    ax.set_ylabel("Committed throughput (txn/s)")
    ax.set_title("Leaf-range KVL strict isolation: conflict policies\n"
                 "YCSB-E, 2,097,152 keys, 32-key scans; 95% scan + 5% insert; 10s warmup + 10s measure")
    ax.set_ylim(bottom=0)
    ax.grid(alpha=.22)
    ax.legend(ncol=2, fontsize=9)
    out = folders[0] / "三策略单线程与32线程对比.png"
    fig.savefig(out, dpi=180)
    fig.savefig(out.with_suffix(".svg"))
    plt.close(fig)
    print(out)


if __name__ == "__main__":
    main()
