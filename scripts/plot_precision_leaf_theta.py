#!/usr/bin/env python3
"""Plot the official YCSB-E precision-lock B+tree leaf-size sweep."""
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
CSV = ROOT / "experiments/results/official-workloade-precision-order-matrix.csv"
OUT = ROOT / "experiments/figures/precision-leaf-keys-20261208/theta"

THETAS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
THREADS = (1, 2, 4, 6, 8, 16, 32, 64)
COLORS = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728",
          "#9467bd", "#8c564b", "#e377c2"]
MARKERS = ["o", "s", "^", "D", "P", "h", "*"]


def leaf_of(row):
    value = row.get("matrix_leaf_keys", "")
    return int(value) if value else int(row["index_order"]) - 1


def tps(rows, leaf, threads):
    by_theta = {
        float(row["matrix_zipf"]): float(row["throughput_committed_txn_s"])
        for row in rows
        if leaf_of(row) == leaf and int(row["threads"]) == threads
    }
    return [by_theta[theta] for theta in THETAS]


def main():
    rows = list(csv.DictReader(open(CSV, newline="")))
    leaf_values = sorted({leaf_of(row) for row in rows})
    OUT.mkdir(parents=True, exist_ok=True)
    for threads in THREADS:
        fig, ax = plt.subplots(figsize=(10.5, 5.6), dpi=200)
        for index, leaf in enumerate(leaf_values):
            ax.plot(THETAS, tps(rows, leaf, threads), linestyle="-",
                    marker=MARKERS[index], color=COLORS[index],
                    linewidth=1.7, markersize=5.0, label=f"{leaf} keys")
        ax.set_xlim(0, 1.5)
        ax.set_xticks(THETAS)
        ax.set_xticklabels([f"{theta:g}" for theta in THETAS])
        ax.set_xlabel("Zipf theta", fontsize=12)
        ax.set_ylabel("Committed TPS", fontsize=12)
        top = max(max(tps(rows, leaf, threads)) for leaf in leaf_values)
        ax.set_ylim(0, top * 1.07)
        suffix = "1 thread" if threads == 1 else f"{threads} threads"
        ax.set_title(f"Official YCSB-E, precision-lock: B+tree leaf size, {suffix}",
                     fontsize=12)
        ax.grid(True, alpha=0.3)
        ax.legend(ncol=2, fontsize=8.5, loc="upper right", framealpha=0.9,
                  title="leaf keys")
        fig.tight_layout()
        path = OUT / f"precision-leaf-{threads}t.png"
        fig.savefig(path)
        plt.close(fig)
        print("saved", path)


if __name__ == "__main__":
    main()
