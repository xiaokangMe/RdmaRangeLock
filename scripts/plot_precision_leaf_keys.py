#!/usr/bin/env python3
"""Plot B+tree leaf-size impact from the existing precision-lock sweep."""
import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parents[1]
CSV = ROOT / "experiments/results/official-workloade-precision-order-matrix.csv"
OUT = ROOT / "experiments/figures/precision-leaf-keys-20261208"

THETAS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
THREADS = [1, 2, 4, 6, 8, 16, 32, 64]
LEAVES = [2, 4, 8, 16, 32, 64, 128]


def leaf_of(row):
    value = row.get("matrix_leaf_keys", "")
    return int(value) if value else int(row["index_order"]) - 1


def load():
    points = {}
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            key = (leaf_of(row), int(row["threads"]), round(float(row["matrix_zipf"]), 2))
            points[key] = float(row["throughput_committed_txn_s"])
    return points


def fmt_tps(value, _):
    if value >= 1e6:
        return "%gM" % (value / 1e6)
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def style(ax, title):
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt_tps))
    ax.set_xlabel("B+tree leaf keys per page", fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    positions = list(range(len(LEAVES)))
    ax.set_xticks(positions)
    ax.set_xticklabels([str(leaf) for leaf in LEAVES])
    ax.set_xlim(-0.2, len(LEAVES) - 0.8)


def save(fig, name):
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / name
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def by_thread(points):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    colours = plt.cm.viridis([i / max(1, len(THREADS) - 1) for i in range(len(THREADS))])
    for colour, threads in zip(colours, THREADS):
        ys = []
        for leaf in LEAVES:
            values = [points[(leaf, threads, theta)] for theta in THETAS
                      if (leaf, threads, theta) in points]
            ys.append(statistics.median(values) if values else None)
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(LEAVES)), ys, marker="o", ms=3.6, lw=1.5,
                color=colour, label="%dT" % threads)
    style(ax, "Precision-lock · YCSB-E · median over theta")
    ax.legend(fontsize=8, frameon=False, loc="best", ncol=2)
    save(fig, "precision-leaf-keys-by-thread.png")


def by_theta(points, threads):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    colours = plt.cm.viridis([i / max(1, len(THETAS) - 1) for i in range(len(THETAS))])
    for colour, theta in zip(colours, THETAS):
        ys = [points.get((leaf, threads, theta)) for leaf in LEAVES]
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(LEAVES)), ys, marker="o", ms=3.6, lw=1.4,
                color=colour, label="theta %g" % theta)
    style(ax, "Precision-lock · YCSB-E · %d thread%s" %
          (threads, "" if threads == 1 else "s"))
    ax.legend(fontsize=7, frameon=False, loc="best", ncol=2)
    save(fig, "precision-leaf-keys-%dt-by-theta.png" % threads)


def main():
    points = load()
    by_thread(points)
    by_theta(points, 1)
    by_theta(points, 64)
    print("points", len(points))


if __name__ == "__main__":
    main()
