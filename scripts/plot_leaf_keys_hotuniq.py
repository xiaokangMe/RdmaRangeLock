#!/usr/bin/env python3
"""Plot the six-protocol leaf-keys hot-unique matrix (threads 1/6/32)."""
import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parents[1]
CSV = ROOT / "experiments/results/leaf-keys-six-protocols-2m21-hotuniq.csv"
OUT = ROOT / "experiments/figures/leaf-keys-six-protocols-2m21-hotuniq"

THETAS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
LEAVES = [4, 8, 16, 32, 64, 128, 256]
THREADS = [1, 6, 32]
PROTOCOLS = [
    ("precision-lock", "Precision", "#1f77b4", "o"),
    ("aries-kvl", "ARIES/KVL", "#ff7f0e", "s"),
    ("lomet-krl", "Lomet KRL", "#2ca02c", "^"),
    ("graefe-modes", "Graefe prior", "#d62728", "D"),
    ("deneva-single-range-lock", "Deneva single", "#9467bd", "v"),
    ("deneva-double-range-lock", "Deneva double", "#8c564b", "P"),
]
THREAD_STYLE = {1: "-", 6: "--", 32: "-."}


def load():
    points = {}
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            key = (row["cc"], int(row["threads"]), int(row["matrix_leaf_keys"]))
            points.setdefault(key, {})[round(float(row["matrix_zipf"]), 2)] = \
                float(row["throughput_committed_txn_s"])
    return points


def median_of(points, cc, threads, leaf):
    values = points.get((cc, threads, leaf), {})
    return statistics.median(values.values()) if values else None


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


def plot_thread(ax, points, threads):
    for cc, label, colour, marker in PROTOCOLS:
        ys = [median_of(points, cc, threads, leaf) for leaf in LEAVES]
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(LEAVES)), ys, marker=marker, ms=4.2, lw=1.6,
                color=colour, label=label)


def by_thread(points):
    for threads in THREADS:
        fig, ax = plt.subplots(figsize=(6.8, 4.4))
        plot_thread(ax, points, threads)
        style(ax, "Six protocols · YCSB-E · hot-unique · %d thread%s · "
                  "median over theta" % (threads, "" if threads == 1 else "s"))
        ax.legend(fontsize=8, frameon=False, loc="best", ncol=2)
        save(fig, "by-protocol-t%d.png" % threads)


def overview(points):
    fig, axes = plt.subplots(1, len(THREADS), figsize=(15.0, 4.3), sharey=False)
    for ax, threads in zip(axes, THREADS):
        plot_thread(ax, points, threads)
        style(ax, "%d thread%s" % (threads, "" if threads == 1 else "s"))
    axes[0].legend(fontsize=7.5, frameon=False, loc="best")
    fig.suptitle("Six protocols · YCSB-E · hot-unique · median over theta",
                 fontsize=12)
    save(fig, "overview-3threads.png")


def by_protocol(points, cc, label, colour, marker):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    for threads in THREADS:
        ys = [median_of(points, cc, threads, leaf) for leaf in LEAVES]
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(LEAVES)), ys, marker=marker, ms=4.2, lw=1.6,
                color=colour, ls=THREAD_STYLE[threads],
                label="%dT" % threads)
    style(ax, "YCSB-E · hot-unique · %s · median over theta" % label)
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "by-thread-%s.png" % cc)


def main():
    points = load()
    by_thread(points)
    overview(points)
    for cc, label, colour, marker in PROTOCOLS:
        by_protocol(points, cc, label, colour, marker)
    print("series", len(points))


if __name__ == "__main__":
    main()
