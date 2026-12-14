#!/usr/bin/env python3
"""Three-protocol overview at fixed theta values (no averaging)."""
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(ROOT, "experiments", "results",
                   "three-protocols-shared-index-1to64-20261213.csv")
OUT = os.path.join(ROOT, "experiments", "figures",
                   "three-protocols-shared-index-1to64-20261213", "theta")

THETAS = [0.0, 0.5, 0.9, 1.5]
THREADS = [1, 2, 4, 6, 8, 16, 32, 64]
PROTOCOLS = [
    ("lomet-krl", "Lomet KRL", "#2ca02c", "^"),
    ("graefe-modes", "Graefe prior-key", "#d62728", "D"),
    ("precision-lock", "Precision lock", "#1f77b4", "o"),
]


def load():
    points = {}
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            key = (row["cc"], int(row["threads"]), round(float(row["matrix_zipf"]), 2))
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
    ax.set_xticks(range(len(THREADS)))
    ax.set_xticklabels([str(threads) for threads in THREADS])
    ax.set_xlabel("threads", fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def draw(ax, points, theta):
    for cc, label, colour, marker in PROTOCOLS:
        ys = [points.get((cc, threads, theta)) for threads in THREADS]
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(THREADS)), ys, marker=marker, ms=4.2, lw=1.6,
                color=colour, label=label)
    style(ax, "theta = %g" % theta)


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def main():
    points = load()
    for theta in THETAS:
        fig, ax = plt.subplots(figsize=(6.8, 4.4))
        draw(ax, points, theta)
        ax.legend(fontsize=8, frameon=False, loc="best")
        save(fig, "overview-theta-%g.png" % theta)
    fig, axes = plt.subplots(2, 2, figsize=(12.5, 8.2), sharex=True)
    for ax, theta in zip(axes.flat, THETAS):
        draw(ax, points, theta)
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=3, fontsize=9,
               frameon=False)
    fig.suptitle("Three protocols · YCSB-E · 2M keys · fixed theta",
                 fontsize=13, y=0.98)
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    path = os.path.join(OUT, "overview-by-theta.png")
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote overview-by-theta.png")


if __name__ == "__main__":
    main()
