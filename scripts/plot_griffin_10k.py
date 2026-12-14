#!/usr/bin/env python3
"""Plot the Griffin prototype sweep (10k keys, 1-64 threads)."""
import csv
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(ROOT, "experiments", "results",
                   "griffin-10k-1to64-20261213.csv")
OUT = os.path.join(ROOT, "experiments", "figures", "griffin-10k-1to64-20261213")

THETAS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
FIXED = [0.0, 0.5, 0.9, 1.5]
THREADS = [1, 2, 4, 6, 8, 16, 32, 64]
COLOUR = "#17becf"
MARKER = "*"


def load():
    points = {}
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            key = (int(row["threads"]), round(float(row["matrix_zipf"]), 2))
            points[key] = float(row["throughput_committed_txn_s"])
    return points


def fmt_tps(value, _):
    if value >= 1e6:
        return "%gM" % (value / 1e6)
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def style(ax, title, xlabel="Zipf skew (theta)"):
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt_tps))
    ax.set_xlabel(xlabel, fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def style_theta(ax, title):
    style(ax, title)
    ax.set_xticks(THETAS)
    ax.set_xticklabels(["0" if theta == 0 else ("%g" % theta) for theta in THETAS])
    ax.set_xlim(-0.05, 1.55)


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def by_thread(points, threads):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    ys = [points.get((threads, theta)) for theta in THETAS]
    ax.plot(THETAS, ys, marker=MARKER, ms=6.0, lw=1.7, color=COLOUR)
    style_theta(ax, "Griffin · YCSB-E · 10k keys · %d thread%s" %
                (threads, "" if threads == 1 else "s"))
    save(fig, "thread-%02d.png" % threads)


def scaling(points):
    medians, lows, highs = [], [], []
    for threads in THREADS:
        values = [points[(threads, theta)] for theta in THETAS
                  if (threads, theta) in points]
        medians.append(statistics.median(values))
        lows.append(min(values))
        highs.append(max(values))
    positions = list(range(len(THREADS)))
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    ax.fill_between(positions, lows, highs, color=COLOUR, alpha=0.15,
                    linewidth=0, label="min-max over theta")
    ax.plot(positions, medians, marker=MARKER, ms=6.5, lw=1.8,
            color=COLOUR, label="median over theta")
    style(ax, "Griffin · YCSB-E · 10k keys · thread scaling", xlabel="threads")
    ax.set_xticks(positions)
    ax.set_xticklabels([str(threads) for threads in THREADS])
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "thread-scaling.png")


def overview(points):
    fig, axes = plt.subplots(2, 2, figsize=(12.5, 8.2), sharex=True)
    for ax, theta in zip(axes.flat, FIXED):
        ys = [points.get((threads, theta)) for threads in THREADS]
        ax.plot(range(len(THREADS)), ys, marker=MARKER, ms=6.0, lw=1.7,
                color=COLOUR)
        style(ax, "theta = %g" % theta, xlabel="threads")
        ax.set_xticks(range(len(THREADS)))
        ax.set_xticklabels([str(threads) for threads in THREADS])
    fig.suptitle("Griffin · YCSB-E · 10k keys · fixed theta", fontsize=13)
    save(fig, "overview-by-theta.png")


def main():
    points = load()
    for threads in THREADS:
        by_thread(points, threads)
    scaling(points)
    overview(points)
    print("points", len(points))


if __name__ == "__main__":
    main()
