#!/usr/bin/env python3
"""Main YCSB-E theta/thread matrix throughput plots.

Each case is a single 10s+10s run (seed 8), so a point has no error bar.
Set one: one PNG per thread, theta on x, one line per protocol.
Set two: one PNG per protocol, theta on x, one line per thread.
"""
import collections
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(ROOT, "experiments", "results",
                   "main-workloade-theta-thread-matrix.csv")
OUT = os.path.join(ROOT, "experiments", "figures", "main-workloade-theta")

ZIPFS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
THREADS = [1, 2, 4, 6, 8, 16, 32, 64]
PROTOCOLS = [
    ("precision-lock", "Precision locks", "#1f77b4", "o"),
    ("aries-kvl", "ARIES/KVL", "#ff7f0e", "s"),
    ("lomet-krl", "Lomet KRL", "#2ca02c", "^"),
    ("graefe-modes", "Graefe prior-key", "#d62728", "D"),
    ("deneva-single-range-lock", "Deneva single", "#9467bd", "v"),
    ("deneva-double-range-lock", "Deneva double", "#8c564b", "P"),
]


def load():
    data = collections.defaultdict(lambda: collections.defaultdict(list))
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            cc = row["cc"]
            theta = round(float(row["matrix_zipf"]), 2)
            threads = int(row["threads"])
            value = row.get("throughput_committed_txn_s", "")
            if value in ("", None):
                continue
            data[(cc, threads)][theta].append(float(value))
    points = collections.defaultdict(dict)
    for key, by_theta in data.items():
        for theta, values in by_theta.items():
            points[key][theta] = sum(values) / len(values)
    return points


def fmt_tps(value, _):
    if value >= 1e6:
        return "%gM" % (value / 1e6)
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def style(ax, title):
    ax.set_xscale("linear")
    ax.set_xticks(ZIPFS)
    ax.set_xticklabels(["0" if z == 0 else ("%.1f" % z) for z in ZIPFS])
    ax.set_xlim(-0.05, 1.55)
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt_tps))
    ax.set_xlabel("Zipf skew (theta)", fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def by_thread(points, threads):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    drawn = 0
    for cc, label, colour, marker in PROTOCOLS:
        ys = [points.get((cc, threads), {}).get(theta) for theta in ZIPFS]
        if any(value is None for value in ys):
            continue
        ax.plot(ZIPFS, ys, marker=marker, ms=4.5, lw=1.7,
                color=colour, label=label)
        drawn += 1
    style(ax, "YCSB-E · %d thread%s · protocol throughput" %
          (threads, "" if threads == 1 else "s"))
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "thread-%02d.png" % threads)


def by_protocol(points, cc, label):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    colours = plt.cm.viridis([i / max(1, len(THREADS) - 1)
                              for i in range(len(THREADS))])
    for colour, threads in zip(colours, THREADS):
        ys = [points.get((cc, threads), {}).get(theta) for theta in ZIPFS]
        if any(value is None for value in ys):
            continue
        ax.plot(ZIPFS, ys, marker="o", ms=3.5, lw=1.4,
                color=colour, label="%dT" % threads)
    style(ax, "YCSB-E · %s · thread scaling" % label)
    ax.legend(fontsize=8, frameon=False, loc="best", ncol=2)
    save(fig, "protocol-%s.png" % cc)


def main():
    points = load()
    for threads in THREADS:
        by_thread(points, threads)
    for cc, label, _, _ in PROTOCOLS:
        by_protocol(points, cc, label)
    print("points", sum(len(v) for v in points.values()))


if __name__ == "__main__":
    main()
