#!/usr/bin/env python3
"""Plot the six-protocol single-thread B+tree leaf-keys sweep."""
import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parents[1]
CSV = ROOT / "experiments/results/leaf-keys-six-protocols-1t.csv"
OUT = ROOT / "experiments/figures/leaf-keys-six-protocols-1t"

THETAS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
LEAVES = [4, 8, 16, 32, 64, 128]
PROTOCOLS = [
    ("precision-lock", "Precision", "#1f77b4", "o"),
    ("aries-kvl", "ARIES/KVL", "#ff7f0e", "s"),
    ("lomet-krl", "Lomet KRL", "#2ca02c", "^"),
    ("graefe-modes", "Graefe prior", "#d62728", "D"),
    ("deneva-single-range-lock", "Deneva single", "#9467bd", "v"),
    ("deneva-double-range-lock", "Deneva double", "#8c564b", "P"),
]


def load():
    points = {}
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            leaf = int(row["matrix_leaf_keys"])
            key = (row["cc"], leaf, round(float(row["matrix_zipf"]), 2))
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


def mean_curve(points, cc):
    ys = []
    for leaf in LEAVES:
        values = [points[(cc, leaf, theta)] for theta in THETAS
                  if (cc, leaf, theta) in points]
        ys.append(statistics.median(values) if values else None)
    return ys


def by_protocol(points):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    for cc, label, colour, marker in PROTOCOLS:
        ys = mean_curve(points, cc)
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(LEAVES)), ys, marker=marker, ms=4.2, lw=1.6,
                color=colour, label=label)
    style(ax, "Six protocols · YCSB-E · 1 thread · median over theta")
    ax.legend(fontsize=8, frameon=False, loc="best", ncol=2)
    save(fig, "leaf-keys-mean-by-protocol.png")


def by_theta(points, theta):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    for cc, label, colour, marker in PROTOCOLS:
        ys = [points.get((cc, leaf, theta)) for leaf in LEAVES]
        if any(value is None for value in ys):
            continue
        ax.plot(range(len(LEAVES)), ys, marker=marker, ms=4.2, lw=1.5,
                color=colour, label=label)
    style(ax, "Six protocols · YCSB-E · 1 thread · theta %g" % theta)
    ax.legend(fontsize=8, frameon=False, loc="best", ncol=2)
    save(fig, "leaf-keys-z%g.png" % theta)


def theta_style(ax, title, colour):
    ax.set_xscale("linear")
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt_tps))
    ax.set_xticks(THETAS)
    ax.set_xticklabels(["0" if theta == 0 else ("%g" % theta) for theta in THETAS])
    ax.set_xlim(-0.05, 1.55)
    ax.set_xlabel("Zipf skew (theta)", fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title(title, fontsize=11, pad=8, color=colour)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def by_protocol_theta(points, cc, label, colour, marker):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    colours = plt.cm.viridis([i / max(1, len(LEAVES) - 1)
                              for i in range(len(LEAVES))])
    for line_colour, leaf in zip(colours, LEAVES):
        ys = [points.get((cc, leaf, theta)) for theta in THETAS]
        if any(value is None for value in ys):
            continue
        ax.plot(THETAS, ys, marker="o", ms=3.6, lw=1.4,
                color=line_colour, label="%d keys" % leaf)
    theta_style(ax, "Six protocols · YCSB-E · 1 thread · %s" % label, colour)
    ax.legend(fontsize=8, frameon=False, loc="best", ncol=2,
              title="leaf keys")
    save(fig, "theta-leaf-%s.png" % cc)


def main():
    points = load()
    by_protocol(points)
    for theta in THETAS:
        by_theta(points, theta)
    for cc, label, colour, marker in PROTOCOLS:
        by_protocol_theta(points, cc, label, colour, marker)
    print("points", len(points))


if __name__ == "__main__":
    main()
