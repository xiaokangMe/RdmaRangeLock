#!/usr/bin/env python3
"""Compare legacy vs named-fast lock table for the KRL/prior 2^21 matrix."""
import collections
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CASES = [
    ("legacy", os.path.join(ROOT, "experiments", "results",
                            "main-workloade-krl-prior-2m21.csv"),
     dict(ls="--")),
    ("named-fast", os.path.join(ROOT, "experiments", "results",
                                "main-workloade-krl-prior-2m21-fast.csv"),
     dict(ls="-")),
]
OUT = os.path.join(ROOT, "experiments", "figures",
                   "main-workloade-krl-prior-2m21-fast")

ZIPFS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]
THREADS = [1, 2, 4, 6, 8, 16, 32, 64]
PROTOCOLS = [
    ("lomet-krl", "Lomet KRL", "#2ca02c", "^"),
    ("graefe-modes", "Graefe prior-key", "#d62728", "D"),
]


def load(path):
    points = collections.defaultdict(dict)
    with open(path, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("matrix_status") != "complete":
                continue
            value = row.get("throughput_committed_txn_s", "")
            if value in ("", None):
                continue
            key = (row["cc"], int(row["threads"]))
            points[key][round(float(row["matrix_zipf"]), 2)] = float(value)
    return points


def fmt_tps(value, _):
    if value >= 1e6:
        return "%gM" % (value / 1e6)
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def style(ax, title, xlabel="Zipf skew (theta)"):
    ax.set_xscale("linear")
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
    ax.set_xticks(ZIPFS)
    ax.set_xticklabels(["0" if z == 0 else ("%.1f" % z) for z in ZIPFS])
    ax.set_xlim(-0.05, 1.55)


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def by_thread(data, threads):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    drawn = 0
    for case, _, opts in CASES:
        points = data[case]
        for cc, label, colour, marker in PROTOCOLS:
            ys = [points.get((cc, threads), {}).get(theta) for theta in ZIPFS]
            if any(value is None for value in ys):
                continue
            ax.plot(ZIPFS, ys, marker=marker, ms=4.2, lw=1.6, color=colour,
                    label="%s · %s" % (label, case), **opts)
            drawn += 1
    style_theta(ax, "YCSB-E stream · 2M keys · %d thread%s" %
                (threads, "" if threads == 1 else "s"))
    if drawn:
        ax.legend(fontsize=7, frameon=False, loc="best")
    save(fig, "compare-thread-%02d.png" % threads)


def mean_by_thread(points, cc, threads):
    values = [points.get((cc, threads), {}).get(theta) for theta in ZIPFS]
    values = [value for value in values if value is not None]
    return sum(values) / len(values) if values else None


def by_protocol(data, cc, label, colour, marker):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    positions = list(range(len(THREADS)))
    for case, _, opts in CASES:
        ys = [mean_by_thread(data[case], cc, threads) for threads in THREADS]
        if any(value is None for value in ys):
            continue
        ax.plot(positions, ys, ms=4.5, lw=1.7, color=colour,
                marker=marker, label="%s · %s" % (label, case), **opts)
    style(ax, "YCSB-E stream · 2M keys · %s · mean over theta" % label,
          xlabel="threads")
    ax.set_xticks(positions)
    ax.set_xticklabels([str(threads) for threads in THREADS])
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "compare-protocol-%s.png" % cc)


def speedup(data):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    positions = list(range(len(THREADS)))
    for cc, label, colour, marker in PROTOCOLS:
        ys = []
        for threads in THREADS:
            legacy = mean_by_thread(data["legacy"], cc, threads)
            fast = mean_by_thread(data["named-fast"], cc, threads)
            ys.append(fast / legacy if legacy and fast else None)
        if any(value is None for value in ys):
            continue
        ax.plot(positions, ys, marker=marker, ms=4.5, lw=1.7, color=colour,
                label=label)
    style(ax, "Named-fast speedup over legacy · mean over theta",
          xlabel="threads")
    ax.set_xticks(positions)
    ax.set_xticklabels([str(threads) for threads in THREADS])
    ax.set_ylabel("speedup (x)", fontsize=10)
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "compare-speedup.png")


def main():
    data = {case: load(path) for case, path, _ in CASES}
    for threads in THREADS:
        by_thread(data, threads)
    for cc, label, colour, marker in PROTOCOLS:
        by_protocol(data, cc, label, colour, marker)
    speedup(data)
    print("points", {case: sum(len(v) for v in points.values())
                     for case, points in data.items()})


if __name__ == "__main__":
    main()
