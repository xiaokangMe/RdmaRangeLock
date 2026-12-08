#!/usr/bin/env python3
"""Kimura 2012 Figure 3 pilot: throughput vs Exact Hit Ratio."""
import collections
import csv
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(ROOT, "experiments", "results",
                   "kimura2012-figure3-pilot.csv")
OUT = os.path.join(ROOT, "experiments", "figures",
                   "kimura2012-figure3-pilot")

STYLE = {
    "aries-kvl": ("ARIES/KVL", "#ff7f0e", "s"),
    "lomet-krl": ("Lomet KRL", "#2ca02c", "^"),
    "graefe-modes": ("Graefe prior-key", "#d62728", "D"),
}


def load():
    data = collections.defaultdict(lambda: collections.defaultdict(list))
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("errors") not in ("", "0"):
                continue
            data[row["cc"]][int(row["p"])].append(float(row["tps"]))
    return data


def fmt(value, _):
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def main():
    data = load()
    ps = sorted({p for by_p in data.values() for p in by_p})
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    for cc, (label, colour, marker) in STYLE.items():
        medians, lower, upper = [], [], []
        for p in ps:
            values = data.get(cc, {}).get(p, [])
            if not values:
                continue
            med = statistics.median(values)
            medians.append(med)
            lower.append(med - min(values))
            upper.append(max(values) - med)
        if not medians:
            continue
        ax.errorbar(ps, medians, yerr=[lower, upper], marker=marker,
                    ms=5, lw=1.8, capsize=4, color=colour, label=label)
    ax.set_xscale("linear")
    ax.set_xticks(ps)
    ax.set_xticklabels([str(p) for p in ps])
    ax.set_xlim(-5, 105)
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt))
    ax.set_xlabel("Exact Hit Ratio [%]", fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title("Kimura 2012 Figure 3 pilot · 6 threads · 100K txns",
                 fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(fontsize=8, frameon=False, loc="best")
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, "throughput.png")
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    print("wrote", path)


if __name__ == "__main__":
    main()
