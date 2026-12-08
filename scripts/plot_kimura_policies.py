#!/usr/bin/env python3
"""Kimura 2012 policy pilot: throughput and abort-rate plots."""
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
                   "kimura2012-figure3-policies.csv")
OUT = os.path.join(ROOT, "experiments", "figures",
                   "kimura2012-figure3-policies")

POLICY_STYLE = {
    "aries-native": ("ARIES native", "#7f7f7f", "o"),
    "no-wait": ("no-wait", "#d62728", "s"),
    "wait-die": ("wait-die", "#1f77b4", "^"),
    "wound-wait": ("wound-wait", "#2ca02c", "D"),
}
TITLES = {
    "aries-kvl": "ARIES/KVL",
    "lomet-krl": "Lomet KRL",
    "graefe-modes": "Graefe prior-key",
}


def load():
    data = collections.defaultdict(lambda: collections.defaultdict(list))
    with open(CSV, newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("errors") not in ("", "0"):
                continue
            key = (row["cc"], row["policy"], int(row["p"]))
            data[key]["tps"].append(float(row["tps"]))
            data[key]["abort"].append(float(row["abort_rate"]) * 100.0)
    return data


def fmt_tps(value, _):
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def style(ax, title, ylabel, percent=False):
    ps = [0, 50, 100]
    ax.set_xscale("linear")
    ax.set_xticks(ps)
    ax.set_xticklabels([str(p) for p in ps])
    ax.set_xlim(-5, 105)
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    if percent:
        ax.set_ylim(0, 100)
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: "%g%%" % v))
    else:
        ax.yaxis.set_major_formatter(FuncFormatter(fmt_tps))
    ax.set_xlabel("Exact Hit Ratio [%]", fontsize=10)
    ax.set_ylabel(ylabel, fontsize=10)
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


def chart(data, cc, field, kind):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    policies = [p for p in POLICY_STYLE if any((cc, p, x) in data for x in (0, 50, 100))]
    for policy in policies:
        label, colour, marker = POLICY_STYLE[policy]
        xs, medians, lower, upper = [], [], [], []
        for p in (0, 50, 100):
            values = data.get((cc, policy, p), {}).get(field, [])
            if not values:
                continue
            med = statistics.median(values)
            xs.append(p)
            medians.append(med)
            lower.append(med - min(values))
            upper.append(max(values) - med)
        if not xs:
            continue
        ax.errorbar(xs, medians, yerr=[lower, upper], marker=marker,
                    ms=5, lw=1.8, capsize=4, color=colour, label=label)
    if kind == "throughput":
        style(ax, "%s · throughput" % TITLES[cc], "committed txn/s")
    else:
        style(ax, "%s · abort rate" % TITLES[cc], "abort rate", percent=True)
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "%s-%s.png" % (cc, kind))


def main():
    data = load()
    for cc in TITLES:
        chart(data, cc, "tps", "throughput")
        chart(data, cc, "abort", "abort")


if __name__ == "__main__":
    main()
