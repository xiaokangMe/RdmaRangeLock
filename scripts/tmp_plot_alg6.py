#!/usr/bin/env python3
"""Six algorithms x nine skews, YCSB-E range=32, 32 threads, no coroutines.

Local, 2 097 152 keys, 10 s warm-up + 10 s measurement, one run per cell,
no-wait only. One axes per PNG.
"""
import csv
import glob
import math
import os
import statistics as st
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "experiments", "results")
OUT = os.path.join(ROOT, "figures", "alg6-r32-2026-11-11")

ZIPFS = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]

SERIES = [("record-2pl", 0, "record-2PL", "#1f77b4"),
          ("gap-lock", 0, "gap-lock", "#ff7f0e"),
          ("next-key", 0, "next-key", "#2ca02c"),
          ("prior-key", 0, "prior-key", "#9467bd"),
          ("hierarchical", 64, "bucket b64", "#d62728"),
          ("exact-range", 0, "exact-range", "#2A9D8F")]


def load(pattern, policy):
    """Keep only the 54-cell sweep files; the 2-row probe file is a duplicate."""
    seen = {}
    for path in sorted(glob.glob(os.path.join(RESULTS, pattern))):
        with open(path, newline="") as handle:
            part = list(csv.DictReader(handle))
        if len(part) < 6:
            print("skip", os.path.basename(path), len(part), "rows")
            continue
        for r in part:
            if r["wait_policy"] != policy:
                continue
            key = (round(float(r["zipf"]), 1), r["cc"], r["bucket"])
            seen[key] = r
    rows = list(seen.values())
    print(policy, "cells", len(rows))
    return rows


def table(rows):
    out = defaultdict(list)
    for r in rows:
        out[(round(float(r["zipf"]), 1), r["cc"], r["bucket"])].append(r)
    return out


def med(tbl, key, field):
    vals = tbl.get(key)
    if not vals:
        return None
    v = [float(x[field]) for x in vals if x.get(field) not in (None, "")]
    return st.median(v) if v else None


def metric(tbl, z, cc, bucket, kind):
    key = (round(z, 1), cc, str(bucket))
    if kind == "throughput":
        return med(tbl, key, "throughput_committed_txn_s")
    if kind == "abort":
        tx = med(tbl, key, "transactions")
        ab = med(tbl, key, "aborted")
        return 100.0 * ab / tx if tx else None
    if kind == "locks":
        tx = med(tbl, key, "transactions")
        la = med(tbl, key, "lock_acquires")
        return la / tx if tx else None
    raise ValueError(kind)


def clean(ys):
    return [float("nan") if v is None else v for v in ys]


def style(ax, title, ylabel, logy):
    ax.set_xscale("linear")
    ax.set_xticks(ZIPFS)
    ax.set_xticklabels(["%g" % z for z in ZIPFS])
    ax.set_xlim(-0.08, 1.58)
    if logy:
        ax.set_yscale("log")
        lo, hi = ax.get_ylim()
        k0 = int(math.floor(math.log10(max(lo, 1e-1))))
        k1 = int(math.ceil(math.log10(max(hi, 1e-1))))
        ticks = [10.0 ** k for k in range(k0, k1 + 1)]
        ax.set_yticks(ticks)
        ax.set_yticklabels(["%g" % t for t in ticks], fontsize=9)
        ax.minorticks_off()
    ax.set_xlabel("Zipf skew (theta)", fontsize=10)
    ax.set_ylabel(ylabel, fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    fig.tight_layout(rect=(0, 0.14, 1, 1))
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def chart(tbl, kind, policy):
    fig, ax = plt.subplots(figsize=(6.4, 4.5))
    handles = []
    for cc, bucket, label, colour in SERIES:
        ys = [metric(tbl, z, cc, bucket, kind) for z in ZIPFS]
        if ys[0] is None:
            continue
        line, = ax.plot(ZIPFS, clean(ys), marker="o", ms=4.5, lw=1.8, color=colour, label=label)
        handles.append(line)
    titles = {"throughput": ("committed txn/s", "committed txn/s", True),
              "abort": ("abort share", "aborted share (%)", False),
              "locks": ("locks per attempt", "locks per attempt", True)}
    what, ylabel, logy = titles[kind]
    style(ax, "YCSB-E r=32 · %s · %s" % (policy, what), ylabel, logy)
    if kind == "abort":
        ax.set_ylim(0, 100)
    fig.legend(handles, [h.get_label() for h in handles], loc="lower center",
               bbox_to_anchor=(0.5, 0.005), ncol=3, fontsize=8, frameon=False)
    save(fig, "%s-vs-skew-%s.png" % (kind, policy))


def main():
    batches = (("no-wait", "smoke-not-formal-local-20261111-06*.csv"),
               ("wait-die", "smoke-not-formal-local-20261111-07*.csv"),
               ("wound-wait", "smoke-not-formal-local-20261111-07*.csv"))
    for policy, pattern in batches:
        tbl = table(load(pattern, policy))
        for kind in ("throughput", "abort", "locks"):
            chart(tbl, kind, policy)
    print("\n== numbers")
    for kind in ("throughput", "abort"):
        print(kind)
        for cc, bucket, label, _c in SERIES:
            vals = [metric(tbl, z, cc, bucket, kind) for z in ZIPFS]
            print("  %-11s %s" % (label, "  ".join("%8.1f" % v if v is not None else "      --" for v in vals)))


if __name__ == "__main__":
    main()
