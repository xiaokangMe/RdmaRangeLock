#!/usr/bin/env python3
"""Zipf-sweep figures (2026-11-05), one axes per PNG.

Five skews at 32 threads, bucket layout, 2M keys:
0.0 / 0.4 / 0.5 / 0.7 / 0.9. Each PNG holds a single axes.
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
OUT = os.path.join(ROOT, "figures", "zipf-sweep-2026-11-05")

ZIPFS = [0.0, 0.4, 0.5, 0.7, 0.9]

PROTO = [("none", 0, "no locking", "#8d99ae"),
         ("record-2pl", 0, "record 2PL", "#1f77b4"),
         ("gap-lock", 0, "gap lock", "#ff7f0e"),
         ("next-key", 0, "next-key", "#2ca02c"),
         ("hierarchical", 256, "bucket b256", "#d62728")]

BUCKET = [(16, "b16", "#f4a3a1"), (64, "b64", "#e06663"), (256, "b256", "#b3241f")]
POLICIES = ["no-wait", "wait-die", "wound-wait"]
POLICY_COLOUR = {"no-wait": "#d62728", "wait-die": "#1f77b4", "wound-wait": "#2ca02c"}

RANGE_TAG = {0: "point", 8: "r8", 32: "r32", 128: "r128"}


def load():
    """Read every sweep CSV produced today and key rows by (zipf, workload...)."""
    rows = []
    seen = set()
    # Several files can carry the same skew: single-cell probes, an aborted run,
    # and its resumed completion. Keep only the most complete file per skew.
    best = {}
    for path in sorted(glob.glob(os.path.join(RESULTS, "smoke-not-formal-local-20261106-*.csv"))):
        with open(path, newline="") as handle:
            part = list(csv.DictReader(handle))
        if not part:
            continue
        z = round(float(part[0]["zipf"]), 2)
        if z not in ZIPFS:
            continue
        if len(part) > len(best.get(z, [])):
            best[z] = (path, part)
    for z in sorted(best):
        path, part = best[z]
        print("skew %.1f <- %s (%d rows)" % (z, os.path.basename(path), len(part)))
        for r in part:
            key = (z, r["workload"], r["range"], r["cc"], r["bucket"], r["wait_policy"], r["threads"])
            if key in seen:
                continue
            seen.add(key)
            rows.append(r)
    print("loaded", len(rows), "unique rows")
    return rows


def table(rows):
    out = defaultdict(list)
    for r in rows:
        out[(round(float(r["zipf"]), 2), r["workload"], r["range"],
             r["cc"], r["bucket"], r["wait_policy"])].append(r)
    return out


def med(tbl, key, field):
    vals = tbl.get(key)
    if not vals:
        return None
    v = [float(x[field]) for x in vals if x.get(field) not in (None, "")]
    return st.median(v) if v else None


def metric(tbl, z, wl, rng, cc, bucket, policy, kind):
    # Unlocked baseline rows carry the literal policy name "none", not an empty string.
    key = (z, wl, str(rng), cc, str(bucket), "none" if cc == "none" else policy)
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


def style(ax, title, ylabel, logy):
    ax.set_xscale("linear")
    ax.set_xticks(ZIPFS)
    ax.set_xticklabels(["%.1f" % z for z in ZIPFS])
    ax.set_xlim(-0.05, 0.95)
    if logy:
        ax.set_yscale("log")
        lo, hi = ax.get_ylim()
        k0 = int(math.floor(math.log10(max(lo, 1e-2))))
        k1 = int(math.ceil(math.log10(max(hi, 1e-1))))
        ticks = [10.0 ** k for k in range(k0, k1 + 1)]

        def label(v):
            if v >= 1e6:
                return "%gM" % (v / 1e6)
            if v >= 1e3:
                return "%gk" % (v / 1e3)
            return "%g" % v

        ax.set_yticks(ticks)
        ax.set_yticklabels([label(v) for v in ticks], fontsize=9)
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
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def chart_protocols(tbl, wl, rng, kind):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    policy = "no-wait"
    drawn = 0
    for cc, bucket, label, colour in PROTO:
        if kind != "throughput" and cc == "none":
            continue
        ys = [metric(tbl, z, wl, rng, cc, bucket, policy, kind) for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, ys, marker="o", ms=4.5, lw=1.8, color=colour, label=label)
        drawn += 1
    unit = "committed txn/s" if kind == "throughput" else "aborted share (%)"
    style(ax, "%s %s · %s" % (wl.upper(), RANGE_TAG[rng], unit), unit, kind == "throughput")
    if kind == "abort":
        ax.set_ylim(0, 100)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "zipf-%s-%s-%s.png" % (kind, wl, RANGE_TAG[rng]))


def chart_buckets(tbl, wl, rng):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for bucket, label, colour in BUCKET:
        ys = [metric(tbl, z, wl, rng, "hierarchical", bucket, "no-wait", "throughput") for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, ys, marker="s", ms=4, lw=1.8, color=colour, label=label)
        drawn += 1
    style(ax, "%s %s · bucket width vs throughput" % (wl.upper(), RANGE_TAG[rng]),
          "committed txn/s", True)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "bucket-throughput-%s-%s.png" % (wl, RANGE_TAG[rng]))


def chart_policies(tbl, wl, rng, cc, bucket, tag):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for policy in POLICIES:
        ys = [metric(tbl, z, wl, rng, cc, bucket, policy, "throughput") for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, ys, marker="o", ms=4.5, lw=1.8, color=POLICY_COLOUR[policy], label=policy)
        drawn += 1
    style(ax, "%s %s · %s · policies" % (wl.upper(), RANGE_TAG[rng], tag),
          "committed txn/s", True)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "policy-throughput-%s-%s.png" % (wl, RANGE_TAG[rng]))


def main():
    rows = load()
    tbl = table(rows)
    for wl, ranges in (("ycsb-a", [0]), ("ycsb-e", [8, 32, 128])):
        for rng in ranges:
            for kind in ("throughput", "abort"):
                chart_protocols(tbl, wl, rng, kind)
            chart_buckets(tbl, wl, rng)
            chart_policies(tbl, wl, rng, "next-key", 0, "next-key")


if __name__ == "__main__":
    main()
