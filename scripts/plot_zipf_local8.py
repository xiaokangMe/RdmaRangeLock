#!/usr/bin/env python3
"""Zipf-sweep figures with the predicate implementation added (2026-11-07).

Same geometry as the 2026-11-06 sweep (32 threads, bucket layout, 2M keys,
five skews), plus one protocol: `predicate` (one lock per range operation
instead of one per row). One axes per PNG.

Rows are merged across every sweep CSV of both days. Files are consumed in
ascending row count so that a longer (resumed or complete) file overwrites a
short probe file for the same cell.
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
OUT = os.path.join(ROOT, "figures", "zipf-local8-2026-11-07")

ZIPFS = [0.0, 0.4, 0.5, 0.7, 0.9]

PROTO = [("none", 0, "no locking", "#8d99ae"),
         ("record-2pl", 0, "record 2PL", "#1f77b4"),
         ("gap-lock", 0, "gap lock", "#ff7f0e"),
         ("next-key", 0, "next-key", "#2ca02c"),
         ("hierarchical", 16, "bucket b16", "#f4a3a1"),
         ("hierarchical", 64, "bucket b64", "#e06663"),
         ("hierarchical", 256, "bucket b256", "#b3241f"),
         ("predicate", 0, "predicate", "#6A4C93")]

BUCKET = [(16, "b16", "#f4a3a1"), (64, "b64", "#e06663"), (256, "b256", "#b3241f")]
POLICIES = ["no-wait", "wait-die", "wound-wait"]
POLICY_COLOUR = {"no-wait": "#d62728", "wait-die": "#1f77b4", "wound-wait": "#2ca02c"}

RANGE_TAG = {0: "point", 8: "r8", 32: "r32", 128: "r128"}


def load():
    """Merge every sweep CSV; a longer file wins for the same cell."""
    files = []
    for pattern in ("smoke-not-formal-local-20261106-*.csv",
                    "smoke-not-formal-local-20261107-*.csv"):
        for path in glob.glob(os.path.join(RESULTS, pattern)):
            with open(path, newline="") as handle:
                part = list(csv.DictReader(handle))
            if not part:
                continue
            if round(float(part[0]["zipf"]), 2) not in ZIPFS:
                continue
            files.append((len(part), path, part))

    merged = {}
    for _, path, part in sorted(files, key=lambda item: item[0]):
        for r in part:
            key = (round(float(r["zipf"]), 2), r["workload"], r["range"], r["cc"],
                   r["bucket"], r["wait_policy"], r["threads"])
            merged[key] = r
        print("merge %-52s %3d rows" % (os.path.basename(path), len(part)))

    rows = list(merged.values())
    protos = sorted({r["cc"] for r in rows})
    print("unique rows", len(rows), "| protocols", protos)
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


def save(fig, name, bottom=0.0):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    if bottom:
        fig.tight_layout(rect=(0, bottom, 1, 1))
    else:
        fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def clean(ys):
    """Missing cells become NaN so a partial sweep still draws the known points."""
    return [float("nan") if v is None else v for v in ys]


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
        ax.plot(ZIPFS, clean(ys), marker="o", ms=4.5, lw=1.8, color=colour, label=label)
        drawn += 1
    unit = "committed txn/s" if kind == "throughput" else "aborted share (%)"
    style(ax, "%s %s · %s" % (wl.upper(), RANGE_TAG[rng], unit), unit, kind == "throughput")
    if kind == "abort":
        ax.set_ylim(0, 100)
    if drawn >= 6:
        handles, labels = ax.get_legend_handles_labels()
        fig.legend(handles, labels, loc="lower center", bbox_to_anchor=(0.5, 0.005),
                   ncol=4, fontsize=7.4, frameon=False, handlelength=1.8,
                   columnspacing=1.4, labelspacing=0.4)
        save(fig, "zipf-%s-%s-%s.png" % (kind, wl, RANGE_TAG[rng]), bottom=0.15)
    else:
        if drawn:
            ax.legend(fontsize=8, frameon=False, loc="best")
        save(fig, "zipf-%s-%s-%s.png" % (kind, wl, RANGE_TAG[rng]))


def chart_locks(tbl, wl, rng):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for cc, bucket, label, colour in PROTO:
        if cc == "none":
            continue
        ys = [metric(tbl, z, wl, rng, cc, bucket, "no-wait", "locks") for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, clean(ys), marker="o", ms=4.5, lw=1.8, color=colour, label=label)
        drawn += 1
    style(ax, "%s %s · locks per attempt" % (wl.upper(), RANGE_TAG[rng]),
          "locks per transaction", True)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "locks-%s-%s.png" % (wl, RANGE_TAG[rng]))


def chart_buckets(tbl, wl, rng):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for bucket, label, colour in BUCKET:
        ys = [metric(tbl, z, wl, rng, "hierarchical", bucket, "no-wait", "throughput") for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, clean(ys), marker="s", ms=4, lw=1.8, color=colour, label=label)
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
        ax.plot(ZIPFS, clean(ys), marker="o", ms=4.5, lw=1.8, color=POLICY_COLOUR[policy], label=policy)
        drawn += 1
    style(ax, "%s %s · %s · policies" % (wl.upper(), RANGE_TAG[rng], tag),
          "committed txn/s", True)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "policy-throughput-%s-%s-%s.png" % (tag.replace(" ", "-"), wl, RANGE_TAG[rng]))


def main():
    rows = load()
    tbl = table(rows)
    for wl, ranges in (("ycsb-a", [0]), ("ycsb-e", [8, 32, 128])):
        for rng in ranges:
            for kind in ("throughput", "abort"):
                chart_protocols(tbl, wl, rng, kind)
            chart_locks(tbl, wl, rng)
            chart_buckets(tbl, wl, rng)
            chart_policies(tbl, wl, rng, "next-key", 0, "next-key")
            chart_policies(tbl, wl, rng, "predicate", 0, "predicate")


if __name__ == "__main__":
    main()
