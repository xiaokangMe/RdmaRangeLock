#!/usr/bin/env python3
"""Cross-host (RDMA) figures for the 2026-11-06 sweep, one axes per PNG.

Five RDMA series survive at 2M keys and 32 threads:
hierarchical b16 / b64 / b256, predicate, exact-range.
Also renders local-vs-remote overlays for the four series that exist in both.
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
OUT = os.path.join(ROOT, "figures", "cross-host-2026-11-07")

ZIPFS = [0.0, 0.4, 0.5, 0.7, 0.9]
RANGE_TAG = {0: "point", 8: "r8", 32: "r32", 128: "r128"}

SERIES = [("rdma-hierarchical", 16, "bucket b16", "#f4a3a1"),
          ("rdma-hierarchical", 64, "bucket b64", "#e06663"),
          ("rdma-hierarchical", 256, "bucket b256", "#b3241f"),
          ("rdma-predicate", 0, "predicate", "#6A4C93"),
          ("rdma-exact-range", 0, "exact-range", "#2A9D8F")]

LOCAL_OF = {"rdma-hierarchical": ("hierarchical", "bucket"), "rdma-predicate": ("predicate", "predicate")}
POLICIES = ["no-wait", "wait-die", "wound-wait"]
POLICY_COLOUR = {"no-wait": "#d62728", "wait-die": "#1f77b4", "wound-wait": "#2ca02c"}


def read(pattern):
    rows = []
    for path in sorted(glob.glob(os.path.join(RESULTS, pattern))):
        with open(path, newline="") as handle:
            rows += list(csv.DictReader(handle))
    return rows


def table(rows):
    out = defaultdict(list)
    for r in rows:
        out[(round(float(r["zipf"]), 1), r["workload"], r["range"],
             r["cc"], r["bucket"], r["wait_policy"])].append(r)
    return out


def med(tbl, key, field):
    vals = tbl.get(key)
    if not vals:
        return None
    v = [float(x[field]) for x in vals if x.get(field) not in (None, "")]
    return st.median(v) if v else None


def metric(tbl, z, wl, rng, cc, bucket, policy, kind):
    key = (round(z, 1), wl, str(rng), cc, str(bucket), policy)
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
    if kind == "rdma":
        tx = med(tbl, key, "transactions")
        ops = med(tbl, key, "rdma_operations")
        return ops / tx if tx else None
    raise ValueError(kind)


def clean(ys):
    return [float("nan") if v is None else v for v in ys]


def style(ax, title, ylabel, logy, legend_n=0):
    ax.set_xscale("linear")
    ax.set_xticks(ZIPFS)
    ax.set_xticklabels(["%.1f" % z for z in ZIPFS])
    ax.set_xlim(-0.05, 0.95)
    if logy:
        ax.set_yscale("log")
        lo, hi = ax.get_ylim()
        k0 = int(math.floor(math.log10(max(lo, 1e-2))))
        k1 = int(math.ceil(math.log10(max(hi, 1e-1))))
        ax.set_yticks([10.0 ** k for k in range(k0, k1 + 1)])
        ax.set_yticklabels(["%g" % (10.0 ** k) for k in range(k0, k1 + 1)], fontsize=9)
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


def chart(tbl, wl, rng, kind):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for cc, bucket, label, colour in SERIES:
        ys = [metric(tbl, z, wl, rng, cc, bucket, "no-wait", kind) for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, clean(ys), marker="o", ms=4.5, lw=1.8, color=colour, label=label)
        drawn += 1
    unit = {"throughput": "committed txn/s (RDMA)", "abort": "aborted share (%)",
            "locks": "locks per attempt", "rdma": "RDMA ops per attempt"}[kind]
    style(ax, "%s %s · %s" % (wl.upper(), RANGE_TAG[rng], unit), unit, kind in ("throughput", "locks", "rdma"))
    if kind == "abort":
        ax.set_ylim(0, 100)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "%s-%s-%s.png" % (kind, wl, RANGE_TAG[rng]))


def chart_compare(lt, rt, wl, rng):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for cc, bucket, label, colour in SERIES:
        if cc not in LOCAL_OF:
            continue
        local_cc, local_bucket = LOCAL_OF[cc]
        lb = bucket if local_bucket == "bucket" else 0
        ys_local = [metric(lt, z, wl, rng, local_cc, lb, "no-wait", "throughput") for z in ZIPFS]
        ys_remote = [metric(rt, z, wl, rng, cc, bucket, "no-wait", "throughput") for z in ZIPFS]
        if ys_local[0] is not None:
            ax.plot(ZIPFS, clean(ys_local), marker="o", ms=4.5, lw=1.8, color=colour,
                    label="%s · local" % label)
            drawn += 1
        if ys_remote[0] is not None:
            ax.plot(ZIPFS, clean(ys_remote), marker="s", ms=4.2, lw=1.8, ls="--", color=colour,
                    label="%s · RDMA" % label)
            drawn += 1
    style(ax, "%s %s · local vs RDMA" % (wl.upper(), RANGE_TAG[rng]), "committed txn/s", True)
    if drawn:
        ax.legend(fontsize=7.4, frameon=False, loc="lower left", ncol=2)
    save(fig, "compare-%s-%s.png" % (wl, RANGE_TAG[rng]))


def chart_policy(tbl, wl, rng, cc, bucket, tag):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for policy in POLICIES:
        ys = [metric(tbl, z, wl, rng, cc, bucket, policy, "throughput") for z in ZIPFS]
        if ys[0] is None:
            continue
        ax.plot(ZIPFS, clean(ys), marker="o", ms=4.5, lw=1.8, color=POLICY_COLOUR[policy], label=policy)
        drawn += 1
    style(ax, "%s %s · %s · policies (RDMA)" % (wl.upper(), RANGE_TAG[rng], tag), "committed txn/s", True)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "policy-%s-%s-%s.png" % (tag, wl, RANGE_TAG[rng]))


def main():
    remote = read("smoke-not-formal-cross-host-20261106-*.csv")
    local = read("smoke-not-formal-local-20261106-*.csv")
    rt, lt = table(remote), table(local)
    print("remote rows", len(remote), "| local rows", len(local))
    for wl, ranges in (("ycsb-a", [0]), ("ycsb-e", [8, 32, 128])):
        for rng in ranges:
            for kind in ("throughput", "abort", "locks", "rdma"):
                chart(rt, wl, rng, kind)
            chart_compare(lt, rt, wl, rng)
    chart_policy(rt, "ycsb-e", 8, "rdma-hierarchical", 256, "b256")
    chart_policy(rt, "ycsb-e", 8, "rdma-predicate", 0, "predicate")


if __name__ == "__main__":
    main()
