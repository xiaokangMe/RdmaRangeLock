#!/usr/bin/env python3
"""Single-workload figures for the group-meeting deck (2026-11-03).

One figure per (workload, metric): throughput and no-wait abort share.
YCSB-A uses range=0 (no scan); YCSB-E is fixed at range=8, the headline case.
"""

import csv
import math
import glob
import os
import statistics as st
from collections import defaultdict


def _fmt(v):
    if v >= 1e6:
        return "%gM" % (v / 1e6)
    if v >= 1e3:
        return "%gk" % (v / 1e3)
    if v >= 1:
        return "%g" % v
    return "%g" % v


import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "experiments", "results")
OUT = os.path.join(ROOT, "figures", "talk-2026-11-03")
THREADS = [1, 2, 4, 8, 16, 32]

LOCAL_CCS = ["none", "record-2pl", "gap-lock", "next-key", "hierarchical"]
COLOUR = {
    "none": "#8d99ae",
    "record-2pl": "#1f77b4",
    "gap-lock": "#ff7f0e",
    "next-key": "#2ca02c",
    "hierarchical": "#d62728",
    "rdma-next-key": "#2ca02c",
    "rdma-hierarchical": "#d62728",
}
BUCKET_SHADE = {16: "#f4a3a1", 64: "#e06663", 256: "#b3241f"}


def load(pattern):
    path = sorted(glob.glob(os.path.join(RESULTS, pattern)), reverse=True)[0]
    with open(path, newline="") as handle:
        rows = list(csv.DictReader(handle))
    print("loaded", os.path.basename(path), len(rows), "rows")
    return rows


def table(rows, keys):
    out = defaultdict(list)
    for row in rows:
        out[tuple(row[k] for k in keys)].append(row)
    return out


def med(tbl, key, field):
    values = tbl.get(key)
    if not values:
        return None
    return st.median(float(v[field]) for v in values)


def style(ax, title, ylabel, logy):
    ax.set_xscale("log", base=2)
    ax.set_xticks(THREADS)
    ax.set_xticklabels([str(t) for t in THREADS])
    if logy:
        ax.set_yscale("log")
        lo, hi = ax.get_ylim()
        k0 = int(math.floor(math.log10(lo)))
        k1 = int(math.ceil(math.log10(hi)))
        ticks = [10.0 ** k for k in range(k0, k1 + 1)]
        labels = [_fmt(v) for v in ticks]
        ax.set_yticks(ticks)
        ax.set_yticklabels(labels, fontsize=9)
        ax.minorticks_off()
    ax.set_xlabel("threads", fontsize=10)
    ax.set_ylabel(ylabel, fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="both", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", path)


def local_figs(rows):
    tbl = table(rows, ["workload", "cc", "bucket", "range", "threads"])

    def series(workload, rng, cc, field):
        bucket = 256 if cc == "hierarchical" else 0
        return [med(tbl, (workload, cc, str(bucket), rng, str(t)), field) for t in THREADS]

    for workload, rng, title in (("ycsb-a", "0", "YCSB-A, local"), ("ycsb-e", "8", "YCSB-E (range=8), local")):
        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        for cc in LOCAL_CCS:
            ys = series(workload, rng, cc, "throughput_committed_txn_s")
            if ys[0] is None:
                continue
            ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=COLOUR[cc],
                    label={"none": "no locking", "record-2pl": "record 2PL",
                           "gap-lock": "gap lock", "next-key": "next-key",
                           "hierarchical": "hierarchical (b256)"}[cc])
        style(ax, title + " · committed txn/s", "committed txn/s", True)
        ax.legend(fontsize=8, loc="lower left", frameon=False)
        save(fig, "%s-throughput.png" % workload)

        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        for cc in LOCAL_CCS[1:]:
            ys = []
            for t in THREADS:
                bucket = 256 if cc == "hierarchical" else 0
                key = (workload, cc, str(bucket), rng, str(t))
                txns = med(tbl, key, "transactions")
                aborted = med(tbl, key, "aborted")
                ys.append(100.0 * aborted / txns if txns else None)
            if ys[0] is None:
                continue
            ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=COLOUR[cc],
                    label={"record-2pl": "record 2PL", "gap-lock": "gap lock",
                           "next-key": "next-key", "hierarchical": "hierarchical (b256)"}[cc])
        style(ax, title + " · abort share", "aborted share (%)", False)
        ax.set_ylim(0, 100)
        ax.legend(fontsize=8, loc="upper left", frameon=False)
        save(fig, "%s-abort.png" % workload)


def rdma_figs(rows):
    tbl = table(rows, ["workload", "cc", "bucket", "range", "threads"])

    for workload, rng, title in (("ycsb-a", "0", "YCSB-A, RDMA cross-host"),
                                 ("ycsb-e", "8", "YCSB-E (range=8), RDMA cross-host")):
        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        ys = [med(tbl, (workload, "rdma-next-key", "0", rng, str(t)),
                  "throughput_committed_txn_s") for t in THREADS]
        if ys[0] is not None:
            ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=COLOUR["rdma-next-key"],
                    label="next-key over RDMA")
        for bucket in (16, 64, 256):
            ys = [med(tbl, (workload, "rdma-hierarchical", str(bucket), rng, str(t)),
                      "throughput_committed_txn_s") for t in THREADS]
            if ys[0] is None:
                continue
            ax.plot(THREADS, ys, marker="s", ms=3.6, lw=1.5, ls="--",
                    color=BUCKET_SHADE[bucket], label="hierarchical b%d" % bucket)
        style(ax, title + " · committed txn/s", "committed txn/s", True)
        ax.legend(fontsize=8, loc="lower left", frameon=False)
        save(fig, "%s-throughput-rdma.png" % workload)

        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        for cc, bucket, label in (("rdma-next-key", 0, "next-key over RDMA"),
                                  ("rdma-hierarchical", 16, "hierarchical b16"),
                                  ("rdma-hierarchical", 64, "hierarchical b64"),
                                  ("rdma-hierarchical", 256, "hierarchical b256")):
            ys = []
            for t in THREADS:
                key = (workload, cc, str(bucket), rng, str(t))
                txns = med(tbl, key, "transactions")
                aborted = med(tbl, key, "aborted")
                ys.append(100.0 * aborted / txns if txns else None)
            if ys[0] is None:
                continue
            colour = COLOUR["rdma-next-key"] if bucket == 0 else BUCKET_SHADE[bucket]
            ax.plot(THREADS, ys, marker="o" if bucket == 0 else "s", ms=4 if bucket == 0 else 3.6,
                    lw=1.7, ls="-" if bucket == 0 else "--", color=colour, label=label)
        style(ax, title + " · abort share", "aborted share (%)", False)
        ax.set_ylim(0, 100)
        ax.legend(fontsize=8, loc="lower right", frameon=False)
        save(fig, "%s-abort-rdma.png" % workload)


def main():
    local_figs(load("formal-local-20261102-225727.csv"))
    rdma_figs(load("formal-cross-host-20261103-010404.csv"))


if __name__ == "__main__":
    main()
