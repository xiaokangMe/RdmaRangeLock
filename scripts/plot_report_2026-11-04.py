#!/usr/bin/env python3
"""Report figures for the three-policy campaign (2026-11-04).

One axes per PNG: no panel grids, no twin axes. Two modes are covered:

  local       in-process lock table over the v2 B+ tree (no RDMA at all)
  cross-host  shared RDMA index plus a remote slot table on .66

Series are either protocols (with the policy fixed) or policies (with the
protocol fixed). A third group compares local against cross-host for the same
protocol, which is the only place the two matrices meet.
"""
import csv
import glob
import json
import os
import statistics as st
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "experiments", "results")
OUT = os.path.join(ROOT, "figures", "report-2026-11-04")
THREADS = [1, 2, 4, 8, 16, 32]
TICKS = ["1", "2", "4", "8", "16", "32"]
POLICIES = ["no-wait", "wait-die", "wound-wait"]
POLICY_LABEL = {"no-wait": "no-wait", "wait-die": "wait-die", "wound-wait": "wound-wait"}
POLICY_COLOUR = {"no-wait": "#d62728", "wait-die": "#1f77b4", "wound-wait": "#2ca02c"}

LOCAL_PROTO = [("none", 0, "no locking", "#8d99ae"),
               ("record-2pl", 0, "record 2PL", "#1f77b4"),
               ("gap-lock", 0, "gap lock", "#ff7f0e"),
               ("next-key", 0, "next-key", "#2ca02c"),
               ("hierarchical", 256, "hierarchical b256", "#d62728")]

BUCKET_SHADE = {16: "#f4a3a1", 64: "#e06663", 256: "#b3241f"}
CROSS_PROTO = [("rdma-next-key", 0, "next-key over RDMA", "#2ca02c"),
               ("rdma-hierarchical", 16, "hierarchical b16", BUCKET_SHADE[16]),
               ("rdma-hierarchical", 64, "hierarchical b64", BUCKET_SHADE[64]),
               ("rdma-hierarchical", 256, "hierarchical b256", BUCKET_SHADE[256])]

RANGE_COLOUR = {8: "#1f77b4", 32: "#ff7f0e", 128: "#d62728"}
TITLE_KIND = {"throughput": "committed txn/s", "abort": "abort share (%)",
              "p99": "p99 logical completion latency (ms)"}
YLABEL = {"throughput": "committed txn/s", "abort": "aborted share (%)", "p99": "ms"}


def load(kind):
    paths = sorted(glob.glob(os.path.join(RESULTS, "formal-shared-data-%s-*.csv" % kind)), reverse=True)
    if not paths:
        raise SystemExit("no %s result file" % kind)
    with open(paths[0], newline="") as handle:
        rows = list(csv.DictReader(handle))
    print("loaded", os.path.basename(paths[0]), len(rows), "rows")
    return rows


def table(rows):
    out = defaultdict(list)
    for r in rows:
        out[(r["workload"], r["range"], r["wait_policy"], r["cc"], r["bucket"], r["threads"])].append(r)
    return out


def med(tbl, key, name):
    vals = tbl.get(key)
    if not vals:
        return None
    v = [float(x[name]) for x in vals if x.get(name) not in (None, "")]
    return st.median(v) if v else None


def metric(tbl, wl, rng, policy, cc, bucket, threads, kind):
    # The unlocked baseline carries no policy flag, so its rows have an empty
    # wait_policy; querying it with "no-wait" silently returns nothing.
    key = (wl, str(rng), "" if cc == "none" else policy, cc, str(bucket), str(threads))
    if kind == "throughput":
        return med(tbl, key, "throughput_committed_txn_s")
    if kind == "abort":
        tx = med(tbl, key, "transactions")
        ab = med(tbl, key, "aborted")
        return 100.0 * ab / tx if tx else None
    if kind == "p99":
        v = med(tbl, key, "logical_completion_p99_ns")
        return v / 1e6 if v is not None else None
    if kind == "wait99":
        v = med(tbl, key, "lock_wait_p99_ns")
        return v / 1e6 if v is not None else None
    raise ValueError(kind)


def fmt_log(ax):
    lo, hi = ax.get_ylim()
    k0 = int(lo // 1 if lo >= 1 else -1)
    import math
    k0 = int(math.floor(math.log10(max(lo, 1e-3))))
    k1 = int(math.ceil(math.log10(max(hi, 1e-2))))
    ticks = [10.0 ** k for k in range(k0, k1 + 1)]

    def label(v):
        if v >= 1e6:
            return "%gM" % (v / 1e6)
        if v >= 1e3:
            return "%gk" % (v / 1e3)
        if v >= 1:
            return "%g" % v
        return "%g" % v

    ax.set_yticks(ticks)
    ax.set_yticklabels([label(v) for v in ticks], fontsize=9)
    ax.minorticks_off()


def style(ax, title, ylabel, logy):
    ax.set_xscale("log", base=2)
    ax.set_xticks(THREADS)
    ax.set_xticklabels(TICKS)
    ax.set_xlim(0.85, 40)
    if logy:
        ax.set_yscale("log")
    ax.set_xlabel("threads", fontsize=10)
    ax.set_ylabel(ylabel, fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def save(fig, folder, name):
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, name)
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", os.path.join(os.path.basename(folder), name))


def range_of(wl):
    return 8 if wl == "ycsb-e" else 0


def chart_protocols(tbl, wl, policy, kind, protos, folder, tag):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for cc, bucket, label, colour in protos:
        if kind != "throughput" and cc == "none":
            continue
        ys = [metric(tbl, wl, range_of(wl), policy, cc, bucket, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=colour, label=label)
        drawn += 1
    style(ax, "%s · %s · %s" % (tag, wl.upper().replace("YCSB-", "YCSB-"), TITLE_KIND[kind]),
          YLABEL[kind], kind in ("throughput", "p99"))
    if kind == "abort":
        ax.set_ylim(0, 100)
    if kind in ("throughput", "p99"):
        fmt_log(ax)
    if kind == "wait99":
        ax.set_ylim(bottom=0)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, folder, "%s_%s_%s.png" % (kind, wl, policy))


def chart_policies(tbl, wl, kind, cc, bucket, folder, tag, suffix=""):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for policy in POLICIES:
        ys = [metric(tbl, wl, range_of(wl), policy, cc, bucket, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker="o", ms=4, lw=1.8, color=POLICY_COLOUR[policy],
                label=POLICY_LABEL[policy])
        drawn += 1
    style(ax, "%s · %s · next-key · %s" % (tag, wl, TITLE_KIND[kind]), YLABEL[kind],
          kind in ("throughput", "p99"))
    if kind == "abort":
        ax.set_ylim(0, 100)
    if kind in ("throughput", "p99"):
        fmt_log(ax)
    if kind == "wait99":
        ax.set_ylim(bottom=0)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, folder, "policy_%s_%s%s.png" % (kind, wl, suffix))


def chart_ranges(tbl, policy, kind, cc, folder, tag):
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    drawn = 0
    for rng in (8, 32, 128):
        ys = [metric(tbl, "ycsb-e", rng, policy, cc, 0, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=RANGE_COLOUR[rng], label="range=%d" % rng)
        drawn += 1
    style(ax, "%s · ycsb-e · next-key · %s · %s" % (tag, policy, TITLE_KIND[kind]),
          YLABEL[kind], True)
    fmt_log(ax)
    if drawn:
        ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, folder, "range_%s_%s.png" % (kind, policy))


def chart_local_vs_rdma(local, cross, wl, policy, kind, folder):
    """Same protocol on both sides: the only legitimate local/remote contrast."""
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    combos = [(local, "next-key", 0, "next-key · local", "#2ca02c", "o", "-"),
              (cross, "rdma-next-key", 0, "next-key · RDMA", "#2ca02c", "s", "--"),
              (local, "hierarchical", 256, "hierarchical b256 · local", "#d62728", "o", "-"),
              (cross, "rdma-hierarchical", 256, "hierarchical b256 · RDMA", "#d62728", "s", "--")]
    for rows, cc, bucket, label, colour, marker, ls in combos:
        tbl = table(rows)
        ys = [metric(tbl, wl, range_of(wl), policy, cc, bucket, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker=marker, ms=4, lw=1.7, ls=ls, color=colour, label=label)
    style(ax, "local vs RDMA · %s · %s · %s" % (wl, policy, TITLE_KIND[kind]), YLABEL[kind],
          kind in ("throughput", "p99"))
    if kind == "abort":
        ax.set_ylim(0, 100)
    if kind in ("throughput", "p99"):
        fmt_log(ax)
    ax.legend(fontsize=7.5, frameon=False, loc="best")
    save(fig, folder, "local_vs_rdma_%s_%s_%s.png" % (kind, wl, policy))


def summary(rows, protos, tag):
    """Median at t=1/8/32 for every protocol and policy, as a JSON table."""
    tbl = table(rows)
    out = []
    for wl in ("ycsb-a", "ycsb-e"):
        for policy in POLICIES:
            for cc, bucket, label, _ in protos:
                for t in (1, 8, 32):
                    key = (wl, str(range_of(wl)), "" if cc == "none" else policy, cc, str(bucket), str(t))
                    tx = med(tbl, key, "transactions")
                    ab = med(tbl, key, "aborted")
                    cm = med(tbl, key, "committed")
                    p = med(tbl, key, "logical_completion_p99_ns")
                    out.append(dict(mode=tag, workload=wl, threads=t, policy=policy,
                                    protocol=label, bucket=bucket,
                                    throughput=med(tbl, key, "throughput_committed_txn_s"),
                                    committed=cm, aborted=ab,
                                    abort_share=(100.0 * ab / tx) if tx else None,
                                    p99_ms=(p / 1e6) if p is not None else None,
                                    lock_capacity_aborts=med(tbl, key, "lock_capacity_aborts"),
                                    lock_gate_aborts=med(tbl, key, "lock_gate_aborts")))
    return out


def main():
    local = load("local")
    cross = load("cross-host")
    ldir = os.path.join(OUT, "local")
    cdir = os.path.join(OUT, "cross-host")
    xdir = os.path.join(OUT, "compare")

    for wl in ("ycsb-a", "ycsb-e"):
        for policy in POLICIES:
            for kind in ("throughput", "abort", "p99"):
                chart_protocols(table(local), wl, policy, kind, LOCAL_PROTO, ldir, "local")
                chart_protocols(table(cross), wl, policy, kind, CROSS_PROTO, cdir, "RDMA")
        for kind in ("throughput", "abort", "p99"):
            chart_policies(table(local), wl, kind, "next-key", 0, ldir, "local")
            chart_policies(table(cross), wl, kind, "rdma-next-key", 0, cdir, "RDMA", "-rdma")
        for policy in POLICIES:
            chart_local_vs_rdma(local, cross, wl, policy, "throughput", xdir)

    for policy in POLICIES:
        for kind in ("throughput", "p99"):
            chart_ranges(table(local), policy, kind, "next-key", ldir, "local")
            chart_ranges(table(cross), policy, kind, "rdma-next-key", cdir, "RDMA")

    data = summary(local, LOCAL_PROTO, "local") + summary(cross, CROSS_PROTO, "cross-host")
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, "summary.json")
    with open(path, "w") as handle:
        json.dump(data, handle, indent=1)
    print("wrote summary.json with", len(data), "rows")


if __name__ == "__main__":
    main()
