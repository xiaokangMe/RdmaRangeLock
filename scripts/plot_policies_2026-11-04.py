#!/usr/bin/env python3
"""One chart per figure for the three-policy matrices (2026-11-04).

Every PNG holds exactly one axes: no 2x2 panels, no shared figure. Series are
either protocols (fixed policy) or policies (fixed protocol).
"""
import csv, glob, os, statistics as st
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "experiments", "results")
OUT = os.path.join(ROOT, "figures", "policies-2026-11-04")
THREADS = [1, 2, 4, 8, 16, 32]
POLICIES = ["no-wait", "wait-die", "wound-wait"]
POLICY_COLOUR = {"no-wait": "#d62728", "wait-die": "#1f77b4", "wound-wait": "#2ca02c"}
PROTO = [("none", 0, "no locking", "#8d99ae"),
         ("record-2pl", 0, "record 2PL", "#1f77b4"),
         ("gap-lock", 0, "gap lock", "#ff7f0e"),
         ("next-key", 0, "next-key", "#2ca02c"),
         ("hierarchical", 256, "hierarchical b256", "#d62728")]
RANGE_COLOUR = {8: "#1f77b4", 32: "#ff7f0e", 128: "#d62728"}


def load(kind):
    paths = sorted(glob.glob(os.path.join(RESULTS, "formal-shared-data-%s-*.csv" % kind)), reverse=True)
    if not paths:
        raise SystemExit("no %s result file" % kind)
    with open(paths[0], newline="") as handle:
        rows = list(csv.DictReader(handle))
    print("loaded", os.path.basename(paths[0]), len(rows), "rows")
    return rows


def table(rows, keys):
    out = defaultdict(list)
    for r in rows:
        out[tuple(r[k] for k in keys)].append(r)
    return out


def med(tbl, key, name):
    vals = tbl.get(key)
    if not vals:
        return None
    v = [float(x[name]) for x in vals if x.get(name) not in (None, "")]
    return st.median(v) if v else None


def style(ax, title, ylabel, logy):
    ax.set_xscale("log", base=2)
    ax.set_xticks(THREADS)
    ax.set_xticklabels([str(t) for t in THREADS])
    if logy:
        ax.set_yscale("log")
    ax.set_xlim(0.85, 40)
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
    print("wrote", name)


def metric(tbl, wl, rng, policy, cc, bucket, threads, kind):
    key = (wl, str(rng), policy, cc, str(bucket), str(threads))
    if kind == "throughput":
        return med(tbl, key, "throughput_committed_txn_s")
    if kind == "abort":
        tx = med(tbl, key, "transactions"); ab = med(tbl, key, "aborted")
        return 100.0 * ab / tx if tx else None
    if kind == "p99":
        v = med(tbl, key, "logical_completion_p99_ns")
        return v / 1e6 if v is not None else None
    if kind == "wait99":
        v = med(tbl, key, "lock_wait_p99_ns")
        return v / 1e6 if v is not None else None
    raise ValueError(kind)


def chart_by_protocol(rows, wl, policy, kind):
    rng = 8 if wl == "ycsb-e" else 0
    tbl = table(rows, ["workload", "range", "wait_policy", "cc", "bucket", "threads"])
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    for cc, bucket, label, colour in PROTO:
        if kind != "throughput" and cc == "none":
            continue
        ys = [metric(tbl, wl, rng, policy, cc, bucket, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=colour, label=label)
    titles = {"throughput": "committed txn/s", "abort": "abort share (%)",
              "p99": "p99 completion latency (ms)", "wait99": "p99 lock wait (ms)"}
    ylabel = {"throughput": "committed txn/s", "abort": "aborted share (%)",
              "p99": "ms", "wait99": "ms"}[kind]
    logy = kind in ("throughput", "p99")
    style(ax, "%s · %s · %s" % (wl.upper().replace("YCSB-", "YCSB-"), policy, titles[kind]), ylabel, logy)
    if kind == "abort":
        ax.set_ylim(0, 100)
    if kind == "wait99":
        ax.set_ylim(bottom=0)
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "%s_%s_%s.png" % (kind, wl, policy))


def chart_policy_overlay(rows, wl, kind, cc="next-key", bucket=0):
    rng = 8 if wl == "ycsb-e" else 0
    tbl = table(rows, ["workload", "range", "wait_policy", "cc", "bucket", "threads"])
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    for policy in POLICIES:
        ys = [metric(tbl, wl, rng, policy, cc, bucket, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker="o", ms=4, lw=1.8, color=POLICY_COLOUR[policy], label=policy)
    titles = {"throughput": "committed txn/s", "abort": "abort share (%)",
              "p99": "p99 completion latency (ms)", "wait99": "p99 lock wait (ms)"}
    ylabel = {"throughput": "committed txn/s", "abort": "aborted share (%)", "p99": "ms", "wait99": "ms"}[kind]
    style(ax, "%s · next-key · %s" % (wl, titles[kind]), ylabel, kind in ("throughput", "p99"))
    if kind == "abort":
        ax.set_ylim(0, 100)
    if kind == "wait99":
        ax.set_ylim(bottom=0)
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "policy_%s_%s.png" % (kind, wl))


def chart_range_overlay(rows, policy, kind, cc="next-key", wl="ycsb-e"):
    tbl = table(rows, ["workload", "range", "wait_policy", "cc", "bucket", "threads"])
    fig, ax = plt.subplots(figsize=(6.0, 4.3))
    for rng in (8, 32, 128):
        ys = [metric(tbl, wl, rng, policy, cc, 0, t, kind) for t in THREADS]
        if ys[0] is None:
            continue
        ax.plot(THREADS, ys, marker="o", ms=4, lw=1.7, color=RANGE_COLOUR[rng], label="range=%d" % rng)
    titles = {"throughput": "committed txn/s", "p99": "p99 completion latency (ms)"}
    ylabel = {"throughput": "committed txn/s", "p99": "ms"}[kind]
    style(ax, "ycsb-e · next-key · %s · %s" % (policy, titles[kind]), ylabel, True)
    ax.legend(fontsize=8, frameon=False, loc="best")
    save(fig, "range_%s_%s.png" % (kind, policy))


def main():
    rows = load("local")
    for wl in ("ycsb-a", "ycsb-e"):
        for policy in POLICIES:
            for kind in ("throughput", "abort", "p99", "wait99"):
                chart_by_protocol(rows, wl, policy, kind)
        for kind in ("throughput", "abort", "p99", "wait99"):
            chart_policy_overlay(rows, wl, kind)
    for policy in POLICIES:
        for kind in ("throughput", "p99"):
            chart_range_overlay(rows, policy, kind)


if __name__ == "__main__":
    main()
