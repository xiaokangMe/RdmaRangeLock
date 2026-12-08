#!/usr/bin/env python3
"""Lock wait vs lock call latency (2026-11-07).

`lock_wait_*` only covers calls that actually blocked; `lock_call_*` covers
every call. Plotting them together shows the split: 99% of calls never wait,
but the ones that do are seconds (bounded by wait_timeout_ms = 5000).

Four figures, one axes each:
  wait-vs-call-<range>.png      call p99 (solid) and wait p99 (dashed), wait-die
  wait-share-<range>.png        share of calls that blocked, %
  call-local-vs-remote-<range>.png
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
PROTOS = [("rdma-hierarchical", 256, "hierarchical", 256, "bucket b256", "#b3241f"),
          ("rdma-predicate", 0, "predicate", 0, "predicate", "#6A4C93")]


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


def ms(tbl, key, field):
    v = med(tbl, key, field)
    return None if v is None else v / 1e6


def clean(ys):
    return [float("nan") if v is None else v for v in ys]


def style(ax, title, ylabel, logy=True):
    ax.set_xscale("linear")
    ax.set_xticks(ZIPFS)
    ax.set_xticklabels(["%.1f" % z for z in ZIPFS])
    ax.set_xlim(-0.05, 0.95)
    if logy:
        ax.set_yscale("log")
        lo, hi = ax.get_ylim()
        k0 = int(math.floor(math.log10(max(lo, 1e-3))))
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
    fig.tight_layout()
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", name)


def main():
    rt = table(read("smoke-not-formal-cross-host-20261106-*.csv"))
    lt = table(read("smoke-not-formal-local-20261106-*.csv"))

    for rng in (8, 128):
        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        for _cc, _b, _lcc, _lb, label, colour in PROTOS:
            calls = [ms(rt, (float(z), "ycsb-e", str(rng), _cc, str(_b), "wait-die"), "lock_call_p99_ns") for z in ZIPFS]
            waits = [ms(rt, (float(z), "ycsb-e", str(rng), _cc, str(_b), "wait-die"), "lock_wait_p99_ns") for z in ZIPFS]
            ax.plot(ZIPFS, clean(calls), marker="o", ms=4.5, lw=1.9, color=colour,
                    label="%s · call p99" % label)
            ax.plot(ZIPFS, clean(waits), marker="s", ms=4.2, lw=1.9, ls="--", color=colour,
                    label="%s · wait p99" % label)
        ax.axhline(5000, color="#8B97A8", lw=1.0, ls=":")
        ax.text(0.02, 5600, "wait_timeout = 5 s", fontsize=8, color="#8B97A8")
        style(ax, "YCSB-E r%d · lock call vs lock wait (wait-die, RDMA)" % rng, "p99 (ms)")
        ax.legend(fontsize=7.4, frameon=False, ncol=2, loc="lower left")
        save(fig, "wait-vs-call-r%d.png" % rng)

        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        for _cc, _b, _lcc, _lb, label, colour in PROTOS:
            share = []
            for z in ZIPFS:
                key = (float(z), "ycsb-e", str(rng), _cc, str(_b), "wait-die")
                w = med(rt, key, "lock_wait_count")
                c = med(rt, key, "lock_call_count")
                share.append(100.0 * w / c if w is not None and c else None)
            ax.plot(ZIPFS, clean(share), marker="o", ms=4.5, lw=1.9, color=colour, label=label)
        style(ax, "YCSB-E r%d · share of lock calls that blocked (wait-die)" % rng,
              "% of calls", logy=False)
        ax.set_ylim(0, None)
        ax.legend(fontsize=8, frameon=False, loc="best")
        save(fig, "wait-share-r%d.png" % rng)

        fig, ax = plt.subplots(figsize=(6.0, 4.3))
        for _cc, _b, lcc, lb, label, colour in PROTOS:
            loc = [ms(lt, (float(z), "ycsb-e", str(rng), lcc, str(lb), "wait-die"), "lock_call_p99_ns") for z in ZIPFS]
            rem = [ms(rt, (float(z), "ycsb-e", str(rng), _cc, str(_b), "wait-die"), "lock_call_p99_ns") for z in ZIPFS]
            ax.plot(ZIPFS, clean(loc), marker="o", ms=4.5, lw=1.9, color=colour, label="%s · local" % label)
            ax.plot(ZIPFS, clean(rem), marker="s", ms=4.2, lw=1.9, ls="--", color=colour, label="%s · RDMA" % label)
        style(ax, "YCSB-E r%d · lock call p99, local vs RDMA" % rng, "p99 (ms)")
        ax.legend(fontsize=7.6, frameon=False, ncol=2, loc="best")
        save(fig, "call-local-vs-remote-r%d.png" % rng)

    print("\n== numbers (wait-die)")
    for rng in (8, 128):
        for z in ("0.0", "0.5", "0.9"):
            for _cc, _b, _l, _lb, label, _c in PROTOS:
                key = (float(z), "ycsb-e", str(rng), _cc, str(_b), "wait-die")
                w = med(rt, key, "lock_wait_count") or 0
                c = med(rt, key, "lock_call_count") or 1
                print("r%-3d θ=%s %-5s call=%.1fms wait=%.1fms logical=%.0fms share=%.3f%%" % (
                    rng, z, label, ms(rt, key, "lock_call_p99_ns") or 0,
                    ms(rt, key, "lock_wait_p99_ns") or 0,
                    ms(rt, key, "logical_completion_p99_ns") or 0, 100.0 * w / c))


if __name__ == "__main__":
    main()
