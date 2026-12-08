#!/usr/bin/env python3
"""no-wait vs wait-die on the same 6 algorithms x 9 skews (YCSB-E r=32).

Six per-algorithm figures (throughput, two policies) plus one ratio figure.
"""
import csv, glob, math, os, statistics as st
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "experiments", "results")
OUT = os.path.join(ROOT, "figures", "alg6-r32-2026-11-11")
ZIPFS = [0.0,0.1,0.3,0.5,0.7,0.9,1.1,1.3,1.5]
SERIES = [("record-2pl",0,"record-2PL","#1f77b4"),
          ("gap-lock",0,"gap-lock","#ff7f0e"),
          ("next-key",0,"next-key","#2ca02c"),
          ("prior-key",0,"prior-key","#9467bd"),
          ("hierarchical",64,"bucket b64","#d62728"),
          ("exact-range",0,"exact-range","#2A9D8F")]
POLICY_STYLE = {"no-wait": ("-", "o"), "wait-die": ("--", "s"), "wound-wait": (":", "^")}

def load(pat, policy):
    T = defaultdict(list)
    for f in sorted(glob.glob(os.path.join(RESULTS, pat))):
        part = list(csv.DictReader(open(f)))
        if len(part) < 6: continue
        for r in part:
            if r["wait_policy"] != policy: continue
            T[(round(float(r["zipf"]),1), r["cc"], r["bucket"])].append(r)
    return T

def med(tbl, key, field):
    v = tbl.get(key)
    if not v: return None
    xs = [float(x[field]) for x in v if x.get(field) not in (None,"")]
    return st.median(xs) if xs else None

def tp(tbl, z, cc, b):
    return med(tbl, (round(z,1), cc, str(b)), "throughput_committed_txn_s")

def style(ax, title, ylabel, logy=True):
    ax.set_xticks(ZIPFS); ax.set_xticklabels(["%g"%z for z in ZIPFS]); ax.set_xlim(-0.08,1.58)
    if logy:
        ax.set_yscale("log"); lo,hi = ax.get_ylim()
        k0 = int(math.floor(math.log10(max(lo,1e-1)))); k1 = int(math.ceil(math.log10(max(hi,1e-1))))
        t = [10.0**k for k in range(k0,k1+1)]
        ax.set_yticks(t); ax.set_yticklabels(["%g"%x for x in t], fontsize=9); ax.minorticks_off()
    ax.set_xlabel("Zipf skew (theta)", fontsize=10); ax.set_ylabel(ylabel, fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6); ax.set_axisbelow(True)
    for s in ("top","right"): ax.spines[s].set_visible(False)

def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    fig.tight_layout(); fig.savefig(os.path.join(OUT,name), dpi=170, facecolor="white")
    plt.close(fig); print("wrote", name)

def clean(ys): return [float("nan") if v is None else v for v in ys]

def main():
    nw = load("smoke-not-formal-local-20261111-06*.csv","no-wait")
    wd = load("smoke-not-formal-local-20261111-07*.csv","wait-die")
    ww = load("smoke-not-formal-local-20261111-07*.csv","wound-wait")
    for cc,b,label,colour in SERIES:
        fig, ax = plt.subplots(figsize=(6.0,4.3))
        for policy,tbl in (("no-wait",nw),("wait-die",wd),("wound-wait",ww)):
            ls,mk = POLICY_STYLE[policy]
            ys = [tp(tbl,z,cc,b) for z in ZIPFS]
            ax.plot(ZIPFS, clean(ys), marker=mk, ms=4.3, lw=1.8, ls=ls, color=colour, label=policy)
        style(ax, "%s · YCSB-E r=32 · three policies" % label, "committed txn/s")
        ax.legend(fontsize=8, frameon=False, loc="best")
        save(fig, "policy-%s.png" % label.replace(" ","-"))

    for other, tbl, tag in (("wait-die", wd, "ratio-wait-die"), ("wound-wait", ww, "ratio-wound-wait")):
        fig, ax = plt.subplots(figsize=(6.2,4.3))
        for cc,b,label,colour in SERIES:
            ys = []
            for z in ZIPFS:
                a, d = tp(nw,z,cc,b), tp(tbl,z,cc,b)
                ys.append(d/a if a and d else None)
            ax.plot(ZIPFS, clean(ys), marker="o", ms=4.3, lw=1.8, color=colour, label=label)
        ax.axhline(1.0, color="#8B97A8", lw=1.0, ls=":")
        style(ax, "%s / no-wait throughput ratio (YCSB-E r=32)" % other, "ratio", logy=False)
        ax.set_ylim(0, 2.1)
        ax.legend(fontsize=8, frameon=False, ncol=3, loc="upper left")
        save(fig, tag + ".png")

if __name__ == "__main__":
    main()
