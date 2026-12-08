#!/usr/bin/env python3
"""Six-protocol view of the 2^21 matrix.

Reads the matrix CSV produced by the six-protocol run and emits:
  * six-thread-<T>.png   : TPS vs trace Zipf theta for every protocol at T threads
  * six-overview.png     : threads (log2) vs TPS averaged over theta, one line per protocol
  * six-peak-tps.png     : peak TPS per protocol as a labelled bar chart

Protocols that are absent from the CSV are skipped and named at the bottom of the
figure instead of raising.  Same style conventions as
scripts/plot_krl_prior_2m21_compare.py (figsize 6.8x4.4, dpi 170, Agg backend).

Usage:
    python3 scripts/plot_six_protocols_2m21.py [csv] [out_dir]
"""
import collections
import csv
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, NullFormatter

DEFAULT_CSV = os.path.join("experiments", "results",
                           "main-workloade-six-protocols-2m21-opt.csv")

PROTOCOLS = [
    ("lomet-krl", "Lomet KRL", "#2ca02c", "^"),
    ("graefe-modes", "Graefe prior-key", "#d62728", "D"),
    ("precision-lock", "Precision lock", "#1f77b4", "o"),
    ("aries-kvl", "Aries KVL", "#9467bd", "s"),
    ("deneva-single-range-lock", "Deneva single-range", "#ff7f0e", "v"),
    ("deneva-double-range-lock", "Deneva double-range", "#8c564b", "P"),
]

THETA_COLUMNS = ("trace_zipf_theta", "matrix_zipf")


def theta_of(row):
    """Theta value of a row; supports both the trace_ and matrix_ column names."""
    for column in THETA_COLUMNS:
        raw = (row.get(column) or "").strip()
        if raw:
            try:
                return round(float(raw), 2)
            except ValueError:
                continue
    return None


def load(path):
    """points[(cc, threads)][theta] = committed txn/s, complete rows only."""
    points = collections.defaultdict(dict)
    skipped = collections.Counter()
    with open(path, newline="") as handle:
        for row in csv.DictReader(handle):
            if (row.get("matrix_status") or "").strip() != "complete":
                skipped["matrix_status"] += 1
                continue
            cc = (row.get("cc") or "").strip()
            if not cc:
                skipped["cc"] += 1
                continue
            try:
                threads = int(float((row.get("threads") or "").strip()))
            except ValueError:
                skipped["threads"] += 1
                continue
            theta = theta_of(row)
            if theta is None:
                skipped["theta"] += 1
                continue
            raw = (row.get("throughput_committed_txn_s") or "").strip()
            if not raw:
                skipped["throughput"] += 1
                continue
            try:
                value = float(raw)
            except ValueError:
                skipped["throughput"] += 1
                continue
            points[(cc, threads)][theta] = value
    return points, skipped


def fmt_tps(value, _):
    if value >= 1e6:
        return "%gM" % (value / 1e6)
    if value >= 1e3:
        return "%gk" % (value / 1e3)
    return "%g" % value


def style(ax, title, xlabel="Zipf skew (theta)"):
    ax.set_yscale("linear")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt_tps))
    ax.set_xlabel(xlabel, fontsize=10)
    ax.set_ylabel("committed txn/s", fontsize=10)
    ax.set_title(title, fontsize=11, pad=8)
    ax.grid(True, which="major", ls=":", lw=0.5, alpha=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def theta_axis(ax, thetas):
    ax.set_xscale("linear")
    ax.set_xticks(thetas)
    ax.set_xticklabels(["0" if theta == 0 else ("%.1f" % theta) for theta in thetas])
    low = min(0.0, min(thetas)) - 0.08
    high = max(thetas) + (0.15 if max(thetas) < 1.5 else 0.06)
    ax.set_xlim(low, high)


def legend(ax):
    ax.legend(fontsize=7, frameon=False, loc="best", ncol=2,
              handlelength=2.2, columnspacing=1.2)


def save(fig, out_dir, name, note=None):
    os.makedirs(out_dir, exist_ok=True)
    if note:
        fig.tight_layout(rect=(0.0, 0.045, 1.0, 1.0))
        fig.text(0.012, 0.012, note, fontsize=7, color="#666666",
                 ha="left", va="bottom")
    else:
        fig.tight_layout()
    path = os.path.join(out_dir, name)
    fig.savefig(path, dpi=170, facecolor="white")
    plt.close(fig)
    print("wrote", path)
    return path


def note_of(missing):
    return ("missing data: " + ", ".join(missing)) if missing else None


def by_thread(points, thetas, threads, out_dir):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    missing = []
    for cc, label, colour, marker in PROTOCOLS:
        series = points.get((cc, threads))
        if not series:
            missing.append(label)
            continue
        xs = sorted(series)
        ax.plot(xs, [series[x] for x in xs], marker=marker, ms=4.2, lw=1.6,
                color=colour, label=label)
    style(ax, "YCSB-E stream · 2M keys · %d thread%s" %
          (threads, "" if threads == 1 else "s"))
    theta_axis(ax, thetas)
    if len(missing) < len(PROTOCOLS):
        legend(ax)
    return save(fig, out_dir, "six-thread-%d.png" % threads,
                note_of(missing))


def mean_series(points, cc, threads):
    series = points.get((cc, threads))
    if not series:
        return None
    values = list(series.values())
    return sum(values) / len(values)


def overview(points, threads_all, out_dir):
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    missing = []
    for cc, label, colour, marker in PROTOCOLS:
        xs, ys = [], []
        for threads in threads_all:
            value = mean_series(points, cc, threads)
            if value is None:
                continue
            xs.append(threads)
            ys.append(value)
        if not xs:
            missing.append(label)
            continue
        ax.plot(xs, ys, marker=marker, ms=4.5, lw=1.7, color=colour,
                label=label)
    ax.set_xscale("log", base=2)
    style(ax, "YCSB-E stream · 2M keys · mean over theta", xlabel="threads")
    ax.set_xticks(threads_all)
    ax.set_xticklabels([str(threads) for threads in threads_all])
    ax.xaxis.set_minor_formatter(NullFormatter())
    if len(threads_all) > 1:
        ax.set_xlim(threads_all[0] / 1.25, threads_all[-1] * 1.25)
    else:
        ax.set_xlim(threads_all[0] / 1.6, threads_all[0] * 1.6)
    if len(missing) < len(PROTOCOLS):
        legend(ax)
    return save(fig, out_dir, "six-overview.png", note_of(missing))


def peak(points, out_dir):
    labels, values, colours, missing = [], [], [], []
    for cc, label, colour, _ in PROTOCOLS:
        best = None
        for (pcc, _threads), series in points.items():
            if pcc != cc or not series:
                continue
            candidate = max(series.values())
            if best is None or candidate > best:
                best = candidate
        if best is None:
            missing.append(label)
            continue
        labels.append(label)
        values.append(best)
        colours.append(colour)
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    if values:
        positions = list(range(len(values)))
        bars = ax.bar(positions, values, color=colours, width=0.62)
        ax.set_xticks(positions)
        ax.set_xticklabels(labels, rotation=18, ha="right", fontsize=8)
        for bar, value in zip(bars, values):
            ax.annotate(fmt_tps(value, None),
                        (bar.get_x() + bar.get_width() / 2.0, value),
                        xytext=(0, 3), textcoords="offset points",
                        ha="center", va="bottom", fontsize=7)
        ax.set_ylim(0, max(values) * 1.18)
        ax.set_xlim(-0.6, len(values) - 0.4)
    style(ax, "Peak committed txn/s per protocol · 2M keys", xlabel="protocol")
    return save(fig, out_dir, "six-peak-tps.png", note_of(missing))


def main(argv):
    path = argv[1] if len(argv) > 1 else DEFAULT_CSV
    if not os.path.exists(path):
        print("input csv not found: %s" % path, file=sys.stderr)
        return 2
    stem = os.path.splitext(os.path.basename(path))[0]
    out_dir = (argv[2] if len(argv) > 2
               else os.path.join("experiments", "figures", stem))

    points, skipped = load(path)
    if not points:
        print("no complete rows in %s; nothing to plot" % path)
        print("skipped rows:", dict(skipped))
        return 0

    threads_all = sorted({threads for (_cc, threads) in points})
    thetas = sorted({theta for series in points.values() for theta in series})
    present = [cc for cc, _label, _c, _m in PROTOCOLS
               if any(pcc == cc for (pcc, _t) in points)]
    extra = sorted({cc for (cc, _t) in points}
                   - {cc for cc, _l, _c, _m in PROTOCOLS})

    print("input:", path)
    print("output dir:", out_dir)
    print("threads:", threads_all)
    print("thetas:", thetas)
    print("protocols present:", present)
    if extra:
        print("warning: protocols outside the six-protocol list (ignored):", extra)
    print("skipped rows:", dict(skipped))

    for threads in threads_all:
        by_thread(points, thetas, threads, out_dir)
    overview(points, threads_all, out_dir)
    peak(points, out_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
