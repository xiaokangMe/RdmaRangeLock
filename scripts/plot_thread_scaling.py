#!/usr/bin/env python3
"""Plot strict no-wait throughput across thread counts and skew."""
import argparse
import csv
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager


def setup_font() -> None:
    for name in ["Microsoft YaHei", "SimHei", "Noto Sans CJK SC",
                 "WenQuanYi Micro Hei", "DejaVu Sans"]:
        if any(name.lower() in item.name.lower() for item in font_manager.fontManager.ttflist):
            plt.rcParams["font.sans-serif"] = [name]
            break
    plt.rcParams["axes.unicode_minus"] = False


def load_summary(directory: Path) -> dict[float, float]:
    path = directory / "summary.csv"
    result: dict[float, float] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            result[float(row["theta"])] = float(row["tps"])
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", default="reports/thread-scaling-manifest.txt")
    parser.add_argument("--out", default="")
    args = parser.parse_args()

    rows = []
    for line in Path(args.manifest).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        threads, directory = line.split()
        rows.append((int(threads), Path(directory)))
    rows.sort()
    if not rows:
        raise SystemExit("empty manifest")

    data = {threads: load_summary(directory) for threads, directory in rows}
    threads = [threads for threads, _ in rows]
    thetas = sorted(next(iter(data.values())))
    for theta in thetas:
        for value in data.values():
            if theta not in value:
                raise SystemExit(f"missing theta={theta}")

    if args.out:
        out_dir = Path(args.out)
    else:
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        out_dir = rows[0][1].parent / f"thread-scaling-{stamp}"
    out_dir.mkdir(parents=True, exist_ok=True)
    setup_font()

    # Figure 1: per-skew thread scaling.
    fig, axes = plt.subplots(3, 3, figsize=(13.5, 10.5))
    colors = plt.cm.viridis([i / max(1, len(threads) - 1) for i in range(len(threads))])
    for ax, theta in zip(axes.flat, thetas):
        values = [data[threads[i]][theta] for i in range(len(threads))]
        ax.plot(threads, values, color="#2a6fdb", marker="o", linewidth=2, markersize=6)
        for x, y in zip(threads, values):
            if x in (1, 32, 64):
                ax.annotate(f"{y:,.0f}", (x, y), textcoords="offset points",
                            xytext=(0, 7), ha="center", fontsize=7, color="#444")
        ax.set_xscale("log", base=2)
        ax.set_xticks(threads)
        ax.set_xticklabels([str(t) for t in threads], fontsize=8)
        ax.set_title(f"θ = {theta:g}", fontsize=11)
        ax.grid(True, alpha=0.3, linestyle="--")
        ax.tick_params(axis="y", labelsize=8)
        ax.set_ylim(bottom=0)
        ax.margins(x=0.08)
    fig.suptitle("strict no-wait: throughput vs threads (2M keys, 95% scan + 5% insert)", fontsize=14)
    fig.supxlabel("Threads (log2)", fontsize=11)
    fig.supylabel("TPS", fontsize=11)
    fig.tight_layout(rect=(0, 0.02, 1, 0.96))
    fig.savefig(out_dir / "thread-scaling-facets.png", dpi=150)
    plt.close(fig)

    # Figure 2: throughput vs skew for each thread count.
    fig, ax = plt.subplots(figsize=(11, 6.5))
    for i, threads_count in enumerate(threads):
        values = [data[threads_count][theta] for theta in thetas]
        ax.plot(thetas, values, color=colors[i], marker="o", linewidth=2,
                markersize=6, label=f"{threads_count} threads")
    ax.set_xticks(thetas)
    ax.set_xlabel("Skew θ", fontsize=12)
    ax.set_ylabel("TPS", fontsize=12)
    ax.set_title("strict no-wait: TPS vs skew for each thread count (2M keys)", fontsize=14)
    ax.grid(True, alpha=0.3, linestyle="--")
    ax.legend(title="Threads", ncols=2, fontsize=9)
    fig.tight_layout()
    fig.savefig(out_dir / "thread-scaling-vs-theta.png", dpi=150)
    plt.close(fig)

    with (out_dir / "thread-scaling.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["theta", *[str(t) for t in threads]])
        for theta in thetas:
            writer.writerow([theta, *[f"{data[t][theta]:.1f}" for t in threads]])

    print(f"OUT_DIR={out_dir}")
    print("theta," + ",".join(str(t) for t in threads))
    for theta in thetas:
        print(f"{theta}," + ",".join(f"{data[t][theta]:.0f}" for t in threads))


if __name__ == "__main__":
    main()
