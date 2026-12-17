"""Griffin §V，本地统一入口。每轮保存 CSV，仅汇总窗口内结果。"""
import csv
import statistics
import subprocess
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "build-modular/rrl_workload_runner"
THREADS = [1, 2, 4, 8, 16, 32, 48, 64, 72, 80]
PAUSES = [1, 5, 10, 15, 20, 25, 30]
WARMUP, SECONDS = 10, 10
SEEDS = [8, 9, 10]


def main():
    out = ROOT / "experiments/results" / datetime.now().strftime("griffin-paper-%Y%m%d-%H%M%S")
    out.mkdir(parents=True)
    cases = [(m, t, 0) for m in ("a", "e", "scan", "insert") for t in THREADS]
    cases.extend(("e", 72, ms) for ms in PAUSES)
    with (out / "summary.csv").open("w", newline="") as f:
        table = csv.writer(f)
        table.writerow(["mode", "threads", "pause_ms", "cc", "mean_tps", "sample_sd_tps",
                        "mean_window_abort_fraction", "sample_sd_window_abort_fraction"])
        for mode, n, pause in cases:
            for cc in ("griffin", "bw-rescan"):
                tps, rates = [], []
                for seed in SEEDS:
                    args = [RUNNER, "--index", "griffin", "--cc", cc, "--griffin-paper", mode,
                            "--threads", str(n), "--warmup", str(WARMUP), "--duration", str(SECONDS),
                            "--seed", str(seed), "--format", "csv"]
                    if pause:
                        args.extend(["--griffin-pause-ms", str(pause)])
                    path = out / f"{mode}-{n}t-{pause}ms-{cc}-{seed}.csv"
                    with path.open("w") as raw, path.with_suffix(".log").open("w") as log:
                        subprocess.run(args, cwd=ROOT, stdout=raw, stderr=log, check=True)
                    with path.open() as raw:
                        row, = csv.DictReader(raw)
                    if row["cc"] != cc or row["workload"] != f"griffin-paper-{mode}-{pause}ms":
                        raise ValueError(path)
                    c, r = int(row["committed"]), int(row["aborted"])
                    tps.append(c / SECONDS)
                    if c + r:
                        rates.append(r / (r + c))
                summary = [statistics.mean(rates), statistics.stdev(rates)] if len(rates) == len(SEEDS) else ["NA", "NA"]
                table.writerow([mode, n, pause, cc, statistics.mean(tps), statistics.stdev(tps), *summary])
                f.flush()


if __name__ == "__main__":
    main()
