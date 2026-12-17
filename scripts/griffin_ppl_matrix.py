"""CANDARW 2024 图 5、6。三协议共用一个可执行文件和同一组参数。"""
import csv
import subprocess
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "build-modular/rrl_workload_runner"
THREADS = [1, 4, 8, 16, 32, 48, 64]
SECONDS = 10
SEED = 8


def rate(c, r):
    return r / (r + c) if r + c else "NA"


def main():
    out = ROOT / "experiments/results" / datetime.now().strftime("griffin-ppl-%Y%m%d-%H%M%S")
    out.mkdir(parents=True)
    with (out / "summary.csv").open("w", newline="") as f:
        table = csv.writer(f)
        table.writerow(["mode", "threads", "cc", "commit_s", "insert_abort_fraction", "scan_abort_fraction"])
        for mode in ("ppl-a", "ppl-heavy"):
            for n in THREADS:
                for cc in ("griffin", "griffin-ppl", "bw-rescan"):
                    args = [RUNNER, "--index", "griffin", "--cc", cc, "--griffin-paper", mode,
                            "--threads", str(n), "--warmup", "0", "--duration", str(SECONDS),
                            "--seed", str(SEED), "--format", "csv"]
                    path = out / f"{mode}-{n}t-{cc}.csv"
                    with path.open("w") as raw, path.with_suffix(".log").open("w") as log:
                        subprocess.run(args, cwd=ROOT, stdout=raw, stderr=log, check=True)
                    with path.open() as raw:
                        row, = csv.DictReader(raw)
                    if row["cc"] != cc or row["workload"] != f"griffin-paper-{mode}-0ms":
                        raise ValueError(path)
                    ic, ir, sc, sr = (int(row["paper_" + k]) for k in ("insert_c","insert_r","scan_c","scan_r"))
                    if mode == "ppl-heavy" and (ic + sc != int(row["committed"]) or ir + sr != int(row["aborted"])):
                        raise ValueError(f"事务终态计数不一致 {path}")
                    table.writerow([mode, n, cc, int(row["committed"]) / SECONDS, rate(ic, ir), rate(sc, sr)])
                    f.flush()


if __name__ == "__main__":
    main()
