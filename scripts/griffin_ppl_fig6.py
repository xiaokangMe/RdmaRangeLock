"""IEEE CANDARW 2024 Fig. 6，单独运行 50% Insert / 50% Scan。
在 RdmaRangeLock 根目录执行 python3 scripts/griffin_ppl_fig6.py。
第 IV-B 节未明示预装规模，此处沿用 IV-A 的 100K 个五字节键，
由统一执行器 ppl-heavy 模式生成，40 位数值表示，容器为 uint64。
随机起点和宽度生成半开区间，上界截断，扫描整段，不限制返回 100 行。
每笔请求仅一次尝试。按操作分别计算窗口内 R/(R+C)，不包括窗口外结果。
"""
import csv
import json
import subprocess
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / "build-modular").is_dir():
    ROOT = Path.cwd()
RUNNER = ROOT / "build-modular/rrl_workload_runner"
THREADS = [1, 4, 8, 16, 32, 48, 64]
PROTOCOLS = ["griffin", "griffin-ppl", "bw-rescan"]
SECONDS = 10
SEED = 8


def percent(c, r):
    return 100 * r / (r + c) if r + c else "NA"


def main():
    out = ROOT / "experiments/results" / datetime.now().strftime("griffin-ppl-fig6-%Y%m%d-%H%M%S")
    out.mkdir(parents=True)
    print(out, flush=True)
    with (out / "summary.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["threads", "cc", "commit_s", "insert_c", "insert_r", "insert_abort_pct",
                         "scan_c", "scan_r", "scan_abort_pct", "late_commits", "late_aborts"])
        for n in THREADS:
            for cc in PROTOCOLS:
                args = [str(RUNNER), "--index", "griffin", "--cc", cc, "--griffin-paper", "ppl-heavy",
                        "--threads", str(n), "--warmup", "0", "--duration", str(SECONDS),
                        "--seed", str(SEED), "--max-attempts", "1", "--format", "csv"]
                path = out / f"{n}t-{cc}.csv"
                path.with_suffix(".json").write_text(json.dumps(args, indent=2))
                with path.open("w") as raw, path.with_suffix(".log").open("w") as log:
                    subprocess.run(args, cwd=ROOT, stdout=raw, stderr=log, check=True)
                with path.open() as raw:
                    row, = csv.DictReader(raw)
                if (row["cc"] != cc or row["workload"] != "griffin-paper-ppl-heavy-0ms"
                        or int(row["threads"]) != n or int(row["trace_key_count"]) != 100000
                        or int(row["retries"]) != 0):
                    raise ValueError(f"实验配置不一致 {path}")
                ic, ir, sc, sr = (int(row["paper_" + k]) for k in ("insert_c","insert_r","scan_c","scan_r"))
                if ic + sc != int(row["committed"]) or ir + sr != int(row["aborted"]):
                    raise ValueError(f"窗口内终态计数不一致 {path}")
                writer.writerow([n, cc, (ic + sc) / SECONDS, ic, ir, percent(ic, ir),
                                 sc, sr, percent(sc, sr), row["late_commits"], row["late_aborts"]])
                f.flush()
                print(n, cc, "完成", flush=True)


if __name__ == "__main__":
    main()
