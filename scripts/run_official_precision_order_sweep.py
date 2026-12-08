#!/usr/bin/env python3
"""Sweep B+tree leaf keys for official YCSB-E precision-lock."""
import argparse
import csv
import io
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PROPS = ROOT / "experiments/configs/workloade-precision.properties"
DEFAULT_RUNNER = ROOT / "build-modular/rrl_workload_runner"
DEFAULT_OUT = ROOT / "experiments/results/official-workloade-precision-order-sweep.csv"

FIELDS = [
    "leaf_keys", "order", "theta", "threads", "committed", "aborted",
    "attempts", "tps", "range_reads", "inserts", "rows_scanned",
    "lock_conflicts", "retries", "lock_errors", "index_errors",
    "failed_transactions", "trace_operations_per_transaction",
    "trace_range_length", "trace_key_distribution",
    "trace_scan_semantics", "ycsb_insert_behavior",
]


def parse_properties(path):
    values = {}
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"invalid property line: {raw!r}")
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def split_list(value):
    return [item.strip() for item in value.split(",") if item.strip()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--properties", type=Path, default=DEFAULT_PROPS)
    ap.add_argument("--runner", type=Path, default=DEFAULT_RUNNER)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    props = parse_properties(args.properties)
    if props.get("workload") != "ycsb-e":
        raise SystemExit("properties must set workload=ycsb-e")
    if props.get("cc") != "precision-lock":
        raise SystemExit("properties must set cc=precision-lock")
    leaf_values = [int(x) for x in split_list(props.pop("order_values", ""))]
    zipf_values = [float(x) for x in split_list(props.pop("zipf_values", "0.99"))]
    thread_values = [int(x) for x in split_list(props.pop("thread_values", "1"))]
    if not leaf_values or not zipf_values or not thread_values:
        raise SystemExit("order_values, zipf_values and thread_values must be non-empty")

    print("leaf_keys =", leaf_values, flush=True)
    print("zipf_values =", zipf_values, flush=True)
    print("thread_values =", thread_values, flush=True)
    print("cases =", len(leaf_values) * len(zipf_values) * len(thread_values), flush=True)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    with tempfile.TemporaryDirectory(prefix="rrl-precision-order-") as tmp:
        tmp = Path(tmp)
        for leaf in leaf_values:
            order = leaf + 1
            for theta in zipf_values:
                for threads in thread_values:
                    case = dict(props)
                    if args.seed is not None:
                        case["seed"] = str(args.seed)
                    case["order"] = str(order)
                    case["zipfianconstant"] = f"{theta:g}"
                    case["threads"] = str(threads)
                    cfg = tmp / f"l{leaf}-z{theta:g}-t{threads}.properties"
                    cfg.write_text("".join(f"{k}={v}\n" for k, v in case.items()))
                    cmd = [str(args.runner), "--config", str(cfg), "--format", "csv"]
                    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
                    if proc.returncode != 0:
                        raise RuntimeError(
                            f"runner failed leaf={leaf} order={order} theta={theta} threads={threads}\n"
                            f"{' '.join(cmd)}\n{proc.stderr[-2000:]}")
                    row = next(csv.DictReader(io.StringIO(proc.stdout)))
                    row["_leaf_keys"] = str(leaf)
                    row["_order"] = str(order)
                    row["_sweep_theta"] = f"{theta:g}"
                    row["_sweep_threads"] = str(threads)
                    rows.append(row)
                    print(
                        f"leaf={leaf:<3d} order={order:<3d} theta={theta:<4g} "
                        f"threads={threads:<2d} committed={row['committed']:<7s} "
                        f"aborted={row['aborted']:<8s} tps={row['throughput_committed_txn_s']}",
                        flush=True)

    with args.out.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({
                "leaf_keys": row["_leaf_keys"],
                "order": row["_order"],
                "theta": row["_sweep_theta"],
                "threads": row["_sweep_threads"],
                "committed": row["committed"],
                "aborted": row["aborted"],
                "attempts": row["transactions"],
                "tps": row["throughput_committed_txn_s"],
                "range_reads": row["range_reads"],
                "inserts": row["inserts"],
                "rows_scanned": row["rows_scanned"],
                "lock_conflicts": row["lock_conflicts"],
                "retries": row["retries"],
                "lock_errors": row["lock_errors"],
                "index_errors": row["index_errors"],
                "failed_transactions": row["failed_transactions"],
                "trace_operations_per_transaction": row["trace_operations_per_transaction"],
                "trace_range_length": row["trace_range_length"],
                "trace_key_distribution": row["trace_key_distribution"],
                "trace_scan_semantics": row["trace_scan_semantics"],
                "ycsb_insert_behavior": row["ycsb_insert_behavior"],
            })
    print("wrote", args.out, flush=True)


if __name__ == "__main__":
    main()
