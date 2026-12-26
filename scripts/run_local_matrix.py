#!/usr/bin/env python3
"""Run a local YCSB-A/E/E-skew matrix.

All case settings live in make_matrix_config(); run this file without CLI
arguments to execute the declared matrix. The runner is invoked once per case;
no RDMA service or coordinator is started.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import importlib.util
import itertools
import json
from pathlib import Path
import subprocess

LOCAL_PROTOCOLS = (
    "none",
    "citron", "citron-native", "citron-no-wait",
    "lomet-krl",
    "graefe-modes",
    "precision-lock",
    "griffin",
    "griffin-ppl",
)
ADAPTER_PROTOCOLS = (
    "deneva-lock-free",
    "aries-kvl",
    "deneva-single-range-lock",
    "deneva-double-range-lock",
    "deneva-middle-range-lock",
    "deneva-adaptive-range-lock",
    "deneva-adaptive-gap",
)
WAIT_POLICIES = ("no-wait", "wait-die", "wound-wait")
WORKLOADS = ("ycsb-a", "ycsb-e", "ycsb-e-skew")


def config_path_default() -> Path:
    """默认配置文件；一个实验一个 .py，避免多个会话互相覆盖同一个函数。"""
    return Path(__file__).resolve().parents[1] / "experiments" / "configs" / "six_protocols_hotuniq.py"


def load_matrix_config(path: Path) -> dict:
    """读取实验配置模块；模块只需定义一个 CONFIG 字典。"""
    if not path.is_file():
        raise SystemExit(f"matrix config not found: {path}")
    spec = importlib.util.spec_from_file_location("matrix_config", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    config = getattr(module, "CONFIG", None)
    if not isinstance(config, dict):
        raise SystemExit(f"{path} must define CONFIG as a dict")
    return dict(config)


def make_matrix_config() -> dict:
    """兼容旧调用：读取默认配置文件。"""
    return load_matrix_config(config_path_default())


def finite_fraction(value: float, name: str) -> float:
    if not 0.0 <= value <= 1.0:
        raise argparse.ArgumentTypeError(f"{name} must be in [0,1]")
    return value


def scan_fraction(value: float, name: str) -> float:
    if not 0.0 < value < 1.0:
        raise argparse.ArgumentTypeError(f"{name} must be in (0,1)")
    return value


def hotspot_data_fraction(value: str) -> float:
    result = float(value)
    # The current generator needs both a nonempty hot and cold key set.
    if not 0.0 < result < 1.0:
        raise argparse.ArgumentTypeError("hotspot data fraction must be in (0,1)")
    return result


def theta_value(value: str) -> float:
    result = float(value)
    if result < 0.0:
        raise argparse.ArgumentTypeError("Zipf theta must be nonnegative")
    return result


def window_abort_rate(aborted: int, committed: int) -> str:
    finished = aborted + committed
    return str(aborted / finished) if finished else ""


def verbs_metrics(stderr, threads, warmup, row):
    """Require per-lane completion on both ends. Keep late commits out of TPS."""
    phases = 2 if warmup else 1
    records = {}
    for line in stderr.splitlines():
        if not line.startswith("verbs_rpc "):
            continue
        worker, phase, count, commits, service, rtt, generation, feedback = map(int, line.split()[1:])
        key = (worker, phase)
        if key in records or not (0 <= worker < threads and 1 <= phase <= phases and
                                  0 <= commits <= count and count > 0 and rtt > 0):
            raise ValueError("invalid RDMA phase receipt")
        records[key] = count, commits, service, rtt, generation, feedback
    if len(records) != phases * threads:
        raise ValueError("missing RDMA receipts")
    totals = [sum(col) for col in zip(*(records[i, phases] for i in range(threads)))]
    count, commits, service, rtt, generation, feedback = totals
    if commits != int(row["committed"]) + int(row["late_commits"]):
        raise ValueError("RDMA client/server commit mismatch")
    if any(int(row.get(k) or 0) for k in ("index_errors", "lock_errors", "lock_release_failures",
                                         "citron_errors", "citron_unlock_failures")):
        raise ValueError("server execution error")
    return dict(rpc_transport="rocev2-rc-send-recv", rpc_requests=count,
                rpc_commit_replies_including_late=commits, rpc_channels=threads,
                rpc_rtt_mean_ns=rtt/count, rpc_service_mean_ns=service/count,
                rpc_generation_mean_ns=generation/count, rpc_feedback_mean_ns=feedback/count)


WINDOW_FIELDS = ("final_rollbacks", "scan_rollbacks", "insert_rollbacks", "scan_attempts",
                 "insert_attempts", "committed_scans", "committed_inserts", "committed_scan_rows",
                 "committed_scan_ns", "committed_insert_ns", "aborted_attempt_ns", "hot_inserts",
                 "hot_fallbacks", "hot_offset_sum")


def window_row(row):
    if row.get("window_schema") != "window-v2":
        row["logical_rollback_rate"] = "NA"
        return row
    c, a, r = (int(row[k]) for k in ("committed", "aborted", "final_rollbacks"))
    v = {k: int(row[k]) for k in WINDOW_FIELDS}
    if (min(v.values()) < 0 or r > a or v["committed_scans"] + v["committed_inserts"] != c or
            v["scan_rollbacks"] + v["insert_rollbacks"] != r or
            v["scan_attempts"] + v["insert_attempts"] != c + a or
            v["hot_fallbacks"] > v["hot_inserts"] or v["hot_inserts"] > v["committed_inserts"]):
        raise ValueError("inconsistent window-v2 counters")
    row["logical_rollback_rate"] = str(r / (c + r)) if c+r else "NA"
    row["committed_rows_per_scan"] = (str(v["committed_scan_rows"]/v["committed_scans"])
                                       if v["committed_scans"] else "NA")
    return row


def csv_row(output: str) -> dict[str, str]:
    stripped = output.strip()
    if stripped.startswith("{"):
        result = json.loads(stripped)
        measurement = result["measurement"]
        metrics = result.get("metrics", {})
        attempts = int(measurement["attempts"])
        committed = int(measurement["commits"])
        late = int(measurement["late_commits"])
        aborted = int(measurement["aborted"])
        late_aborts = int(measurement["late_aborts"])
        if aborted < 0 or attempts != committed + late + aborted + late_aborts or measurement.get("errors", 0):
            raise ValueError("inconsistent adapter attempt counters")
        window_ns = int(float(measurement["window_s"]) * 1_000_000_000)
        algorithm = str(result.get("algorithm", "adapter"))
        protocol = "aries-kvl" if algorithm == "aries-kvl-paper" else algorithm
        lock_acquires = metrics.get("lock_requests", 0)
        if protocol == "leaf-range-kvl" or protocol.startswith("deneva-"):
            lock_acquires = sum(metrics.get(key, 0) for key in
                                ("leaf_s_acquires", "leaf_x_acquires", "parent_s_acquires", "parent_x_acquires", "adaptive_is", "adaptive_ix", "leaf_is", "leaf_ix", "gap_reads", "gap_writes", "key_acquires"))
        scans = int(measurement.get("committed_scans", 0))
        inserts = int(measurement.get("committed_inserts", 0))
        rows = int(measurement.get("committed_scan_rows", 0))
        window = {}
        mixed_plan = ""
        if metrics.get("range_plan") == "mixed":
            mixed_plan = metrics.get("mixed_plan") or next(
                (mode for mode in ("marginal", "heat", "price", "partial")
                 if metrics.get(mode + "_enabled")), "exact")
        latency = {}
        for series in ("successful_attempt", "logical_completion", "logical_scan", "logical_insert"):
            if series not in measurement:
                continue
            sample = measurement[series]
            expected = {"logical_scan": scans, "logical_insert": inserts}.get(series, committed)
            if int(sample["count"]) != expected and (series in ("successful_attempt", "logical_completion")
                                                      or result.get("transaction_source") == "generated-stream"):
                raise ValueError(f"{series} sample count mismatch")
            for key in ("count", "total_ns", "p50_ns", "p95_ns", "p99_ns", "p999_ns", "max_ns"):
                latency[f"{series}_{key}"] = str(sample[key])
        if "final_rollbacks" in measurement and result.get("transaction_source") == "generated-stream":
            window = {k: str(measurement[k]) for k in WINDOW_FIELDS}
            window["window_schema"] = "window-v2"
        return window_row({
            **window, **latency,
            "leaf_capacity": str(result.get("leaf_capacity", "")),
            "mixed_plan": mixed_plan,
            "lock_gauge": metrics.get("lock_gauge", ""),
            "live_leaf_locks": str(metrics.get("live_leaf_locks", "")),
            "peak_leaf_locks": "NA" if metrics.get("peak_leaf_locks") is None else str(metrics["peak_leaf_locks"]),
            "split_latch": metrics.get("split_latch", ""),
            "workload": "ycsb-e",
            "index": "deneva" if window and protocol.startswith("deneva-") else "v2",
            "index_impl": "leaf-range-kvl" if protocol.startswith("deneva-") else "v2",
            "ycsb_insert_behavior": result.get("insert_placement","NA"),
            "time_scope": "inclusive-scan-and-insert",
            "lock_count_scope": "granted-components",
            "checksum": str(measurement.get("checksum","")),
            "cc": protocol,
            "isolation": str(result.get("isolation", "")),
            "stream_keys_wait": result.get("stream_keys_wait", "unknown"),
            "threads": str(result.get("threads", "")),
            "transactions": str(attempts),
            "committed": str(committed),
            "aborted": str(aborted),
            "late_commits": str(late),
            "late_aborts": str(late_aborts),
            "attempt_abort_rate": window_abort_rate(aborted, committed),
            "operations": str(scans + inserts),
            "reads": str(scans),
            "updates": "0",
            "inserts": str(inserts),
            "deletes": "0",
            "range_reads": str(scans),
            "rows_found": str(rows),
            "rows_scanned": str(rows),
            "rows_rechecked": "0",
            "lock_acquires": str(lock_acquires),
            **{key: str(metrics.get(key, "")) for key in (
                "leaf_s_acquires", "leaf_x_acquires", "parent_s_acquires", "parent_x_acquires",
                "adaptive_is", "adaptive_ix", "adaptive_fallbacks", "mixed_covers", "partial_parent_s", "page_lock_ns", "failure_ns",
                "full_hint_hits", "full_hint_splits", "detached_waits", "detached_restarts",
                "ordinary_failures", "ordinary_failure_ns", "split_failures", "split_failure_ns", "split_search_ns", "split_latch_ns", "stale_splits",
                "leaf_is", "leaf_ix", "gap_reads", "gap_writes", "gap_words", "gap_write_words", "key_acquires", "row_s_acquires", "row_x_acquires", "leaf_conflicts", "internal_splits", "splits")},
            "lock_conflicts": str(measurement.get("conflicts", 0) + measurement.get("deadlocks", 0) + measurement.get("timeouts", 0)),
            "elapsed_ns": str(window_ns),
            "throughput_committed_txn_s": str(measurement["tps"]),
            "throughput_attempt_txn_s": str(attempts / float(measurement["window_s"])),
            "trace_zipf_theta": str(result.get("theta", "")),
            "trace_key_count": str(result.get("keys", "")),
            "trace_transaction_source": str(result.get("transaction_source", "finite-trace")),
            "trace_transaction_count": "" if result.get("transaction_source") == "generated-stream" else str(result.get("configured_txns", "")),
            "trace_operations_per_transaction": "1",
            "trace_range_length": str(result.get("range_length", "")),
            "trace_seed": str(result.get("seed", "")),
            "index_entries_final": str(result.get("final_size", "")),
            "wait_policy": str(result.get("wait_policy", result.get("policy", "protocol-default"))),
            "unfinished": str(measurement.get("unfinished", 0)),
            "retry_exhausted": str(measurement.get("exhausted", 0)),
            "tree_access_ns": str(result.get("metrics", {}).get("scan_ns", "")),
            "insert_ns": str(result.get("metrics", {}).get("insert_ns", "")),
            "cursor_ns": str(result.get("metrics", {}).get("cursor_ns", "")),
            "tree_latch_wait_ns": str(result.get("metrics", {}).get("tree_latch_wait_ns", "")),
            "directory_wait_ns": str(result.get("metrics", {}).get("directory_wait_ns", "")),
            "lock_call_total_ns": str(result.get("metrics", {}).get("lock_ns", "")),
            "release_total_ns": str(result.get("metrics", {}).get("release_ns", "")),
        })
    lines = [line for line in output.splitlines() if line.strip()]
    if len(lines) < 2:
        raise RuntimeError("runner did not return a CSV header and row")
    reader = csv.DictReader(lines)
    rows = list(reader)
    if len(rows) != 1 or not reader.fieldnames or any(value is None for value in rows[0].values()):
        raise RuntimeError("runner returned malformed CSV")
    row = rows[0]
    row["attempt_abort_rate"] = window_abort_rate(int(row["aborted"]), int(row["committed"]))
    row["time_scope"] = "executor-instrumented"
    row["lock_count_scope"] = "publications" if row.get("index") == "griffin" else "requested-components"
    return window_row(row)


def cases(args: argparse.Namespace):
    policies = tuple(args.wait_policies)
    placements = tuple(args.insert_placements)
    scan_proportions = tuple(getattr(args, "scan_proportions", (0.95,)))
    for theta, data_fraction, opn_fraction in itertools.product(
        args.zipf_values, args.hotspot_data_fractions, args.hotspot_opn_fractions
    ):
        profile = f"z{theta:g}-hot{data_fraction:g}-{opn_fraction:g}"
        for workload in args.workloads:
            ranges = args.ranges if workload in ("ycsb-e", "ycsb-e-skew") else (0,)
            for range_length in ranges:
                for protocol in args.protocols:
                    widths = args.buckets if protocol == "hierarchical" else (args.default_bucket,)
                    protocol_policies = ("protocol-default",) if protocol == "none" else policies
                    if protocol == "citron-native":
                        if workload != "ycsb-e":
                            raise SystemExit("Citron native requires YCSB-E")
                        protocol_policies = ("bakery",)
                    if protocol in ("citron", "citron-no-wait"):
                        if workload != "ycsb-e" or "no-wait" not in policies:
                            raise SystemExit("Citron requires YCSB-E and no-wait")
                        protocol_policies = ("no-wait",)
                    for leaf in (args.leaf_keys or [None]):
                        order = leaf + 1 if leaf is not None else args.order
                        for bucket, wait_policy, placement, scan in itertools.product(
                                widths, protocol_policies, placements, scan_proportions):
                            if protocol in ADAPTER_PROTOCOLS and workload != "ycsb-e":
                                continue
                            yield {
                                "profile": profile,
                                "zipf": theta,
                                "hotspot_data_fraction": data_fraction,
                                "hotspot_opn_fraction": opn_fraction,
                                "workload": workload,
                                "range": range_length,
                                "cc": protocol,
                                "bucket": bucket,
                                "wait_policy": wait_policy,
                                "leaf_keys": leaf,
                                "order": order,
                                "insert_placement": placement,
                                "scan_proportion": scan,
                            }


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--config", type=Path, default=config_path_default())
    known, _ = pre.parse_known_args()
    config_file = known.config if known.config.is_absolute() else root / known.config
    defaults = load_matrix_config(config_file)
    named_fast_locks = bool(defaults.get("named_fast_locks", True))
    index_name = str(defaults.get("index", "v2"))
    import os
    fraction_scan = defaults.get("scan_space_divisor") == 64
    runner_env = dict(os.environ, RRL_YCSBE_SCAN_1_64="1" if fraction_scan else "0")
    if "spin_keys" in defaults:
        runner_env["RRL_LOCAL_YCSBE_SPIN_KEYS"] = "1" if defaults["spin_keys"] else "0"
    runner_env.pop("RRL_VERBS_CLIENT", None)
    spin_keys = runner_env.get("RRL_LOCAL_YCSBE_SPIN_KEYS") == "1"
    index_by_protocol = defaults.get("index_by_protocol", {})
    def resolve_path(value):
        if value is None:
            return None
        path = Path(value)
        return path if path.is_absolute() else root / path
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=config_file,
                        help="experiment config module exposing CONFIG; one file per experiment")
    parser.add_argument("--build", type=Path, default=resolve_path(defaults.get("build", "build-shared")))
    parser.add_argument("--output", type=Path, default=resolve_path(defaults.get("output")),
                        help="result CSV; default experiments/results/local-ycsb-<timestamp>.csv")
    parser.add_argument("--log-dir", type=Path, default=resolve_path(defaults.get("log_dir")),
                        help="per-case stdout/stderr directory")
    parser.add_argument("--duration", type=int, default=defaults["duration"])
    parser.add_argument("--warmup", type=int, default=defaults["warmup"])
    parser.add_argument("--keys", type=int, default=defaults["keys"])
    parser.add_argument("--txns", type=int, default=defaults["txns"])
    parser.add_argument("--ops", type=int, default=defaults["ops"])
    default_threads = defaults["threads"]
    if isinstance(default_threads, int):
        default_threads = [default_threads]
    default_threads = [int(value) for value in default_threads]
    parser.add_argument("--threads", nargs="+", type=int, default=default_threads)
    parser.add_argument("--seed", type=int, default=defaults["seed"])
    parser.add_argument("--order", type=int, default=defaults["order"])
    parser.add_argument("--leaf-keys", nargs="+", type=int, default=defaults.get("leaf_keys", []),
                        help="B+tree leaf keys per page; order becomes leaf_keys + 1")
    parser.add_argument("--tpcc-items", type=int, default=defaults["tpcc_items"])
    parser.add_argument("--max-attempts", type=int, default=defaults["max_attempts"])
    parser.add_argument("--wait-timeout-ms", type=int, default=defaults["wait_timeout_ms"])
    parser.add_argument("--lock-budget", type=int, default=defaults["lock_budget"])
    parser.add_argument("--zipf-values", nargs="+", type=theta_value, default=defaults["zipf_values"], metavar="THETA")
    parser.add_argument("--hotspot-data-fractions", nargs="+", type=hotspot_data_fraction, default=defaults["hotspot_data_fractions"])
    parser.add_argument("--hotspot-opn-fractions", nargs="+", type=lambda v: finite_fraction(float(v), "hotspot operation fraction"), default=defaults["hotspot_opn_fractions"])
    parser.add_argument("--workloads", nargs="+", choices=WORKLOADS, default=defaults["workloads"])
    parser.add_argument("--protocols", nargs="+", choices=LOCAL_PROTOCOLS + ADAPTER_PROTOCOLS, default=defaults["protocols"])
    parser.add_argument("--wait-policies", nargs="+", choices=WAIT_POLICIES, default=defaults["wait_policies"])
    parser.add_argument("--ranges", nargs="+", type=int, default=defaults["ranges"])
    parser.add_argument("--buckets", nargs="+", type=int, default=defaults["buckets"])
    parser.add_argument("--default-bucket", type=int, default=defaults["default_bucket"])
    parser.add_argument("--request-distribution", choices=("auto", "uniform", "zipfian", "hotspot"), default=defaults["request_distribution"])
    parser.add_argument("--ycsb-unique-keys", type=int, choices=(0, 1), default=defaults["ycsb_unique_keys"])
    parser.add_argument("--key-lock-table", choices=("auto", "generic", "compact"),
                        default=defaults.get("key_lock_table", "auto"),
                        help="physical key-range lock table; generic keeps next-key/Lomet/Graefe comparable")
    parser.add_argument("--precision-lock-table", choices=("auto", "generic", "compact", "stream-slots", "stream-serial"),
                        default=defaults.get("precision_lock_table", "generic"),
                        help="precision-lock table layout; generic keeps it comparable with the other protocols")
    parser.add_argument("--griffin-retry-backoff", choices=("adaptive", "off"),
                        default=defaults.get("griffin_retry_backoff", "adaptive"),
                        help="Pace classic Griffin retries in streamed YCSB-E only")
    parser.add_argument("--scan-proportions", nargs="+",
                        type=lambda v: scan_fraction(float(v), "scan proportion"),
                        default=defaults.get("scan_proportions", [0.95]), metavar="FRAC",
                        help="scan/insert split; the insert proportion is 1 - value")
    parser.add_argument("--insert-placements", nargs="+",
                        choices=("hashed-sequence", "hot-unique", "hot-unique-legacy", "hot-duplicate"),
                        default=defaults.get("insert_placements", ["hashed-sequence"]),
                        help="where a YCSB-E insert puts its key; hashed-sequence is the official profile")
    switches = ("stream_batch","stream_filter","kvl_instant","ppl_legacy_batch")
    for switch in switches:
        parser.add_argument("--"+switch.replace("_","-"), type=int, choices=(0,1),
                            default=int(defaults.get(switch,switch!="ppl_legacy_batch")))
    parser.add_argument("--verbs-client", help="use an RDMA client peer instead of the local generator")
    parser.add_argument("--dry-run", action="store_true", help="print case count and commands without starting the runner")
    parser.add_argument("--resume", type=Path, default=None,
                        help="resume an existing CSV; every recorded matrix_case is skipped")
    parser.add_argument("--stop-on-error", action="store_true",
                        help="stop at the first failed case instead of recording it and continuing")
    args = parser.parse_args()
    if any(value < 1 for value in args.threads):
        raise SystemExit("threads must be positive")
    if args.duration < 0 or (args.duration != 0 and args.duration < 10) or args.warmup < 0:
        raise SystemExit("duration must be 0 (fixed trace) or >=10 seconds, and warmup nonnegative")
    if any(value < 1 for value in (*args.ranges, *args.buckets, args.default_bucket)):
        raise SystemExit("ranges and bucket widths must be positive")
    if any(value < 1 for value in (args.keys, args.txns, args.ops, args.order, args.max_attempts, args.wait_timeout_ms, args.lock_budget)):
        raise SystemExit("sizes and budgets must be positive")
    if any(value < 1 for value in args.leaf_keys):
        raise SystemExit("leaf keys must be positive")
    if "deneva-middle-range-lock" in args.protocols and args.workloads != ["ycsb-e"]:
        raise SystemExit("Deneva Middle requires YCSB-E")
    if "deneva_middle_granularities" in defaults:
        raise SystemExit("Remove deneva_middle_granularities. Use Single for leaf locks or Middle for parent locks.")
    if args.protocols == [] or args.workloads == []:
        raise SystemExit("protocols and workloads must not be empty")

    binary = resolve_path(args.build) / "rrl_workload_runner"
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
    if args.resume:
        output = args.resume if args.resume.is_absolute() else root / args.resume
        inferred_log = root / "experiments" / "logs" / output.stem
        log_dir = args.log_dir or inferred_log
    else:
        output = args.output or root / "experiments" / "results" / f"local-ycsb-{stamp}.csv"
        log_dir = args.log_dir or root / "experiments" / "logs" / f"local-ycsb-{stamp}"
    plan = [(threads, case) for threads in args.threads for case in cases(args)]
    print(f"cases={len(plan)} threads={args.threads} execution_mode=threads coroutines=1")
    print(f"zipf_values={args.zipf_values} hotspot_data={args.hotspot_data_fractions} hotspot_ops={args.hotspot_opn_fractions}")
    peer = args.verbs_client
    if peer:
        runner_env["RRL_VERBS_CLIENT"] = peer
        print(f"RoCEv2 RC SEND/RECV client={peer}", flush=True)
    if args.dry_run:
        return 0
    if not binary.is_file():
        raise SystemExit(f"runner not found: {binary}; build it before running this matrix")
    output.parent.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)
    resolved = {
        "index": index_name,
        "index_by_protocol": index_by_protocol,
        "scan_space_divisor": 64 if fraction_scan else None,
        "insert_placements": args.insert_placements,
        "runner_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        **{s: getattr(args,s) for s in switches},
        "spin_keys": spin_keys,
        "max_attempts": args.max_attempts,
        "keys": args.keys,
        "transactions": args.txns,
        "operations": args.ops,
        "threads": args.threads,
        "execution_mode": "threads",
        "coroutines": 1,
        "seed": args.seed,
        "order": args.order,
        "leaf_keys": args.leaf_keys,
        "duration_seconds": args.duration,
        "warmup_seconds": args.warmup,
        "zipf_values": args.zipf_values,
        "hotspot_data_fractions": args.hotspot_data_fractions,
        "hotspot_opn_fractions": args.hotspot_opn_fractions,
        "workloads": args.workloads,
        "protocols": args.protocols,
        "wait_policies": args.wait_policies,
        "scan_proportions": args.scan_proportions,
        "key_lock_table": args.key_lock_table,
        "named_fast_locks": named_fast_locks,
        "stream_key_slots": bool(defaults.get("stream_key_slots", True)),
        "precision_lock_table": args.precision_lock_table,
        "griffin_retry_backoff": args.griffin_retry_backoff,
        "ranges": args.ranges,
        "buckets": args.buckets,
        "request_distribution": args.request_distribution,
        "case_count": len(plan),
    }
    if peer:
        resolved.update(transport="rocev2-rc-send-recv", client=peer, outstanding_per_worker=1)
    if any(p.startswith("citron") for p in args.protocols):
        resolved["citron"] = {name: defaults.get(name, fallback) for name, fallback in (
            ("citron_tree_height", 11), ("citron_k", 2), ("citron_m", 4), ("citron_wait_us", 15), ("citron_starvation_us", 2000))}
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    campaign_path = log_dir / "campaign.json"
    campaign = {
        "source_commit": commit,
        "config": resolved,
        "config_sha256": hashlib.sha256(json.dumps(resolved, sort_keys=True).encode()).hexdigest(),
        "status": "RUNNING",
    }
    if args.resume and output.exists() and campaign_path.exists():
        previous = json.loads(campaign_path.read_text())
        if previous.get("config_sha256") != campaign["config_sha256"]:
            raise SystemExit("resume configuration changed; use a separate output for each ablation")
    rows: list[dict[str, str]] = []
    if args.resume and output.exists():
        with output.open(newline="") as handle:
            rows = list(csv.DictReader(handle))
    if rows and any(row.get("matrix_status")=="complete" and
                    row.get("matrix_insert_placement")=="hot-unique" and
                    row.get("ycsb_insert_behavior")!="hot-unique" for row in rows):
        raise SystemExit("legacy hot-unique results cannot be mixed with aligned results")
    campaign_path.write_text(json.dumps(campaign, indent=2) + "\n")
    recorded_cases = {
        int(row["matrix_case"]) for row in rows
        if row.get("matrix_case", "").isdigit()
    }
    def save_rows() -> None:
        fields = list(dict.fromkeys(key for item in rows for key in item))
        with output.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    def case_fields(case, number):
        return {
            "matrix_profile": case["profile"],
            "matrix_zipf": str(case["zipf"]),
            "matrix_hotspot_data_fraction": str(case["hotspot_data_fraction"]),
            "matrix_hotspot_opn_fraction": str(case["hotspot_opn_fraction"]),
            "matrix_bucket": str(case["bucket"]),
            "matrix_wait_policy": case["wait_policy"],
            "matrix_case": str(number),
            "max_attempts": str(args.max_attempts),
            "matrix_leaf_keys": "" if case["leaf_keys"] is None else str(case["leaf_keys"]),
            "matrix_order": str(case["order"]),
            "matrix_insert_placement": case["insert_placement"],
            "matrix_scan_proportion": f"{case['scan_proportion']:g}",
        }
    for number, (threads, case) in enumerate(plan, 1):
        if number in recorded_cases:
            print(f"{number}/{len(plan)} skipped-existing", flush=True)
            continue
        command = [
            str(binary), "--index", index_by_protocol.get(case["cc"], index_name), "--cc", case["cc"], "--workload", case["workload"],
            "--keys", str(args.keys), "--txns", str(args.txns), "--ops", str(args.ops),
            "--ycsb-unique-keys", str(args.ycsb_unique_keys), "--range", str(case["range"]),
            "--threads", str(threads), "--seed", str(args.seed), "--zipf", str(case["zipf"]),
            "--request-distribution", args.request_distribution,
            "--hotspot-data-fraction", str(case["hotspot_data_fraction"]),
            "--hotspot-opn-fraction", str(case["hotspot_opn_fraction"]),
            "--bucket", str(case["bucket"]), "--items", str(args.tpcc_items), "--order", str(case["order"]),
            "--duration", str(args.duration), "--warmup", str(args.warmup), "--format", "csv",
            "--execution-mode", "threads", "--coroutines", "1",
        ]
        if case["cc"].startswith("citron"):
            command += ["--citron-tree-height", str(defaults.get("citron_tree_height", 11)),
                        "--citron-starvation-us", str(defaults.get("citron_starvation_us", 2000)),
                        "--citron-wait-us", str(defaults.get("citron_wait_us", 15)),
                        "--citron-k", str(defaults.get("citron_k", 2)),
                        "--citron-m", str(defaults.get("citron_m", 4))]
        if case["cc"] == "none":
            command += ["--max-attempts", str(args.max_attempts)]
        else:
            if case["cc"] != "citron-native":
                command += ["--wait-policy", case["wait_policy"]]
            command += ["--max-attempts", str(args.max_attempts),
                        "--wait-timeout-ms", str(args.wait_timeout_ms), "--lock-budget", str(args.lock_budget)]
        if case["cc"] in ("next-key", "gap-lock", "prior-key", "aries-kvl", "lomet-krl", "graefe-modes"):
            command += ["--key-lock-table", args.key_lock_table]
        if named_fast_locks and case["cc"] in ("aries-kvl", "lomet-krl", "graefe-modes"):
            command += ["--named-fast-locks", "1"]
            if defaults.get("stream_key_slots", True):
                # Archived runners used by in-flight campaigns do not
                # parse these flags. Pass only explicit non-default variants.
                if not args.stream_batch:
                    command += ["--stream-batch", "0"]
                if not args.stream_filter:
                    command += ["--stream-filter", "0"]
                if case["cc"] == "aries-kvl" and not args.kvl_instant:
                    command += ["--kvl-instant", "0"]
            if not defaults.get("stream_key_slots", True):
                command += ["--stream-key-slots", "0"]
        if case["cc"] == "precision-lock":
            command += ["--precision-lock-table", args.precision_lock_table]
        if case["cc"] == "griffin" and case["workload"] == "ycsb-e" and args.duration:
            command += ["--retry-backoff", args.griffin_retry_backoff]
        if case["cc"] == "griffin-ppl" and args.ppl_legacy_batch:
            command += ["--ppl-legacy-batch","1"]
        if case["insert_placement"] != "hashed-sequence":
            command += ["--insert-distribution", case["insert_placement"]]
        if abs(case["scan_proportion"] - 0.95) > 1e-9:
            command += ["--scan-proportion", f"{case['scan_proportion']:g}"]
        leaf_label = "" if case["leaf_keys"] is None else f"-l{case['leaf_keys']}"
        placement_label = ("" if case["insert_placement"] == "hashed-sequence"
                           else f"-ip-{case['insert_placement']}")
        scan_label = "" if abs(case["scan_proportion"] - 0.95) < 1e-9 else f"-s{case['scan_proportion']:g}"
        label = (f"{number:04d}-{case['workload']}-{case['cc']}-{case['profile']}{leaf_label}"
                 f"-t{threads}-b{case['bucket']}-{case['wait_policy']}{placement_label}{scan_label}")
        try:
            completed = subprocess.run(command, cwd=root, env=runner_env, text=True, capture_output=True, check=True, timeout=240 if peer else None)
            row = csv_row(completed.stdout)
            if row.get("window_schema")!="window-v2":
                row["window_schema"] = "unverified-legacy"
            if row.get("window_schema")=="window-v2":
                if row["ycsb_insert_behavior"] != case["insert_placement"]:
                    raise ValueError("runner used unexpected insert placement")
                for switch in switches:
                    if row.get(switch,"NA")!="NA" and row[switch]!=str(getattr(args,switch)):
                        raise ValueError(f"unexpected runner variant {switch}")
            if peer:
                (log_dir / f"{label}.stderr").write_text(completed.stderr)
                row.update(verbs_metrics(completed.stderr, threads, args.warmup, row))
            if defaults.get("spin_keys") and row.get("stream_keys_wait") != "spin-both":
                raise ValueError("requested spin-both but runner did not report it")
            if case["cc"] == "precision-lock" and args.precision_lock_table in ("stream-slots", "stream-serial") and row.get("precision_lock_table") != args.precision_lock_table:
                raise ValueError("runner did not report the requested Precision stream slots")
            if (case["cc"] == "griffin" and case["workload"] == "ycsb-e" and args.duration
                    and row.get("retry_backoff") != args.griffin_retry_backoff):
                raise ValueError("runner did not report the requested Griffin retry policy")
            if fraction_scan:
                row["trace_scan_semantics"]="uniform-width-1-to-2^57-clipped-at-2^63"
                row["trace_range_length"]=""
                row["scan_space_divisor"]="64"
                row["max_attempts"]="1" if args.max_attempts==1 else str(args.max_attempts)
        except subprocess.CalledProcessError as error:
            stdout = error.stdout or ""
            stderr = error.stderr or ""
            (log_dir / f"{label}.stdout").write_text(stdout)
            (log_dir / f"{label}.stderr").write_text(stderr)
            row = {
                "matrix_status": "failed",
                "matrix_error": f"exit={error.returncode}: {stderr[-1000:]}",
            }
            row.update(case_fields(case, number))
            rows.append(row)
            save_rows()
            print(f"{number}/{len(plan)} FAILED {label}", flush=True)
            if args.stop_on_error:
                campaign["status"] = "FAILED"
                campaign["failed_case"] = label
                campaign["completed_cases"] = sum(r.get("matrix_status") == "complete" for r in rows)
                campaign["incomplete_cases"] = sum(r.get("matrix_status") == "failed" for r in rows)
                campaign_path.write_text(json.dumps(campaign, indent=2) + "\n")
                raise RuntimeError(f"case {label} failed; see {log_dir}") from error
            continue
        except Exception as error:
            (log_dir / f"{label}.stdout").write_text(getattr(locals().get("completed"), "stdout", ""))
            row = {
                "matrix_status": "failed",
                "matrix_error": f"{type(error).__name__}: {error}",
            }
            row.update(case_fields(case, number))
            rows.append(row)
            save_rows()
            print(f"{number}/{len(plan)} FAILED {label}", flush=True)
            if args.stop_on_error:
                raise
            continue
        (log_dir / f"{label}.stdout").write_text(completed.stdout)
        (log_dir / f"{label}.stderr").write_text(completed.stderr)
        row.update({"matrix_status": "complete", "matrix_error": ""})
        row.update(case_fields(case, number))
        rows.append(row)
        save_rows()
        print(f"{number}/{len(plan)} {label}", flush=True)
    campaign["status"] = "COMPLETE_WITH_FAILURES" if any(
        row.get("matrix_status", "complete") == "failed" for row in rows
    ) else "COMPLETE"
    campaign["completed_cases"] = sum(row.get("matrix_status", "complete") == "complete" for row in rows)
    campaign["incomplete_cases"] = sum(row.get("matrix_status", "complete") == "failed" for row in rows)
    campaign_path.write_text(json.dumps(campaign, indent=2) + "\n")
    print(f"completed={len(rows)} output={output} logs={log_dir}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        raise SystemExit(130)
