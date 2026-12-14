"""KRL / prior-key / precision 共享索引单算法扫描（2026-12-13 优化）。

216 case = 3 协议 x 8 档线程 x 9 个 theta；YCSB-E 95/5，
hot-unique 插入，--index v2，no-wait。
用法：./scripts/run_local_matrix.py --config experiments/configs/three_protocols_shared_index_1to64.py
"""

CONFIG = {
    "name": "three-protocols-shared-index-1to64",
    "build": "build-modular",
    "output": "experiments/results/three-protocols-shared-index-1to64-20261213.csv",
    "log_dir": "experiments/logs/three-protocols-shared-index-1to64-20261213",
    "duration": 10,
    "warmup": 10,
    "keys": 2_097_152,
    "txns": 10_000,
    # 仅影响旧固定 trace 路径；官方 YCSB-E 流恒为每事务 1 个操作。
    "ops": 10,
    "threads": [1, 2, 4, 6, 8, 16, 32, 64],
    "seed": 8,
    "order": 128,
    "leaf_keys": [],
    "tpcc_items": 5,
    "max_attempts": 1000,
    "wait_timeout_ms": 5000,
    "lock_budget": 16384,
    "zipf_values": [0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5],
    "hotspot_data_fractions": [0.2],
    "hotspot_opn_fractions": [0.8],
    "workloads": ["ycsb-e"],
    "protocols": [
        "lomet-krl",
        "graefe-modes",
        "precision-lock",
    ],
    "wait_policies": ["no-wait"],
    "insert_placements": ["hot-unique"],
    "scan_proportions": [0.95],
    "ranges": [100],
    "buckets": [64],
    "default_bucket": 64,
    "request_distribution": "zipfian",
    "ycsb_unique_keys": 1,
    "key_lock_table": "generic",
    "named_fast_locks": True,
    "precision_lock_table": "generic",
}
