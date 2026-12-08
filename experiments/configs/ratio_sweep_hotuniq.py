"""范围读/插入比例扫描（95/5、80/20、70/30、60/40、50/50）。

240 case = 6 协议 x 5 档比例 x 8 档线程，theta 固定 0.5，no-wait，命名快表。
插入用 hot-unique（与主矩阵一致）：插入落在 zipf 热键右侧第一个空位，键唯一、scan 行数不变。
这样插入和扫描落在同一片热区，提高插入比例才会真正放大冲突；官方 hashed 插入在
50/50 下反而因为"插入比扫描便宜"把总 TPS 抬高，掩盖写代价。
95/5 那一档应当复现主矩阵 main-workloade-six-protocols-2m21-hotuniq.csv 的 theta=0.5 行。
用法：./scripts/run_local_matrix.py --config experiments/configs/ratio_sweep_hotuniq.py
"""

CONFIG = {
    "name": "main-workloade-ratio-sweep-2m21",
    "build": "build-modular",
    "output": "experiments/results/main-workloade-ratio-sweep-2m21.csv",
    "log_dir": "experiments/logs/main-workloade-ratio-sweep-2m21",
    "duration": 10,
    "warmup": 10,
    "keys": 2_097_152,
    "txns": 10_000,
    "ops": 10,
    "threads": [1, 2, 4, 6, 8, 16, 32, 64],
    "seed": 8,
    "order": 128,
    "leaf_keys": [],
    "tpcc_items": 5,
    "max_attempts": 1000,
    "wait_timeout_ms": 5000,
    "lock_budget": 16384,
    "zipf_values": [0.5],
    "hotspot_data_fractions": [0.2],
    "hotspot_opn_fractions": [0.8],
    "workloads": ["ycsb-e"],
    "protocols": [
        "lomet-krl",
        "graefe-modes",
        "precision-lock",
        "aries-kvl",
        "deneva-single-range-lock",
        "deneva-double-range-lock",
    ],
    "wait_policies": ["no-wait"],
    "insert_placements": ["hot-unique"],
    "scan_proportions": [0.95, 0.80, 0.70, 0.60, 0.50],
    "ranges": [100],
    "buckets": [64],
    "default_bucket": 64,
    "request_distribution": "zipfian",
    "ycsb_unique_keys": 1,
    "key_lock_table": "generic",
    "named_fast_locks": True,
    "precision_lock_table": "generic",
}
