"""六协议 hot-duplicate 全矩阵（同键追加重复 RID）。

432 case = 6 协议 x 8 档线程 x 9 个 theta；YCSB-E 95/5，
插入直接落在 zipf 抽到的热键上，由存储追加重复记录（同键多 RID）。
注意：deneva/aries 的 rows/scan 会随重复键上升（每多一行就多一次 RidLock），
lomet/graefe/precision 的扫描按 own_write 去重，rows/scan 不变——跨协议比较 TPS 可以，
比较 rows/scan 与派生指标时必须分路径看。
用法：./scripts/run_local_matrix.py --config experiments/configs/six_protocols_hotdup.py
"""

CONFIG = {
    "name": "main-workloade-six-protocols-2m21-hotdup",
    "build": "build-modular",
    "output": "experiments/results/main-workloade-six-protocols-2m21-hotdup.csv",
    "log_dir": "experiments/logs/main-workloade-six-protocols-2m21-hotdup",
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
        "aries-kvl",
        "deneva-single-range-lock",
        "deneva-double-range-lock",
    ],
    "wait_policies": ["no-wait"],
    "insert_placements": ["hot-duplicate"],
    "ranges": [100],
    "buckets": [64],
    "default_bucket": 64,
    "request_distribution": "zipfian",
    "ycsb_unique_keys": 1,
    "key_lock_table": "generic",
    "named_fast_locks": True,
    "precision_lock_table": "generic",
}
