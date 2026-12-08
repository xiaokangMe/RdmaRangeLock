# 六协议全矩阵配置交接（2026-12-08，hot-unique）

> 一句话：在 `.66` 上跑 YCSB-E 95/5、插入落在热点键邻域（键唯一）、六协议 × 8 档线程 × 9 个 θ 的 432 case 矩阵。
> 配置的唯一入口是 `scripts/run_local_matrix.py::make_matrix_config()`，本文件是它的快照、逐字段解释与验收口径。

---

## 0. 运行前提

| 项 | 值 |
|---|---|
| 机器 | `ssh dell@10.102.35.66` |
| 仓库 | `/home/dell/RDMARange/RdmaRangeLock` |
| 分支 / HEAD | `rdma-deepseek` / `893605e`（已推送 `origin`） |
| 构建目录 / 目标 | `build-modular` / `rrl_workload_runner` |
| 构建命令 | `cmake --build build-modular --target rrl_workload_runner -j 32` |

**二进制必须比 `include/workload/workload.h` 新**——95/5 的比例是编译期常量，头文件改了不重建会跑出上一次的比例。

---

## 1. 配置快照

```python
def make_matrix_config() -> dict:
    """唯一的默认矩阵配置；直接编辑这里即可改变实验，运行时不带 CLI 参数。"""
    return {
        "name": "main-workloade-six-protocols-2m21-hotuniq",
        "build": "build-modular",
        "output": "experiments/results/main-workloade-six-protocols-2m21-hotuniq.csv",
        "log_dir": "experiments/logs/main-workloade-six-protocols-2m21-hotuniq",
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
        "insert_placements": ["hot-unique"],
        "ranges": [100],
        "buckets": [64],
        "default_bucket": 64,
        "request_distribution": "zipfian",
        "ycsb_unique_keys": 1,
        "key_lock_table": "generic",
        "named_fast_locks": True,
        "precision_lock_table": "generic",
    }
```

---

## 2. 矩阵构成与顺序

- **432 case** = 6 协议 × 8 档线程 × 9 个 θ（policy / bucket / placement 各 1 档）。
- 每 case：`warmup 10s`（不计入）+ `duration 10s`（测量窗口）。**事务数是结果不是设定值**：`--txns 10000` 只在固定 trace 模式生效，官方流一直发到时间结束。上一份同口径矩阵实测每 case 3.4 万 ~ 270 万事务。
- 展开顺序：**线程在外层**（1→64），同一线程块内按"协议外层、θ 内层"（每协议 9 行）。
- 标签格式：`{序号:04d}-ycsb-e-{cc}-{profile}-t{threads}-b{bucket}-{wait_policy}`；放置非 `hashed-sequence` 时追加 `-ip-hot-unique`。
- CSV 元数据列：`matrix_case`、`matrix_insert_placement`、`matrix_zipf`、`matrix_bucket`、`matrix_wait_policy`、`matrix_leaf_keys`、`matrix_order`，另有 runner 自报的 `trace_transaction_source` / `trace_operations_per_transaction` / `trace_key_count`。

---

## 3. 配置键 → 命令行映射

| 配置键 | 生成的参数 | 作用范围 |
|---|---|---|
| `keys` / `txns` / `ops` | `--keys` / `--txns` / `--ops` | 全部 |
| `threads` / `zipf_values` / `buckets` / `ranges` | `--threads` / `--zipf` / `--bucket` / `--range` | 全部 |
| `duration` / `warmup` / `seed` | `--duration` / `--warmup` / `--seed` | 全部 |
| `request_distribution` / `ycsb_unique_keys` / `order` | `--request-distribution` / `--ycsb-unique-keys` / `--order` | 全部 |
| `hotspot_data_fractions` / `hotspot_opn_fractions` | `--hotspot-data-fraction` / `--hotspot-opn-fraction` | 全部 |
| `wait_policies` | `--wait-policy` + `--max-attempts` / `--wait-timeout-ms` / `--lock-budget` | **除 `cc=none` 外全部协议**（含 `aries-kvl`） |
| `key_lock_table` | `--key-lock-table` | 仅 `lomet-krl`、`graefe-modes`（及 next-key/gap-lock/prior-key） |
| `named_fast_locks` | `--named-fast-locks 1` | 仅 `lomet-krl`、`graefe-modes` |
| `precision_lock_table` | `--precision-lock-table` | 仅 `precision-lock` |
| `insert_placements` | `--insert-distribution` | 全部（值为 `hashed-sequence` 时不传） |

**分流规则有硬约束**：adapter（`aries-kvl` / 两个 `deneva`）收到 `--key-lock-table` 或 `--named-fast-locks` 会直接以 invalid configuration 拒绝；`precision-lock` 也不接受这两个参数。改脚本时不要把这些参数发给全部协议。

---

## 4. 负载语义（三条必须知道）

### 4.1 95% 范围读 / 5% 插入是编译期常量

`include/workload/workload.h:51`：

```cpp
double scan_proportion{0.95}, insert_proportion{0.05};
```

改比例必须改这一行 + 重建。`"ops": 10` 对官方流**无效**：`workload_operations_per_transaction()` 对 `YcsbE` 恒返回 1，CSV 里 `trace_operations_per_transaction=1` 就是证据。

### 4.2 `hot-unique` 的定义

实现只有一处：`include/workload/insert_placement.h` 的 `place_insert()`，调用点是 `src/workload/official_ycsb_e.cpp:259`。语义：

1. 用与扫描相同的 zipf 分布抽一个 hot rank；
2. 映射为物理键 `ycsb_string_order_key(hot)`；
3. 该键已被占用 → **向右**找第一个空闲物理键（上限 `kMaxInsertAdvance = 4096` 步）；
4. 超限则回落到顺序 frontier（`next_insert_key`）。

结果：**键唯一、`rows/scan` 保持 50.5、插入落在热叶内**。六个执行器无需任何改动——它们只看到 `Operation{kind, key, end_key}`。

### 4.3 为什么本矩阵不用 `hot-duplicate`

`hot-duplicate` 直接插在热键上、由存储追加重复 RID。实测（`.66`，8 线程，10s+10s，机器空闲）：

| 协议 | θ | 放置 | TPS | rows/scan | 每次扫描的行锁取锁数 |
|---|---:|---|---:|---:|---:|
| deneva-double | 0.9 | hashed | 187,920 | 50.50 | 50.50 |
| deneva-double | 0.9 | hot-duplicate | 173,654（−7.6%） | **53.77（+6.5%）** | **53.76（+6.5%）** |
| lomet-krl | 0.9 | hashed | 34,854 | 50.43 | `lock_acquires/txn` = 49.0 |
| lomet-krl | 0.9 | hot-duplicate | 51,954 | **50.44（不变）** | **49.0（不变）** |

原因是结构性的：deneva 的每行一把 `RidLock`，多返回一行就多一次取锁；policy 路径（lomet/graefe/precision）按 key 生成锁单元，重复 RID 不产生新单元。同一份负载只有一类协议付代价 → 横评不公平，因此 `hot-duplicate` 只能作为独立的"同键多 RID"语义实验，不进横评矩阵。

---

## 5. 启动

```bash
cd /home/dell/RDMARange/RdmaRangeLock
mkdir -p experiments/logs/main-workloade-six-protocols-2m21-hotuniq
setsid nohup ./scripts/run_local_matrix.py \
  > experiments/logs/main-workloade-six-protocols-2m21-hotuniq/campaign.out 2>&1 < /dev/null &
```

- **不要带任何 CLI 覆盖**：默认即全量 432 case。
- 先确认 `./scripts/run_local_matrix.py --dry-run` 输出 `cases=432`。
- 预计 **约 3 小时**（432 × ~22 秒 + 启动开销）。
- 进度：`tail -f experiments/logs/.../campaign.out`；状态：该目录下 `campaign.json`（`status` / `completed_cases` / `incomplete_cases` / `config_sha256`）。

---

## 6. 断点续跑

脚本启动时读已有 CSV 的 `matrix_case`，命中的 case 打印 `skipped-existing` 并跳过。所以：

- 中断后重跑同一条命令即续跑；
- 想整份重跑，**先删 CSV**（`rm experiments/results/main-workloade-six-protocols-2m21-hotuniq.csv`），否则会沿用旧行。

---

## 7. 跑完的自检

```python
import csv, statistics as st
p = 'experiments/results/main-workloade-six-protocols-2m21-hotuniq.csv'
rows = list(csv.DictReader(open(p)))
f = lambda r, k: float(r.get(k) or 0)

print('rows', len(rows), 'expect 432 ->', len(rows) == 432)
print('incomplete', sum(1 for r in rows if r.get('matrix_status') != 'complete'))
for k in ('failed_transactions', 'lock_errors', 'lock_release_failures'):
    print(k, 'max', max(f(r, k) for r in rows))
print('placements', {r['matrix_insert_placement'] for r in rows})
print('source', {r['trace_transaction_source'] for r in rows})
print('ops/txn', {r['trace_operations_per_transaction'] for r in rows})
print('rows/scan median', round(st.median(
    [f(r, 'rows_found') / max(1.0, f(r, 'range_reads')) for r in rows]), 2))
policy = [r for r in rows if r['cc'] in ('lomet-krl', 'graefe-modes')]
print('lock_acquires/txn median（仅 lomet/graefe）', round(st.median(
    [f(r, 'lock_acquires') / max(1.0, f(r, 'transactions')) for r in policy]), 1))
```

**硬判据**：

| 判据 | 期望 |
|---|---|
| 行数 | 432，且 `matrix_status` 全 `complete` |
| `failed_transactions` / `lock_errors` / `lock_release_failures` | 全矩阵最大值 **0** |
| `trace_transaction_source` | `generated-stream` |
| `trace_operations_per_transaction` | 1 |
| `matrix_insert_placement` | 只有 `hot-unique` |
| `rows/scan` 中位数 | **约 50.5**（若显著大于 55，说明插入产生了重复记录，放置没生效） |
| `lock_acquires/txn`（lomet/graefe） | **约 49**（变了说明 `key_plan` 生成的锁单元数变了，与前一份矩阵不可比） |

---

## 8. 出图

```bash
python3 scripts/plot_six_protocols_2m21.py \
  experiments/results/main-workloade-six-protocols-2m21-hotuniq.csv \
  experiments/figures/main-workloade-six-protocols-2m21-hotuniq
```

产出 `six-thread-{1,2,4,6,8,16,32,64}.png`、`six-overview.png`、`six-peak-tps.png`。脚本对缺协议、缺线程、无 complete 行都会降级而不抛异常。

---

## 9. 与其他矩阵的关系

| 文件 | 关系 |
|---|---|
| `main-workloade-six-protocols-2m21-opt.csv` | **可直接对照**：同 keys、同线程/θ 网格、官方 `hashed-sequence` 插入。差异只有插入放置（hashed → hot-unique），可作为"插入局部性"的单变量对照 |
| `main-workloade-krl-prior-2m21-fast.csv` | 仅 lomet/graefe 的优化前基线，官方 hashed 插入，可用于衡量锁表重构收益 |
| `main-workloade-theta-thread-matrix.csv` | **不可比**：`trace_key_count=10000`、固定 trace、`rows/scan` 高达 872（同 key 追加 RID），已被 12-06 文档判定作废 |

口径判据统计见 `docs/matrix-baseline-diff-2026-12-08.md`。

---

## 10. 已知坑

1. **`--warmup 0` 会让 adapter 输出 `"tps":-nan`**，`json` 解析失败、case 判为 incomplete。本配置用 10s，不受影响，改配置时别设 0。
2. **`make_matrix_config()` 是单文件单函数，多个会话会互相覆盖**。上一份 `leaf-keys-low-v2-1t` 的配置已备份到 `experiments/configs/matrix-config-prev-leaf-keys-low-v2-1t.txt`；改之前先 `grep '"name"' scripts/run_local_matrix.py` 确认当前是谁的实验。
3. **`aries-kvl` 的等待/死锁检测是实现选择**，不是论文原文（见 `docs/aries-kvl-paper-reproduction.md`）。它今天才接入统一 `--wait-policy`，三档在小键空间跑通过，但本矩阵只有 `no-wait`。
4. **adapter 与 policy 路径的可观测字段不同**：policy 路径（lomet/graefe/precision）看 `index_entries_final` 与 `lock_acquires/txn`；adapter 看 `rows/scan` 与 `row_*_acquires`。跨路径比较 TPS 可以，比较这些派生指标要先确认口径。
5. **16 线程以上的下降不是协议冲突**：`lock_conflicts` 极小，原因是分片 mutex 排队与结构闩争用，论证见 `docs/krl-prior-named-fast-optimization-2026-12-08.md`。写论文时不要把这条曲线归因为冲突。
6. **`hot-unique` 会让 deneva 掉约 10%**（8 线程 θ=0.9：241.5k → 215.5k），且 `leaf_conflicts` 反而下降——成本在"往热叶插新键"（叶分裂、叶闩排队），不是锁冲突。

---

## 11. 相关文档

- `docs/krl-prior-named-fast-handover-2026-12-07.md`：命名快表的原始方案
- `docs/krl-prior-named-fast-optimization-2026-12-08.md`：锁表实测诊断与两步优化路线
- `docs/matrix-baseline-diff-2026-12-08.md`：新旧矩阵口径差异与自检脚本
- `docs/official-ycsb-e-current-implementation-handover-2026-12-08.md`：官方 YCSB-E 流实现（1 op/txn）
- `docs/aries-kvl-paper-reproduction.md`：ARIES/KVL 复现与"论文语义 vs 工程选择"边界
