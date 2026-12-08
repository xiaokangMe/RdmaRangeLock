# 六协议矩阵口径差异对照（作废矩阵 vs 2026-12-08 优化后矩阵）

日期：2026-12-08
仓库：`/home/dell/RDMARange/RdmaRangeLock`，分支 `rdma-deepseek`
目的：给出两份 432-case 六协议矩阵的**可核对口径差异**，避免论文/报告中把作废数据当基线。

## 0. 一句话结论

旧矩阵（`main-workloade-theta-thread-matrix.csv`，2026-12-05）与 2026-12-08 矩阵**不是同一个实验**：

- 旧：固定 10k trace 循环 + **只有 1 万键**的键空间 + 重复 Insert 追加 RID（scan 返回 118–1577 行）；
- 新：`generated-stream` 持续生成 + **2^21 = 2,097,152 键** + 每事务 1 个操作 + scan 稳定 50.5 行。

三条中任意一条成立，TPS 就不可比；三条同时成立，旧矩阵只能作为"问题记录"，不能作为性能结论或优化基线。

## 1. 矩阵身份与表结构

| 项 | 旧矩阵（作废） | 新矩阵（2026-12-08） |
|---|---|---|
| 结果文件 | `experiments/results/main-workloade-theta-thread-matrix.csv` | `experiments/results/main-workloade-six-protocols-2m21-opt.csv` |
| 生成时间 | 2026-12-05 14:29 | 2026-12-08 |
| case 数 | 432（6 协议 × 9 theta × 8 线程） | 432（同结构） |
| 完成状态 | 432 complete | 432 complete，`incomplete_cases=0` |
| 列数 | 328 | 330 |
| 新增列 | — | `trace_transaction_source`、`configured_transaction_count` |
| 硬错误 | `matrix_status` 全 complete | `failed_transactions` / `lock_errors` / `lock_release_failures` 全矩阵最大值均为 0 |
| 二进制 | 优化前的 named-fast（64 槽定长表） | 优化后的活锁集合索引 |

## 2. 字段级对照（决定口径的 14 个字段）

| 字段 | 旧矩阵取值 | 新矩阵取值 | 含义 |
|---|---|---|---|
| `trace_transaction_source` | **（空，列不存在）** | `generated-stream` | 是否走 `OfficialYcsbEStream` 按需生成 |
| `trace_key_count` | **10,000** | **2,097,152** | 键空间规模 |
| `trace_transaction_count` | **10,000** | （空） | 固定 trace 的事务数；空表示无固定 trace |
| `configured_transaction_count` | （空） | `10000` | 仅为配置字段，不代表窗口内实际事务数 |
| `trace_operations_per_transaction` | 1 | 1 | 每事务操作数（YcsbE 恒为 1） |
| `ycsb_insert_behavior` | `official-hashed-sequence` | `official-hashed-sequence` | Insert 键生成方式 |
| `trace_key_scale` | 1 | 1 | 键编码缩放 |
| `trace_scan_semantics` | `sorted-key-count-limited` | `sorted-key-count-limited` | 扫描语义 |
| `trace_request_distribution` | `zipfian` | `zipfian` | 偏斜分布 |
| `coordination` | `native-local-state` | `native-local-state` | 协调方式 |
| `isolation_semantics` | `strict-2pl` | `strict-2pl` | 隔离语义 |
| `metrics_schema` | 2 | 2 | 指标 schema 版本 |
| `matrix_status` | complete | complete | 单 case 状态 |
| `trace_zipf_theta` / `threads` | 0–1.5 / 1–64 | 0–1.5 / 1–64 | 自变量网格一致 |

结论：**自变量网格、隔离语义、Insert 行为一致；变的是事务来源与键空间**，这正是 2026-12-06 文档判定旧矩阵作废的原因。

## 3. 派生指标对照（theta=0.7 单点，同协议同线程）

`rows/scan` = `rows_found / range_reads`；`index_entries_final` = 测量结束时索引条目数；`scans` = 10s 内扫描次数。

| 协议 | 线程 | 旧 TPS | 旧 rows/scan | 旧 index_entries | 新 TPS | 新 rows/scan | 新 index_entries |
|---|---:|---:|---:|---:|---:|---:|---:|
| lomet-krl | 1 | 7,134 | 51.9 | **10,476** | 48,847 | 50.5 | **2,146,176** |
| lomet-krl | 8 | 382 | 50.0 | 10,359 | 68,740 | 50.5 | 2,166,016 |
| graefe-modes | 1 | 7,093 | 51.8 | 10,476 | 48,978 | 50.5 | 2,146,319 |
| graefe-modes | 8 | 326 | 49.9 | 10,290 | 73,993 | 50.5 | 2,171,241 |
| precision-lock | 1 | **456,095** | 51.8 | 10,476 | 74,439 | 50.5 | 2,172,309 |
| precision-lock | 8 | 171,247 | 51.8 | 10,476 | 171,816 | 50.5 | 2,269,713 |
| aries-kvl | 1 | 33,113 | **198.0** | 46,830 | 30,173 | 50.5 | 2,127,314 |
| aries-kvl | 8 | 18,811 | **117.8** | 27,794 | 18,223 | 50.5 | 2,115,601 |
| deneva-single | 1 | 123,152 | **872.9** | 199,667 | 70,077 | 50.5 | 2,168,081 |
| deneva-single | 8 | 235,141 | **1,576.9** | 363,535 | 254,256 | 50.5 | 2,360,781 |
| deneva-double | 1 | 25,181 | **255.9** | 56,204 | 50,905 | 50.5 | 2,148,521 |
| deneva-double | 8 | 35,863 | **261.3** | 59,741 | 191,104 | 50.5 | 2,290,113 |

三处不可比，逐条给证据：

1. **键空间差 210 倍**：旧矩阵 `trace_key_count=10000`、`index_entries_final≈10,476`，整棵树常驻 cache；新矩阵 2.14M 条目。
   这直接解释了 precision-lock 旧 1T 的 456k TPS（2.3 µs/事务）：不是协议快，是数据全在 cache 且 trace 在循环。
2. **重复 RID 膨胀**：旧矩阵 deneva-single 872.9 / deneva-double 255.9 / aries 198.0 行每 scan，而 scan 长度是 1–100、期望 ≈50。原因是同一份 10k trace 在窗口内循环执行 Insert，`leaf::Index::insert` 对同 key 追加新 RID（见 `docs/workloade-main-matrix-analysis-2026-12-06.md` 第 2 节）。
   新矩阵全部协议稳定 50.5 行/scan。
3. **事务来源不同**：旧矩阵没有 `trace_transaction_source` 列，即未接入 `OfficialYcsbEStream`；新矩阵显式 `generated-stream`，且 `trace_transaction_count` 为空（不循环固定 trace）。

## 4. 九 theta 平均 TPS 对照（仅示差异幅度，不作结论）

| 协议 | 旧 1T | 新 1T | 旧 8T | 新 8T | 旧 32T | 新 32T |
|---|---:|---:|---:|---:|---:|---:|
| lomet-krl | 7,220 | 49,747 | 386 | 67,360 | 176 | 13,890 |
| graefe-modes | 7,213 | 49,807 | 319 | 72,498 | 172 | 19,698 |
| precision-lock | 459,774 | 76,035 | 161,711 | 171,148 | 46,070 | 40,776 |
| aries-kvl | 34,082 | 30,720 | 17,194 | 18,045 | 4,843 | 4,762 |
| deneva-single | 131,083 | 72,443 | 240,918 | 256,144 | 244,432 | 61,860 |
| deneva-double | 26,522 | 53,512 | 36,001 | 197,754 | 42,428 | 144,818 |

**这张表不能读成"性能升降"**：旧列的键空间只有 1 万、scan 行数被重复 RID 放大，两个方向的偏差同时存在（precision 被高估、deneva-double 被低估）。
唯一可做的合法比较是同一二进制、同一 `generated-stream` 口径的前后对比，见第 5 节。

## 5. 可引用的对比：lomet/graefe 的优化前后

基线矩阵 `experiments/results/main-workloade-krl-prior-2m21-fast.csv`（同样是 `generated-stream`、2^21 键、1 op/txn，只是锁表是优化前实现）：

| | 优化前 | 优化后 | 变化 |
|---|---:|---:|---|
| lomet-krl 1T | 37,918 | 49,747 | +31% |
| lomet-krl 8T | 14,400 | 67,360 | 4.7× |
| graefe-modes 1T | 38,293 | 49,807 | +30% |
| graefe-modes 8T | 14,019 | 72,498 | 5.2× |

其余四个协议（precision / aries / deneva-single / deneva-double）在 `generated-stream` 口径下**没有优化前基线**，本矩阵是它们在官方口径下的第一份数据。

## 6. 引用规范（照做就不会混用）

一份矩阵 CSV 只要满足以下任一条，就**不得**与本矩阵并列：

- `trace_transaction_source` 为空或不为 `generated-stream`；
- `trace_key_count < 2_097_152`（旧矩阵为 10,000）；
- `rows_found / range_reads > 100`（超出 scan 长度上限，说明重复条目）；
- `index_entries_final` 远小于 2^21（说明键空间被 trace 限死）。

一条命令自检：

```bash
python3 - <<'PY'
import csv, sys
p = sys.argv[1] if len(sys.argv) > 1 else "experiments/results/main-workloade-six-protocols-2m21-opt.csv"
rows = [r for r in csv.DictReader(open(p)) if r.get("matrix_status") == "complete"]
f = lambda r, k: float(r.get(k) or 0)
bad_src = {r.get("trace_transaction_source", "") for r in rows}
bad_keys = min(f(r, "trace_key_count") for r in rows)
worst_scan = max(f(r, "rows_found") / max(1.0, f(r, "range_reads")) for r in rows)
min_index = min(f(r, "index_entries_final") for r in rows)
print("source:", bad_src, "| min key_count:", bad_keys,
      "| max rows/scan:", round(worst_scan, 1), "| min index entries:", int(min_index))
print("VERDICT:", "OK" if bad_src == {"generated-stream"} and bad_keys >= 2097152
      and worst_scan <= 100 and min_index >= 2000000 else "REJECT")
PY
```

## 7. 复现

```bash
# 新矩阵（唯一配置入口，脚本无参数即可跑满 432 case）
cd /home/dell/RDMARange/RdmaRangeLock
./scripts/run_local_matrix.py

# 出图
python3 scripts/plot_six_protocols_2m21.py
# -> experiments/figures/main-workloade-six-protocols-2m21-opt/
```

配置见 `scripts/run_local_matrix.py::make_matrix_config()`：`keys=2_097_152`、`threads=[1,2,4,6,8,16,32,64]`、`zipf_values=[0..1.5]`、`duration=10`、`warmup=10`、`protocols` 为六协议列表、`named_fast_locks=True`。
