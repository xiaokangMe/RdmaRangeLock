# YCSB-E 主矩阵分析与 10s 重放语义

日期：2026-12-06
仓库：`RdmaRangeLock`，分支 `rdma-deepseek`
实验：官方 YCSB-E，6 个主协议，theta 0–1.5，线程 1–64，10 秒预热 + 10 秒测量，seed=8

## 当前修复状态（2026-12-06）

此前主矩阵在 10 秒测量窗口内循环同一份有限 trace，窗口内并没有持续生成新事务。这个语义不符合本项目需要的官方 YCSB-E 持续压测口径，旧矩阵 TPS、插入后索引规模、扫描行数以及据此得出的协议排序都不能作为正式结论，必须重跑。

本轮正式比较范围收敛为六种协议：ARIES/KVL、Deneva single-range、Deneva double-range、Lomet KRL、Graefe prior-key 和 Precision Locks。矩阵脚本只允许选择这六种，其他协议暂不进入本轮对比。

当前代码已改为持续生成新事务：

- 每个事务仍是单操作，按配置比例生成 Scan 或 Insert。默认比例为 95% / 5%，扫描长度在 1–100 均匀采样。
- 所有 measured 官方 YCSB-E 都走运行时生成器。warmup 与 measurement 共用同一个生成器；按时长运行时持续到截止时间，按事务数运行时为每个事务重新生成请求，不回放有限 trace。
- 每笔请求在事务到来时按 seed 与递增事务号直接生成，不读取预生成 trace；当前已提交键空间随已提交 Insert 扩展，不用固定长度的 trace 或人为估算的插入上限。
- Insert 并行预留互不重复的候选键；提交成功后才发布该键并供后续扫描采样。连续确认序号只跨越连续提交的键，较晚提交的键也会立即进入扫描可见集合；回滚或重试耗尽会释放候选键，未提交键不会进入扫描生成器。
- 已确认插入键通过有序增量集合维护，不再在每次 Insert 后复制完整键快照。
- ARIES/KVL、Deneva single/double 适配器以及通用事务执行器均接入该生成器。KRL/Graefe 每笔事务根据当前 B+ 树邻键重新生成 key/gap 锁计划，Precision Locks 按每笔新扫描范围生成谓词锁。所有 measured 官方 YCSB-E 都不走预构建 compact 静态锁目录，避免动态插入键缺少锁资源。JSON/矩阵结果增加 `transaction_source=generated-stream` 标记。

本轮按要求只做静态代码核对，没有运行构建、冒烟、压力或性能实验。修复后的结果尚未生成，下面的历史数字与分析均保留作问题记录，不应引用为新实现的性能结论。

## 1. 实验设置

- 负载：official YCSB-E，1 op/txn，95% scan / 5% insert，`maxscanlength=100`，ScrambledZipfian。
- 协议：
  - `precision-lock`
  - `aries-kvl`
  - `lomet-krl`
  - `graefe-modes`（Graefe 正交 prior-key）
  - `deneva-single-range-lock`
  - `deneva-double-range-lock`
- 矩阵：6 协议 × 9 theta × 8 线程 = 432 个 case，全部 `matrix_status=complete`，没有硬错误。
- 结果：`experiments/results/main-workloade-theta-thread-matrix.csv`
- 日志：`experiments/logs/main-workloade-theta-thread-matrix/`

theta 取中位数的 committed TPS：

| 协议 | 1T | 8T | 32T | 64T |
|---|---:|---:|---:|---:|
| precision-lock | 457,689 | 167,290 | 46,080 | 30,185 |
| aries-kvl | 33,113 | 18,670 | 4,870 | 4,284 |
| lomet-krl | 7,190 | 390 | 176 | 131 |
| graefe-modes | 7,192 | 332 | 174 | 139 |
| deneva-single-range-lock | 122,683 | 235,141 | 232,457 | 250,898 |
| deneva-double-range-lock | 25,181 | 34,175 | 39,726 | 48,846 |

## 2. 历史问题记录：有限 trace 重放污染了 Deneva 结果（已在代码中修正）

“10 秒预热 + 10 秒测量”只是时间窗口，不决定窗口内执行的是新事务还是同一批事务。

当前模块化 runner 在 `duration>0` 时仍然只生成一次固定 trace（10k 笔），然后在窗口内循环这份 trace：

- `src/txn/policy_workload.cpp`：`trace.transactions()[i % total]`
- `src/system/standalone/leaf_range_kvl_adapter.cpp`：`pos += c.threads; if (pos >= trace.size()) pos = id;`

因此 10 秒内 Deneva 反复执行同一批 10k 事务，包括同一批 500 个 insert key。

`leaf::Index::insert` 对“同一个 key、新的 RID”的处理是追加一条 `RidValue`，不是覆盖：

- `src/concurrency_control/leaf_range_kvl/leaf_range_kvl.cpp` 的 `insert`：
  - 按 key 找到 cluster；
  - 按 RID 找位置；
  - 如果 RID 不存在，分配新的 `RidLock` 并插入一条新 RID。

Deneva adapter 每次重放 insert 都用新的 `rid_base`，所以同一个 key 每轮都会多一条 RID。scan 会把同一个 key 的多条 RID 都返回。

### 直接证据

| 协议，1T，theta=0 | scans | rows | 平均 rows/scan |
|---|---:|---:|---:|
| precision-lock | 4,380,653 | 227,093,345 | **51.8** |
| deneva-single | 1,159,692 | 1,025,954,712 | **884.9** |

官方 E 的扫描长度是 1–100，平均约 50；precision 的 51.8 符合预期，Deneva 的 884.9 说明扫描返回了大量重复 RID。

另一个证据是 1 秒 smoke：Deneva single 从 1,000 个初始 key 增长到 `final_size=34,864`，增长量等于 1 秒内执行的 insert 数；10 秒会增长到几十万。索引规模不是稳态。

### 与旧结果的区别

| 实验 | 时间窗口 | 事务来源 |
|---|---|---|
| 1117 分支官方 E theta/order | `duration=0` | 生成 10k 笔，执行一遍 |
| Deneva 的 10s/10s | 10s + 10s | 生成器继续产生新事务，insert key 递增 |
| 当前模块化主矩阵 | 10s + 10s | 同一份 10k trace 循环 |

旧的非模块化官方 E 扫描是固定 trace；Deneva 的 10s/10s 是在窗口里继续生成新事务。当前模块化主矩阵把“10s 窗口”和“固定 trace 循环”组合在一起，才出现重复 RID。

所以问题不是 10s/10s 本身，而是：

1. 固定 10k trace；
2. `duration>0` 时循环同一份 trace；
3. Deneva 的 `insert` 对同一个 key 的新 RID 追加，而不是 upsert。

## 3. 基于旧矩阵的历史分析（数据作废，修复后待重测）

### 3.1 为什么偏斜率升高性能几乎不变

当前 official E 是 1 op/txn、95% scan、5% insert。scan 拿的是 S 锁：

- `precision-lock`：一条范围 predicate S 锁，scan 之间 S-S 兼容。
- `deneva`：叶 S 锁，scan 之间 S-S 兼容。
- `lomet-krl` / `graefe-modes`：scan 拿 S 锁，但每个 key 都要做 plan/lock。
- `aries-kvl`：page latch + next-key S 锁。

高 theta 让 scan 集中到少数热 key，但**读读不冲突**；唯一的写是 5% insert，而 insert 的 key 序列和 theta 无关。因此高偏斜主要增加共享读，不会像读写混合负载那样把性能打崩。

旧的非模块化结果如果是在 legacy Deneva 10-op trace 或 ordered zipf 上跑的，事务更长、热 key 连续，才会出现高偏斜崩溃。现在的 official E 是 1 op/txn + ScrambledZipfian，不是同一个负载口径。

`aries-kvl` 是唯一表现出“高偏斜下降”的协议：64T 下 theta 0 约 4,276 TPS，theta 1.5 约 3,166 TPS，因为 page latch/next-key 路径对热页更敏感。

### 3.2 为什么 KRL/Graefe prior-key 最差，和 2012 年 K 论文趋势不一致

`src/txn/policy_workload.cpp` 的 classic 分支，每个 range scan 要：

1. `observe_keys` 读一遍邻居；
2. `scan_range_into` 完整扫一遍；
3. `key_plan` 为每个观察到的 key 生成锁请求；
4. `acquire_key_plan` 逐 key 加锁；
5. 再 `observe_keys` 校验；
6. 再 `scan_range_into` 读第二遍。

一次 scan 做了两遍扫描 + 逐 key 锁计划 + 重校验。`precision-lock` 只加一条范围 S predicate 锁，`deneva` 只加叶 S 锁。这个实现开销把 KRL/Graefe 的 1T 吞吐压到约 7k，而 precision 是 458k。

2012 年 K 论文的 6 线程数字不能直接对比：硬件、key 数、读写比例、测量窗口都不同；论文的 prior-key 最优通常是在它的 point/update 负载和它的锁管理器下得到的。当前 95% 长范围扫描把 per-key 锁计划的开销放大了，所以排序反转不代表论文错，而是实现路径和负载不匹配。

64T 下 KRL/Graefe 的 `aborted` 远大于 `committed`（约 10k 中止 vs 1k 提交），说明它们先被锁表/重校验的争用打崩，theta 的影响被掩盖了。

### 3.3 为什么 Deneva 高偏斜反而升高

有两层原因，第二层是当前结果被污染的根因：

- **S-S 兼容 + cache 局部性**：高 theta 让 scan 集中在少数热 key/叶，多个读者共享叶 S 锁，不冲突；热叶在缓存里反复命中，吞吐可能上升。这是 Deneva single 的正常现象，不是“竞争一个叶页”。
- **重复 RID 膨胀**：同一份 trace 重放，insert 反复追加同一 key 的新 RID；scan 返回的行数随运行时间增长，而且热范围里重复 RID 的数量不同，导致高 theta 的曲线不是稳态。885 行/scan 就是证据。
- double 比 single 低是合理的：每个扫描行都多一次行 S 原子操作，scan-heavy 负载下主要是额外开销；double 的高 theta 上升同样混入了重复 RID 和缓存因素。

### 3.4 64T double 在 theta=1.1 崩掉，正常吗

不正常，也不像真实趋势：

- theta 0.9：49,141 TPS，`scans=467,973`
- theta 1.1：6,251 TPS，`scans=59,494`
- theta 1.3：67,712 TPS，`scans=643,845`

邻居都正常，只有 1.1 低了约 10 倍。这是单次运行的离群点，可能是 64 线程调度抖动、锁队列/livelock，或某个热叶的临时 convoy。要确认，至少要用 seed 9/10 或三次重复重跑 theta 0.9/1.1/1.3。当前每个点只有 seed 8，不能把它当成偏斜率效应。

“所有线程数都是偏斜率越高性能越好”也不成立：`precision` 基本平，`aries` 高偏斜下降，KRL/Graefe 噪声大且高线程崩溃；只有 Deneva 呈现上升，而且被重复 RID 污染。

### 3.5 幻读防护

按算法和现有 contract 测试，主协议都能防幻读：

| 协议 | 防护方式 | 测试/证据 |
|---|---|---|
| `precision-lock` | 范围 predicate S 锁，insert X 落在 predicate 内会冲突 | `test/precision_contract.h`、`test/locking_paper_contract.h` |
| `aries-kvl` | `open`/`next` 对 stop 边界 key 加 S 锁并持有到 commit；insert 需要 KVL | `src/concurrency_control/aries_kvl/aries_kvl.cpp` 的 `next` 在 `stopped()` 之前对 `found.name` 加 `Duration::Commit` 的 S 锁；没有独立 phantom 测试，建议补 |
| `lomet-krl` | `key_plan` 覆盖真实邻居 key/gap，空树/空区间也有保护 | `test/classic_range_contract.h`、`test/composite_range_test.cpp` |
| `graefe-modes` | Graefe key/gap 模式，空 Lomet/Graefe phantom 测试 | `test/composite_range_test.cpp` |
| `deneva-single` | adapter 用 `Strict2PL`，scan 持有叶 S 到 commit，insert 要叶 X | `test/leaf_range_kvl_test.cpp::strict_2pl_phantom` |
| `deneva-double` | 叶 S/X 仍然覆盖幻读；行 X 只是更细的记录冲突 | 同上，double 额外持有行 S/X |

注意：

- `record-2pl` 不防幻读，测试里明确写了 “record-only baseline retains phantom window”；它不在主实验六个协议里。
- Deneva 的 `Strict` / `ReadCommitted` 模式不保证同样的幻读防护；当前 adapter 固定 `Strict2PL`，所以实验口径下是防住的。
- 当前 10s 重放的重复 RID 不是幻读，它是同一个 key 的多条记录；这是 benchmark 重放语义问题，不是隔离级别问题。

## 4. 建议的修复顺序

1. **修计时重放语义**
   - 10s 窗口内继续产生新事务，insert key 继续递增，而不是循环同一份 10k trace。
   - 或者把重复 key 的 insert 当作 upsert，不再追加 RID。
   - 前者更接近官方 YCSB-E；后者改动小，但重复周期里 insert 实际变成 update。

2. **重跑主矩阵**
   - 修完重放后重跑 6 协议矩阵。
   - 64T theta=1.1 用 seed 9/10 或三次重复，确认是否是离群点。

3. **KRL/Graefe 的论文对比**
   - 如果要把 2012 年 K 论文的 KVL/KRL/prior-key 趋势作为目标，需要用论文的 point/update 负载，或把逐 key plan + 双扫描路径优化掉。
   - 当前结果测的是实现开销，不是论文算法。

4. **补幻读测试**
   - `aries-kvl` 目前没有独立的 phantom 测试，建议补一个范围扫描 + 边界插入的 contract。
   - 可加一个统一的端到端 phantom 测试，覆盖 6 个主协议。

## 5. 代码索引

- 官方 E 生成：`src/workload/official_ycsb_e.cpp`、`include/workload/workload.h`
- duration 语义：`include/workload/workload.h` 的 `duration_seconds` 注释
- 计时循环：`src/txn/policy_workload.cpp`、`src/system/standalone/leaf_range_kvl_adapter.cpp`
- Deneva 索引/insert：`src/concurrency_control/leaf_range_kvl/leaf_range_kvl.cpp`
- classic KRL/Graefe 路径：`src/concurrency_control/key_range/key_range_plan.h`、`src/txn/policy_workload.cpp`
- ARIES/KVL：`src/concurrency_control/aries_kvl/aries_kvl.cpp`
- 幻读测试：`test/classic_range_contract.h`、`test/composite_range_test.cpp`、`test/precision_contract.h`、`test/leaf_range_kvl_test.cpp`

## 6. 结论

当前 10s/10s 主矩阵的硬错误为 0，但 Deneva 的曲线被固定 trace 循环 + 重复 RID 膨胀污染，不能直接用于“高偏斜性能”结论。precision 和 KRL/Graefe 的 key 数基本稳定，但仍然是同一份 trace 的计时重放。要得到正式的 10s/10s 对比，必须先改成“窗口内持续生成新事务”，或者明确采用 upsert 语义，然后重跑。
