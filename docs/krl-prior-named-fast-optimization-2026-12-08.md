# KRL/prior named-fast 性能优化交接（2026-12-08）

本文承接 `docs/krl-prior-named-fast-handover-2026-12-07.md`。那份文档讲的是**方案与回归点**，本文只讲**跑完 2^21 全矩阵后的实测诊断与优化路线**。

撰写时间：2026-12-08。所有路径、行号、数据均以 `.66` 上的仓库为准。

## 0. 前提与边界

- 唯一实验机：`dell@10.102.35.66`（64 逻辑核 = 2×16 核 × HT，Xeon Gold 5218）
- 仓库：`/home/dell/RDMARange/RdmaRangeLock`，分支 `rdma-deepseek`，HEAD `05494af`
- 构建：`cmake --build build-modular --target rrl_workload_runner -j 32`（不要全量构建）
- 配置唯一入口：`scripts/run_local_matrix.py::make_matrix_config()`（L33）
- **本次没有改动任何源码**，只新增了一个基准文件（见第 8 节）；两个矩阵是同一个二进制跑出来的

## 1. 矩阵状态与实测数据

fast 矩阵已跑完：`experiments/results/main-workloade-krl-prior-2m21-fast.csv` 共 145 行（1 表头 + 144 case），`campaign.json` 的 `status` 为 `COMPLETE`。
legacy 对照：`experiments/results/main-workloade-krl-prior-2m21.csv`，144/144。

9 个 theta 平均的 TPS：

| 线程 | lomet-krl legacy→fast | graefe-modes legacy→fast |
|---:|---|---|
| 1 | 6,305 → 37,918（6.0×） | 6,312 → 38,293（6.1×） |
| 2 | 3,540 → 44,896 | 2,824 → 45,947 |
| 4 | 1,619 → 49,457 | 713 → 50,255 |
| 6 | 489 → 49,349（100×） | 339 → 48,367（143×） |
| 8 | 398 → **14,400** | 253 → **14,019** |
| 16 | 232 → 9,860 | 155 → 8,410 |
| 32 | 204 → 8,542 | 165 → 6,182 |
| 64 | 171 → 7,524 | 141 → 4,122 |

**4–6 线程是峰值，8 线程断崖（-71%），之后一直在 4–10k 徘徊。**

单线程口径（5 个 theta 平均，`lock_acquires/txn = 49`，即 48 个 KRL 单元 + 1 次插入意图锁）：

| cc | 取锁均值 | 释放均值 | 取锁占事务时间 |
|---|---:|---:|---:|
| lomet-krl | 9.44 µs | 1.23 µs | 37.6% |
| graefe-modes | 4.99 µs（2 次调用） | 1.19 µs | 38.3% |

## 2. 结论一：8 线程掉速不是锁冲突

lomet-krl 按线程数：

| 线程 | TPS | lock_call p50 | 冲突/事务 | conflicts | deadline_aborts |
|---:|---:|---:|---:|---:|---:|
| 6 | 49,516 | 41.6 µs | 0.08% | 4 | 2 |
| 8 | 14,376 | **197 µs** | 0.09% | **130** | 3 |
| 16 | 9,881 | 1,153 µs | 0.09% | 9 | 12 |
| 32 | 8,539 | 3,178 µs | 0.7% | 61 | 22 |
| 64 | 7,537 | 8,166 µs | 0.35% | 27 | 51 |

同期 `lockp50` 涨了 4.7 倍，而冲突只有 130 次（144k 事务的 0.09%）。**0.09% 的冲突率解释不了 3.4 倍的吞吐下降**；`deadline_aborts` 才是 abort 主因（事务在锁里等太久）。

真正的机制是**实现层的假冲突**：分片互斥把 1/16 键空间串行化，而每笔事务一次要拿 48 个单元，两笔事务只要有 1/16 概率落在同分片就互相排队，**与它们的 key 是否重叠无关**。

> 论文提醒：YCSB-E 全程是 S 锁，`lock_conflicts` 本来就该≈0。要展示冲突必须换 YCSB-A/update 或高 hotspot 负载；**不能把 8 线程掉速写成"冲突导致"**，审稿人一查冲突计数就对不上。

## 3. 结论二：三处独立病灶（微基准已隔离）

复现命令见第 8 节。48 单元/事务、持锁 16 µs、纯 S 锁；1 线程 8.71 µs 与真实数据 9.44 µs 吻合，说明基准可信。

| 场景 | 1T | 8T | 16T | 32T | 64T |
|---|---:|---:|---:|---:|---:|
| 64 槽 + 1.6 万名字（表溢出） | 8.85 µs | 20.7 | 168 | 530 | **1,619 µs** |
| 4096 槽 + 1.6 万名字（表装得下） | **2.99 µs** | 13.8 | 40.8 | 327 | **737 µs** |
| 64 槽 + 2M 名字（真实规模） | 8.71 µs | 20.4 | 177 | 573 | 1,766 µs |

**病灶 A：命名槽表溢出。** `kNamedSlots=64`（`include/.../lock_manager.h:83`）×16 分片 = 1024 个位置，而 Lomet KRL 是 per-key 命名（`key_range_plan.h` 的 `add_krl` 每 key 一个单元），2^21 keys → 名字空间 2.1M。且 `used` 永不回收（`lock_manager.h:91` 的注释写明 no tombstones），所以约第 1024 个不同名字之后，`find_named_slot`（`lock_manager.cpp:127/145`）必然空探 64 次返回 nullptr，然后 `insert_legacy`（L229）落进 `shard.range_locks` 向量；之后同分片每个命名锁的 `combine_legacy`（L194）/`conflict_legacy`（L205）都要线性扫这个向量。

**病灶 B：释放是 O(槽数)，不是 O(持有锁数)。** `unlock_all`（L511）对每个 touched 分片遍历全部槽并逐个 holder 比对。实测：4096 槽时 1 线程释放 23.5 µs，64 槽时 0.33 µs —— 与持有多少锁完全无关。

**病灶 C：并发结构本身撑不住。** 表装得下之后（上面第二行），8/16 线程明显好转（崩点从 8 推到 ~24 线程），但 32/64 线程照样崩到 737 µs。来源是分片 mutex 的队列效应 + 全局 `txn_shards_mutex_`（`lock_manager.h:145-146`）：`remember_shards`（L59/64）/`tracked_shards`（L73）/`forget_txn` 在每次 lock/unlock 都要进一次 `unordered_map`，还带 vector 分配与 `std::sort`。

**大槽表不是解法**（已否决）：容量要随键数变、性能随槽数漂移、释放扫描反而更贵（B 行 1 线程 23.5 µs 就是证据）。

## 4. 目标设计：按"活锁"建索引，按"单元"加锁

一句话：**容量由并发度决定（与 keys 无关），保护粒度落到锁单元（不是分片）。**

```cpp
// 固定大小的节点池，容量 = 并发峰值 × 每事务锁数 × 2，与 keys 无关
struct LockNode {
    idx_key_t   name;          // 单元名（dense key）
    txnid_t     owner;
    LockMode    mode;
    LockKind    kind;
    KeyRangeEnt range;
    std::uint32_t bucket_next, bucket_prev;  // 分片桶链
    std::uint32_t txn_next;                  // 本事务侵入链
};
struct Bucket {                   // 固定 2^16 个桶，55 KB 量级
    std::atomic<std::uint32_t> head{0};
    std::atomic<std::uint64_t> state{0};  // {writer:32, readers:16, version:16}
};
```

四条规则：

1. **只索引当前活着的锁**：节点来自池，最后一个 holder 释放即回收。峰值活锁数 = 64×49 ≈ 3.1k，2^16 桶的占用率 5%，桶链长度≈1，命中和冲突都精确（不是哈希假冲突）。
2. **node 双链**：同时挂在"分片桶链"和"本事务侵入链"上。释放沿事务链走，O(#locks)；顺带删掉 `txn_shards_`（`lock_manager.h:145-146`）与全局锁。
3. **每单元原子协议**：S = 读 `state`，无写者则 CAS 加读者；X = CAS 写位。**批量取 48 个单元时不跨单元持有任何互斥量**，所以没有队列、没有 futex 睡眠崖、没有分片假冲突；真冲突只影响那一个单元。桶链的插入/摘除用 per-bucket spinlock，只保护链操作（~20 ns，单桶），不覆盖冲突检查。
4. **未命名意图锁单独一张极小表**：Lomet `IIn/ID/X` 现在靠 `shard_ids()` 的 `all_shards()` 复制到 16 个分片（每笔 insert/delete 拿 16 把 mutex 并保持到提交），改成每分片 16 项的固定数组（或两端点各挂一个条目），这条路径就不再周期性独占所有分片。

可选加速（不作为唯一方案）：名字是稠密整数，若 keys 有上界可以直接用 `vector<uint32_t> head` 按 name 直址，省掉哈希；但内存 ∝ keys，只在确定场景下开。

## 5. 分两步落地

### 第一步：只换数据结构，不动并发模型（低风险，先做）

| 文件 | 改动 |
|---|---|
| `lock_manager.h` L83-108 | 删除 `kNamedSlots/NamedHolder/NamedSlot` 数组；改为节点池 + `Bucket` 数组 + `Pool` 空闲链 |
| `lock_manager.cpp` L122-155 | `named_slot_hash`/`find_named_slot` → `bucket_of(name)` + 桶链查找（命中≈1 节点） |
| `lock_manager.cpp` L215-237 | `insert_named_holder`/`insert_legacy` → `acquire_node()`（池分配）+ 桶链头插 |
| `lock_manager.cpp` L458-560 | `unlock`/`unlock_all` → 沿事务侵入链逐个摘除（含桶链 unlink），O(#locks) |
| `lock_manager.cpp` L59-84 | 删除 `remember_shards`/`tracked_shards`/`forget_txn` 与 `txn_shards_`，改由事务链承担 |
| `lock_manager.cpp` L338 `lock()` | 未命名路径不再扫 `named_slots`，改为查意图锁小表 |

预期：1 线程取锁 9.4 → ~1.5 µs（基线 TPS +40%），8 线程崩点消失，32 线程回到 25k 以上。

### 第二步：换并发模型（中风险，第一步验证通过后再做）

- `lock_named_single`（L250）/`lock_named_batch`（L277）改成 per-unit 原子协议，取消 `std::array<std::unique_lock,16> guards` 跨单元持锁；
- `conflict_named`/`combine_named` 改为读 `Bucket::state` + 遍历桶内节点；
- 保留 no-wait 语义：`AbortConflict` 仍是唯一冲突出口，只是粒度变成单元级。

预期：32/64 线程不再随线程数掉；64 线程每次批量 ≈ 48 × ~30 ns，且完全并行。

## 6. 验收标准与口径

每步都先跑 smoke（**只改 `make_matrix_config()`，不要手拼 CLI**）：`name` 改成 `smoke-opt-<step>`、`threads` 改 `[1,8,32]`、`zipf_values` 改 `[0,0.7,1.5]`、`duration/warmup` 保持 10。

必须同时满足：

- `failed_transactions=0`、`lock_errors=0`、`lock_release_failures=0`
- `lock_conflicts` 与改动前同量级（不应该因为换表结构而变多）
- `lock_acquires/txn` 仍 ≈ 49（单元数不能变，变了说明 plan 生成了不同的锁）
- TPS：第一步 1 线程 ≥ 45k、8 线程 ≥ 40k、32 线程 ≥ 25k；第二步 32/64 线程单调不塌

通过后再改 `name/output/log_dir` 跑整份 144 case 矩阵，出图用 `scripts/plot_krl_prior_2m21_compare.py`。**中途改二进制会让同一条曲线混两个版本，必须整份重跑。**

## 7. 已知坑（在前一份文档基础上新增）

1. 不要用大槽表：容量随键数变、释放扫描反而更贵（实测 4096 槽 1 线程释放 23.5 µs）。
2. 不要把 8 线程掉速归因于协议冲突，`lock_conflicts` 在那一点只有 0.09%。
3. 未命名的 Lomet `IIn/ID/X` 仍不能进命名表；第一步改造后要单独验证 YCSB-E 的 insert 不回归（上一份文档第 8 节第 3 条是同一回归点）。
4. 矩阵必须用 `generated-stream`；2M 指 2^21 = 2,097,152。
5. 只构建 `rrl_workload_runner`，全量构建会撞 `rrl_rdma_lock_server` 的链接错误。

## 8. 交接物

- 微基准源码（本次新增，未提交）：`benchmarks/lock_table_microbench.cpp`
  ```bash
  cd /home/dell/RDMARange/RdmaRangeLock
  g++ -O3 -DNDEBUG -std=c++17 -pthread -I include -I third_party/citron/include \
      benchmarks/lock_table_microbench.cpp \
      src/concurrency_control/lock_manager/lock_manager.cpp -o /tmp/lm_bench
  # <threads> <names> <units> <hold_ns> <secs>
  /tmp/lm_bench 8 16384 48 16000 3
  ```
  容量对照版（把 `kNamedSlots` 调 4096）：
  ```bash
  cp -r include /tmp/inc_big && sed -i 's/kNamedSlots = 64/kNamedSlots = 4096/' \
      /tmp/inc_big/concurrency_control/lock_manager/lock_manager.h
  cp src/concurrency_control/lock_manager/lock_manager.cpp /tmp/lock_manager_big.cpp
  sed -i 's/>> 58u/>> 52u/' /tmp/lock_manager_big.cpp   # 位移要跟槽数一起改
  g++ -O3 -DNDEBUG -std=c++17 -pthread -I /tmp/inc_big -I include \
      -I third_party/citron/include benchmarks/lock_table_microbench.cpp \
      /tmp/lock_manager_big.cpp -o /tmp/lm_bench_big
  ```
- 数据：`experiments/results/main-workloade-krl-prior-2m21-fast.csv`（144）、`...-2m21.csv`（legacy 144）
- 图：`experiments/figures/main-workloade-krl-prior-2m21-fast/`
- 临时对照物：`/tmp/lm_bench`、`/tmp/lm_bench_big`（重启会丢，按上面的命令重建）
