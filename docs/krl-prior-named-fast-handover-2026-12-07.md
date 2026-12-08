# KRL/prior named-fast 锁表交接（以 .66 为准）

撰写：2026-12-07；更新：2026-12-08（fast 矩阵已完成）。所有路径、行号、运行状态均以 `.66` 上的仓库为准。

## 0. 环境与基本原则

- 唯一实验机：`dell@10.102.35.66`
- 仓库：`/home/dell/RDMARange/RdmaRangeLock`
- 分支：`rdma-deepseek`，当前 HEAD：`05494af`
- 构建目录：`build-modular`
- 所有构建、benchmark、矩阵只在 `.66` 执行；本机 `d:\trae-rdma` 只做编辑和 `scp`
- 配置唯一入口：`scripts/run_local_matrix.py::make_matrix_config()`
- 运行方式：在仓库根目录直接 `./scripts/run_local_matrix.py`，不要手拼长 CLI 参数

本机编辑副本在 `d:\trae-rdma\.tmp\remote`，但它不是事实来源；改完后 `scp` 到 `.66`。若副本与 `.66` 不一致，以 `.66` 为准重新拉取。

## 1. 新路径是什么

新路径是 **opt-in 的 `NamedFastLockManager`**，只用于 `lomet-krl` / `graefe-modes` 的读与更新锁：

- `key_plan` 为每个 Lomet/Graefe 锁单元填 `KeyRangeEnt.name_key` / `has_name`
  - Lomet：用 upper key 命名；open tail 用 predecessor/StartKey
  - Graefe/prior-key：用 `StartKey` 命名
- `NamedFastLockManager` 把命名锁放进 per-shard 64-slot open-addressing 表（每个 name 最多 8 个 holder）
- batch 路径：先锁涉及的 shard，再做两阶段 `check -> insert`
- Lomet 的 `IIn` / `ID` / `X`（insert/delete intention）**不命名**，继续走 legacy 全 shard 路径，保留幻读保护
- 非命名/非 eligible 的锁永远走原来的 `LockManager::lock` legacy 路径

调用链：

```
rrl_workload_runner
  --named-fast-locks 1
    -> PolicyRunConfig::named_fast_locks
    -> workload_runner.cpp: NamedFastLockManager
    -> run_policy_workload
    -> LocalNativePolicyClient::acquire_batch
    -> dynamic_cast<IRangeLockBatch*> -> NamedFastLockManager::lock_batch
    -> LockManager::lock_named_batch / lock_named_single
    -> key_plan 生成的 name_key 定位 shard
```

## 2. 文件与关键位置（.66 绝对路径）

| 文件 | 关键位置 | 作用 |
|---|---|---|
| `src/txn/policy_workload.cpp` | `acquire_key_plan`，L288-317；L304 `const bool named=plan[first].range.has_name;`；L310 `if(named)` | 按 `has_name` 分组；命名组走 batch，未命名组逐条 `acquire` 走 legacy |
| `src/system/standalone/workload_runner.cpp` | L307-318，L308 `policy.named_fast_locks`，L311 `NamedFastLockManager locks;` | 仅 Lomet/Graefe 且开关打开时选择 fast manager |
| `include/concurrency_control/lock_manager/lock_manager.h` | L53-75 开关与诊断；L142 `named_fast_path_`；L149-160 `NamedFastLockManager` | fast 路径开关、计数器、`IRangeLockBatch` 适配 |
| `src/concurrency_control/lock_manager/lock_manager.cpp` | L156-166 `named_eligible`；L250-275 `lock_named_single`；L277-335 `lock_named_batch` | 命名锁的 shard 定位、冲突检查、holder 插入 |
| `src/concurrency_control/lock_manager/native_policy.cpp` | L431-457 `LocalNativePolicyClient::acquire_batch`；L441 `dynamic_cast<IRangeLockBatch*>` | 只有 fast manager 会命中 batch 接口 |
| `src/concurrency_control/key_range/key_range_plan.h` | L266-289 `key_plan`；L287 `request.range.has_name = true;` | 生成边界键命名 |
| `include/common/range.h` | L21-22 `name_key` / `has_name` | 锁范围的命名字段 |
| `include/txn/policy_workload.h` | `key_lock_table`、`named_fast_locks` | 运行时配置 |
| `scripts/run_local_matrix.py` | L33-74 `make_matrix_config()`；L72 `"named_fast_locks": True`；L195、L361-362 | 唯一实验配置与 flag 生成 |
| `scripts/plot_krl_prior_2m21_compare.py` | 整个文件 | legacy vs fast 对比图（8 张逐线程 + 2 张逐协议 + 1 张加速比） |

## 3. 本次修复的 bug（回归点）

修复前：`--named-fast-locks 1` 在 YCSB-E 下第一笔 insert/update/delete 就硬失败。

根因：

- Lomet 的 `IIn_X` / `ID_N` 是 non-instant 锁，但 `key_plan` 按设计不给它们命名（`has_name=false`）
- `acquire_key_plan` 原来只按 `(mode, kind)` 分组，未命名锁被混进 named batch
- `lock_named_batch` 第一条 `!named_eligible(...)` 就 `return ERROR`，被上层当成 backend hard error，事务终止（`lock_errors=1`）

修复：

- `acquire_key_plan` 分组条件增加 `plan[last].range.has_name == named`
- 命名组走 `acquire_batch`
- 未命名组逐条 `acquire`，即 legacy 全 shard 路径

修复后 smoke（1 thread、zipf 0、10s、2M keys）：

| 协议 | TPS | failed | lock_errors |
|---|---:|---:|---:|
| lomet-krl | 37,699.7 | 0 | 0 |
| graefe-modes | 37,890.1 | 0 | 0 |

同口径 legacy 约 6.3k TPS。

## 4. 构建

```bash
ssh dell@10.102.35.66
cd /home/dell/RDMARange/RdmaRangeLock
cmake --build build-modular --target rrl_workload_runner -j 32
```

注意：不要用全量 `cmake --build build-modular`。无关目标 `rrl_rdma_lock_server` 当前存在链接错误（`undefined reference to run_rdma_lock_server`），会让整体构建返回失败，但 `rrl_workload_runner` 本身可以正常构建。

## 5. 配置与运行

只编辑 `scripts/run_local_matrix.py::make_matrix_config()`，然后：

```bash
cd /home/dell/RDMARange/RdmaRangeLock
./scripts/run_local_matrix.py
```

当前配置（撰写时）：

- `name`: `main-workloade-krl-prior-2m21-fast`
- `output`: `experiments/results/main-workloade-krl-prior-2m21-fast.csv`
- `log_dir`: `experiments/logs/main-workloade-krl-prior-2m21-fast`
- `keys`: `2_097_152`（2^21）
- `threads`: `[1, 2, 4, 6, 8, 16, 32, 64]`
- `zipf_values`: `[0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.1, 1.3, 1.5]`
- `protocols`: `["lomet-krl", "graefe-modes"]`
- `duration`: 10，`warmup`: 10
- `named_fast_locks`: `True`

`--named-fast-locks 1` 由配置自动生成，不要手工加 CLI。

## 6. 实验状态（已完成）

- fast 矩阵：`experiments/results/main-workloade-krl-prior-2m21-fast.csv`
  - **144/144 complete，failed_transactions=0**
  - 全部为 `generated-stream`、2^21 keys、10s warmup + 10s measure
  - `experiments/logs/main-workloade-krl-prior-2m21-fast/campaign.json` 的 `status` 为 `COMPLETE`
- legacy 对照矩阵：`experiments/results/main-workloade-krl-prior-2m21.csv`
  - 144/144 complete
  - 该矩阵运行时 `run_local_matrix.py` 尚未加 `--named-fast-locks`（脚本 mtime 14:04 晚于 CSV mtime 14:02），因此是 legacy 基线
- smoke 结果：`experiments/results/smoke-krl-prior-fast.csv`

### 6.1 结果（TPS 中位数，9 个 theta）

| 线程 | Lomet fast | Lomet legacy | 加速 | Graefe fast | Graefe legacy | 加速 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 37,549 | 6,294 | 6.0x | 37,885 | 6,300 | 6.0x |
| 2 | 44,757 | 3,536 | 12.7x | 45,714 | 2,830 | 16.2x |
| 4 | 49,320 | 1,698 | 29x | 49,891 | 716 | 70x |
| 6 | 49,313 | 485 | 102x | 48,311 | 336 | 144x |
| 8 | 14,518 | 400 | 36x | 14,057 | 255 | 55x |
| 16 | 9,855 | 231 | 43x | 8,395 | 154 | 54x |
| 32 | 8,543 | 201 | 42x | 6,194 | 165 | 38x |
| 64 | 7,521 | 172 | 44x | 4,120 | 143 | 29x |

### 6.2 结论与待查

- fast 路径在 1–6T 把吞吐从 ~6.3k 提升到 ~50k，峰值在 4–6T。
- **8T 起明显回落**：Lomet 8T 平均 aborted=78、conflict=74；Graefe 只有 7/3，冲突极少，说明不是 abort/retry 导致，而是锁表同步瓶颈。
- 最可疑点：`kLocalLockShards=16`，`lock_named_batch` 一次锁住 batch 涉及的全部 shard mutex，并在持锁期间完成 check+insert；8 线程后容易形成 convoy。
- 命名锁持有到 commit，单事务约 46 个锁单元（`lock_acquires/committed ≈ 46.6`），临界区较长，会放大上述问题。
- `.66` 是 2×16 物理核 / 64 逻辑核，8T 远未到核数上限，所以是软件扩展性问题。
- 下一步可查：`named_shard_mutex_acquires`、`named_lock_calls`、shard 数量、batch 锁顺序、每 name 8 holder 上限、以及把 check 和 insert 拆成两阶段减少持锁时间。

## 7. 出图（已生成）

```bash
cd /home/dell/RDMARange/RdmaRangeLock
python3 scripts/plot_krl_prior_2m21_compare.py
```

输出目录：`experiments/figures/main-workloade-krl-prior-2m21-fast/`（已生成，共 11 张图）

- `compare-thread-01.png` ... `compare-thread-64.png`：每个线程数下，legacy（虚线空心）vs fast（实线实心），两条协议共 4 条线
- `compare-protocol-lomet-krl.png` / `compare-protocol-graefe-modes.png`：x=线程数，y=各 theta 平均值
- `compare-speedup.png`：fast / legacy 加速比（各 theta 平均）

拷回本机：

```powershell
scp -r dell@10.102.35.66:/home/dell/RDMARange/RdmaRangeLock/experiments/figures/main-workloade-krl-prior-2m21-fast "d:\trae-rdma\results\main-workloade-krl-prior-2m21-fast-plots"
scp dell@10.102.35.66:/home/dell/RDMARange/RdmaRangeLock/experiments/results/main-workloade-krl-prior-2m21-fast.csv "d:\trae-rdma\results"
```

本地已取回：`d:\trae-rdma\results\main-workloade-krl-prior-2m21-fast.csv` 和 `d:\trae-rdma\results\main-workloade-krl-prior-2m21-fast-plots\`。

## 8. 已知坑与约束

1. 不要把长 CLI 当配置入口；配置只改 `make_matrix_config()`。
2. `--named-fast-locks` 只对 `lomet-krl` / `graefe-modes` 生效，其他协议没有 named batch。
3. 未命名的 Lomet `IIn/ID/X` 如果再次被混入 named batch，会立刻 hard error；这是本次修复的回归点。
4. 矩阵必须用 `generated-stream`；不能用固定 10k trace 循环，否则 Deneva 会重复插同一 key 的 RID。
5. 2M 指 2^21 = 2,097,152，不是 2,000,000。
6. 64 线程高 theta 下 TPS 下降是冲突/扩展性问题，不是运行失败；以 `matrix_status=complete`、`failed_transactions=0` 为准。
7. `build-modular` 全量构建会撞上无关的 `rrl_rdma_lock_server` 链接错误，只构建 `rrl_workload_runner`。
