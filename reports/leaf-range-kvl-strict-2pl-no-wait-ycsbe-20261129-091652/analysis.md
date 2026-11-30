# Deneva range-lock 本地严格 2PL 移植：页内叶 S/X + per-RID 锁，持有到提交

日期：2026-11-29  
分支：`rdma-deepseek`（工作区未提交）  
原始参考：`/home/dell/pgm_deneva_backup/concurrency_control/rdma_range_lock.{h,cpp}`、`row_rdma_range_lock.{h,cpp}`、`system/txn.cpp:1392`  
本地实现：`src/index/leaf_range_kvl.cpp`、`include/index/leaf_range_kvl.h`（均为未跟踪文件）  
runner SHA256：`fcb9bdf7bb6c7c06c116205804914c57221503cc1dc1ebdf9bf95ce07bd6b6bf`

## 0. 结论

- 新增 `Isolation::Strict2PL`：扫描对覆盖到的真实叶取 S、写对其叶取 X，**全部持有到提交**；per-RID 原子 X 仍保留。没有 `commit_version`、没有 `note_read`、没有提交时读集校验，幻读完全由页内叶锁挡住。
- 32 线程 YCSB-E（10 s 预热 + 10 s 测量）：θ=0 **224,765 TPS**、θ=0.1 221,686、θ=0.3 218,357、θ=0.5 179,542。低偏斜下与旧的 OCC strict（220,745）和 RC（223,429）持平或更高，同时是严格的锁式 2PL。
- 高偏斜严格模式下冲突代价明显：θ=0.9 993 TPS（OCC 3,173、RC 15,298），θ=1.3 96 TPS。原因是叶 S/X 持有到提交，热点叶上的写必须等/回滚；这是严格性的代价，不是实现回归。
- 这版比 Part B 的全局锁表 leaf strict（94,477 @θ=0）快 2.4×：锁在页内 `intent_lock`/RID 原子里，没有全局锁表、没有 `leaf_cover_into` 计划重建、没有 revalidation。

## 1. 移植内容

### 1.1 模式

`include/index/leaf_range_kvl.h`：

```cpp
enum class Isolation { Strict2PL, Strict, ReadCommitted };
```

- `Strict2PL`：本次新增，锁持有到提交，无版本校验。
- `Strict`：旧的“短叶锁 + 提交时叶 `commit_version` 校验”，是 OCC 变体，保留用于对比。
- `ReadCommitted`：跳过未提交 RID、不校验，不防幻读。

### 1.2 叶锁生命周期

`src/index/leaf_range_kvl.cpp`：

- 每个事务的 `State` 增加 `std::vector<HeldLeaf>{Page*, bool exclusive}`。
- `lock_tx(tx, page, write)`：`Strict2PL` 走 `acquire_leaf`，否则保持原来的短暂 `lock_leaf`。
  - 同一叶已持有 S/X：直接 Ok；已持有 S 再要 X：先减掉自己的 S，再 CAS `0→X`，失败则加回 S 并返回 Conflict（S→X 升级）。
  - 成功获取后记录到 `held_leaves`。
- `unlock_tx` 在 `Strict2PL` 下是空操作；`commit`/`abort`/析构统一 `release_held_leaves`，按 S/X 释放。
- 扫描、cursor、point read、insert、delete、`remove_undone` 全部走 `lock_tx`/`unlock_tx`。

### 1.3 去掉了什么

- 删除 `Strict2PL` 路径上的 `commit_version` 校验：`commit()` 只在 `Isolation::Strict` 下执行读集校验。
- `note_read()` 在 `Strict2PL` 下直接返回，不记录读集。
- `commit_version` 只在 `Isolation::Strict` 提交时递增。
- 但保留 `Page::commit_version` 字段和旧的 OCC/RC 路径，用于对照，不影响 Strict2PL。

### 1.4 修复的一个并发 bug

原 `lock_leaf(page,false)` 是：

```cpp
page->intent_lock.fetch_add(kLeafS);
if (page->intent_lock.load() & 0xFFFF) { ... }  // X present
```

它与 X 释放的 `store(0)` 有竞态：S 加进去后可能被 X 的 `store(0)` 抹掉，事务仍认为拿到 S；提交释放时 `fetch_sub(kLeafS)` 从 0 减，得到 `0xFFFFFFFFFFFF0000`，`validate()` 失败。32 线程 2M keys 的 warmup 能复现。

改为 CAS 循环：只有确认低 16 位没有 X 时才把 S 加上：

```cpp
std::uint64_t current = page->intent_lock.load(std::memory_order_acquire);
for (;;) {
    if (current & 0xFFFFull) return Status::Conflict;
    if (page->intent_lock.compare_exchange_weak(current, current + kLeafS, ...))
        break;
}
```

修复后 32T 全偏斜 10+10 每点 `valid=True`、`live_leaf_locks=0`。

## 2. 正确性

`test/leaf_range_kvl_test.cpp` 新增：

- `strict_2pl_phantom()`：
  - 装入 100 行；T1 扫描 `[0,100)`（持有所有覆盖叶 S）；
  - T2 插入 50 → `Status::Conflict`（叶 S 挡住）；
  - T1 提交后 T2 重试插入成功；后续扫描看到 101 行；
  - `live_leaf_locks=0`、`validate()` 通过。
- `strict_2pl_upgrade()`：
  - T1、T2 同时扫描同一叶（都持有 S）；
  - T1 在该叶插入 → S→X 升级失败，返回 Conflict；
  - T1 abort、T2 commit 后，T1 重试扫描 + 插入成功；
  - `live_leaf_locks=0`、`validate()` 通过。

原有装载/跨叶扫描/重复键/abort 回滚/8 线程并发插入测试全部保留。`rrl_leaf_range_kvl_test` 通过；32T 10+10 的 9 个偏斜点全部 `valid=True`。

## 3. 实验设置

- `.66`，2× Xeon Gold 5218（16 core/socket × 2 HT），64 逻辑核。
- YCSB-E：95% RangeRead + 5% Insert，10 op/事务，range=32，2,097,152 keys，5,000 事务请求池，order=128，seed=8。
- Deneva duplicate append（`trace_key_scale=10000`）；每点重新装载。
- `--isolation strict-2pl --wait-policy no-wait`；叶锁本身是 no-wait（与原版 `lock_get` 冲突即 Abort 一致），`wait-policy` 只作用于 RID 锁。
- 10 s 预热 + 10 s 测量，单次运行。

## 4. 结果

CSV：`leaf-range-kvl-strict-2pl-t32.csv`、`leaf-range-kvl-strict-2pl-t1.csv`。

单位：committed TPS。

| θ | Strict2PL 1T | Strict2PL 32T | OCC strict 32T（旧） | RC 32T（旧） |
|---:|---:|---:|---:|---:|
| 0 | 54,196 | **224,765** | 220,745 | 223,429 |
| 0.1 | 53,110 | 221,686 | 221,917 | 218,574 |
| 0.3 | 52,751 | 218,357 | 214,342 | 216,080 |
| 0.5 | 50,322 | 179,542 | 174,163 | 176,790 |
| 0.7 | 31,225 | 51,090 | 39,430 | 59,801 |
| 0.9 | 7,592 | 993 | 3,173 | 15,298 |
| 1.1 | 2,937 | 188 | 519 | 5,861 |
| 1.3 | 2,032 | 96 | 4.1 | 3,919 |
| 1.5 | 1,617 | 69 | 4.6 | 3,333 |

与 Part B 锁表路径（32T）对比：

| θ | Deneva 页内 Strict2PL | 全局锁表 leaf strict | 固定桶 strict |
|---:|---:|---:|---:|
| 0 | **224,765** | 94,477 | 209,873 |
| 0.3 | 218,357 | 92,505 | 205,643 |
| 0.5 | 179,542 | 98,209 | 175,411 |
| 0.7 | 51,090 | 74,796 | 68,386 |
| 0.9 | 993 | 13,871 | 12,509 |

## 5. 解读

1. **低偏斜严格 2PL 不慢**：θ≤0.3 时 218–225k，与 OCC/RC 持平或更高。冲突极少（θ=0 只有约 9.5k 次 abort），锁持有到提交没有额外代价；反而省掉了 `commit_version` 校验和读集维护。
2. **高偏斜是严格性的代价**：θ=0.9 时扫描约 1,100 行，覆盖十几个热点叶；写事务要拿叶 X，必须等所有覆盖该叶的扫描提交。no-wait 下直接 abort，形成 abort 风暴（θ=1.3 只有 96 TPS）。OCC/RC 之所以在 θ=0.9 更高（3.2k/15.3k），是因为它们不持有叶锁，靠提交校验/跳过；这不是更严格的隔离。
3. **比全局锁表 leaf 快 2.4×**：锁在页内 `intent_lock` 和 RID 原子里，没有全局原子表 locate、没有 `leaf_cover_into` 计划重建、没有 revalidation。1T 时 54.2k vs 58.5k（全局锁表 leaf）接近，32T 时 224.8k vs 94.5k——全局锁表的元数据/latch 争用在大线程数下放大，而页内锁不经过它。
4. **和桶/分区的关系**：固定桶在 θ=0 是 209.9k，略低于页内叶；但高偏斜下桶/分区（12.5k/13.8k @θ=0.9）比页内叶（993）好，因为桶是固定单元、没有真实叶分裂/邻接变化，且计划静态。两者都是严格 2PL，应按偏斜选择。
5. **对 Deneva 的忠实度**：原始 `RDMA_range_lock::finish()` 在事务结束时释放叶 range lock，本移植的 `Strict2PL` 正是这个语义（页内 `intent_lock` + RID 原子，持有到提交），没有 OCC 校验。旧 `Strict` 的短叶锁 + `commit_version` 是移植过程中的 OCC 变体，不能当作 Deneva 原版。

## 6. 复现

```bash
# 单点
./build-composite/rrl_leaf_range_kvl_runner \
  --keys 2097152 --threads 32 --trace-txns 5000 --ops 10 --range-length 32 \
  --seed 8 --warmup 10 --duration 10 --order 128 \
  --isolation strict-2pl --wait-policy no-wait --lock-timeout-ms 100 \
  --max-attempts 1000 --theta 0

# 9 点偏斜 sweep
python3 scripts/benchmark_leaf_range_kvl_ycsbe.py \
  --threads 32 --isolation strict-2pl --wait-policy no-wait
```

## 7. 限制

- 叶锁是 no-wait（与原版 `lock_get` 一致）；没有为叶锁实现 wait-die/wound-wait，高偏斜下会 abort 风暴。若要把高偏斜做好，需要给 `intent_lock` 增加 owner/age 位或采用固定桶/分区路径。
- 每点单次运行；低偏斜重复运行偏差约 ±3–5%。高偏斜偏差更大。
- 只测了 YCSB-E（无 delete/point read）；delete 的 `remove_undone`/root collapse 走同一 `lock_tx`，但未做 32T 压测。
- 本地移植仍使用页内 `intent_lock` + RID 原子，不是 RDMA 版本；RDMA FAA/CAS 语义未在本报告验证。
