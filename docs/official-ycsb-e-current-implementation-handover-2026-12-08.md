# 官方 YCSB-E 当前实现交接

日期：2026-12-08  
仓库：`/home/dell/RDMARange/RdmaRangeLock`  
分支：`rdma-deepseek`  
核对时 HEAD：`05494af Fix official YCSB-E streaming semantics`

## 最新实现是哪一版

当前应以计时运行使用的 `OfficialYcsbEStream` 为最新官方 YCSB-E 实现，核心代码在 `src/workload/official_ycsb_e.cpp`。它按运行时请求流逐笔生成事务，并在事务执行结束后接收提交结果。旧的有限 `WorkloadTrace` 生成路径仍保留，供有限 trace 和兼容路径使用，不应把它与当前主矩阵的持续生成语义混为一谈。

## 负载语义与易混淆配置

- 官方 E 每个事务只生成一个操作，默认 95% `RangeRead`、5% `Insert`。
- 扫描长度从 1 到配置的 `range_length` 均匀采样，主矩阵默认为 100。
- `scripts/run_local_matrix.py` 中的 `ops=10` 是通用配置字段。对于 `YcsbE`，`workload_operations_per_transaction()` 返回 1，因此它不会把官方 E 变成每事务十个操作。
- 运行时请求按递增事务号派生随机种子，不循环预生成的固定 trace。每笔事务在冲突重试期间复用同一个请求，重试耗尽或截止时间结束后再向 stream 回报结果。
- 初始 key 按项目的 YCSB 字符串键顺序映射到整数 B+ 树键。扫描从已提交逻辑 key 的分布中选起点，再按物理键顺序构造扫描端点。
- Insert 先预留新的逻辑 key 和对应物理 key。只有事务提交成功后，插入 key 才进入扫描可见集合。失败的 Insert 释放 reservation。并发提交乱序时，连续前缀和已提交的离散 key 都会纳入可见状态。
- 预热与测量期间复用同一个 stream，因此预热成功的插入会进入测量阶段的可见 key 集合。

## 请求流与执行器调用链

```text
workload_runner
  ├─ 构造一个 OfficialYcsbEStream（measured + YcsbE）
  ├─ 将 stream 指针交给选定执行路径
  │   ├─ ARIES/KVL adapter
  │   ├─ Deneva single/double adapter
  │   └─ 通用 run_policy_workload（KRL、Graefe prior-key、Precision Locks 等）
  └─ 每笔事务结束后调用 complete(committed)
       ├─ committed Insert：发布逻辑 key 与物理 key
       └─ aborted/unfinished Insert：释放 key reservation
```

通用执行器在开始逻辑事务时调用 `next()`，在事务所有重试结束后调用 `complete()`。因此，同一逻辑事务的重试使用同一操作，不会因重试再次抽取新的 scan 或 insert。异常清理路径也会尝试释放未完成的 Insert reservation。

ARIES/KVL 与 Deneva adapters 也从相同 stream 获取请求，并在 warmup 与 measurement 各自的事务结束后反馈 Insert 成功状态。JSON/CSV 结果中的 `transaction_source=generated-stream` 表示请求来自该持续生成路径；`configured_transaction_count` 只是配置字段，不代表时长窗口内的实际事务数。

## 主要代码位置

| 职责 | 文件 |
|---|---|
| 工作负载配置、操作类型、`OfficialYcsbEStream` API | `include/workload/workload.h` |
| Scrambled-Zipfian key 选择、扫描生成、Insert reservation 与提交反馈 | `src/workload/official_ycsb_e.cpp`、`src/workload/official_ycsb_e.h` |
| 有限 trace 的生成和校验路径 | `src/workload/workload.cpp` |
| 通用事务执行器的 `next()` / `complete()` 接入和重试生命周期 | `include/txn/policy_workload.h`、`src/txn/policy_workload.cpp` |
| 生成流创建、所有协议的执行路径分发及 CSV 元数据 | `src/system/standalone/workload_runner.cpp` |
| ARIES/KVL 请求流接入与提交反馈 | `src/system/standalone/aries_kvl_adapter.cpp` |
| Deneva single/double 请求流接入与提交反馈 | `src/system/standalone/leaf_range_kvl_adapter.cpp` |
| 主矩阵配置、协议列表和结果汇总 | `scripts/run_local_matrix.py` |
| 12 月 7 日前一版交接说明 | `docs/official-ycsb-e-stream-handover-2026-12-07.md` |

当前矩阵默认比较六种协议：Lomet KRL、Graefe prior-key、Precision Locks、ARIES/KVL、Deneva single-range、Deneva double-range。算法路径的具体状态以 `scripts/run_local_matrix.py` 的实际配置为准，修改该矩阵时不要只依据文档中的示例列表。

## 并发状态与性能注意点

当前 stream 的状态管理使用 `std::set`、`std::unordered_map`、`std::mutex` 和 `std::shared_mutex`。初始物理 key、已提交插入 key、已提交逻辑 key、reservation 和 pending Insert 均由这些结构维护，并通过锁保护。它们不是无锁或天然并发容器。若后续优化请求生成器，应先保持 Insert 的唯一 reservation、提交后可见、失败后释放，以及并发乱序提交可见性这些语义，再评估替代的数据结构。

## 当前仓库状态与验证范围

核对时分支为 `rdma-deepseek`，HEAD 为 `05494af`。YCSB-E 源文件、通用执行器、runner、矩阵脚本及其他文件存在未提交修改；工作区还有大量与本交接无关的改动。本文件描述的是核对时工作区中的实现，不代表这些工作区改动都已进入 HEAD。接手时先查看 `git status` 和相关 diff，避免覆盖其他 agent 的修改。

本次只做静态源码核对和编写交接文档，未运行构建、测试、冒烟测试或性能实验。因此本文确认的是代码路径与当前实现语义，尚未据此确认官方 YCSB 实现的一致性或实验性能。

## 后续接手建议

先读 `OfficialYcsbEStream::next()`、`complete()` 和三个执行入口，再修改请求生成或容器结构。涉及语义变化时，应针对 Insert reservation/commit/abort、多线程乱序提交、预热到测量的状态延续，以及测量截止时未完成事务的处理单独审阅。实验结果应区分 `generated-stream` 与旧的 `finite-trace`，历史固定 trace 曲线不能直接当作当前持续生成语义下的结果。