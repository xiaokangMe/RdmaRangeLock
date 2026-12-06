# 官方 YCSB-E 持续生成接手说明

日期：2026-12-07
分支：`rdma-deepseek`
用途：交接后续实验与开发 agent

## 本轮目标

官方 YCSB-E 在计时实验里按需生成新事务，不循环预生成 trace。当前比较范围收敛为六种协议：ARIES/KVL、Deneva single-range、Deneva double-range、Lomet KRL、Graefe prior-key、Precision Locks。矩阵入口只开放这六种，其他协议实现暂留仓库，但不进入本轮主矩阵。

## 运行时生成与 Insert 确认

`OfficialYcsbEStream` 是运行时请求源。事务号递增并用于派生随机种子。默认事务形态为单操作，Scan/Insert 比例为 95/5，扫描长度在 1–100 均匀采样。ScrambledZipfian 的 key chooser 根据当前已提交 key 空间采样。

Insert 在执行前预留唯一的顺序逻辑键和对应的物理键。只有事务提交成功后，物理键才加入扫描可见集合。并发提交允许乱序，连续确认序号只越过连续提交前缀，已提交的较大键仍可见。失败事务释放 reservation，后续插入可以复用未提交的逻辑键。预热与测量共用同一个 stream。

## 六种算法的执行路径

| 算法 | runner 路径 | 流式事务的锁计划 |
|---|---|---|
| ARIES/KVL | `run_aries_kvl_adapter()` | 适配器从 stream 取事务，提交后反馈 Insert 成功状态 |
| Deneva single-range | `run_leaf_range_kvl_adapter(..., double_range=false)` | 适配器消费 stream，提交后确认 Insert |
| Deneva double-range | `run_leaf_range_kvl_adapter(..., double_range=true)` | 同一适配器，额外使用 per-row 锁粒度 |
| Lomet KRL | 通用 `run_policy_workload()` | 每个新请求重新观察 B+ 树邻键并生成 KRL key/range 请求 |
| Graefe prior-key | 通用 `run_policy_workload()` | 每个新请求重新观察邻键并生成 prior-key 锁计划 |
| Precision Locks | 通用 `run_policy_workload()` | 每次扫描按本次请求范围登记 precision predicate 锁 |

通用路径从 `PolicyRunConfig::official_ycsb_e_stream` 获取请求源。持续请求不使用按固定 trace 预生成的 compact 锁目录，因为新插入键会改变锁资源集合。

## 关键文件

- `include/workload/workload.h` 声明 `OfficialYcsbEStream` 与官方负载比例配置。
- `src/workload/official_ycsb_e.cpp` 实现请求生成、ScrambledZipfian key 选择、并发 Insert reservation 和成功提交反馈。
- `src/workload/workload.cpp` 校验官方负载配置并生成有限 trace 模式的确定性 Insert 确认序列。
- `include/txn/policy_workload.h`、`src/txn/policy_workload.cpp` 将生成流接入通用事务执行器。
- `src/system/standalone/workload_runner.cpp` 构造共享生成流，并将其传入适配器或通用执行器。
- `src/system/standalone/aries_kvl_adapter.cpp`、`src/system/standalone/leaf_range_kvl_adapter.cpp` 分别接入 ARIES 与 Deneva 两种布局。
- `scripts/run_local_matrix.py` 定义主矩阵配置和六种允许协议，并记录 `transaction_source`。
- `docs/workloade-main-matrix-analysis-2026-12-06.md` 记录旧矩阵重放问题和历史分析。

## 结果解释

JSON 与 CSV 输出使用 `transaction_source=generated-stream` 标记运行时生成。`configured_transaction_count` 是初始化配置，不是计时窗口的事务总数。旧主矩阵在窗口内循环有限 trace，且 Deneva 对重复 key、新 RID 会追加记录。旧矩阵 TPS、扫描行数、最终索引规模以及据此得到的排序都不能代表新 stream 语义，需按新实现重跑后再分析。

## 验证状态与后续

本轮依照用户要求未运行构建、冒烟、单元、压力或性能测试。提交前只做了静态代码检查和 `git diff --check`。接手后应先阅读 stream API 与三个执行入口，再按用户给定的实验流程重跑六算法矩阵，并检查每个算法的提交数、Insert 数、最终索引规模与扫描行数是否相互一致。
