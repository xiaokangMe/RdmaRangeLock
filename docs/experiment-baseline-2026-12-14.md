# 12 月 12 日至 14 日优化与后续实验交接

在 .66 的 /home/dell/RDMARange/RdmaRangeLock 使用 rdma-deepseek。后续实验从包含下表主仓提交的版本重新编译。12 月 11 日的 36e3b8c 缺少这批优化。保留每次运行的实际 HEAD、配置和标准输出。

| 仓库 | 提交 | 内容 |
|---|---|---|
| RdmaRangeLock | fa51339 | 共享索引、锁管理、Griffin 和 ROLEX 代码、统一运行脚本 |
| RdmaRangeLock | 4cdeb98 | 实验配置、绘图脚本、历史图表与 5 份 CSV，含一份 Griffin 冒烟数据 |
| RdmaRangeLock | 9922cb5 | KVL 接入事务槽，修复流式请求插入值的生命周期 |
| ROLEX-016a397 | a51be84 | .66 独立副本 local-compat 的兼容修改。主仓 integrations/rolex/upstream-016a397.patch 已包含相对上游 016a397 的源码差异 |

历史图表与 CSV 来自提交前不同阶段的工作区，未以新基线重跑。Griffin 的 10k 数据与 2,097,152 键矩阵分开报告。

## 选用执行路径

| 工作日期 | 入口 | 实际改动及使用条件 |
|---|---|---|
| 12.12 | v2 / aries-kvl | 使用共享 BTreeLatch，在页 latch 内取事务锁并读取，锁住边界后继或 EOF。冲突等待后重新定位。以上为旧适配器，仍用于非快速路径。9922cb5 起，本地 v2 流式 no-wait 开启命名快锁和事务槽时，三协议统一批量申请，KVL 插入在叶页内确认实际后继 |
| 12.12–13 | v2 / lomet-krl、graefe-modes | 使用流式键锁槽。单机计时 YCSB-E、no-wait、named_fast_locks 和 stream_key_slots 均开启时，核对运行输出 key_lock_table 为 stream-slots。切换等待策略后要重新确认路径 |
| 12.12–13 | v2 / precision-lock | 范围读登记谓词，点写用 PrecisionWrite 合并隐含点读与更新请求。解释加锁数时区分请求合并与冲突减少 |
| 12.13 | griffin / griffin | 原子哈希槽、Harris 风格有序链表及异步同步。使用 griffin_1to64.py，单独报告索引差异。旧 11 月文档描述早期版本 |
| 12.13–14 | rolex-upstream 或 rolex-one-sided / none | 本地桥和双机路径分开。双机使用官方 8 字节 LT、SLT、CirQ、影子模型替换，尚未完成运行验证。无事务级防幻读保证 |
| 12.14 | 回滚率 | 更新统计规范。CSV 的 attempt_abort_rate 仍表示尝试级占比，不能直接用于逻辑事务最终回滚率图 |

## 四协议统一矩阵示例

以下命令供后续实验使用。本次归档未执行。脚本用同一配置覆盖四个协议，共 4 × 8 × 9 = 288 组。每组 2,097,152 键，order 128，预热和测量各 10 秒，线程 1、2、4、6、8、16、32、64。每事务一次操作，95% 扫描、5% 插入，最大扫描长度 100。此配置使用 hot-unique 插入扩展，不能标成官方默认插入分布。

```bash
set -e
cd ~/RDMARange/RdmaRangeLock
git merge-base --is-ancestor 9922cb5 HEAD
rev=$(git rev-parse --short HEAD)
build="build-exp-$rev"
run="four-$rev-$(date +%Y%m%d-%H%M%S)"
cmake -S . -B "$build" -DCMAKE_BUILD_TYPE=Release
cmake --build "$build" --target rrl_workload_runner -j8
python3 scripts/run_local_matrix.py \
  --config experiments/configs/three_protocols_shared_index_1to64.py \
  --protocols aries-kvl lomet-krl graefe-modes precision-lock \
  --build "$build" --output "experiments/results/$run.csv" \
  --log-dir "experiments/logs/$run"
```

不要直接复用配置中已归档的输出文件名。每轮使用新目录，保留 campaign.json 和各组 stdout、stderr。对照实验时固定插入方式、seed、等待策略和线程数。

## 统计及详细说明

同一请求的多次尝试只计一笔逻辑事务。R 为窗口内最终回滚并放弃的逻辑事务数，C 为窗口内成功提交数。最终回滚率为 R/(R+C)，TPS 为 C/测量秒数。分母为零或无可靠终态数据时标 NA。预热、窗口外完成和截止未决请求不进入这两个指标。当前提交仅记录这一规范，未统一实现终态计数。

- [共享索引路径](shared-index.md)
- [KVL 实验说明](kvl-shared-index-experiment-handover-2026-12-12.md)
- [ROLEX 双机编译部署与差异](rolex-upstream-2026-12-13.md)
- [回滚率计算与旧数据纠正](rollback-rate-window-2026-12-14.md)

## 6 线程三协议历史结果

`kvl-krl-prior-6t-theta-v2.csv` 中 KVL 走旧适配器，`kvl-krl-prior-6t-theta-stream.csv` 的 27 行均为 stream-slots。这些数据来自提交前的工作区。旧配置用新脚本重跑时也可能启用新路径。归档的 rollback 图仅供追溯，不能用尝试级数据推断逻辑事务最终回滚率。
