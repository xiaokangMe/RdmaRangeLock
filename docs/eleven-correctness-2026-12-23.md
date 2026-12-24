# 十一协议修复与正确性回归（2026-12-23）

适用范围为 rdma-deepseek 的单操作流式 YCSB-E，基于 3fe5e0c 修改。覆盖本地十一协议和 RPC 共用的服务端路径。此次只做正确性验证，没有重跑正式性能矩阵。Deneva 仍使用专用页树，Griffin 两版使用混合索引，经典三协议和 Precision、Citron 使用 v2。

## 1　负载生成

`hot-unique` 的流式扫描与插入采用同一物理锚点 F(k)，其中 k 为选择器输出，F 为 ycsb_string_order_key。预装数据和官方 hashed-sequence 保持原样。新插入在分区排他保护下，从第一个已提交后继的前一格开始向锚点靠近，上限为分区末尾和锚点加 2^32 中的较小者。跳过在途预留，提交才发布，回滚撤销预留。这样即使连续插入数超过 100，下一次同热点插入也能进入短扫描保护的前端间隙。分区内可用间隙有限，用尽时显式报错，避免回退到另一个热点或创建重复键。扫描在生成时确定半开端点，执行与重试复用同一区间。该配置是有意制造热点读写相遇的研究负载。

用 `--insert-distribution hot-unique-legacy` 保留原来的双重映射及 4096 回退。矩阵用 `--insert-placements hot-unique-legacy`。旧 CSV 中的 hot-unique 属于历史版本。两者须分目录。非零 Zipf 固定抽样域、均匀分布可扩展抽样域、不同协议提交反馈引起树大小变化的特性仍然存在。

固定检查参数为 100K 初始键、seed 8、θ 1.5、95/5、范围 1～100、30 万次请求、顺序成功反馈。每个抽样编号保留最近一次实际扫描端点，与下一次同编号插入配对一次。扫描结果对照独立排序集合。

| 检查 | 历史模式 | 对齐模式 |
|---|---:|---:|
| 扫描端点正确 | 284752/284752 | 284752/284752 |
| 插入键唯一 | 15248/15248 | 15248/15248 |
| 超出各自预留范围 | 1833 | 0 |
| 同编号实际插入落在先前扫描区间内 | 2/14185 | 14185/14185 |

配对覆盖不等于事务时间重叠，也不代表并发回滚率。

## 2　Griffin-PPL

每个线程仍维护独立 Lu/Lp。默认结束时推进本线程对应段的已完成前缀，Lu 的已提交写先应用到有序索引，再推进 head。保留活动项检查与撤销。原八项批处理版本可用 `--ppl-legacy-batch 1` 复现。默认改变了维护开销，性能表需标明释放方式。

单工作线程插入 25 后扫描 [21,29) 以及相反顺序，旧版各失败 1000 次，显式同步后成功。修复版两种顺序均首次成功，无需其他线程或额外请求推进队列。

## 3　窗口统计

`window_schema=window-v2` 的适用路径为经典三协议 stream-slots、Precision stream-slots、Deneva 三种严格两阶段锁、Griffin 与 PPL、Citron 两版。通用执行器与 Deneva 使用同一个 WindowMetrics。原始详细字段保留以兼容诊断。跨协议比较优先使用下列字段。

| 字段 | 口径 |
|---|---|
| committed_scans / committed_inserts | 窗口内成功提交的扫描、插入，和为 committed |
| committed_scan_rows / committed_rows_per_scan | 只累计成功扫描的实际行数，后者由矩阵计算，没有扫描为 NA |
| scan_attempts / insert_attempts | 窗口内结束的尝试，和为 committed + aborted |
| final_rollbacks | 回滚清理完成时仍在窗口内，且已达最后一次尝试、确定放弃。排除未完成和窗口外清理 |
| scan_rollbacks / insert_rollbacks | 逻辑回滚按操作拆分，和为 final_rollbacks |
| logical_rollback_rate | 矩阵计算 R/(C+R)，比例值为 0～1；分母为零或旧日志缺字段时 NA |
| committed_scan_ns / committed_insert_ns | 按线程累加最终成功尝试从开始到提交及释放的时间。包括访问索引、锁和验证，不含客户端生成、网络和之前失败尝试 |
| aborted_attempt_ns | 窗口内失败尝试的累计执行时间，包含中间重试 |
| hot_inserts / hot_offset_sum / hot_fallbacks | 成功热点插入数、范围内偏移总和、超出模式位移范围的次数；后者是位置判据 |
| scan_vs_writer / writer_vs_scan / writer_vs_writer | 槽表一次拒绝按首个冲突对象分类。计入阶段内的物理调用，含排空，与逻辑回滚不相加。非槽表无该粒度 |
| slot_granted_components / validation_aborts | 槽表成功授予的锁组件数、经典协议验证失败计数。批内条目与调用次数分开 |
| index_impl / ycsb_insert_behavior | 实际索引实现与插入配置。Deneva 的矩阵索引字段为 deneva，具体实现 leaf-range-kvl |

Deneva 的 scan_ns 包含锁路径。Griffin 发布和 Citron 取票与槽表授予不是同一单位。time_scope 与 lock_count_scope 描述旧计数范围。不同协议的 tree_access_ns 与 lock_call_total_ns 不得统一相加。旧版 attempt_abort_rate 依旧只作尝试诊断。零预热时 Deneva 不发送额外预热阶段，输出有效 JSON。

## 4　KVL 与 Prior-Key 的协议边界

KVL 只在单操作 v2 No-Wait 事务槽路径使用瞬时后继 IX。先持有 RID X 与新键 IX，在 insert_duplicate_guarded 的插入叶排他 latch 内复核后继、试取后继 IX 并立即释放该组件。已有 S 会阻止插入；之后到达的扫描必须在 latch 下重读并检查键序列与右边界。分裂重试重新进入 guard。其他组件直到完成才释放。不可把该路径套到多操作、等待策略或取消扫描复核的实现。

Prior-Key 保留 Graefe NS/S 扫描及 NX+XN 插入。当前索引提交时才发布新键，去掉旧间隙 NX 会使空隙扫描与尚不可见的新键失去共同冲突资源。若要提前释放，需要 ghost 记录或等价的可见位置占位、事务回滚、分裂移动、清理与读者复核配套。当前不引入 ghost，不将结果标作 ghost 版。既有键 20、30 之间分别插入 22、27，只有 Prior-Key 在锁准入时拒绝第二笔。

## 5　消融与回归

| 参数 | 修复版默认 | 对照 |
|---|---:|---|
| --stream-batch | 1 | 0 逐锁申请，保留 KRL 即时检查与 Graefe 首间隙模式 |
| --stream-filter | 1 | 0 不按高位及完整包围区间排除候选，仍保留模式兼容性 |
| --kvl-instant | 1 | 0 持有后继 IX 到统一释放 |
| --ppl-legacy-batch | 0 | 1 恢复八条批次 |
| --insert-placements | 取实验配置 | hot-unique-legacy 复现旧生成器 |

前四项在矩阵和 runner 使用同名参数，配置文件用下划线。一次只切换一个因素，检查实际输出。控制项仅影响匹配协议。矩阵保存二进制哈希，避免对旧结果直接续跑。默认 runner 配置必须明确选择 stream-slots，推荐使用 experiments/configs/eleven_local.py 的命名锁和 Precision 配置。

锁准入网格覆盖批量开关与过滤开关的四种组合。每种组合每协议 65,892 项，其中区间内 21,696 项全部拦截。额外保守阻止数为 KVL/KRL 各 7888、Prior-Key 5372、Precision 0。网格考察持锁兼容性，KVL 瞬时交接另有首部、中间及 EOF 检查。防幻读固定交错、重复键、分裂、撤销、PPL 旧行为反例及 Citron 边界检查参见测试日志。正确性测试不能替代性能消融或形式证明。

## 6　构建与版本

RPC 握手版本升至 2，整事务消息由 56 字节变为 64 字节，携带插入锚点。新旧两端不可混用。此次只编译双端及验证共用执行器，未进行跨机联调。旧实验使用固定旧二进制。测试用隔离构建，正式实验前须使用一致的新版本。以下只运行测试。

```bash
cmake -S . -B build-eleven-check -DCMAKE_BUILD_TYPE=Release
cmake --build build-eleven-check -j3 --target rrl_workload_runner rrl_verbs_client rrl_workload_trace_test rrl_griffin_index_test rrl_local_phantom_test rrl_leaf_range_kvl_test rrl_deneva_phantom_test rrl_citron_integration_test
ctest --test-dir build-eleven-check -R '^rrl_(eleven_window|local_phantom|leaf_range_kvl|deneva_phantom|workload_trace|griffin_index|citron_integration)_test$' --output-on-failure
```
