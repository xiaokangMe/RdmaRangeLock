# 四协议共享索引与 KVL 执行路径

## 当前入口

ARIES/KVL、Lomet KRL、Graefe prior-key 和 Precision Locks 的 standalone 工作负载入口都从 StandaloneIndexSet 获取 BTreeIndex。KVL 当前强制使用 --index v2，也就是 BTreeLatch。其余三者在对比实验中也应配置 --index v2，使四者使用同一种物理 B+ 树实现。

KVL 的旧 aries::Index API仍保留，但 workload runner 的 aries-kvl 路径不再创建该类的私有 B+ 树。KVL 分片事务锁表已提取到 include/concurrency_control/aries_kvl/kvl_lock_manager.h，旧 API 和共享索引适配器共用该锁表代码。BTreeIndex 增加了重复键插入的页 latch guard，以及按值精确删除，用于插入和撤销。

## 扫描与插入的锁路径

范围扫描通过 BTreeLatch::visit_range_latched 单次遍历。每条记录键在叶页共享 latch 下尝试获取事务时长 S 锁，随后才把记录交给事务处理。扫描遇到第一个范围外的后继键时，在同一页 latch 下锁住该键，若到达树尾则锁 EOF。没有候选列表生成后的整段复扫。

插入通过 BTreeLatch::insert_duplicate_guarded。索引在目标叶页排他 latch 下确定当前真实后继，回调尝试获取后继 IX 与目标键 IX/X，成功后立即插入。记录 X、键锁和成功获取的后继 IX 均保持到提交或回滚。没有加锁后的邻键重查。

若条件锁请求遇到冲突，索引释放页 latch，KVL 锁管理器按配置执行等待或冲突处理。等待成功后重启当前扫描或插入操作，从索引重新定位。该路径仅发生在锁冲突时，避免持页 latch 阻塞事务锁等待。

## 状态与待核对项

rrl_workload_runner 在 .66 的 build-modular 配置下已编译通过。本轮没有运行冒烟、压力或吞吐实验。等待后的扫描从范围起点重启，没有复用旧版 ARIES/KVL 的版本号提示路径，因此后续可在正确性确认后继续压缩冲突路径的重复寻址。

吞吐优化留到四协议共用索引和锁语义核对后进行。此前 KVL/Deneva 共用聚簇页布局的改动不是四协议共用索引的依据。


## KRL 与 Graefe prior-key 扫描优化（2026-12-13）

KRL 扫描前仍枚举范围键，因为论文协议需要逐个取得相交的 KRL 锁单元。已移除紧接着产生、但不参与锁计划或读结果的独立候选扫描。取得 KRL 锁后执行一次数据扫描，用该扫描的键序列和锁前枚举键序列核对，并直接读取值；上下边界另做邻键核对。这样避免重复扫描候选数据和重复枚举范围键。

Graefe prior-key 的范围锁计划改由起点和终点的邻键直接生成。缺少起始键时，计划分别保护起始空隙和其后的 prior-key/间隙连续区间；若范围内没有键，则只保护包含该查询范围的空隙。使用普通范围锁管理器时，锁取得后核对两端邻键，再执行一次扫描并直接读取结果，不逐个范围键构造锁请求。命名快速锁表按离散命名资源查找冲突，仍保留逐单元计划，避免压成一个区间后漏掉内部资源冲突。

本优化位于 src/concurrency_control/key_range/key_range_plan.h 与 src/txn/policy_workload.cpp，由 rrl_workload_runner --index v2 --cc lomet-krl|graefe-modes 调用。官方 YCSB-E 持续流仍通过同一个 runner 进入 run_policy_workload()，没有新增协议 runner。KRL 与命名快速锁表 Graefe 路径仍枚举锁单元，因为它们用离散资源名进行冲突查找。

当前工作区尚未编译或运行实验。实验由接手 agent 按正式矩阵运行，结果需与同一提交状态、相同 workload stream 和 v2 索引的基线比较。KRL 预计减少一次候选扫描和一次锁后键枚举。Graefe prior-key 预计将扫描锁请求从逐键构造压到边界计划，并省去锁前范围键枚举。性能变化和隔离正确性仍待实验验证。

## Precision Locks 单点写请求合并（2026-12-13）

Precision 的单点写操作将原先连续提交的 `Lp(S)` 与 `Lu(X)` 两次锁服务请求合并为一个 `PrecisionWrite(X)` 点请求。该请求在同一持锁周期内表示两种逻辑保护，其冲突仍按 `Lp × Lu` 判定：与重叠点谓词读冲突，与另一个写请求冲突，且不对谓词读之间增加冲突。读操作仍请求 `PrecisionPredicate(S)`，范围扫描仍持有范围谓词锁至事务结束。显式的 `precision_point()` 两请求辅助函数保留，融合入口位于 `precision_point_fused()`。

本次只做代码静态核对，没有编译、运行正确性测试或性能实验。融合路径和锁语义仍需后续在固定工作负载下验证，性能结果未测。

## Griffin 原型系统路径（2026-12-13）

规范入口使用 `--index griffin --cc griffin`，旧 `griffin-pl` 保留兼容。该路径指 Griffin 原型论文中的 hash 点访问、key-only 有序树范围扫描和异步复制，不是 Griffin-PPL。范围扫描遇到已提交但尚未复制到有序树的相关键时，在不持页 latch 的情况下等待同步完成；事务持有的范围 Lp 阻止新的冲突成员变更越过扫描。实现仍用项目分片 hash、BTreeLatch 和结构 fence，不声称复现原型的 lock-free 数据结构性能。

## KRL 与 prior-key 事务槽锁表（2026-12-13）

基线 experiments/results/three-protocols-shared-index-1to64-20261213.csv，theta=0、6 线程。KRL 72448.5 TPS，prior-key 77360 TPS。每笔窗口内提交分摊的 lock_call_total_ns 与 release_total_ns 合计分别约 63.32 和 58.90 微秒，包含尝试、计时及事务结束开销，不代表纯 mutex 等待。

本地 v2、持续 YCSB-E 单操作、no-wait、named_fast_locks=True 时默认启用 include/concurrency_control/lock_manager/stream_key_locks.h。矩阵增加 stream_key_slots=False 或命令加 --stream-key-slots 0 可恢复旧命名分片实现。新 CSV 的 key_lock_table 为 stream-slots。复测请另设 output、log_dir，保留旧数据。

本地事务 ID 对上下文数量取模定位独占写槽，预留连续持锁数组。先发布当前批次再检查其他槽，扫描间只读状态。可能冲突时一次只持有一个对方槽的 mutex，区间外包络只用于排除不相交，细查调用原协议冲突矩阵。冲突时只撤回当前批次。保留 KRL 瞬时意向检查、事务结束释放、原边界核对与逐键计数。该锁表是本项目工程优化。只支持扫描和插入，不用于多操作事务或共享外部事务状态。

Release runner 编译成功，未运行测试或实验。关注大线程数遍历槽的代价，以及双方同时登记后均回滚的可能性。复测对照 TPS、加锁和释放耗时、窗口内回滚、重试耗尽、锁释放错误及扫描结果。
