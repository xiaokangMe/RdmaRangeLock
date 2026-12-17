# Griffin-PPL 论文复现交接（2026 年 12 月 14 日）

适用于 .66 rdma-deepseek 本地单机。原始 Griffin 见 [原版交接](Griffin论文复现交接-2026-12-14.md)。本篇根据 Bessho 与 Kawashima 的 Fast Hybrid Transactional Index with Scalable Phantom Avoidance，IEEE CANDARW 2024，DOI 10.1109/CANDARW64572.2024.00015。

## 入口与实现

统一 rrl_workload_runner，使用 --index griffin --cc griffin-ppl。griffin-pl 是历史别名，不代表 PPL。选 --cc griffin 使用原版。选 --cc bw-rescan 配合论文模式使用独立 OpenBwTree 复扫基线。

- src/concurrency_control/griffin/griffin.cpp 中 Impl::Segment 和 release 对应第 39 页 Algorithm 2。每工作线程独占 Lu、Lp 两个 FIFO 段。先发布再查所有相关线程段。head 和 tail 使用顺序一致的原子读写。没有 Griffin Sync Manager。树自己的 epoch 回收仍保留。
- 每段独立累计 8 次发布，事务结束时由工作线程推进已终止前缀，Lu 在推进前应用已提交的插删。剩余条目在预热或测量结束、线程静止时排空。快照中的 pending_keys 包括这些余项。
- 用 8 槽循环数组适配单线程同时仅一笔单操作事务。为防止槽位复用时误读，原子读取边界并复核 head。哈希表保留同键写者 CAS 和取得写权后的查重复核。PPL 中止后工作线程恢复前像。原版仍使用后台撤销。以上是实现选择。
- 本地 PPL 入口仅支持单操作论文负载和官方流式 YCSB-E，扫描为左闭右开。未扩展到一般多操作事务、协程、RPC、单边 RDMA。数据库记录内容的完整隔离超出本文范围。

## 实验口径

scripts/griffin_ppl_matrix.py 对应图 5、图 6，单组测量 10 秒、不预热、一次尝试。ppl-a 为纯 Lookup，ppl-heavy 为 50% Insert 与 50% Scan。与普通项目 YCSB-E 分开。两种混合索引在 PPL 论文模式都先查哈希，发布 Lu 后检查 Lp 和其他 Lu。复扫基线使用树的唯一键检查。

重负载沿用十万个随机五字节编码键，范围上限为键空间的 1/64。第 40 页未说明是否继承原版 100 条停止条件，当前按完整范围扫描。三者相同。论文未明确的线程采样点、种子见脚本。CSV 的 paper_insert_c/r 和 paper_scan_c/r 只计窗口内终态，分别计算 R/(C+R)，无样本记 NA。不可将此单尝试口径照搬到允许重试的其他实验。

Release 主程序编译通过。未运行正确性测试、实验或矩阵脚本，未验证并发防幻读、内存回收和论文吞吐。
