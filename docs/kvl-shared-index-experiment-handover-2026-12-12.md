# ARIES/KVL 共享索引实验交接

日期：2026-12-12（Asia/Shanghai）  
仓库：/home/dell/RDMARange/RdmaRangeLock  
分支：rdma-deepseek  
交接时 HEAD：36e3b8c 合并分项计时与范围锁优化

## 目标

在四协议共用的本地 v2 B+ 树上，测量当前 ARIES/KVL 执行路径的 YCSB-E 吞吐与冲突统计。共享索引改动已提交到 fa51339，后续按[最新实验交接](experiment-baseline-2026-12-14.md)选用版本。

本轮代码改动位于 src/system/standalone/aries_kvl_adapter.cpp。范围扫描在叶页 latch 下逐键获取事务时长 S 锁，取得锁后立即读取记录并累计行数与 checksum；结果不再先写入临时候选 vector，再于扫描后遍历。扫描同时锁住首个范围外的后继键，树尾时锁 EOF。插入由 BTreeLatch::insert_duplicate_guarded 在目标叶页排他 latch 下确定真实后继并申请锁，成功后立即插入。已取得的事务锁持有到提交或回滚。

成功扫描路径没有加锁后的候选集复扫。锁冲突时仍释放页 latch，等待后重启当前扫描或插入，从索引重新定位。该路径处理等待期间的并发插入和页分裂，不应在实验分支中移除。

## 实验入口与配置

runner 为 build-modular/rrl_workload_runner。建议先编译当前工作区，再运行相同配置下的单线程和 32 线程实验，并覆盖三种冲突策略。命令行参数按当前 src/system/standalone/options.cpp 定义。

    cd /home/dell/RDMARange/RdmaRangeLock
    cmake --build build-modular --target rrl_workload_runner -j 8

    out=docs/reports/kvl-shared-index-strict2pl-2026-12-12
    mkdir -p "$out"

    for threads in 1 32; do
      for policy in no-wait wait-die wound-wait; do
        build-modular/rrl_workload_runner \
          --workload ycsb-e \
          --index v2 \
          --cc aries-kvl \
          --threads "$threads" \
          --keys 2097152 \
          --range 100 \
          --zipf 0.99 \
          --scan-proportion 0.95 \
          --seed 7 \
          --order 128 \
          --warmup 10 \
          --duration 10 \
          --wait-policy "$policy" \
          --max-attempts 1000 \
          --wait-timeout-ms 100 \
          > "$out/t$threads-$policy.jsonl" 2>&1
      done
    done

YCSB-E 持续请求流按每事务一个操作生成，扫描与插入比例为 95%/5%。--ops 对官方 YCSB-E 不会把一个事务改成十个操作。--range 100 是最大扫描长度，实际长度按官方生成器分布抽取。每个结果文件应保留 runner 原始 JSON 输出及标准错误。

如需降低运行顺序造成的热状态偏差，可把线程数与策略顺序交错安排。若追加重复轮次，文件名增加轮次编号，不能覆盖首轮原始数据。

## 结果记录

每个配置记录实际提交数、TPS、attempts、aborts、exhausted、unfinished、errors、committed scans/inserts、扫描行数、checksum，以及锁请求和等待次数。汇总表按线程数和冲突策略列出原始值。存在错误或未完成事务的配置单独标记，不要只摘取 TPS。

这组实验反映当前工作区的端到端表现。它不是严格的“有无复扫”消融实验，因为当前工作区还包含共享索引适配、锁路径和 runner 接入等先前改动。与历史数据比较时，先核对索引实现、请求流语义、线程数、页容量、键数、扫描长度和等待策略是否完全一致。

## 接手时需要注意

- src/system/standalone/workload_runner.cpp 将 --cc aries-kvl 路由到共享索引适配器，并要求 --index v2。
- src/concurrency_control/aries_kvl/aries_kvl.cpp 保留旧 aries::Index API 的论文实现，其中有阻塞后的版本号重验证。上述 runner 不调用那条旧私有索引路径。
- 不要把锁冲突等待后的重新定位描述为成功加锁后的确认性复扫。
- 接手后先记录 git status --short --branch。不要使用 git reset --hard、git clean 或覆盖式 checkout。
- 本交接没有运行实验。实验前重建 runner，确保测到的是当前源代码。
