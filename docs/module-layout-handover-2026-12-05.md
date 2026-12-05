# 模块划分交接（2026-12-05）

## 本次目标

按 `workload`、`txn`、`concurrency_control`、`system`、`storage`、`transport` 六个模块整理代码，并让本地协议从同一个 `rrl_workload_runner` 入口运行。选择协议使用 `--cc`，工作负载和实验参数由同一套选项解析。

## 当前目录职责

| 模块 | 当前代码位置 | 职责 |
|---|---|---|
| `workload` | `include/workload/`、`src/workload/` | 负载参数、请求 trace 和生成器。官方 YCSB-E 生成逻辑位于 `official_ycsb_e.*`，历史偏斜压力负载单独位于 `legacy_ycsb_e_skew.*`。 |
| `txn` | `include/txn/`、`src/txn/` | 事务 trace 的执行、提交/回滚、重试、统计以及跨后端共享的数据装载。 |
| `concurrency_control` | `include/concurrency_control/`、`src/concurrency_control/` | 锁管理器、等待策略、锁模式，以及 key-range、层级和谓词锁计划。ARIES/KVL、leaf-range KVL 和 Griffin 的协议代码也归在这里。 |
| `system` | `include/system/`、`src/system/` | 运行形态和进程边界。`standalone/` 是本地单机执行入口；`client_server/` 是整笔事务 RPC；`disaggregated/` 是单边 RDMA 系统路径。 |
| `storage` | `include/storage/`、`src/storage/` | 本地 B+ 树、B-link、RDMA 索引和数据初始化。 |
| `transport` | `include/transport/`、`src/transport/` | TCP 消息和 RDMA 通信实现。 |
| `benchmarks` | `benchmarks/` | 可执行程序入口和微基准。`workload_runner.cpp` 现在只调用 `system/standalone` 的公共入口。 |

`ARIES/KVL` 和 `leaf-range KVL` 的适配代码放在 `src/system/standalone/`，负责把公共 `WorkloadTrace` 和运行参数交给各自协议执行器。它们的协议实现和专用 B+ 树页访问代码放在 `src/concurrency_control/aries_kvl/`、`src/concurrency_control/leaf_range_kvl/`。这两种算法将锁协议与叶页操作紧密结合，暂时保留协议内部的索引操作。

## 公共实验入口

构建目标只有一个工作负载 runner：`rrl_workload_runner`。例如：

```sh
build/rrl_workload_runner --index v2 --cc next-key --workload ycsb-e   --keys 2097152 --txns 5000 --range 100 --threads 32 --seed 8   --zipf 0.9 --warmup 10 --duration 10 --format csv

build/rrl_workload_runner --index v2 --cc aries-kvl --workload ycsb-e   --keys 2097152 --txns 5000 --range 100 --threads 32 --seed 8   --zipf 0.9 --warmup 10 --duration 10

build/rrl_workload_runner --index v2 --cc leaf-range-kvl --workload ycsb-e   --keys 2097152 --txns 5000 --range 100 --threads 32 --seed 8   --zipf 0.9 --warmup 10 --duration 10 --wait-policy no-wait
```

同一参数集会先由公共 workload 生成 trace，再按 `--cc` 交给所选协议。标准 `ycsb-e` 每个事务是一条操作，扫描和插入比例、扫描长度及键分布由官方 YCSB-E 生成器处理；`--ops` 仍服务于其他负载和单独的 `ycsb-e-skew` 压力负载。ARIES/KVL 与 leaf-range KVL 的矩阵脚本已改为调用 `build/rrl_workload_runner`，通过 `--cc` 指定协议。

预生成 trace 按 trace 顺序生成并插入键。并发运行时，各线程的插入确认顺序可能不同，因此它不能模拟官方客户端在每次插入完成后立即更新全局插入计数器的完整时序；这个限制需要在解释官方负载对齐程度时保留。

## 仍需继续拆分的部分

本次完成的是模块边界的第一段迁移。`src/txn/record_workload.cpp`、`src/txn/precision_workload.cpp` 仍承担多种协议的事务执行编排，`src/system/standalone/workload_runner.cpp` 仍有较多选项分派和统计输出。后续可以继续把公共事务生命周期与各协议的 acquire/release 路径分开，并将运行统计统一为共享结果结构。当前没有改变协议语义或实验配置，也没有启动构建和实验。
