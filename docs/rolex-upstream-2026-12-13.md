# ROLEX 官方源码本地接入

.66 独立目录 ~/RDMARange/ROLEX-016a397，来自 iotlpf/ROLEX 016a397。local/rolex-unmodified 为未改源码构建，仍要求显式大页。build-local/rolex 为兼容版，允许匿名映射并申请 THP，不保证实际分配大页。两者均使用上游默认 -O0，官方入口运行固定五秒本地负载。Gflags 2.2.2 来自 Ubuntu jammy 的 libgflags-dev 和 libgflags2.2，用 dpkg-deb -x 解包到 local，未修改主机软件包。

## 统一执行器

在新的干净官方 016a397 副本上先应用 integrations/rolex/upstream-016a397.patch，.66 现有副本已应用。以下在 RdmaRangeLock 根目录执行。

```bash
cmake -S . -B build-rolex-native -DRRL_ROLEX_UPSTREAM=$HOME/RDMARange/ROLEX-016a397 -DCMAKE_BUILD_TYPE=Release
cmake --build build-rolex-native --target rrl_workload_runner -j6
build-rolex-native/rrl_workload_runner --index rolex-upstream --cc none --workload ycsb-e --keys 2097152 --threads 6 --execution-mode threads --coroutines 1 --wait-policy no-wait --range 100 --warmup 10 --duration 10
```

只编译，未运行上述实验。src/storage/index/rolex_upstream.cpp 使用官方 PLR、子模型、64 槽叶、LT/SLT、插入分裂及范围遍历。使用共享生成器的半开范围，按键和值返回，初始化在测量前完成。修改了单模型定位、预测边界、分配计数同步与叶区元数据空间。为避免上游本地扫描与插入发生数据竞争，增加子模型读写保护，每次只保护一个模型，不提供跨模型快照或事务级防幻读。本地桥恢复官方 TableEntry 和固定 128 项 SLT，满后可能拒绝插入。CirQ 只在双机路径启用。默认预留至少 262144 个叶，超过物理池上限可能触发上游断言。

### 2026-12-16 本地读槽优化

本地 rolex-upstream 用 SegmentSlots 替换适配层每子模型的 shared_mutex。每个读线程发布当前子模型号并复核写标志，退出时清空。前 64 槽连续存放且各自按 64 字节对齐，额外线程使用溢出链，槽在索引析构时释放。写入先 CAS 关闭该模型的读入口，再检查所有已登记槽，等待同模型读者退出。每线程一次只访问一个模型，禁止嵌套使用读槽。写入检查成本随已登记读线程数增长，同模型写仍串行。该机制只保护本地索引访问，不提供事务级防幻读。未做吞吐或并发验证。

## 远端边界

benchs/Rolex/rolex.cc 直接调用内存端方法。rolex_client.hpp 的 remote_scan 走 RPC，默认客户端循环未调用，rolex_server.hpp 的扫描回调没有返回结果向量。remote_requests.hpp 中单叶操作包含演示数据。论文第 8 页批量单边读取、LT 锁位 CAS 和加锁后重新读取、跨机模型维护均未在本次本地入口实现。旧 rolex-rdma 的 read_dir 逐项读取全目录，不能用作论文基线。

## 双机单边路径交接（2026-12-13）

分支 rdma-deepseek。新增 rolex-one-sided 是依据 FAST 2023 ROLEX 第 8–9 页设计的实验后端。使用 iotlpf/ROLEX 016a397 的 rolex/plr.hpp 和项目现有 verbs 传输。官方客户端、内存格式和重训练服务不能与这里的实现混用。仅编译，未运行，未验证并发正确性或性能。

- src/storage/index/rolex_one_sided.cpp 包含注册区布局、模型训练、读取、插入和版本切换。src/system/disaggregated/rolex_server.cpp 根据 --index 选择注册区。计算端通过 src/system/standalone/index_set.cpp 接入统一执行器。
- 启动时校验种子指纹，缓存上层分段下界。按需拉取分段模型，预测叶序号后用下界校正。范围来自共享生成器，按给定区间过滤。相邻叶和同义叶分别按最多 128 个 WR 批读，每次需依次解析同义链指针。读前后比较 LT 和模型地址。统计按 WR 计数，不能当作 doorbell 次数。
- 插入先读训练叶，再对同一链的 LT 字做 64 位 CAS，复核分段版本，重读并定位目标。满叶按 32/32 分裂，先写新叶再改旧叶，最后 CAS 发布链头并释放。全局叶号和记录数由 FAA 分配或累加，可能成为热点。分配池耗尽报错。持锁时传输中断可能遗留锁，需重启内存端。
### FAST 2023 图 4–6 与第 3.5 节核对

- 新双机格式版本 2 与旧版不兼容。LT 与 SLT 直接引用官方 rolex/leaf_table.hpp 中的 TableEntry，8 字节中 lock、leaf_region、synonym_leaf、leaf_num 分别为 1、7、8、48 位。当前单内存节点仅使用区域 0。模型参数和叶下界单独存放。SLT 第 0 项为 slotuse，剩余 255 项为同义叶指针。官方本地源码固定 128 项，两者容量不同。
- 计算端在分配第 128 个同义叶后向 CirQ 发布模型相对地址。内存端取队首，优先处理 slotuse 达 240 的待训练模型。240、空闲等待 50 微秒和队列长度是工程参数。循环队列使用 FAA 预留位置和序号发布，依赖生产者完成写入。
- 内存端按旧 LT、SLT 顺序遍历，重训时原叶保留在原地。构造新 LT 后锁住旧模型入口，排空在途写入，比较两次遍历，将重训期间新增的叶按顺序挂入新 SLT，再发布新模型地址。扫描包含前一训练叶并检查链内指针和叶校验值。论文明确无需为重训练搬动记录，之前列出的跨段迁移缺项是误读。
- 复现边界包括固定上层路由、按叶下界拟合 PLR、半开区间扫描和每叶 64 槽（论文实验为 16 槽）。读路径实时取链，未实现论文的完整学习缓存。分裂分配使用两个独立 FAA，写回使用批量 WR。模型和旧表使用单调分配池，持续热点可能先耗尽模型区。无删除、崩溃恢复、跨叶快照或事务级防幻读。双机仅编译并同步二进制，尚无运行验证。

### 启动命令（未执行）

两端使用 RoCE v2、mlx5_0、GID 3。每轮重新启动内存端，避免上一轮插入污染下一轮。重新编译后要同步服务端。不要省略两端的 --index。

内存端 .67（10.0.0.4）

```bash
cd ~/RDMARange/rolex-one-sided-20261213
export RRL_RDMA_DEVICE=mlx5_0 RRL_RDMA_GID_INDEX=3
./rrl_rolex_rdma_server --index rolex-one-sided --config one-sided.json
```

计算端 .66（10.0.0.3）

```bash
cd ~/RDMARange/RdmaRangeLock
cmake --build build-rolex-native --target rrl_workload_runner rrl_rolex_rdma_server -j8
export RRL_RDMA_DEVICE=mlx5_0 RRL_RDMA_GID_INDEX=3
build-rolex-native/rrl_workload_runner --index rolex-one-sided --cc none --workload ycsb-e --keys 2097152 --txns 10000 --ops 1 --threads 6 --execution-mode threads --coroutines 1 --wait-policy no-wait --range 100 --warmup 10 --duration 10 --rdma-host 10.0.0.4 --data-port 19879
```
