# 十一协议六组本地 YCSB-E 图（数据版本 1f5b419）

数据来源：`.66` `/home/dell/RDMARange/RdmaRangeLock/experiments/results/eleven-1f5b419/{A..F}.csv`
（归档提交 `3ab20ab`，运行版本 `1f5b419`，六组各 792/792 点完成）。

## 文件命名

- `exp<组>-all-6t-theta-tps.png`：6 线程，**全部 11 协议同图**，吞吐随 zipf θ（0,0.1,0.3,…,1.5）
- `exp<组>-all-theta0-threads-tps.png`：θ=0，**全部 11 协议同图**，吞吐随线程数（1,2,4,6,8,16,32,64，log2 横轴）
- `exp<组>-<协议族>-6t-theta-tps.png`：6 线程，按协议族分开，吞吐随 zipf θ（0,0.1,0.3,…,1.5）
- `exp<组>-<协议族>-theta0-threads-tps.png`：θ=0，吞吐随线程数（1,2,4,6,8,16,32,64，log2 横轴）
- `exp<组>-<协议族>-6t-theta-rollback.png`、`...-theta0-threads-rollback.png`：全部六组、全部四个协议族

协议族：

- `v2`：aries-kvl、lomet-krl、graefe-modes、precision-lock（共享 v2 B+ 树）
- `deneva`：deneva-single / double / middle（v2 索引 + 各自页/层级锁）
- `griffin`：griffin、griffin-ppl（griffin 索引）
- `citron`：citron-no-wait、citron-native（本地段树；native 为 Bakery 取票）

## 六组配置（均 hot-unique 插入、95% 扫描/5% 插入、no-wait）

| 组 | 初始键数 | max_attempts（含首次） | 扫描范围 |
|---|---:|---:|---|
| A | 2,097,152 | 1,000 | 1–100 行 |
| B | 2,097,152 | 1 | 1–100 行 |
| C | 100,000 | 1,000 | 1–100 行 |
| D | 100,000 | 1 | 1–100 行 |
| E | 100,000 | 1,000 | 随机宽度至键空间的 1/64 |
| F | 100,000 | 1 | 随机宽度至键空间的 1/64 |

## 回滚率口径

按 `docs/rollback-rate-window-2026-12-14.md`：

- B/D/F（max_attempts=1）每笔逻辑事务只有一次尝试，`aborted` 是窗口内终态回滚，
  `committed` 是窗口内提交，因此 `R/(R+C) = aborted/(aborted+committed)` 可直接计算。
- A/C/E（max_attempts=1000）的 v2/Griffin/Citron 协议：CSV 未单列窗口外最终回滚，
  图中用 `R ≈ retry_exhausted`（上界；最多含 `late_aborts` 条窗口外的第 1000 次尝试，
  相对百万级提交量误差可忽略，图脚已标注 upper bound）。不使用尝试级 `aborted` 占比。
- Deneva 适配器的 `exhausted` 不计入超时晚中止，A/C/E 中 `R = retry_exhausted` 精确；
  B/D/F 中它与 `aborted` 相等。
