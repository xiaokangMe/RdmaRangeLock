# 2026-12-24 本地消融归档

本目录保存研究对照。主分支代码基线见 9e40fcf，隔离实验没有替换默认执行路径。每组使用独立目录解包 replay.tgz。ag、ix、hij 包含各自的完整源码、原始输出、测试和运行脚本，需重新构建 Release 二进制。trio 复用基线。原始二进制的 SHA-256 供追溯。

|目录|测量内容|
|---|---|
|[ablation](ablation/README.md)|.66 与 .67 的历史消融，热点映射不同，分别比较|
|[trio](trio/README.md)|KVL、KRL、Prior-Key 的批量加锁和过滤开关|
|[ag](ag/README.md)|资源锁表、事务槽、稳定锁对象和固定扫描对照|
|[ix](ix/points.csv)|后继 IX 发布与只检查的五轮配对，probe=0 发布，probe=1 只检查|
|[hij](hij/README.md)|V2 与 Deneva 页树的一遍和两遍扫描、并发复读及叶页闩锁等待|

IX 的定向交错测试中，原版 800 次双回滚，只检查版 0 次。两版均拒绝 800 次过期扫描。只检查版依赖插入叶页排他闩锁和扫描复验，仅验证了单操作 No-Wait。查看 ix 包内 test.log、grid.log 和 run.py。regression.txt 为主线推送前的七项回归记录。
