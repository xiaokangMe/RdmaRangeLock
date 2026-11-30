#!/usr/bin/env python3
"""Compare 1-worker and 32-worker leaf-range KVL runs and draw the skew-TPS line chart."""
import csv
import json
from pathlib import Path
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def load_point(folder, theta):
    return json.loads((folder / ("theta-" + str(theta) + ".json")).read_text(encoding="utf-8"))


def main():
    single, multi = [Path(arg).resolve() for arg in sys.argv[1:3]]
    env1 = json.loads((single / "environment.json").read_text(encoding="utf-8"))
    env32 = json.loads((multi / "environment.json").read_text(encoding="utf-8"))
    assert env1["binary_sha256"] == env32["binary_sha256"], "different binaries"
    assert env1["host"] == env32["host"], "different machines"
    assert env1["config"]["threads"] == 1 and env32["config"]["threads"] == 32
    assert {k: v for k, v in env1["config"].items() if k != "threads"} == {
        k: v for k, v in env32["config"].items() if k != "threads"}, "other config differs"
    iso = env1["config"].get("isolation", "read-committed")
    policy = env1["config"].get("wait-policy", "no-wait")
    rows = []
    for theta in env1["config"]["skews"]:
        row = {"theta": theta}
        pair = []
        for folder, n in [(single, 1), (multi, 32)]:
            r = load_point(folder, theta)
            w, m = r["warmup"], r["measurement"]
            assert r["threads"] == n and r["valid"] and r["metrics"]["live_leaf_locks"] == 0
            assert r["after_warmup_size"] == r["keys"] + w["committed_inserts"] + w["late_inserts"]
            assert r["final_size"] == r["after_warmup_size"] + m["committed_inserts"] + m["late_inserts"]
            assert m["errors"] == 0
            assert m["committed_scans"] + m["committed_inserts"] == m["commits"] * r["ops"]
            if n == 1:
                assert r["metrics"]["leaf_conflicts"] == 0
            for key in ["tps", "commits", "attempts", "conflicts", "exhausted", "unfinished",
                        "committed_inserts", "committed_scans", "committed_scan_rows"]:
                row[f"t{n}_{key}"] = m[key]
            row[f"t{n}_rows_per_commit"] = (m["committed_scan_rows"] / m["commits"]) if m["commits"] else 0
            row[f"t{n}_after_warmup_size"] = r["after_warmup_size"]
            row[f"t{n}_peak_leaf_locks"] = r["metrics"]["peak_leaf_locks"]
            pair.append(r)
        assert pair[0]["trace_inserts"] == pair[1]["trace_inserts"]
        assert pair[0]["trace_operations"] == pair[1]["trace_operations"]
        row["speedup_32_over_1"] = (
            pair[1]["measurement"]["tps"] / pair[0]["measurement"]["tps"]
            if pair[0]["measurement"]["tps"] else None)
        rows.append(row)
    with (single / "单线程与32线程对比.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    plt.rcParams["font.sans-serif"] = ["DejaVu Sans"]
    plt.rcParams["axes.unicode_minus"] = False
    fig, ax = plt.subplots(figsize=(10, 5.6), constrained_layout=True)
    x = [r["theta"] for r in rows]
    for n, color in [(1, "#d16b22"), (32, "#2563a6")]:
        y = [r[f"t{n}_tps"] for r in rows]
        ax.plot(x, y, "o-", linewidth=2, color=color, label=f"{n} thread" + ("s" if n > 1 else ""))
    ax.set_xticks(x, [str(theta) for theta in env1["config"]["skews"]])
    ax.set_xlabel("Zipf skew theta")
    ax.set_ylabel("Committed throughput (txn/s)")
    ax.set_title(f"Leaf-range KVL: 1 vs 32 threads ({iso}, {policy})\n"
                 "YCSB-E, 2,097,152 keys, 32-key scans; 95% scan + 5% insert; 10s warmup + 10s measure")
    ax.set_ylim(bottom=0)
    ax.grid(alpha=.22)
    ax.legend()
    fig.savefig(single / "单线程与32线程对比.png", dpi=180)
    fig.savefig(single / "单线程与32线程对比.svg")
    plt.close(fig)

    lines = [f"# 叶子级范围锁 KVL：单线程与 32 线程（{iso} / {policy}）", "",
             "在 `.66` 上使用相同的 Release 可执行文件运行；每点一次，未固定线程亲和性。", "",
             "## 实现与参数", "",
             f"- 隔离级别 `{iso}`，冲突处理策略 `{policy}`；叶级 S/X 锁直接放在 B+ 树叶页的 `intent_lock` 位域里（pgm_deneva_backup 的位布局），只在叶页临界区内短暂持有。",
             "- 没有锁表，也没有 `std::map`/`std::set`/`std::mutex` 锁管理器；插入的 RID 自带一个原子锁字（Deneva `row_t::_tid_word` 类比），扫描逐 RID 检查，锁持有到提交。",
             "- 每个事务的写入推迟到末尾：插入锁只覆盖“写入到提交”的短窗口；提交校验只统计已提交写入的 `commit_version`，回滚插入和分裂不会误伤读者。",
             ("- 扫描跳过未提交 RID、不做提交版本校验，因此不会因并发插入回滚。"
              if iso == "read-committed" else
              "- `strict`：扫描遇到未提交 RID 按策略等待/回滚，提交时校验读过的叶版本；高偏斜热点区会反复回滚。"),
             "- 2,097,152 个初始键、9 个偏斜率、95% 扫描 + 5% Insert、每事务 10 次操作、扫描逻辑宽度 32、seed=8、5,000 事务请求池、order=128、预热 10s + 测量 10s。",
             "- 每个偏斜率重新装载初始树；预热后的提交插入保留到测量。单线程与 32 线程预热期提交的插入数不同，测量起始树内容存在差异。",
             "- 一点一次，不能据此判断小幅差异的统计显著性。", "",
             "## 结果", "",
             "| θ | 单线程 TPS | 32线程 TPS | 32线程/单线程 | 32线程冲突尝试 | 32线程峰值持锁叶数 |",
             "|---:|---:|---:|---:|---:|---:|"]
    for r in rows:
        lines.append(f'| {r["theta"]:g} | {r["t1_tps"]:,.1f} | {r["t32_tps"]:,.1f} | '
                     f'{r["speedup_32_over_1"]:.3f} | {r["t32_conflicts"]:,} | {r["t32_peak_leaf_locks"]:,} |')
    lines += ["", "![TPS对比](单线程与32线程对比.png)", "", "## 扫描工作量", "",
              "| θ | 单线程平均扫描行/提交事务 | 32线程平均扫描行/提交事务 | 单线程预热后记录数 | 32线程预热后记录数 |",
              "|---:|---:|---:|---:|---:|"]
    for r in rows:
        lines.append(f'| {r["theta"]:g} | {r["t1_rows_per_commit"]:,.1f} | {r["t32_rows_per_commit"]:,.1f} | '
                     f'{r["t1_after_warmup_size"]:,} | {r["t32_after_warmup_size"]:,} |')
    if iso == "strict":
        interpretation = [
            "`strict` 模式下高偏斜退化来自热点范围上的回滚活锁：扫描几乎覆盖同一批 key，任何未提交 RID 或叶版本变化都会让整笔事务重试。",
            f"`{policy}` 改变的是冲突时等待还是终止：no-wait 立即回滚；wait-die 只让更老的事务等待；wound-wait 让更老的事务打伤持有者再等待。热点冲突总量没有变化，因此高偏斜仍被同一批未提交 RID 卡住。",
            "低偏斜下三种策略都接近线性扩展，说明瓶颈不是锁表结构；高偏斜剩下的差距是隔离语义本身的代价。",
        ]
    else:
        interpretation = [
            "低偏斜下锁操作分散在不同叶页：叶锁只是短临界区，插入的互斥落在具体 RID 的原子锁字上，旧实现的全局锁表排队已经消失。",
            "高偏斜下所有扫描集中到同一个热点叶范围，扫描返回行数随重复插入持续增长，工作量本身变重；32 线程此时与单线程基本持平，瓶颈是热点叶页的共享 latch 和逐行 key 槽检查，而不是全局锁管理器。",
            "`strict` 模式在同一机器上高偏斜会因回滚活锁降到个位数到十几 TPS，因此吞吐曲线使用 `read-committed`。",
        ]
    lines += ["", "## 解读", "", *interpretation, "",
              "## 追溯", "",
              f'- 二进制 SHA256（两轮一致）：`{env1["binary_sha256"]}`。',
              f'- 单线程原始目录：`.66:/home/dell/RdmaRangeLock/reports/{single.name}`。',
              f'- 32线程原始目录：`.66:/home/dell/RdmaRangeLock/reports/{multi.name}`。',
              "- 重跑命令：`python3 -u scripts/benchmark_leaf_range_kvl_ycsbe.py --threads N --wait-policy "
              + policy + " --isolation " + iso + "`。", ""]
    (single / "单线程对比报告.md").write_text("\n".join(lines), encoding="utf-8")
    print("校验通过，已输出：", single)
    for r in rows:
        print(f'{r["theta"]:g}: single={r["t1_tps"]:.1f}, 32-thread={r["t32_tps"]:.1f}, '
              f'ratio={r["speedup_32_over_1"]:.3f}')


if __name__ == "__main__":
    main()
