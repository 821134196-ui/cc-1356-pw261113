"""不同刷盘策略的不确定窗口对比。

运行：python3 -I demo/compare_windows.py
对同一组工作负载与故障注入，跑三种刷盘策略并打印：
  - 三个崩溃注入点的三态结局；
  - W1 落盘窗口 / W2 提交窗口 / W3 客户端闭合窗口（均值、P95）；
  - 各节点 fsync 次数；
  - Oracle 校验结论（无幽灵、无重复更新、节点一致）。
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from minidb.harness import FuzzRunner, MODE_LABELS


def main() -> None:
    rows = []
    for mode in ("quorum_fsync", "local_fsync_async", "nofsync"):
        r = FuzzRunner(mode, n_txns=18, seed=7).run()
        rows.append((mode, r))

    print("=" * 92)
    print("一、崩溃点三态结局（同一工作负载、同一故障注入）")
    print("=" * 92)
    header = f"{'策略':<34}{'pre_append':^16}{'post_local':^16}{'post_quorum':^16}"
    print(header)
    print("-" * 92)
    for mode, r in rows:
        name = MODE_LABELS[mode]
        print(f"{name:<34}"
              f"{r.crash_outcomes.get('pre_append', '-'):^16}"
              f"{r.crash_outcomes.get('post_local', '-'):^16}"
              f"{r.crash_outcomes.get('post_quorum', '-'):^16}")
    print()
    print("含义：pre_append=写 WAL 前掉电；post_local=本地落盘后/复制确认前掉电；")
    print("      post_quorum=多数派确认后、客户端回执前掉电。")

    print()
    print("=" * 92)
    print("二、不确定窗口（毫秒）")
    print("=" * 92)
    print(f"{'策略':<34}{'W1 落盘(avg)':^14}{'W2 提交(avg)':^14}"
          f"{'W3 闭合(avg)':^14}{'W3 P95':^12}")
    print("-" * 92)
    for mode, r in rows:
        s = r.stats()
        print(f"{MODE_LABELS[mode]:<34}"
              f"{s['w1_ms_avg']:>12.3f}  {s['w2_ms_avg']:>12.3f}  "
              f"{s['w3_ms_avg']:>12.3f}  {s['w3_ms_p95']:>10.3f}")
    print()
    print("W1=BEGIN 到本地持久点；W2=BEGIN 到提交达成；W3=BEGIN 到客户端拿到最终结论")
    print("（IN_DOUBT 事务的 W3 持续到旧主重启核对，因此显著大于 W2）。")

    print()
    print("=" * 92)
    print("三、刷盘开销与正确性")
    print("=" * 92)
    print(f"{'策略':<34}{'主 fsync 次数':^16}{'Oracle 校验':^16}{'待核对数':^12}")
    print("-" * 92)
    for mode, r in rows:
        leader_fsync = max(r.fsyncs.values()) if r.fsyncs else 0
        verdict = "通过 ✓" if r.verify_ok else "失败 ✗"
        print(f"{MODE_LABELS[mode]:<34}{leader_fsync:^16}{verdict:^16}"
              f"{r.in_doubt_initial:^12}")
        if not r.verify_ok:
            for p in r.verify_problems:
                print("    ✗", p)

    print()
    print("结论：")
    print("  * S1 多数派 fsync：W2 最长（要等复制往返），但 post_local 崩溃也能由从节点")
    print("    保住已确认事务，不确定窗口最短、零数据丢失。")
    print("  * S2 本地 fsync 异步复制：W2 短，但主独自落盘的事务在切换后变为待核对，")
    print("    需等旧主恢复才能闭合 W3。")
    print("  * S3 仅页缓存：W1/W2 最短、fsync 最少，但掉电丢失页缓存尾部，post_local")
    print("    事务确定未提交，持久化保证最弱。")


if __name__ == "__main__":
    main()
