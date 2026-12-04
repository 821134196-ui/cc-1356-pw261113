"""端到端演示：主从组提交 + 回执前失联 + 三态对账 + 旧主重启。

运行：python3 -I demo/run_demo.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from minidb.cluster import Cluster, Network
from minidb.client import Client, COMMITTED, NOT_COMMITTED, IN_DOUBT
from minidb.oracle import Oracle
from minidb.harness import MODE_LABELS

import random
import shutil
import tempfile
import time


def single_run(mode: str, seed: int = 7) -> None:
    print("#" * 78)
    print(f"# 刷盘策略：{MODE_LABELS[mode]}")
    print("#" * 78)
    rng = random.Random(seed)
    base = tempfile.mkdtemp(prefix=f"demo-{mode}-")
    try:
        cluster = Cluster(base, [f"n{i}" for i in range(5)], mode,
                          Network(latency=0.001, rng=rng))
        cluster.elect("n0")
        client = Client(cluster, "app", timeout=1.0, strict_in_doubt=True)
        oracle = Oracle()

        txns = [f"tx-{i:02d}" for i in range(12)]
        muts = {t: [("accounts", f"acct-{i}", rng.randint(1, 999)),
                    ("ledger", f"entry-{i}", i)] for i, t in enumerate(txns)}
        for t in txns:
            oracle.record(t, muts[t])

        # 在 tx-04 上制造"本地落盘后、复制确认前"的失联
        crash_txn = "tx-04"
        if mode == "quorum_fsync":
            cluster.nodes["n0"].add_hook(crash_txn, "post_local", "crash")
        else:
            cluster.nodes["n0"].add_hook(crash_txn, "post_local", "crash")

        verdicts: dict[str, str] = {}
        print("\n[1] 向主 n0 顺序提交多表事务（跨多个组提交批次）...")
        for t in txns:
            try:
                r = client.write(muts[t], txn=t)
                verdicts[t] = r.status
            except Exception:
                verdicts[t] = client.receipts[t].status
            if cluster.nodes["n0"].role == "down":
                print(f"    !! 主 n0 在处理 {t} 的回执前崩溃（连接已断）")
                break
            time.sleep(0.04)

        print("\n[2] 故障切换：选举新主（epoch +1）...")
        new_id, epoch, _ = cluster.failover("n0")
        print(f"    新主 = {new_id}，当前代次 epoch = {epoch}")

        print("\n[3] 客户端对失联事务做三态对账（旧主尚未恢复）...")
        for t in txns:
            if t not in verdicts or verdicts[t] == IN_DOUBT:
                verdicts[t] = client.write(muts[t], txn=t).status
        crash_receipt = client.receipts[crash_txn]
        label = {COMMITTED: "确定提交", NOT_COMMITTED: "确定未提交",
                 IN_DOUBT: "仍待核对"}[crash_receipt.status]
        print(f"    {crash_txn} -> {label}  {crash_receipt.detail}")

        print("\n[4] 旧主 n0 重启：重放 WAL、与新主对账（分叉截断）、接受代次 fencing...")
        orphan = cluster.restart_node("n0")
        print(f"    崩溃现场孤儿事务：{sorted(orphan)}")
        cluster.drain_background()
        time.sleep(0.1)

        print("\n[5] 待核对事务在旧主恢复后最终闭合...")
        for t in txns:
            if verdicts.get(t) == IN_DOUBT:
                final = client.resolve_in_doubt(t)
                verdicts[t] = final.status
                print(f"    {t} 最终核对 -> {label_of(final.status)}  {final.detail}")
                if final.status == NOT_COMMITTED:
                    rec = client.redo(muts[t], txn=t)
                    oracle.record(rec.redo_txn, muts[t])
                    oracle.note_verdict(rec.redo_txn, COMMITTED)
                    print(f"        已以新事务号 {rec.redo_txn} 补做提交")

        for t, v in verdicts.items():
            oracle.note_verdict(t, v)

        cluster.wait_caught_up(timeout=5.0)
        report = oracle.verify(cluster, client)
        print("\n[6] Oracle 对照全部提交历史校验：")
        for line in report.summary().splitlines():
            print("    " + line)

        # 额外断言：无幽灵、无重复更新
        for nid, n in cluster.nodes.items():
            assert not n.storage.duplicate_applies(), f"{nid} 存在重复更新"
        print("    重复更新检查：无（每个事务至多应用一次）")

        print("\n[7] 集群事件时间线：")
        for _, ev in cluster.event_log:
            print("    -", ev)

        for n in cluster.nodes.values():
            n.close()
        print()
    finally:
        shutil.rmtree(base, ignore_errors=True)


def label_of(status: str) -> str:
    return {COMMITTED: "确定提交", NOT_COMMITTED: "确定未提交",
            IN_DOUBT: "仍待核对"}[status]


if __name__ == "__main__":
    for m in ("quorum_fsync", "local_fsync_async", "nofsync"):
        single_run(m)
