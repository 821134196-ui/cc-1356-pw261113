"""测试框架：随机故障注入演练与刷盘策略对比。

不确定窗口指标（每个事务测量）
==============================
* ``w1_durable``  —— BEGIN 进入 WAL 到本地"持久点"（fsync 或写页缓存）的时间；
* ``w2_commit``   —— BEGIN 到组提交达成（多数派/本地确认并应用）的时间；
* ``w3_client``   —— BEGIN 到客户端拿到最终结论（含失联、切换、对账）的时间，
                     IN_DOUBT 事务该窗口要等到旧主恢复才闭合。

演练剧本（三任主、三个回执前失联注入点）
========================================
* ``pre_append``  —— 连本地 WAL 都还没写主就掉电：所有策略下都确定未提交；
* ``post_local``  —— 本地已落盘/进页缓存、复制确认之前掉电：结局依刷盘策略而定；
* ``post_quorum`` —— 多数派确认之后、客户端回执之前掉电：所有策略下都确定提交。

每次崩溃后选举新主（epoch+1），客户端按三态协议对账；最后旧主依次重启，
日志分叉截断、代次 fencing，IN_DOUBT 事务在旧主恢复后闭合。
"""

from __future__ import annotations

import random
import shutil
import tempfile
import time
from dataclasses import dataclass, field

from .cluster import Cluster, Network
from .client import Client, COMMITTED, NOT_COMMITTED, IN_DOUBT
from .node import NodeDown
from .oracle import Oracle

MODE_LABELS = {
    "quorum_fsync": "S1 多数派同步 fsync（安全默认）",
    "local_fsync_async": "S2 本地 fsync + 异步复制",
    "nofsync": "S3 仅页缓存 / 周期刷盘（最快最危险）",
}


@dataclass
class RunResult:
    mode: str
    total_txns: int
    committed: int = 0
    not_committed: int = 0
    in_doubt_initial: int = 0
    in_doubt_resolved_committed: int = 0
    in_doubt_resolved_aborted: int = 0
    crash_outcomes: dict = field(default_factory=dict)
    lost_after_failover: list[str] = field(default_factory=list)
    fsyncs: dict[str, int] = field(default_factory=dict)
    w1: list[float] = field(default_factory=list)
    w2: list[float] = field(default_factory=list)
    w3: list[float] = field(default_factory=list)
    verify_ok: bool = False
    verify_problems: list[str] = field(default_factory=list)
    events: list[tuple[float, str]] = field(default_factory=list)
    duration: float = 0.0
    crash_txns: dict = field(default_factory=dict)

    def stats(self) -> dict:
        def pct(xs, q):
            if not xs:
                return 0.0
            xs = sorted(xs)
            return xs[min(len(xs) - 1, int(q * len(xs)))]
        return {
            "w1_ms_avg": 1000 * sum(self.w1) / max(1, len(self.w1)),
            "w2_ms_avg": 1000 * sum(self.w2) / max(1, len(self.w2)),
            "w3_ms_avg": 1000 * sum(self.w3) / max(1, len(self.w3)),
            "w3_ms_p95": 1000 * pct(self.w3, 0.95),
        }


class FuzzRunner:
    def __init__(self, mode: str, n_txns: int = 24, n_nodes: int = 7,
                 seed: int = 42, basedir: str | None = None,
                 submit_spacing: float = 0.05) -> None:
        self.mode = mode
        self.n_txns = n_txns
        self.n_nodes = n_nodes
        self.seed = seed
        self.rng = random.Random(seed)
        self._owned_dir = basedir is None
        self.basedir = basedir or tempfile.mkdtemp(prefix=f"minidb-{mode}-")
        self.submit_spacing = submit_spacing

    def run(self) -> RunResult:
        t_start = time.perf_counter()
        cluster = Cluster(self.basedir, [f"n{i}" for i in range(self.n_nodes)],
                          self.mode, Network(latency=0.001, rng=self.rng))
        cluster.elect("n0")
        client = Client(cluster, "c1", timeout=1.0, strict_in_doubt=True)
        oracle = Oracle()
        res = RunResult(self.mode, self.n_txns)

        txn_ids = [f"txn-{i:03d}" for i in range(self.n_txns)]
        # 每个事务写两张表：accounts 用独立 key（无覆盖，便于最终值精确比对），
        # ledger 记录事务号，便于验证多表原子性
        mutations = {
            t: [("accounts", f"acct-{i}", self.rng.randint(1, 1000)),
                ("ledger", f"row{i}", i)]
            for i, t in enumerate(txn_ids)
        }
        for t in txn_ids:
            oracle.record(t, mutations[t])

        # 三个崩溃事务，分属三任主，落在三个不同注入点
        c1 = txn_ids[2]                                   # n0: pre_append
        c2 = txn_ids[self.n_txns // 3]                    # n1: post_local
        c3 = txn_ids[2 * self.n_txns // 3]                # n2: post_quorum
        cluster.nodes["n0"].add_hook(c1, "pre_append", "crash")
        res.crash_txns = {c1: "pre_append", c2: "post_local", c3: "post_quorum"}

        verdicts: dict[str, str] = {}
        crashed_leaders: list[str] = []

        def try_write(txn: str) -> str:
            try:
                return client.write(mutations[txn], txn=txn).status
            except NodeDown:
                r = client.receipts.get(txn)
                return r.status if r else IN_DOUBT

        def run_phase(leader_id: str, hook: tuple[str, str] | None) -> None:
            if hook is not None:
                cluster.nodes[leader_id].add_hook(hook[0], hook[1], "crash")
            for txn in txn_ids:
                if txn in verdicts:
                    continue
                verdicts[txn] = try_write(txn)
                if cluster.nodes[leader_id].role == "down":
                    crashed_leaders.append(leader_id)
                    return
                time.sleep(self.submit_spacing)

        # 第一任主 n0：pre_append 崩溃
        run_phase("n0", None)
        time.sleep(0.05)
        cluster.failover("n0")                         # epoch=2, n1
        # 失联事务重新对账（旧主未恢复，可能保持 IN_DOUBT）
        for txn in txn_ids:
            if verdicts.get(txn) == IN_DOUBT:
                verdicts[txn] = try_write(txn)

        # 第二任主 n1：post_local 崩溃
        run_phase("n1", (c2, "post_local"))
        time.sleep(0.05)
        cluster.failover("n1")                         # epoch=3, n2
        for txn in txn_ids:
            if verdicts.get(txn) == IN_DOUBT:
                verdicts[txn] = try_write(txn)

        # 第三任主 n2：post_quorum 崩溃
        run_phase("n2", (c3, "post_quorum"))
        time.sleep(0.05)
        cluster.failover("n2")                         # epoch=4, n3
        for txn in txn_ids:
            if txn not in verdicts:
                verdicts[txn] = try_write(txn)

        # 三个旧主依次重启，IN_DOUBT 闭合
        indoubt = [t for t, v in verdicts.items() if v == IN_DOUBT]
        res.in_doubt_initial = len(indoubt)
        orphan_reports = {}
        for old_id in ("n0", "n1", "n2"):
            if cluster.nodes[old_id].role == "down":
                orphan_reports[old_id] = cluster.restart_node(old_id)
        cluster.drain_background()
        time.sleep(0.1)

        # 最终核对：IN_DOUBT 事务先查旧主恢复后的真实结局；
        # 确定未提交者再用原事务号幂等重做（重做是新动作，不改变"当时未提交"的事实）
        final_after_restart: dict[str, str] = {}
        for txn in indoubt:
            final = client.resolve_in_doubt(txn)
            final_after_restart[txn] = final.status

        # 在任何补做之前，先记录三个崩溃事务在"旧主恢复瞬间"的原始三态结局
        for txn, point in res.crash_txns.items():
            if txn in final_after_restart:
                res.crash_outcomes[point] = final_after_restart[txn]
            else:
                statuses = {n.query_txn(txn)
                            for n in cluster.nodes.values() if n.role != "down"}
                res.crash_outcomes[point] = (
                    COMMITTED if "committed" in statuses else NOT_COMMITTED)

        for txn in indoubt:
            if final_after_restart[txn] == COMMITTED:
                res.in_doubt_resolved_committed += 1
                verdicts[txn] = COMMITTED
            else:
                res.in_doubt_resolved_aborted += 1
                verdicts[txn] = NOT_COMMITTED

        # 记录"故障时刻结局"后，所有确定未提交的事务用新事务号补做
        # （补做是恢复动作，不改变故障时刻的三态历史结论）
        for txn in txn_ids:
            if verdicts.get(txn) == NOT_COMMITTED:
                receipt = client.redo(mutations[txn], txn=txn)
                new_id = next(k for k, v in client.receipts.items()
                              if v is receipt and k != txn)
                oracle.record(new_id, mutations[txn])
                oracle.note_verdict(new_id, COMMITTED)
                verdicts[txn] = COMMITTED

        # 校验前的恢复栅栏：所有存活从节点真正追上主并完成落盘
        cluster.wait_caught_up(timeout=5.0)

        for txn, v in verdicts.items():
            oracle.note_verdict(txn, v)
            if v == COMMITTED:
                res.committed += 1
            elif v == NOT_COMMITTED:
                res.not_committed += 1

        orphan_ids = set()
        for rep in orphan_reports.values():
            orphan_ids.update(rep)
        # 丢失以"故障时刻的原始三态结局"判定，不受后续补做影响
        raw_verdict = {txn: res.crash_outcomes.get(point)
                       for txn, point in res.crash_txns.items()}
        res.lost_after_failover = sorted(
            t for t in orphan_ids if raw_verdict.get(t, verdicts.get(t)) != COMMITTED)

        report = oracle.verify(cluster, client)
        res.verify_ok = report.ok
        res.verify_problems = report.problems()
        res.fsyncs = {nid: (n.wal.fsync_count if n.wal else -1)
                      for nid, n in cluster.nodes.items()}
        res.events = cluster.event_log
        res.duration = time.perf_counter() - t_start

        for txn in txn_ids:
            r = client.receipts.get(txn)
            if r is None:
                continue
            td = r.timings.get("to_durable", -1)
            tc = r.timings.get("to_commit", -1)
            if td and td > 0:
                res.w1.append(td)
            if tc and tc > 0:
                res.w2.append(tc)
            if r.timings.get("client_total"):
                res.w3.append(r.timings["client_total"])

        for n in cluster.nodes.values():
            n.close()
        if self._owned_dir:
            shutil.rmtree(self.basedir, ignore_errors=True)
        return res


def compare_modes(n_txns: int = 24, seed: int = 7) -> list[RunResult]:
    """同样的工作负载与故障注入，跑三种刷盘策略并对比。"""
    return [FuzzRunner(mode, n_txns=n_txns, seed=seed).run()
            for mode in ("quorum_fsync", "local_fsync_async", "nofsync")]
