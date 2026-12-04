"""客户端：组提交写入、失联切换后的三态对账与幂等重试。

三态语义
========
* ``COMMITTED``      —— 确定已提交（拿到回执，或切换后从新主/多数派查到 committed）；
* ``NOT_COMMITTED``  —— 确定未提交（新主日志里无任何痕迹，或查到 aborted）；
* ``IN_DOUBT``       —— 仍待核对（旧主掉电且无人见过该事务，只能等旧主恢复或人工介入）。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from itertools import count

from .node import NodeDown, NotLeader, NoQuorum, RpcTimeout

COMMITTED = "COMMITTED"
NOT_COMMITTED = "NOT_COMMITTED"
IN_DOUBT = "IN_DOUBT"

_MAX_ATTEMPTS = 30          # 对账重试上限，防止无主窗口期自旋


@dataclass
class Receipt:
    txn: str
    status: str                         # COMMITTED / NOT_COMMITTED / IN_DOUBT
    epoch: int                          # 最终确认该状态时集群所处代次
    attempts: int = 1
    idempotent_redo: bool = False       # 重试是否命中了去重（而非重新执行）
    detail: str = ""
    timings: dict = field(default_factory=dict)
    redo_txn: str | None = None         # 确定未提交后补做所用的新事务号

    def __str__(self) -> str:
        tag = {COMMITTED: "✓ 确定提交", NOT_COMMITTED: "✗ 确定未提交",
               IN_DOUBT: "? 待核对"}[self.status]
        return (f"事务 {self.txn} [epoch={self.epoch}] {tag}"
                f"（尝试 {self.attempts} 次）{self.detail}")


class Client:
    def __init__(self, cluster, name: str = "client", timeout: float = 2.0,
                 strict_in_doubt: bool = False) -> None:
        self.cluster = cluster
        self.name = name
        self.timeout = timeout
        # 严格模式：有节点宕机时绝不自动重做，IN_DOUBT 必须等旧主恢复核对
        # （用于教学演示三态；生产客户端通常在确定未提交后立即幂等重做）
        self.strict_in_doubt = strict_in_doubt
        self._seq = count(1)
        # 每个事务的完整回执轨迹（提交回执 persistence）
        self.receipts: dict[str, Receipt] = {}

    def new_txn_id(self) -> str:
        return f"{self.name}-{next(self._seq)}"

    # ------------------------------------------------------------------ 写入
    def write(self, mutations: list[tuple[str, str, int]],
              txn: str | None = None) -> Receipt:
        """提交一个多表更新事务，自动处理失联/切换/重试对账（迭代式，有界重试）。"""
        txn = txn or self.new_txn_id()
        attempts = 0
        t0 = time.perf_counter()
        transient = 0          # 无主/超时的连续次数
        while attempts < _MAX_ATTEMPTS:
            attempts += 1
            try:
                leader = self.cluster.leader()
                # 严格模式下重试一个已有结论的事务号时，先汇总所有存活节点的
                # 状态，避免把"待核对"重新执行；非严格模式交给节点幂等去重
                prior = self.receipts.get(txn)
                if prior is not None and self.strict_in_doubt:
                    probes = {}
                    for nid, node in self.cluster.nodes.items():
                        if node.role != "down":
                            try:
                                probes[nid] = node.query_txn(txn)
                            except NodeDown:
                                continue
                    any_down = any(n.role == "down" for n in self.cluster.nodes.values())
                    if "committed" in probes.values():
                        return Receipt(
                            txn, COMMITTED, leader.epoch, attempts,
                            idempotent_redo=True,
                            detail=f"（查询 {sorted(probes)} 确认已提交，去重返回）",
                            timings={"client_total": time.perf_counter() - t0})
                    if any_down or "unknown" in probes.values():
                        return Receipt(
                            txn, IN_DOUBT, leader.epoch, attempts,
                            detail=f"（严格模式：{sorted(probes)} 无定论，"
                                   f"保持 IN_DOUBT，不重新执行）",
                            timings={"client_total": time.perf_counter() - t0})
                    # 全部节点明确无痕迹 -> 允许提交路径幂等重做
                pending = leader.submit(txn, mutations, timeout=self.timeout)
                dedup = getattr(pending, "dedup_hit", False)
                receipt = Receipt(
                    txn=txn, status=COMMITTED, epoch=leader.epoch,
                    attempts=attempts, idempotent_redo=dedup,
                    detail=("（去重命中：该事务此前已提交，未重复执行）" if dedup
                            else "（提交回执已收到）"),
                    timings={"client_total": time.perf_counter() - t0,
                             "to_durable": _safe(pending, "durable_time", pending.start_time),
                             "to_commit": _safe(pending, "commit_time", pending.start_time)},
                )
                self.receipts[txn] = receipt
                return receipt
            except NotLeader:
                time.sleep(0.02)                    # 路由过期，刷新后重试
                continue
            except (NodeDown, NoQuorum):
                receipt = self._reconcile(txn, mutations, attempts, t0)
                self.receipts[txn] = receipt
                return receipt
            except RpcTimeout:
                # 可能是无主窗口或组提交排队：有界等待后刷新路由重试
                transient += 1
                if transient >= 5:
                    receipt = self._reconcile(txn, mutations, attempts, t0)
                    self.receipts[txn] = receipt
                    return receipt
                time.sleep(0.05)
        return Receipt(txn, IN_DOUBT, self.cluster.epoch, attempts,
                       detail="（重试上限耗尽，转人工核对）",
                       timings={"client_total": time.perf_counter() - t0})

    # ------------------------------------------------------------------ 对账
    def _wait_for_leader(self, deadline: float):
        while time.perf_counter() < deadline:
            try:
                return self.cluster.leader()
            except NodeDown:
                time.sleep(0.02)
        return None

    def _reconcile(self, txn: str, mutations, attempts: int, t0: float) -> Receipt:
        # 1) 等待故障切换完成（选举窗口内先不下结论）
        leader = self._wait_for_leader(time.perf_counter() + 3.0)
        cluster = self.cluster
        statuses: dict[str, str] = {}
        for nid, node in cluster.nodes.items():
            if node.role == "down":
                continue
            try:
                statuses[nid] = node.query_txn(txn)
            except NodeDown:
                continue

        # 2) 任一存活节点确认提交 -> 确定提交（日志即权威回执）
        votes_committed = [nid for nid, s in statuses.items() if s == "committed"]
        if votes_committed:
            return Receipt(txn, COMMITTED, cluster.epoch, attempts,
                           detail=f"（回执丢失，由 {votes_committed} 日志确认）",
                           timings={"client_total": time.perf_counter() - t0})

        any_down = any(n.role == "down" for n in cluster.nodes.values())

        # 3) 集群完整（无节点宕机）且所有节点都无痕迹 -> 确定未提交，幂等重做
        if not any_down and all(s == "aborted" for s in statuses.values()):
            if leader is None:
                return Receipt(txn, IN_DOUBT, cluster.epoch, attempts,
                               detail="（无主且无痕迹，暂列待核对）",
                               timings={"client_total": time.perf_counter() - t0})
            if self.strict_in_doubt:
                return Receipt(txn, IN_DOUBT, cluster.epoch, attempts,
                               detail="（严格模式：等待旧主恢复后再决定是否重做）",
                               timings={"client_total": time.perf_counter() - t0})
            try:
                pending = leader.submit(txn, mutations, timeout=self.timeout)
                return Receipt(
                    txn, COMMITTED, cluster.epoch, attempts + 1,
                    idempotent_redo=(txn in leader.storage.applied_txns),
                    detail="（全集群无日志痕迹，确定未提交，已幂等重做）",
                    timings={"client_total": time.perf_counter() - t0,
                             "to_durable": _safe(pending, "durable_time", pending.start_time),
                             "to_commit": _safe(pending, "commit_time", pending.start_time)})
            except NodeDown:
                # 重做时再次失联：回到对账（attempts 已在外层累加）
                return self._reconcile(txn, mutations, attempts + 1, t0)
            except (NoQuorum, RpcTimeout):
                return Receipt(txn, IN_DOUBT, cluster.epoch, attempts + 1,
                               detail="（重做时集群不可用，暂列待核对）",
                               timings={"client_total": time.perf_counter() - t0})

        # 4) 有节点存活但全部 unknown，或旧主仍宕机无法排除其本地日志 -> 待核对
        if self.strict_in_doubt:
            return Receipt(txn, IN_DOUBT, cluster.epoch, attempts,
                           detail=f"（严格模式：{sorted(statuses)} 无定论，"
                                  f"等待宕机节点恢复核对，不自动重做）",
                           timings={"client_total": time.perf_counter() - t0})
        return Receipt(txn, IN_DOUBT, cluster.epoch, attempts,
                       detail=f"（存活节点 {sorted(statuses)} 无定论，"
                              f"宕机节点可能持有日志，待其恢复核对）",
                       timings={"client_total": time.perf_counter() - t0})

    def redo(self, mutations: list[tuple[str, str, int]], txn: str) -> Receipt:
        """恢复阶段对"确定未提交"事务的补做。

        使用新事务号（原号 + 代次/序号后缀），避免同一事务号在不同节点、
        不同代次的日志里重复出现造成序列无法对齐；原号仅用于去重判断。
        """
        t0 = time.perf_counter()
        leader = self._wait_for_leader(time.perf_counter() + 3.0)
        if leader is None:
            return Receipt(txn, IN_DOUBT, self.cluster.epoch, 1,
                           detail="（无主，重做排队等待）")
        new_id = f"{txn}#redo-e{leader.epoch}-{next(self._seq)}"
        pending = leader.submit(new_id, mutations, timeout=self.timeout)
        receipt = Receipt(
            txn, COMMITTED, leader.epoch, 1, idempotent_redo=False,
            detail=f"（确定未提交，以新事务号 {new_id} 补做并提交）",
            timings={"client_total": time.perf_counter() - t0,
                     "to_durable": _safe(pending, "durable_time", pending.start_time),
                     "to_commit": _safe(pending, "commit_time", pending.start_time)},
            redo_txn=new_id)
        # 回执按原事务号与新事务号同时登记
        self.receipts[txn] = receipt
        self.receipts[new_id] = receipt
        return receipt

    def resolve_in_doubt(self, txn: str) -> Receipt:
        """旧主恢复后，对 IN_DOUBT 事务做最终核对并处理。"""
        old = self.receipts.get(txn)
        cluster = self.cluster
        statuses = {nid: n.query_txn(txn) for nid, n in cluster.nodes.items()
                    if n.role != "down"}
        attempts = old.attempts if old else 1
        if any(s == "committed" for s in statuses.values()):
            r = Receipt(txn, COMMITTED, cluster.epoch, attempts,
                        detail="（旧主恢复后确认：当时确实已落盘提交，无幽灵）")
        else:
            r = Receipt(txn, NOT_COMMITTED, cluster.epoch, attempts,
                        detail="（旧主恢复后确认：COMMIT 未落盘，确定未提交）")
        self.receipts[txn] = r
        return r


def _safe(pending, attr: str, base: float) -> float:
    val = getattr(pending, attr, None)
    return (val - base) if val else -1.0
