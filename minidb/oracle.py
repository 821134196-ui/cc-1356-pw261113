"""Oracle：独立记录所有客户端事务的"应有结局"，对照集群实际状态做验证。

检查项
======
1. 幽灵记录：任何节点里存在 Oracle 从未认定 COMMITTED 的事务数据；
2. 重复更新：任何事务在任何节点被应用超过一次；
3. 节点不一致：存活节点的多表快照互不相同；
4. 回执失实：客户端回执与集群实际结局矛盾；
5. 多表原子性：一个事务的多张表更新要么全可见，要么全不可见。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .client import COMMITTED, NOT_COMMITTED, IN_DOUBT
from .wal import PUT, COMMIT


@dataclass
class VerifyReport:
    ok: bool = True
    ghosts: list[str] = field(default_factory=list)
    duplicates: list[str] = field(default_factory=list)
    divergent_nodes: list[str] = field(default_factory=list)
    bad_receipts: list[str] = field(default_factory=list)
    atomicity_violations: list[str] = field(default_factory=list)
    committed_count: int = 0
    not_committed_count: int = 0
    in_doubt_count: int = 0
    checked_nodes: int = 0

    def problems(self) -> list[str]:
        out = []
        out += [f"幽灵记录: {x}" for x in self.ghosts]
        out += [f"重复更新: {x}" for x in self.duplicates]
        out += [f"节点分叉: {x}" for x in self.divergent_nodes]
        out += [f"回执失实: {x}" for x in self.bad_receipts]
        out += [f"原子性破坏: {x}" for x in self.atomicity_violations]
        return out

    def summary(self) -> str:
        lines = [
            f"校验结果: {'通过 ✓' if self.ok else '失败 ✗'}",
            f"  确定提交={self.committed_count}  确定未提交={self.not_committed_count}"
            f"  待核对={self.in_doubt_count}  存活节点={self.checked_nodes}",
        ]
        lines += [f"  - {p}" for p in self.problems()]
        return "\n".join(lines)


class Oracle:
    def __init__(self) -> None:
        # txn -> {mutations, verdict}
        self.txns: dict[str, dict] = {}
        self.committed: set[str] = set()
        self.not_committed: set[str] = set()

    def record(self, txn: str, mutations: list[tuple[str, str, int]]) -> None:
        # 按 record 的调用顺序（即客户端提交顺序）编号，保证同 key 覆盖顺序可重现
        self.txns[txn] = {"mutations": mutations, "verdict": None,
                          "seq": len(self.txns)}

    def note_verdict(self, txn: str, verdict: str) -> None:
        self.txns[txn]["verdict"] = verdict
        if verdict == COMMITTED:
            # 以"确认提交的时刻"作为应用顺序，崩溃后补做的事务排在最后
            self.txns[txn]["commit_seq"] = len(self.committed)
            self.committed.add(txn)
        elif verdict == NOT_COMMITTED:
            self.not_committed.add(txn)

    def expected_snapshot(self) -> dict[str, dict[str, int]]:
        """按确认提交的顺序应用所有确定提交的事务，得到应有状态。"""
        snap: dict[str, dict[str, int]] = {}
        ordered = sorted(
            (t for t in self.txns if t in self.committed),
            key=lambda t: self.txns[t].get("commit_seq", self.txns[t]["seq"]),
        )
        for txn in ordered:
            for table, key, value in self.txns[txn]["mutations"]:
                snap.setdefault(table, {})[key] = value
        return snap

    def verify(self, cluster, client=None) -> VerifyReport:
        rep = VerifyReport()
        alive = {nid: n for nid, n in cluster.nodes.items() if n.role != "down"}
        rep.checked_nodes = len(alive)

        # 1) 每个存活节点对照 Oracle 应有状态
        expected = self.expected_snapshot()
        for nid, node in alive.items():
            actual = node.storage.snapshot()
            if actual != expected:
                extra: list[str] = []
                all_tables = set(actual) | set(expected)
                for table in all_tables:
                    exp_rows = expected.get(table, {})
                    act_rows = actual.get(table, {})
                    for key in set(exp_rows) | set(act_rows):
                        if exp_rows.get(key) != act_rows.get(key):
                            extra.append(
                                f"{nid}:{table}/{key} 实际={act_rows.get(key)} "
                                f"期望={exp_rows.get(key)}")
                rep.divergent_nodes.append(f"{nid} 快照不一致（差异 {extra[:5]}）")
            # 2) 幽灵：节点应用了 Oracle 不认识的事务
            ghosts = set(node.storage.applied_txns) - set(self.txns)
            rep.ghosts.extend(f"{nid}:{t}" for t in sorted(ghosts))
            # 3) 重复更新
            rep.duplicates.extend(f"{nid}:{t}" for t in node.storage.duplicate_applies())
            # 4) 多表原子性：已应用事务必须在其 COMMIT 对应的日志里
            #    同时包含所有 PUT（当前值可能被后续事务覆盖，不能直接比对当前值）
            log_txns = {}
            staged: dict[str, set] = {}
            for rec in node.log:
                if rec.type == PUT:
                    staged.setdefault(rec.txn, set()).add(
                        (rec.payload["table"], rec.payload["key"], rec.payload["value"]))
                if rec.type == COMMIT:
                    log_txns[rec.txn] = staged.get(rec.txn, set())
            for txn in node.storage.applied_txns:
                info = self.txns.get(txn)
                if info is None:
                    continue
                wanted = set(map(tuple, info["mutations"]))
                if log_txns.get(txn, set()) != wanted:
                    rep.atomicity_violations.append(
                        f"{nid}:{txn} 日志中多表写入不完整（缺 {wanted - log_txns.get(txn, set())}）")

        # 5) 回执失实（IN_DOUBT 是合法中间态，跳过）
        if client is not None:
            seen_receipts = set()
            for txn, receipt in client.receipts.items():
                if id(receipt) in seen_receipts:
                    continue                      # 原号与 redo 号共用同一回执
                seen_receipts.add(id(receipt))
                if receipt.status == IN_DOUBT:
                    continue
                # 补做回执按实际执行的新事务号核对
                check_id = receipt.redo_txn or receipt.txn
                node_statuses = {n.query_txn(check_id) for n in alive.values()}
                if receipt.status == COMMITTED and "committed" not in node_statuses:
                    rep.bad_receipts.append(f"{txn}: 回执称提交，集群无提交痕迹")
                if receipt.status == NOT_COMMITTED and "committed" in node_statuses:
                    rep.bad_receipts.append(f"{txn}: 回执称未提交，集群却已提交")

        rep.committed_count = len(self.committed)
        rep.not_committed_count = len(self.not_committed)
        rep.in_doubt_count = sum(
            1 for t in self.txns.values() if t["verdict"] == IN_DOUBT)
        rep.ok = not rep.problems()
        return rep
