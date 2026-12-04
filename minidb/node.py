"""数据库节点：主或从。

职责
----
* 接收客户端事务，把 BEGIN/PUT.../COMMIT 追加进本地 WAL；
* 主节点的组提交线程把多个事务合并为一个刷盘/复制批次，达成多数派后统一应用；
* 从节点通过 AppendEntries 复制日志，按主节点 commitLsn 应用；
* 代次（epoch） fencing：旧主的代次过期后，任何复制/写入都会被拒绝；
* 崩溃与重启：WAL 截断到落盘位置后重放，再由当前主做日志对账（分叉截断）。
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field

from .storage import Storage
from .wal import (
    WAL, FSYNC, BUFFERED,
    EPOCH_BEGIN, BEGIN, PUT, COMMIT, ABORT, Record,
)

# ---------------------------------------------------------------- 异常
class NodeDown(Exception):
    """节点已崩溃或网络不可达。"""


class NotLeader(Exception):
    """该节点不是主节点（或已被新代次取代）。"""


class StaleEpoch(Exception):
    """请求来自旧代次的主，被 fencing 拒绝。"""


class NoQuorum(Exception):
    """组提交等不到多数派确认，事务悬而未决。"""


class RpcTimeout(Exception):
    """客户端在超时时间内没拿到结论（不代表失败，只代表未知）。"""


# ---------------------------------------------------------------- 数据类
@dataclass
class PendingTxn:
    txn: str
    mutations: list[tuple[str, str, int]]
    epoch: int
    target_lsn: int = -1
    event: threading.Event = field(default_factory=threading.Event)
    outcome: str | None = None          # committed / no_quorum
    start_time: float = field(default_factory=time.perf_counter)
    durable_time: float | None = None
    commit_time: float | None = None
    reply_dropped: bool = False
    dedup_hit: bool = False          # 幂等快路径命中（事务此前已提交）

    def wait(self, timeout: float | None) -> None:
        if not self.event.wait(timeout):
            raise RpcTimeout(self.txn)


class Node:
    def __init__(self, node_id: str, datadir: str, mode: str, cluster):
        self.id = node_id
        self.datadir = datadir
        os.makedirs(datadir, exist_ok=True)
        self.wal_path = os.path.join(datadir, "wal.log")
        self.mode = mode
        self.cluster = cluster

        self.role = "follower"           # leader / follower / down
        self.epoch = 0
        self.storage = Storage()
        self.wal: WAL | None = None
        # 内存中的逻辑日志索引（与 WAL 文件对应）。每条记录的 payload["idx"]
        # 是集群统一的**逻辑帧序号**：相同 idx 在所有节点上是同一条逻辑日志，
        # 与各节点不同的字节偏移（EPOCH_BEGIN 位置差异）完全解耦。
        self.log: list[Record] = []
        self.commit_index = -1          # 已确认提交的最高逻辑帧序号
        self.last_applied_index = -1     # 已应用到 self.log 的最高逻辑帧序号
        self.leader_id: str | None = None

        self._lock = threading.RLock()
        self.pending: dict[str, PendingTxn] = {}
        self._submit_cv = threading.Condition()
        self._committer: threading.Thread | None = None
        self._running = False

        # 故障注入：{txn: {event: "crash"|"drop_reply", ...}}
        # event ∈ pre_append / post_local / pre_quorum / post_quorum / pre_apply / pre_reply
        self.hooks: dict[str, dict[str, str]] = {}
        self.aborted: set[str] = set()
        self._current_batch: list[PendingTxn] = []

    # ============================================================== 生命周期
    def start(self) -> None:
        self.wal = WAL(self.wal_path, mode=self._wal_mode())
        self.log = WAL.read_all(self.wal_path)
        # 兼容旧日志：缺 idx 的帧按文件顺序补逻辑序号
        for i, r in enumerate(self.log):
            r.payload.setdefault("idx", i)
        self.storage.replay(self.log)
        # 重放已应用全部本地日志：逻辑进度指向末帧序号，提交点取同一序号
        last_idx = self.log[-1].payload["idx"] if self.log else -1
        self.last_applied_index = last_idx
        self.commit_index = last_idx
        if self.log:
            self.epoch = max(r.payload.get("epoch", 0) for r in self.log)
        self._running = True
        self.role = "follower"

    def become_leader(self, epoch: int) -> None:
        with self._lock:
            self.role = "leader"
            self.epoch = epoch
            self.leader_id = self.id
            # 采纳本地落盘前缀：这些条目此前已被旧主提交（多数派模式下
            # 本节点能见到即说明达成过复制；本地模式下本节点就是权威）。
            # 选举保证没有更长出现在已丢失的旧主上 —— 由 epoch fencing 兜底。
            durable = self.wal.durable_len
            durable_idx = max(
                (r.payload["idx"] for r in self.log if r.end_lsn <= durable),
                default=-1,
            )
            self._append(EPOCH_BEGIN, None, epoch=epoch)
            target = self.wal.flush_len
            self.wal.flush_group(target)
            epoch_idx = self.log[-1].payload["idx"]
            self.commit_index = max(self.commit_index, durable_idx, epoch_idx)
            self._apply_committed_entries()
            self._running = True
            self._committer = threading.Thread(
                target=self._committer_loop, name=f"committer-{self.id}", daemon=True
            )
            self._committer.start()

    def crash(self, power_loss: bool = True) -> None:
        with self._submit_cv:
            self._running = False
            self._submit_cv.notify_all()
            if self.wal is not None:
                self.wal.crash(power_loss=power_loss)
                self.wal = None
            # 唤醒所有等待中的客户端，让它们走失联对账
            for p in self.pending.values():
                if not p.event.is_set():
                    p.outcome = "node_crashed"
                    p.event.set()
            self.role = "down"

    def restart(self) -> dict:
        """重启为从节点。返回重启前（崩溃现场）的孤儿事务报告。"""
        report = self.orphan_report()
        self.pending.clear()
        self.storage = Storage()
        self.start()
        return report

    def close(self) -> None:
        self._running = False
        if self.wal is not None:
            self.wal.close()

    def _wal_mode(self) -> str:
        # local_fsync_async 本地仍真正 fsync，只是复制异步；
        # nofsync 才是仅页缓存 + 后台周期刷盘
        return BUFFERED if self.mode == "nofsync" else FSYNC

    # ============================================================== 日志辅助
    def _append(self, rec_type: int, txn: str | None, **fields) -> int:
        fields.pop("txn", None)
        # 主节点本地新写 -> 分配下一个逻辑序号；从节点复制来的帧自带 idx
        if "idx" not in fields:
            fields["idx"] = (
                self.log[-1].payload["idx"] + 1 if self.log else 0
            )
        lsn = self.wal.append(rec_type, txn, **fields)
        rec = WAL.read_all(self.wal_path)[-1]
        self.log.append(rec)
        return lsn

    def _index_at(self, byte_len: int) -> int:
        """字节长度 byte_len 覆盖到的最高逻辑帧序号。"""
        return max(
            (r.payload["idx"] for r in self.log if r.end_lsn <= byte_len),
            default=-1,
        )

    def truncate_to(self, length: int) -> None:
        with self._lock:
            keep = [r for r in self.log if r.end_lsn <= length]
            self.log = keep
            self.wal.truncate_to(length)
            kept_idx = keep[-1].payload["idx"] if keep else -1
            if self.commit_index > kept_idx:
                self.commit_index = kept_idx
            # 截断可能删掉已应用事务 -> 从保留日志整体重建内存态
            self.storage = Storage()
            self.storage.replay(self.log)
            self.last_applied_index = kept_idx

    def truncate_to_index(self, index: int) -> None:
        """截断到逻辑序号 <= index 的前缀（index=-1 清空），并重建内存态。"""
        keep = [r for r in self.log if r.payload["idx"] <= index]
        cut_byte = keep[-1].end_lsn if keep else 0
        self.truncate_to(cut_byte)

    @staticmethod
    def frame_signature(rec: Record) -> tuple:
        """帧的逻辑内容指纹（忽略字节偏移与 idx），用于主从同序号内容比对。"""
        payload = tuple(sorted(
            (k, v) for k, v in rec.payload.items() if k != "idx"))
        return rec.type, rec.txn, payload

    # ============================================================== 客户端写入
    def submit(self, txn: str, mutations: list[tuple[str, str, int]],
               timeout: float = 5.0) -> PendingTxn:
        if self.role == "down" or self.wal is None:
            raise NodeDown(self.id)
        if self.role != "leader":
            raise NotLeader(self.id)

        with self._submit_cv:
            # 幂等：同一事务号再次提交
            if txn in self.storage.applied_txns:
                p = PendingTxn(txn, mutations, self.epoch)
                p.outcome = "committed"
                p.durable_time = p.start_time
                p.commit_time = p.start_time
                p.dedup_hit = True              # 标记：这是去重命中，不是首次回执
                p.event.set()
                return p
            if txn in self.pending and not self.pending[txn].event.is_set():
                p = self.pending[txn]
            else:
                if txn in self.aborted:
                    raise RpcTimeout(f"{txn} 已中止，请换新事务号")
                # pre_append：连本地 WAL 都还没写就崩溃（最彻底的"确认前失联"）
                if self._hook_action(txn, "pre_append") == "crash":
                    self.cluster.crash_node(self.id)
                    raise NodeDown(self.id)
                p = PendingTxn(txn, mutations, self.epoch)
                self.pending[txn] = p
                self._append(BEGIN, txn, epoch=self.epoch)
                for table, key, value in mutations:
                    self._append(PUT, txn, table=table, key=key, value=value)
                self._append(COMMIT, txn, epoch=self.epoch)
                p.target_lsn = self.wal.flush_len
                self._submit_cv.notify_all()

        p.wait(timeout)
        if p.outcome == "node_crashed" or self.role == "down":
            raise NodeDown(self.id)
        if self._hook_action(txn, "pre_reply") == "drop_reply":
            p.reply_dropped = True
            raise NodeDown(f"{txn} 的提交回执在网络中丢失")
        if p.outcome == "committed":
            return p
        raise NoQuorum(f"{txn} 未获多数派：{p.outcome}")

    def query_txn(self, txn: str) -> str:
        """节点本地视角的事务状态：committed / aborted / unknown。

        * 已应用（或日志里存在 COMMIT 记录）-> committed；
        * 本地日志完全没有该事务的任何记录 -> aborted（对本节点确定未提交）；
        * 只有 BEGIN/PUT 没有 COMMIT -> unknown（崩溃现场的悬垂事务）。
        """
        if self.role == "down":
            raise NodeDown(self.id)
        if txn in self.storage.applied_txns:
            return "committed"
        if txn in self.aborted:
            return "aborted"
        if txn in self.pending and not self.pending[txn].event.is_set():
            return "unknown"
        seen = [r.type for r in self.log if r.txn == txn]
        if not seen:
            return "aborted"
        if COMMIT in seen:
            return "committed"
        return "unknown"

    def orphan_report(self) -> dict[str, dict]:
        """崩溃现场盘点：每个有日志痕迹的事务，是否带 COMMIT、是否已应用。"""
        report: dict[str, dict] = {}
        for r in self.log:
            if r.txn is None:
                continue
            info = report.setdefault(r.txn, {"had_commit": False, "applied": False,
                                             "epoch": r.payload.get("epoch", -1)})
            if r.type == COMMIT:
                info["had_commit"] = True
        for txn in report:
            report[txn]["applied"] = txn in self.storage.applied_txns
        return report

    # ============================================================== 组提交线程
    def _committer_loop(self) -> None:
        while self._running and self.role == "leader":
            with self._submit_cv:
                while self._running and self.role == "leader":
                    batch = [p for p in self.pending.values() if not p.event.is_set()]
                    if batch:
                        break
                    self._submit_cv.wait(timeout=0.05)
                else:
                    return
                batch = [p for p in self.pending.values() if not p.event.is_set()]
                target = max(p.target_lsn for p in batch)
            self._current_batch = batch

            # 1) 本地落盘（组提交：整批一次 fsync）
            #    pre_quorum：任何确认（含本地落盘）之前崩溃 —— 结局完全依赖刷盘策略
            for p in batch:
                if self._hook_action(p.txn, "pre_quorum") == "crash":
                    self.cluster.crash_node(self.id)
                    return
            self.wal.flush_group(target)
            local_ok = self._local_durability_reached(target)
            for p in batch:
                p.durable_time = time.perf_counter()

            # post_local：本地已落盘（或已进页缓存）、复制确认之前崩溃。
            # quorum 模式下移到 _replicate_quorum 内部（首个从节点确认后）触发，
            # 以制造"主 + 1 从有日志、未达多数派"的经典不确定场景；
            # 本地提交模式在这里直接崩。
            if self.mode != "quorum_fsync":
                for p in batch:
                    if self._hook_action(p.txn, "post_local") == "crash":
                        self.cluster.crash_node(self.id)
                        return

            # 2) 复制并统计确认数
            target_index = self._index_at(target)
            if self.mode == "quorum_fsync":
                acks = (1 if local_ok else 0) + self._replicate_quorum(target_index)
                quorum = self.cluster.majority
            else:
                # 本地 fsync（或页缓存）即提交，复制转后台尽力而为
                acks = 1 if local_ok else 0
                quorum = 1
                self.cluster.replicate_background(self.id, target_index)

            if acks < quorum:
                for p in batch:
                    p.outcome = "no_quorum"
                    p.event.set()
                continue

            # post_quorum：确认已达成、应用与客户端回执之前崩溃
            for p in batch:
                if self._hook_action(p.txn, "post_quorum") == "crash":
                    self.cluster.crash_node(self.id)
                    return

            # 3) 提交点：推进 commit_index 并依次应用（多表事务原子可见）
            self.commit_index = max(self.commit_index, self._index_at(target))
            for p in batch:
                if self._hook_action(p.txn, "pre_apply") == "crash":
                    self.cluster.crash_node(self.id)
                    return
                self.storage.apply_committed(p.txn, p.mutations, p.epoch)
                p.commit_time = time.perf_counter()
                p.outcome = "committed"
                p.event.set()

            # 4) 再发一轮"提交点"RPC，让从节点把已确认日志变为可见
            if self.mode == "quorum_fsync":
                for fid in self.cluster.alive_followers(self.id):
                    try:
                        self.cluster.rpc_append(self.id, fid, target_index, timeout=1.0)
                    except (NodeDown, StaleEpoch, RpcTimeout):
                        pass

    def _local_durability_reached(self, target: int) -> bool:
        if self.mode == "nofsync":
            return self.wal.flush_len >= target          # 仅进页缓存就算
        return self.wal.durable_len >= target            # 真正 fsync

    def _replicate_quorum(self, target_index: int) -> int:
        acks = 0
        for fid in self.cluster.alive_followers(self.id):
            if self.role == "down":           # 本节点已在刚才的 RPC 中崩溃
                return acks
            try:
                resp = self.cluster.rpc_append(self.id, fid, target_index, timeout=2.0)
                if resp.get("durable", False):
                    acks += 1
            except (NodeDown, StaleEpoch, RpcTimeout):
                continue
            # post_local（quorum 模式）：第一个从节点落盘确认后、凑齐多数派之前崩溃。
            # 此时主与 1 个从有日志，新主选举能保住该事务，但客户端从未拿到回执。
            for p in self._current_batch:
                if self._hook_action(p.txn, "post_local") == "crash":
                    self.cluster.crash_node(self.id)
                    return acks
        return acks

    # ============================================================== 从节点 RPC
    def append_entries(self, epoch: int, prev_index: int,
                       entries: list[dict], leader_commit: int) -> dict:
        """Raft 风格追加：按逻辑帧序号（idx）对账，与字节偏移无关。

        * ``prev_index``  主认为从节点已有的最后一条逻辑帧序号（-1 表示空）；
        * ``entries``     紧随其后的帧，每帧 payload 自带 idx；
        * ``leader_commit`` 主当前的 commit_index（同样是逻辑序号）。
        """
        if self.role == "down":
            raise NodeDown(self.id)
        if epoch < self.epoch:
            raise StaleEpoch(f"{self.id} 位于代次 {self.epoch}，拒绝旧代次 {epoch}")
        with self._lock:
            self.epoch = max(self.epoch, epoch)
            self.leader_id = self.cluster.leader_id

            # 一致性检查：prev_index 必须是本地真实存在的帧（-1 代表空前缀）
            if prev_index >= 0 and prev_index not in {r.payload["idx"] for r in self.log}:
                return {"ok": False, "reason": "gap"}
            # 丢弃与主冲突的尾部（序号比 prev_index 大的本地帧都不受主认可）
            conflict = [r for r in self.log if r.payload["idx"] > prev_index]
            if conflict:
                cut = conflict[0].lsn
                self.truncate_to(cut)

            local_idx = {r.payload["idx"] for r in self.log}
            for e in entries:
                payload = dict(e["payload"])
                idx = payload.get("idx")
                txn = payload.pop("txn", None)
                if idx is not None and idx in local_idx:
                    continue                          # 已存在：幂等，不重复追加
                self._append(e["type"], txn, **payload)
                if idx is not None:
                    local_idx.add(idx)
            target = self.wal.flush_len
            self.wal.flush_group(target)
            durable = self.wal.durable_len >= target
            # 纯心跳 RPC 也要推进提交点：主宣告的逻辑序号与本地已有序号取小
            have_idx = self.log[-1].payload["idx"] if self.log else -1
            self.commit_index = max(self.commit_index, min(leader_commit, have_idx))
            self._apply_committed_entries()
            return {"ok": True, "ack_index": have_idx, "durable": durable,
                    "durable_lsn": self.wal.durable_len}

    def _apply_committed_entries(self) -> None:
        """把逻辑序号 <= commit_index、尚未应用的 COMMIT 事务原子应用。

        全程使用逻辑帧序号（payload["idx"]）而不是字节偏移：主从相同逻辑
        日志的字节偏移因各自 EPOCH_BEGIN 位置不同而天然不等，用字节偏移会让
        从节点漏掉主已宣告提交、但本地 end_lsn 更大的帧。

        应用某个 COMMIT 时，从**完整 self.log** 收集该事务的全部 PUT，而非只看
        本次 todo 窗口：日志分叉截断可能只删掉 COMMIT、保留前面的 PUT，重发后
        PUT 的序号已落在 last_applied_index 之前，若只看新窗口就会用空变更登记
        一次"应用"，真实数据永久丢失。apply_committed 按事务号去重保证幂等。
        """
        todo = [r for r in self.log
                if self.last_applied_index < r.payload["idx"] <= self.commit_index]
        commit_epoch: dict[str, int] = {}
        for r in todo:
            if r.type == EPOCH_BEGIN:
                self.storage.epoch = max(self.storage.epoch, r.payload["epoch"])
            elif r.type == COMMIT:
                commit_epoch[r.txn] = r.payload.get("epoch", self.epoch)
        # 每个待提交事务的完整多表变更，来自全量日志（PUT 必在 COMMIT 之前）
        mutations: dict[str, list[tuple[str, str, int]]] = {}
        for r in self.log:
            if r.type == PUT and r.txn in commit_epoch:
                mutations.setdefault(r.txn, []).append(
                    (r.payload["table"], r.payload["key"], r.payload["value"]))
        for txn, epoch in commit_epoch.items():
            self.storage.apply_committed(txn, mutations.get(txn, []), epoch)
        if todo:
            self.last_applied_index = max(r.payload["idx"] for r in todo)

    # ============================================================== 故障注入
    def add_hook(self, txn: str, event: str, action: str) -> None:
        self.hooks.setdefault(txn, {})[event] = action

    def _hook_action(self, txn: str, event: str) -> str | None:
        return self.hooks.get(txn, {}).get(event)
