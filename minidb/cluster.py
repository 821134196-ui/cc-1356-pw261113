"""集群：网络模拟、主从路由、代次（epoch）推进与故障切换。"""

from __future__ import annotations

import random
import threading
import time

from .node import Node, NodeDown, StaleEpoch, RpcTimeout
from .wal import EPOCH_BEGIN, BEGIN, PUT, COMMIT, ABORT

class Network:
    """进程内模拟网络：延迟、分区、指定节点掉包。"""

    def __init__(self, latency: float = 0.002, rng: random.Random | None = None) -> None:
        self.latency = latency
        self.rng = rng or random.Random()
        self.partitions: set[frozenset[str]] = set()
        self.dead_links: set[tuple[str, str]] = set()     # 定向丢包 (src, dst)
        self._lock = threading.Lock()

    def partition(self, a: str, b: str) -> None:
        self.partitions.add(frozenset((a, b)))

    def heal(self, a: str, b: str) -> None:
        self.partitions.discard(frozenset((a, b)))
        self.dead_links.discard((a, b))

    def drop_link(self, src: str, dst: str) -> None:
        self.dead_links.add((src, dst))

    def restore_link(self, src: str, dst: str) -> None:
        self.dead_links.discard((src, dst))

    def reachable(self, src: str, dst: str) -> bool:
        if frozenset((src, dst)) in self.partitions:
            return False
        if (src, dst) in self.dead_links:
            return False
        return True

    def delay(self) -> None:
        if self.latency:
            time.sleep(self.latency * (0.5 + self.rng.random()))


class Cluster:
    def __init__(self, basedir: str, node_ids: list[str], mode: str,
                 network: Network | None = None) -> None:
        self.basedir = basedir
        self.mode = mode
        self.network = network or Network()
        self.nodes: dict[str, Node] = {}
        for nid in node_ids:
            node = Node(nid, f"{basedir}/{nid}", mode, self)
            node.start()
            self.nodes[nid] = node
        self.epoch = 0
        self.leader_id: str | None = None
        self._lock = threading.RLock()
        self.event_log: list[tuple[float, str]] = []
        self._bg_threads: list[threading.Thread] = []

    # ------------------------------------------------------------------ 事件
    def log_event(self, msg: str) -> None:
        self.event_log.append((time.perf_counter(), msg))

    @property
    def majority(self) -> int:
        return len(self.nodes) // 2 + 1

    def alive_nodes(self) -> list[Node]:
        return [n for n in self.nodes.values() if n.role != "down"]

    def alive_followers(self, leader_id: str) -> list[str]:
        return [nid for nid, n in self.nodes.items()
                if nid != leader_id and n.role != "down"]

    def leader(self) -> Node:
        if self.leader_id is None or self.nodes[self.leader_id].role == "down":
            raise NodeDown("当前无主")
        return self.nodes[self.leader_id]

    # ------------------------------------------------------------------ 建主
    def elect(self, node_id: str) -> int:
        """提升某节点为主，代次 +1（模拟选举 fencing）。"""
        with self._lock:
            alive = self.alive_nodes()
            if len(alive) < self.majority:
                raise NodeDown(f"存活节点 {len(alive)} 不足多数派 {self.majority}，无法选举")
            target = self.nodes[node_id]
            if target.role == "down":
                raise NodeDown(node_id)
            for n in alive:
                if n.role == "leader":
                    n.role = "follower"
            self.epoch += 1
            self.leader_id = node_id
            target.become_leader(self.epoch)
            self.log_event(f"[epoch={self.epoch}] {node_id} 当选为主")
            return self.epoch

    def failover(self, old_leader_id: str | None = None) -> tuple[str, int, dict]:
        """主失联后的标准切换：确认旧主下线 -> 选举存活的、日志最新的从节点。"""
        old_id = old_leader_id or self.leader_id
        old = self.nodes.get(old_id)
        with self._lock:
            if old is not None and old.role != "down":
                old.crash(power_loss=True)
                self.log_event(f"主 {old_id} 崩溃（掉电）")
            candidates = sorted(
                (n for n in self.alive_nodes() if n.id != old_id),
                key=lambda n: n.wal.durable_len,
                reverse=True,
            )
            if not candidates:
                raise NodeDown("没有可切换的存活从节点")
            new_leader = candidates[0]
            epoch = self.elect(new_leader.id)
            self.log_event(
                f"故障切换：{old_id} -> {new_leader.id}，新主日志落盘偏移 "
                f"{new_leader.wal.durable_len}")
            # 让存活从节点与新主对账一次
            for n in self.alive_nodes():
                if n.id != new_leader.id:
                    self._reconcile_follower(new_leader, n)
            return new_leader.id, epoch, new_leader.orphan_report()

    # ------------------------------------------------------------------ 旧主重启
    def restart_node(self, node_id: str) -> dict:
        """旧主重启：本地重放 -> 向当前主全量对账（分叉截断）-> 以从节点归队。"""
        node = self.nodes[node_id]
        orphan = node.restart()
        self.log_event(f"{node_id} 重启，崩溃现场孤儿事务 {sorted(orphan)}")
        if self.leader_id and self.nodes[self.leader_id].role == "leader":
            self._reconcile_follower(self.nodes[self.leader_id], node)
        return orphan

    def _reconcile_follower(self, leader: Node, follower: Node) -> None:
        """用主的日志对账从节点（按**逻辑帧序号 idx + 帧内容**，与字节偏移无关）：
        找到公共前缀，截断分叉，补齐落后部分。

        仅比较 idx 是否存在是不够的：新主当选写入的 EPOCH_BEGIN 会占用一个 idx，
        而当时落后/宕机的从节点在同一 idx 上可能是另一条日志 —— 序号都"存在"
        但内容冲突。因此公共前缀必须逐帧比对内容指纹，冲突处之后全部截断重发。
        """
        with self._lock:
            leader_by_idx = {r.payload["idx"]: r for r in leader.log}
            common = -1
            for r in follower.log:
                idx = r.payload["idx"]
                peer = leader_by_idx.get(idx)
                # 序号缺失或同序号内容不一致 -> 分叉点，公共前缀到此为止
                if peer is None or Node.frame_signature(peer) != Node.frame_signature(r):
                    break
                common = idx
            # 截断从节点上序号超过公共前缀的冲突/多余尾部
            if follower.log and follower.log[-1].payload["idx"] > common:
                self.log_event(
                    f"{follower.id} 日志分叉，截断到逻辑序号 {common}")
                follower.truncate_to_index(common)
            # 主日志里序号紧随公共前缀之后的全部帧
            entries = [
                {"type": r.type, "payload": r.payload}
                for r in leader.log
                if r.payload["idx"] > common
            ]
            follower.append_entries(
                epoch=leader.epoch, prev_index=common,
                entries=entries, leader_commit=leader.commit_index,
            )

    # ------------------------------------------------------------------ RPC
    def rpc_append(self, leader_id: str, follower_id: str,
                   target_index: int, timeout: float = 2.0) -> dict:
        net = self.network
        if not net.reachable(leader_id, follower_id):
            raise RpcTimeout(f"{leader_id}->{follower_id} 网络不通")
        leader = self.nodes[leader_id]
        follower = self.nodes[follower_id]
        if follower.role == "down":
            raise NodeDown(follower_id)
        net.delay()
        have = {r.payload["idx"] for r in follower.log}
        prev_index = max(have, default=-1)
        entries = [
            {"type": r.type, "payload": r.payload}
            for r in leader.log
            if prev_index < r.payload["idx"] <= target_index
        ]
        resp = follower.append_entries(
            epoch=leader.epoch, prev_index=prev_index,
            entries=entries, leader_commit=leader.commit_index,
        )
        # 从节点本地存在主不认可的冲突尾部（同序号内容分叉）-> 回退全量对账
        if not resp.get("ok"):
            self._reconcile_follower(leader, follower)
        return resp

    def replicate_background(self, leader_id: str, target_index: int) -> None:
        """异步复制：不阻塞提交线程，尽力把日志推给所有从节点。"""
        t = threading.Thread(
            target=self._async_replicate, args=(leader_id, target_index), daemon=True
        )
        t.start()
        self._bg_threads.append(t)

    def _async_replicate(self, leader_id: str, target_index: int) -> None:
        for fid in list(self.nodes):
            if fid == leader_id:
                continue
            try:
                follower = self.nodes[fid]
                if follower.role == "down":
                    continue
                self.rpc_append(leader_id, fid, target_index, timeout=1.0)
            except (NodeDown, StaleEpoch, RpcTimeout):
                continue
            except Exception:                      # 网络对账竞态不应杀掉复制线程
                continue

    def drain_background(self) -> None:
        for t in self._bg_threads:
            t.join(timeout=3.0)
        self._bg_threads = [t for t in self._bg_threads if t.is_alive()]

    def wait_caught_up(self, timeout: float = 5.0) -> None:
        """恢复栅栏：反复对账，直到所有存活从节点的存储快照与主一致。

        判据是存储快照而非字节长度——各节点自己写的 EPOCH_BEGIN 位置不同，
        相同逻辑日志的字节偏移天然不同；补做事务还可能用新事务号。
        提交点一律用逻辑序号 commit_index 传播，不能跨节点比字节偏移。
        """
        deadline = time.perf_counter() + timeout
        leader = self.leader()
        target_snap = leader.storage.snapshot()
        while time.perf_counter() < deadline:
            done = True
            for nid, node in self.nodes.items():
                if node.role == "down" or nid == leader.id:
                    continue
                self._reconcile_follower(leader, node)
                node.wal.fsync_now()
                # 强制把主已确认的逻辑日志应用到存储（消除提交点 RPC 的时序差）
                have_idx = node.log[-1].payload["idx"] if node.log else -1
                node.commit_index = max(
                    node.commit_index, min(leader.commit_index, have_idx))
                node._apply_committed_entries()
                if node.storage.snapshot() != target_snap:
                    done = False
            self.drain_background()
            if done:
                return
            time.sleep(0.05)
        raise TimeoutError("从节点在超时内未追上主日志")

    def crash_node(self, node_id: str, power_loss: bool = True) -> None:
        self.nodes[node_id].crash(power_loss=power_loss)
        self.log_event(f"节点 {node_id} 崩溃（power_loss={power_loss}）")

    def snapshot_state(self) -> dict[str, dict]:
        return {nid: n.storage.snapshot() for nid, n in self.nodes.items() if n.role != "down"}
