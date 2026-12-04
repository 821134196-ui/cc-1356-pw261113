"""单元测试：组提交、三态对账、代次 fencing、幂等重做。"""

import os
import shutil
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from minidb.cluster import Cluster, Network
from minidb.client import Client, COMMITTED, NOT_COMMITTED, IN_DOUBT
from minidb.node import StaleEpoch
from minidb.oracle import Oracle


class ClusterTestBase(unittest.TestCase):
    n_nodes = 5
    mode = "quorum_fsync"

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        self.cluster = Cluster(
            self.dir, [f"n{i}" for i in range(self.n_nodes)],
            self.mode, Network(latency=0.0005))
        self.cluster.elect("n0")
        self.client = Client(self.cluster, "t", timeout=2.0,
                             strict_in_doubt=True)

    def tearDown(self) -> None:
        for n in self.cluster.nodes.values():
            n.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def mut(self, i: int):
        return [("accounts", f"acct-{i}", i * 10), ("ledger", f"row{i}", i)]


class TestGroupCommit(ClusterTestBase):
    def test_concurrent_txns_share_fsync_batch(self) -> None:
        from concurrent.futures import ThreadPoolExecutor
        leader = self.cluster.leader()
        before = leader.wal.fsync_count

        def write(i):
            return self.client.write(self.mut(i), txn=f"g{i}")

        with ThreadPoolExecutor(max_workers=8) as pool:
            receipts = list(pool.map(write, range(8)))
        self.assertTrue(all(r.status == COMMITTED for r in receipts))
        # 8 个并发事务的 fsync 次数应明显少于 8（组提交合并）
        self.assertLess(leader.wal.fsync_count - before, 8)
        # 多表原子可见
        for i in range(8):
            self.assertEqual(leader.storage.get("accounts", f"acct-{i}"), i * 10)
            self.assertEqual(leader.storage.get("ledger", f"row{i}"), i)


class TestThreeStates(ClusterTestBase):
    def test_pre_append_is_not_committed_until_reconciled(self) -> None:
        for i in range(2):
            self.client.write(self.mut(i), txn=f"t{i}")
        self.cluster.nodes["n0"].add_hook("t2", "pre_append", "crash")
        r = self.client.write(self.mut(2), txn="t2")
        self.assertEqual(r.status, IN_DOUBT)
        self.cluster.failover("n0")
        # 旧主未恢复：严格模式保持待核对，不重新执行
        r2 = self.client.write(self.mut(2), txn="t2")
        self.assertEqual(r2.status, IN_DOUBT)
        # 旧主恢复后核对：本地无日志 -> 确定未提交
        self.cluster.restart_node("n0")
        self.cluster.wait_caught_up()
        final = self.client.resolve_in_doubt("t2")
        self.assertEqual(final.status, NOT_COMMITTED)

    def test_post_quorum_is_committed_after_failover(self) -> None:
        for i in range(3):
            self.client.write(self.mut(i), txn=f"t{i}")
        self.cluster.nodes["n0"].add_hook("t3", "post_quorum", "crash")
        r = self.client.write(self.mut(3), txn="t3")
        # 回执前崩，但多数派已确认
        self.assertIn(r.status, (IN_DOUBT, COMMITTED))
        self.cluster.failover("n0")
        self.cluster.restart_node("n0")
        self.cluster.wait_caught_up()
        final = self.client.resolve_in_doubt("t3") if r.status == IN_DOUBT else r
        self.assertEqual(final.status, COMMITTED)
        # 没有重复应用
        for n in self.cluster.nodes.values():
            if n.role != "down":
                self.assertEqual(n.storage.applied_txns.get("t3", 0)
                                 if "t3" in n.storage.applied_txns else 0,
                                 1 if "t3" in n.storage.applied_txns else 0)


class TestFencing(ClusterTestBase):
    def test_stale_leader_append_rejected(self) -> None:
        self.client.write(self.mut(0), txn="a0")
        old = self.cluster.leader()
        old_epoch = old.epoch
        self.cluster.elect("n1")
        new_leader = self.cluster.leader()
        # 让从节点 n2 先学到新代次（正常由 EPOCH_BEGIN 复制完成）
        follower = self.cluster.nodes["n2"]
        self.cluster._reconcile_follower(new_leader, follower)
        self.assertGreater(follower.epoch, old_epoch)
        # 旧主用过期代次发 RPC 必须被 fencing 拒绝
        with self.assertRaises(StaleEpoch):
            follower.append_entries(
                epoch=old_epoch, prev_index=-1,
                entries=[{"type": 1, "payload": {"txn": "ghost", "epoch": old_epoch}}],
                leader_commit=-1)


class TestIdempotentRedo(ClusterTestBase):
    def test_redo_uses_new_id_and_no_duplicate(self) -> None:
        self.client.write(self.mut(0), txn="orig")
        receipt = self.client.redo(self.mut(0), txn="orig")
        self.assertEqual(receipt.status, COMMITTED)
        # 新事务号存在，原号只应用一次
        leader = self.cluster.leader()
        self.assertEqual(leader.storage.applied_txns.get("orig"), 1)
        redo_ids = [t for t in leader.storage.applied_txns if t.startswith("orig#redo")]
        self.assertEqual(len(redo_ids), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
