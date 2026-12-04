"""单元测试：存储重放的幂等性、多表原子性、重复更新拦截。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from minidb.storage import Storage
from minidb.wal import WAL, BEGIN, PUT, COMMIT, ABORT, EPOCH_BEGIN
import tempfile


class TestStorageReplay(unittest.TestCase):
    def _write_wal(self, path: str, frames: list[tuple]) -> None:
        wal = WAL(path)
        for rec_type, txn, payload in frames:
            wal.append(rec_type, txn, **payload)
        wal.fsync_now()
        wal.close()

    def test_committed_txn_applied_atomically(self) -> None:
        d = tempfile.mkdtemp()
        path = os.path.join(d, "w.log")
        self._write_wal(path, [
            (EPOCH_BEGIN, None, {"epoch": 1}),
            (BEGIN, "t1", {"epoch": 1}),
            (PUT, "t1", {"table": "a", "key": "k1", "value": 1}),
            (PUT, "t1", {"table": "b", "key": "k2", "value": 2}),
            (COMMIT, "t1", {"epoch": 1}),
        ])
        s = Storage()
        committed = s.replay(WAL.read_all(path))
        self.assertEqual(committed, {"t1"})
        self.assertEqual(s.get("a", "k1"), 1)
        self.assertEqual(s.get("b", "k2"), 2)

    def test_aborted_and_dangling_txn_not_applied(self) -> None:
        d = tempfile.mkdtemp()
        path = os.path.join(d, "w.log")
        self._write_wal(path, [
            (BEGIN, "aborted", {"epoch": 1}),
            (PUT, "aborted", {"table": "a", "key": "x", "value": 9}),
            (ABORT, "aborted", {"epoch": 1}),
            (BEGIN, "dangling", {"epoch": 1}),
            (PUT, "dangling", {"table": "a", "key": "y", "value": 8}),
            # 无 COMMIT：崩溃现场的悬垂事务
        ])
        s = Storage()
        committed = s.replay(WAL.read_all(path))
        self.assertEqual(committed, set())
        self.assertIsNone(s.get("a", "x"))
        self.assertIsNone(s.get("a", "y"))

    def test_replay_is_idempotent_and_blocks_duplicate(self) -> None:
        d = tempfile.mkdtemp()
        path = os.path.join(d, "w.log")
        self._write_wal(path, [
            (BEGIN, "t1", {"epoch": 1}),
            (PUT, "t1", {"table": "a", "key": "k", "value": 1}),
            (COMMIT, "t1", {"epoch": 1}),
        ])
        s = Storage()
        s.replay(WAL.read_all(path))
        # 再次重放同一批日志：去重，不产生重复应用
        s.replay(WAL.read_all(path))
        self.assertEqual(s.applied_txns["t1"], 1)
        self.assertEqual(s.duplicate_applies(), [])
        # 在线应用同号事务也被拦截
        applied = s.apply_committed("t1", [("a", "k", 1)], epoch=1)
        self.assertFalse(applied)

    def test_epoch_recorded_per_txn(self) -> None:
        d = tempfile.mkdtemp()
        path = os.path.join(d, "w.log")
        self._write_wal(path, [
            (EPOCH_BEGIN, None, {"epoch": 3}),
            (BEGIN, "t1", {"epoch": 3}),
            (PUT, "t1", {"table": "a", "key": "k", "value": 1}),
            (COMMIT, "t1", {"epoch": 3}),
        ])
        s = Storage()
        s.replay(WAL.read_all(path))
        self.assertEqual(s.txn_epoch["t1"], 3)
        self.assertEqual(s.epoch, 3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
