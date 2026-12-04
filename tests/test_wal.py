"""单元测试：WAL 帧、CRC、断电截断与重放。"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from minidb.wal import WAL, FSYNC, BUFFERED, BEGIN, PUT, COMMIT, EPOCH_BEGIN


class TestWAL(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "wal.log")

    def tearDown(self) -> None:
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_append_and_replay(self) -> None:
        wal = WAL(self.path, mode=FSYNC)
        wal.append(EPOCH_BEGIN, None, epoch=1)
        wal.append(BEGIN, "t1", epoch=1)
        wal.append(PUT, "t1", table="a", key="k", value=10)
        wal.append(COMMIT, "t1", epoch=1)
        target = wal.flush_len
        wal.flush_group(target)
        wal.close()

        recs = WAL.read_all(self.path)
        self.assertEqual([r.type for r in recs], [EPOCH_BEGIN, BEGIN, PUT, COMMIT])
        self.assertEqual(recs[2].payload["value"], 10)
        # LSN 单调递增且首尾相接
        for a, b in zip(recs, recs[1:]):
            self.assertEqual(a.end_lsn, b.lsn)

    def test_power_loss_drops_unfsynced_tail(self) -> None:
        wal = WAL(self.path, mode=BUFFERED, auto_fsync_interval=60)
        wal.append(BEGIN, "safe", epoch=1)
        wal.flush_group(wal.flush_len)
        wal.fsync_now()
        kept = wal.durable_len
        wal.append(COMMIT, "safe", epoch=1)     # 只进页缓存
        wal.append(BEGIN, "ghost", epoch=1)     # 撕裂尾部
        self.assertGreater(wal.flush_len, kept)
        wal.crash(power_loss=True)

        recs = WAL.read_all(self.path)
        self.assertEqual([r.txn for r in recs], ["safe"])           # ghost 消失
        self.assertEqual(os.path.getsize(self.path), kept)

    def test_process_crash_keeps_page_cache(self) -> None:
        wal = WAL(self.path, mode=BUFFERED, auto_fsync_interval=60)
        wal.append(BEGIN, "cached", epoch=1)
        wal.append(COMMIT, "cached", epoch=1)
        wal.crash(power_loss=False)            # 进程被杀，页缓存还在
        recs = WAL.read_all(self.path)
        self.assertEqual(len(recs), 2)

    def test_torn_frame_is_discarded(self) -> None:
        wal = WAL(self.path, mode=FSYNC)
        wal.append(COMMIT, "t1", epoch=1)
        wal.fsync_now()
        good_size = wal.flush_len
        with open(self.path, "ab") as f:
            f.write(b"WAL1\x10\x00\x00\x00" + b"\x03half-torn")   # 残缺帧
        wal.close()
        recs = WAL.read_all(self.path)
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0].lsn, 0)
        self.assertLessEqual(recs[-1].end_lsn, good_size)

    def test_corrupt_crc_rejected(self) -> None:
        wal = WAL(self.path, mode=FSYNC)
        wal.append(COMMIT, "t1", epoch=1)
        wal.fsync_now()
        wal.close()
        with open(self.path, "r+b") as f:
            data = bytearray(f.read())
            data[15] ^= 0xFF                    # 破坏 payload 字节
            f.seek(0)
            f.write(data)
        self.assertEqual(WAL.read_all(self.path), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
