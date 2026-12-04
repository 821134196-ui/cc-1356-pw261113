"""预写式日志（WAL）。

帧格式（小端）::

    magic(4 字节 b'WAL1') | frame_len(4) | type(1) | payload(JSON) | crc32(4)

frame_len 覆盖 type + payload + crc。crc32 覆盖 type + payload。

断电模型（模拟，真实磁盘由操作系统页缓存与 fsync 保证同样的语义）：

* ``flush_len``  —— 已 write 到"操作系统页缓存"的长度；进程崩溃（kill）后仍在，
  机器断电（power_loss）后丢失。
* ``durable_len`` —— 已 fsync 落盘的长度；任何崩溃后都在。
* 文件按 ``durable_len`` 重放，页缓存里没落盘的尾部一律视为丢失。
"""

from __future__ import annotations

import json
import os
import struct
import threading
import time
import zlib
from dataclasses import dataclass, field

MAGIC = b"WAL1"
HEADER = struct.Struct("<4sIB")
CRC = struct.Struct("<I")

# 记录类型
EPOCH_BEGIN = 0   # 新主上任：payload = {epoch}
BEGIN = 1         # 事务开始：payload = {txn, epoch}
PUT = 2           # 多表更新的一行：payload = {txn, table, key, value}
COMMIT = 3        # 提交标记：payload = {txn, epoch}
ABORT = 4         # 中止标记（本实现里失败路径会写）：payload = {txn, epoch}

FSYNC = "fsync"        # 每次刷盘组都真正 fsync
BUFFERED = "buffered"  # 只写页缓存，靠后台周期 fsync（可被组提交提前唤醒）

_TYPES = {EPOCH_BEGIN, BEGIN, PUT, COMMIT, ABORT}


@dataclass
class Record:
    lsn: int            # 该帧在文件中的起始偏移
    type: int
    txn: str | None
    payload: dict
    raw: bytes = field(repr=False, default=b"")

    @property
    def end_lsn(self) -> int:
        return self.lsn + len(self.raw)


def _encode(rec_type: int, payload: dict) -> bytes:
    body = bytes([rec_type]) + json.dumps(payload, separators=(",", ":")).encode()
    frame = HEADER.pack(MAGIC, len(body) + CRC.size, rec_type) + body + CRC.pack(zlib.crc32(body))
    return frame


def _decode(buf: bytes, offset: int) -> Record | None:
    """从 offset 解一帧；帧头/CRC 损坏（撕裂写）返回 None。"""
    if len(buf) - offset < HEADER.size:
        return None
    magic, frame_len, rec_type = HEADER.unpack_from(buf, offset)
    if magic != MAGIC or rec_type not in _TYPES:
        return None
    end = offset + HEADER.size + frame_len
    if end > len(buf):                       # 帧写了一半
        return None
    body_end = end - CRC.size
    body = buf[offset + HEADER.size:body_end]
    (checksum,) = CRC.unpack_from(buf, body_end)
    if zlib.crc32(body) != checksum:         # 撕裂/损坏
        return None
    payload = json.loads(body[1:])
    return Record(offset, rec_type, payload.get("txn"), payload, buf[offset:end])


class WAL:
    """追加式持久日志。一个节点一个文件。"""

    def __init__(self, path: str, mode: str = FSYNC, auto_fsync_interval: float = 0.01):
        self.path = path
        self.mode = mode
        self.auto_fsync_interval = auto_fsync_interval
        self._lock = threading.RLock()
        self._f = open(path, "ab+")
        self.flush_len = os.path.getsize(path)
        self.durable_len = self.flush_len          # 打开时假定现有内容已是落盘的
        self._flush_cv = threading.Condition(self._lock)
        self._stop = False
        self._auto_thread: threading.Thread | None = None
        if mode == BUFFERED:
            self._auto_thread = threading.Thread(
                target=self._auto_fsync_loop, name=f"wal-fsync-{os.path.basename(path)}", daemon=True
            )
            self._auto_thread.start()
        # 统计
        self.fsync_count = 0
        self.bytes_fsynced = 0

    # ------------------------------------------------------------------ 写入
    def append(self, rec_type: int, txn: str | None = None, **fields) -> int:
        """追加一条记录，返回起始 LSN。调用方负责后续 flush。"""
        payload = dict(fields)
        if txn is not None:
            payload["txn"] = txn
        frame = _encode(rec_type, payload)
        with self._lock:
            lsn = self.flush_len
            self._f.write(frame)
            self._f.flush()                      # 进入"页缓存"
            self.flush_len += len(frame)
            return lsn

    def flush_group(self, up_to_lsn: int) -> int:
        """把日志推进到 >= up_to_lsn 的持久状态，返回新的 durable_len。

        FSYNC 模式：立即 fsync（多个事务可合并到同一次调用 —— 组提交）。
        BUFFERED 模式：只保证页缓存可见，等待后台/下一次 fsync 落盘。
        """
        with self._flush_cv:
            if self.mode == FSYNC:
                self._do_fsync_locked()
            else:
                self._flush_cv.notify_all()      # 提醒后台线程尽快刷
            return self.durable_len

    def _do_fsync_locked(self) -> int:
        if self.durable_len < self.flush_len:
            before = self.durable_len
            self._f.flush()
            os.fsync(self._f.fileno())
            self.durable_len = self.flush_len
            self.fsync_count += 1
            self.bytes_fsynced += self.durable_len - before
        return self.durable_len

    def fsync_now(self) -> int:
        with self._flush_cv:
            return self._do_fsync_locked()

    def _auto_fsync_loop(self) -> None:
        while True:
            with self._flush_cv:
                if self._stop:
                    return
                self._flush_cv.wait(timeout=self.auto_fsync_interval)
                if self._stop:
                    return
                self._do_fsync_locked()

    def truncate_to(self, length: int) -> None:
        """把日志截到指定字节偏移（从节点日志分叉时由主节点对账调用）。"""
        with self._lock:
            if length > self.flush_len:
                raise ValueError("不能截断到比现有日志更长的位置")
            self._f.flush()
            os.fsync(self._f.fileno())
            self._f.truncate(length)
            self._f.flush()
            self.flush_len = length
            self.durable_len = min(self.durable_len, length)

    # ------------------------------------------------------------------ 崩溃
    def crash(self, power_loss: bool = True) -> None:
        """模拟节点崩溃。

        power_loss=True  —— 机器掉电：只保留 durable_len 之前的字节。
        power_loss=False —— 仅进程被杀：页缓存保留（flush_len 之前都在）。
        """
        with self._lock:
            self._stop = True
            if self.mode == BUFFERED:
                self._flush_cv.notify_all()
            self._f.close()
            kept = self.durable_len if power_loss else self.flush_len
            with open(self.path, "r+b") as f:
                f.truncate(kept)

    def close(self) -> None:
        with self._lock:
            self._do_fsync_locked()
            self._stop = True
            if self.mode == BUFFERED:
                self._flush_cv.notify_all()
            self._f.close()

    # ------------------------------------------------------------------ 重放
    @staticmethod
    def read_all(path: str) -> list[Record]:
        """离线读取一个 WAL 文件，丢弃撕裂尾部。"""
        try:
            with open(path, "rb") as f:
                buf = f.read()
        except FileNotFoundError:
            return []
        records: list[Record] = []
        offset = 0
        while offset < len(buf):
            rec = _decode(buf, offset)
            if rec is None:
                break                      # 损坏/撕裂尾部：丢弃
            records.append(rec)
            offset = rec.end_lsn
        return records
