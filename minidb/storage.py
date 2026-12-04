"""多表 KV 存储（内存态，崩溃后从 WAL 重放重建）。

每张表是 ``{key: value}`` 字典；另外维护每个事务的应用次数，
用于校验"重复更新"（同一事务被执行两次）和幂等重放。
"""

from __future__ import annotations

import threading
from collections import defaultdict

from .wal import BEGIN, PUT, COMMIT, ABORT, EPOCH_BEGIN, Record


class Storage:
    def __init__(self) -> None:
        self.tables: dict[str, dict[str, int]] = defaultdict(dict)
        self.applied_txns: dict[str, int] = defaultdict(int)
        # 已提交事务携带的代次，便于测试断言
        self.txn_epoch: dict[str, int] = {}
        self.epoch: int = 0
        self._lock = threading.RLock()

    # ------------------------------------------------------------ WAL 重放
    def replay(self, records: list[Record]) -> set[str]:
        """按 LSN 顺序重放日志，返回重放后全部已提交事务集合。

        可重复调用：以持久的 applied_txns 判重，重复重放同一日志不产生重复应用。
        """
        staged: dict[str, list[tuple[str, str, int]]] = defaultdict(list)
        with self._lock:
            for rec in records:
                p = rec.payload
                if rec.type == EPOCH_BEGIN:
                    self.epoch = max(self.epoch, int(p["epoch"]))
                elif rec.type == BEGIN:
                    self.epoch = max(self.epoch, int(p.get("epoch", self.epoch)))
                    staged.setdefault(rec.txn, [])
                elif rec.type == PUT:
                    staged[rec.txn].append((p["table"], p["key"], int(p["value"])))
                elif rec.type == COMMIT:
                    if rec.txn not in self.applied_txns:
                        self._apply_locked(rec.txn, staged.get(rec.txn, []))
                        self.txn_epoch[rec.txn] = int(p.get("epoch", self.epoch))
                elif rec.type == ABORT:
                    staged.pop(rec.txn, None)
        return set(self.applied_txns)

    def _apply_locked(self, txn: str, mutations: list[tuple[str, str, int]]) -> None:
        for table, key, value in mutations:
            self.tables[table][key] = value
        self.applied_txns[txn] += 1          # 重放幂等性靠调用方判重保证

    # ------------------------------------------------------------ 在线应用
    def apply_committed(self, txn: str, mutations: list[tuple[str, str, int]], epoch: int) -> bool:
        """应用一个已提交事务。返回 False 表示此前已应用（重复更新被拦截）。"""
        with self._lock:
            if txn in self.applied_txns:
                return False
            self._apply_locked(txn, mutations)
            self.txn_epoch[txn] = epoch
            return True

    def get(self, table: str, key: str) -> int | None:
        with self._lock:
            return self.tables.get(table, {}).get(key)

    def snapshot(self) -> dict[str, dict[str, int]]:
        with self._lock:
            return {t: dict(rows) for t, rows in self.tables.items()}

    def duplicate_applies(self) -> list[str]:
        with self._lock:
            return [t for t, n in self.applied_txns.items() if n > 1]
