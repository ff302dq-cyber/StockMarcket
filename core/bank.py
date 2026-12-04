# core/bank.py
"""金币直接用辛辛拍卖行的钱包：打开辛辛插件的数据库文件，只碰 wallet 这一张表"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path


class BankNotReady(Exception):
    """没配置辛辛数据库的路径，或者文件不存在"""


class XinBank:
    def __init__(self, path: str, start_coins: int = 5000):
        self.path = str(path or "").strip()
        self.start_coins = int(start_coins)
        self._lock = threading.RLock()
        self._db: sqlite3.Connection | None = None

    def _conn(self) -> sqlite3.Connection:
        if self._db is not None:
            return self._db
        if not self.path or not Path(self.path).is_file():
            raise BankNotReady(self.path)
        # 两个 bot 进程会同时读写同一个文件：开 WAL，等锁最多 15 秒
        db = sqlite3.connect(self.path, timeout=15, check_same_thread=False)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError:
            pass
        self._db = db
        return db

    def ready(self) -> bool:
        try:
            self._conn()
            return True
        except BankNotReady:
            return False

    def _ensure(self, uid: str, name: str = "") -> None:
        db = self._conn()
        db.execute(
            "INSERT OR IGNORE INTO wallet(uid, name, coins) VALUES(?,?,?)",
            (str(uid), name or str(uid), self.start_coins),
        )
        db.commit()

    def coins(self, uid: str, name: str = "") -> int:
        with self._lock:
            self._ensure(uid, name)
            row = self._conn().execute("SELECT coins FROM wallet WHERE uid=?", (str(uid),)).fetchone()
            return int(row["coins"]) if row else 0

    def add(self, uid: str, delta: int, name: str = "") -> int:
        with self._lock:
            self._ensure(uid, name)
            db = self._conn()
            db.execute("UPDATE wallet SET coins = coins + ? WHERE uid=?", (int(delta), str(uid)))
            db.commit()
            return self.coins(uid)

    def try_spend(self, uid: str, amount: int, name: str = "") -> bool:
        """余额够就扣，不够返回 False"""
        with self._lock:
            self._ensure(uid, name)
            db = self._conn()
            cur = db.execute(
                "UPDATE wallet SET coins = coins - ? WHERE uid=? AND coins >= ?",
                (int(amount), str(uid), int(amount)),
            )
            db.commit()
            return cur.rowcount == 1

    def take_up_to(self, uid: str, amount: int, name: str = "") -> int:
        """最多扣这么多，不够就扣光，返回实际扣了多少"""
        with self._lock:
            have = self.coins(uid, name)
            take = max(0, min(int(amount), have))
            if take:
                self.add(uid, -take)
            return take
