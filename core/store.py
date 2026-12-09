# core/store.py
"""交易所自己的数据：股票、持仓、每日计数"""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import threading
import time
from pathlib import Path

PLUGIN_NAME = "astrbot_plugin_ding_stock"


def default_db_path() -> Path:
    try:
        from astrbot.core.utils.astrbot_path import get_astrbot_plugin_data_path

        return Path(get_astrbot_plugin_data_path()) / PLUGIN_NAME / "stock.db"
    except Exception:
        pass
    try:
        from astrbot.api.star import StarTools

        return Path(StarTools.get_data_dir(PLUGIN_NAME)) / "stock.db"
    except Exception:
        pass
    return Path(__file__).resolve().parent.parent / "_data" / "stock.db"


def today() -> str:
    return dt.date.today().isoformat()


def hour_now() -> int:
    """从 1970 年起第几个整点，用来对齐每小时一次的涨跌"""
    return int(time.time() // 3600)


SCHEMA = """
CREATE TABLE IF NOT EXISTS stocks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    group_id TEXT NOT NULL,
    code TEXT NOT NULL,
    name TEXT NOT NULL,
    biz TEXT NOT NULL DEFAULT '',
    founder_uid TEXT NOT NULL,
    founder_name TEXT NOT NULL DEFAULT '',
    ipo_price REAL NOT NULL,
    price REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    hist TEXT NOT NULL DEFAULT '[]',
    last_hour INTEGER NOT NULL,
    created REAL NOT NULL,
    ended REAL NOT NULL DEFAULT 0,
    end_note TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS holdings (
    stock_id INTEGER NOT NULL,
    uid TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    shares INTEGER NOT NULL DEFAULT 0,
    cost INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (stock_id, uid)
);
CREATE TABLE IF NOT EXISTS kv (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
"""


class StockStore:
    def __init__(self, path: Path | None = None):
        self.path = Path(path or default_db_path())
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(self.path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.executescript(SCHEMA)
            # 1.2 新增：群的会话（主动播报用）、破产收购时小丁说的那句话（每支股票只生成一次）
            for col in ("umo", "end_line"):
                try:
                    self._db.execute(f"ALTER TABLE stocks ADD COLUMN {col} TEXT NOT NULL DEFAULT ''")
                except sqlite3.OperationalError:
                    pass
            self._db.commit()

    def _q(self, sql: str, args=()):
        with self._lock:
            cur = self._db.execute(sql, args)
            self._db.commit()
            return cur

    # ---------- kv ----------
    def kv_get(self, k: str, default: str = "") -> str:
        with self._lock:
            row = self._db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
            return row["v"] if row else default

    def kv_set(self, k: str, v) -> None:
        self._q("INSERT INTO kv(k, v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))

    def kv_incr(self, k: str) -> int:
        n = int(self.kv_get(k, "0") or 0) + 1
        self.kv_set(k, n)
        return n

    # ---------- 股票 ----------
    def active(self, group_id: str) -> list[sqlite3.Row]:
        with self._lock:
            return self._db.execute(
                "SELECT * FROM stocks WHERE group_id=? AND status='active' ORDER BY id", (str(group_id),)
            ).fetchall()

    def active_groups(self) -> list[str]:
        with self._lock:
            rows = self._db.execute("SELECT DISTINCT group_id FROM stocks WHERE status='active'").fetchall()
            return [r["group_id"] for r in rows]

    def set_end_line(self, sid: int, line: str) -> None:
        self._q("UPDATE stocks SET end_line=? WHERE id=?", (line, int(sid)))

    def by_code(self, group_id: str, code: str) -> sqlite3.Row | None:
        """先找在市的，找不到再找最近一支同代码的（方便提示“已经退市了”）"""
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM stocks WHERE group_id=? AND code=? AND status='active'", (str(group_id), str(code))
            ).fetchone()
            if row is None:
                row = self._db.execute(
                    "SELECT * FROM stocks WHERE group_id=? AND code=? ORDER BY id DESC LIMIT 1",
                    (str(group_id), str(code)),
                ).fetchone()
            return row

    def stock(self, sid: int) -> sqlite3.Row | None:
        with self._lock:
            return self._db.execute("SELECT * FROM stocks WHERE id=?", (int(sid),)).fetchone()

    def founder_active(self, group_id: str, uid: str) -> list[sqlite3.Row]:
        with self._lock:
            return self._db.execute(
                "SELECT * FROM stocks WHERE group_id=? AND founder_uid=? AND status='active' ORDER BY id",
                (str(group_id), str(uid)),
            ).fetchall()

    def used_codes(self, group_id: str) -> set[str]:
        with self._lock:
            rows = self._db.execute("SELECT code FROM stocks WHERE group_id=?", (str(group_id),)).fetchall()
            return {r["code"] for r in rows}

    def create(self, *, group_id, code, name, biz, founder_uid, founder_name, price, umo="") -> int:
        cur = self._q(
            """INSERT INTO stocks(group_id, code, name, biz, founder_uid, founder_name, ipo_price, price,
                                  last_hour, created, umo)
               VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
            (str(group_id), str(code), name, biz, str(founder_uid), founder_name, float(price), float(price),
             hour_now(), time.time(), str(umo or "")),
        )
        return int(cur.lastrowid)

    def save_price(self, sid: int, price: float, hist: list[float], last_hour: int) -> None:
        self._q("UPDATE stocks SET price=?, hist=?, last_hour=? WHERE id=?",
                (float(price), json.dumps(hist[-24:]), int(last_hour), int(sid)))

    def rename(self, sid: int, name: str | None = None, biz: str | None = None) -> None:
        """股东大会决定改名、改主营"""
        if name:
            self._q("UPDATE stocks SET name=? WHERE id=?", (name, int(sid)))
        if biz:
            self._q("UPDATE stocks SET biz=? WHERE id=?", (biz, int(sid)))

    def end(self, sid: int, status: str, note: str = "") -> None:
        self._q("UPDATE stocks SET status=?, ended=?, end_note=? WHERE id=?",
                (status, time.time(), note, int(sid)))

    @staticmethod
    def hist(row) -> list[float]:
        try:
            return [float(x) for x in json.loads(row["hist"] or "[]")]
        except (ValueError, TypeError):
            return []

    # ---------- 持仓 ----------
    def holding(self, sid: int, uid: str) -> sqlite3.Row | None:
        with self._lock:
            return self._db.execute("SELECT * FROM holdings WHERE stock_id=? AND uid=?", (int(sid), str(uid))).fetchone()

    def holders(self, sid: int) -> list[sqlite3.Row]:
        with self._lock:
            return self._db.execute("SELECT * FROM holdings WHERE stock_id=? AND shares>0", (int(sid),)).fetchall()

    def my_holdings(self, group_id: str, uid: str) -> list[sqlite3.Row]:
        with self._lock:
            return self._db.execute(
                """SELECT h.*, s.code, s.name AS sname, s.price, s.status FROM holdings h
                   JOIN stocks s ON s.id = h.stock_id
                   WHERE s.group_id=? AND h.uid=? AND h.shares>0 AND s.status='active' ORDER BY s.id""",
                (str(group_id), str(uid)),
            ).fetchall()

    def add_shares(self, sid: int, uid: str, name: str, shares: int, cost: int) -> None:
        self._q(
            """INSERT INTO holdings(stock_id, uid, name, shares, cost) VALUES(?,?,?,?,?)
               ON CONFLICT(stock_id, uid) DO UPDATE SET shares=shares+excluded.shares,
               cost=cost+excluded.cost, name=excluded.name""",
            (int(sid), str(uid), name, int(shares), int(cost)),
        )

    def set_holding(self, sid: int, uid: str, shares: int, cost: int) -> None:
        if shares <= 0:
            self._q("DELETE FROM holdings WHERE stock_id=? AND uid=?", (int(sid), str(uid)))
        else:
            self._q("UPDATE holdings SET shares=?, cost=? WHERE stock_id=? AND uid=?",
                    (int(shares), int(cost), int(sid), str(uid)))

    def players(self, group_id: str) -> dict[str, str]:
        """这个群里玩过股市的人：开过公司的、现在持股的，再加上买过股票时记下的。返回 uid -> 名字"""
        out: dict[str, str] = {}
        with self._lock:
            for r in self._db.execute("SELECT founder_uid, founder_name FROM stocks WHERE group_id=?", (str(group_id),)):
                out[str(r[0])] = r[1] or str(r[0])
            for r in self._db.execute(
                    """SELECT h.uid, h.name FROM holdings h JOIN stocks s ON s.id=h.stock_id
                       WHERE s.group_id=?""", (str(group_id),)):
                out[str(r[0])] = r[1] or str(r[0])
        try:
            out.update(json.loads(self.kv_get(f"players:{group_id}", "{}") or "{}"))
        except (ValueError, TypeError):
            pass
        return out

    def remember_player(self, group_id: str, uid: str, name: str) -> None:
        try:
            d = json.loads(self.kv_get(f"players:{group_id}", "{}") or "{}")
        except (ValueError, TypeError):
            d = {}
        if d.get(str(uid)) != name:
            d[str(uid)] = name
            self.kv_set(f"players:{group_id}", json.dumps(d, ensure_ascii=False))

    def clear_holdings(self, sid: int) -> None:
        self._q("DELETE FROM holdings WHERE stock_id=?", (int(sid),))
