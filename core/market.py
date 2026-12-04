# core/market.py
"""行情：每隔几分钟全场刷新一次，每支股票各自随机涨跌，完全随机，没有规律可找"""

from __future__ import annotations

import random

# 默认涨跌表：权重,最小涨跌%,最大涨跌%（涨还是跌一半一半）
DEFAULT_TIERS = ["70,0,10", "22,10,30", "8,30,60"]


def parse_tiers(lines) -> list[tuple[float, float, float]]:
    out = []
    for line in lines or []:
        try:
            w, lo, hi = [float(x) for x in str(line).replace("，", ",").split(",")[:3]]
        except ValueError:
            continue
        if w > 0 and hi >= lo >= 0:
            out.append((w, lo, hi))
    if not out:
        return parse_tiers(DEFAULT_TIERS)
    return out


def roll_change(tiers, extreme_pct: float = 3, up_pct: float = 150, down_pct: float = 60,
                rng: random.Random | None = None) -> float:
    """摇一个小时的涨跌幅，返回小数，比如 0.12 是涨 12%，-0.7 是跌 70%"""
    r = rng or random
    if extreme_pct > 0 and r.random() * 100 < extreme_pct:
        return up_pct / 100 if r.random() < 0.5 else -down_pct / 100
    w, lo, hi = r.choices(tiers, weights=[t[0] for t in tiers])[0]
    mag = r.uniform(lo, hi) / 100
    return mag if r.random() < 0.5 else -mag


def arrows(changes: list[float], n: int = 6) -> str:
    """最近几个小时的走势：涨 ↗ 跌 ↘ 基本没动 →"""
    out = []
    for c in changes[-n:]:
        out.append("↗" if c > 0.01 else ("↘" if c < -0.01 else "→"))
    return "".join(out)
