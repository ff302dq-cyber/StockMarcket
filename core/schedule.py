"""营业时间表：哪天几点开门、几点关门。小丁和辛辛用同一份代码，配置写成一样就同开同关。

每条规则一行，格式：
    星期 开始-结束            固定时段，比如 "1,3,5 12:00-24:00"
    星期 开始-结束 最短-最长  在时段里随机抽一段连续时间，比如 "7 07:00-24:00 5-8"（单位小时）
星期写 1 到 7，7 是周日，多天用逗号隔开。没写到的日子全天关门。
随机那种按“日期 + 规则”定种子，同一天怎么算都是同一段，重启也不会变，两个插件配置一样抽出来也一样。
时间一律按北京时间算。
"""
import random
import re
from datetime import date, datetime, timedelta, timezone

TZ = timezone(timedelta(hours=8))
WEEK = "一二三四五六日"
_RULE = re.compile(
    r"^\s*([1-7](?:\s*[,，]\s*[1-7])*)\s+(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})"
    r"(?:\s+(\d+(?:\.\d+)?)\s*-\s*(\d+(?:\.\d+)?))?\s*$"
)
STEP = 10  # 随机时段按 10 分钟取整，播报出来好看


def parse(rules) -> list[tuple[set[int], int, int, float | None, float | None, str]]:
    """把配置里的规则读成 (星期集合, 开始分钟, 结束分钟, 最短小时, 最长小时, 原文)。写错的行跳过"""
    out = []
    for raw in rules or []:
        m = _RULE.match(str(raw))
        if not m:
            continue
        days = {int(x) for x in re.split(r"\s*[,，]\s*", m.group(1))}
        a = int(m.group(2)) * 60 + int(m.group(3))
        b = int(m.group(4)) * 60 + int(m.group(5))
        a, b = max(0, min(a, 1440)), max(0, min(b, 1440))
        if b <= a:
            continue
        lo = float(m.group(6)) if m.group(6) else None
        hi = float(m.group(7)) if m.group(7) else None
        out.append((days, a, b, lo, hi, str(raw).strip()))
    return out


def _day_windows(rules, d: date) -> list[tuple[datetime, datetime]]:
    base = datetime(d.year, d.month, d.day, tzinfo=TZ)
    wins = []
    for days, a, b, lo, hi, raw in rules:
        if d.isoweekday() not in days:
            continue
        if lo is None:
            s, e = a, b
        else:
            rng = random.Random(f"{d.isoformat()}|{raw}")
            lo_m, hi_m = sorted((lo * 60, hi * 60))
            total = b - a
            dur = int(round(rng.uniform(lo_m, hi_m) / STEP)) * STEP
            dur = max(STEP, min(dur, total))
            slack = (total - dur) // STEP
            s = a + rng.randint(0, max(0, slack)) * STEP
            e = s + dur
        wins.append((base + timedelta(minutes=s), base + timedelta(minutes=e)))
    # 合并重叠、首尾相接的时段（比如周一 24:00 接周二 00:00）
    wins.sort()
    merged = []
    for s, e in wins:
        if merged and s <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append((s, e))
    return merged


def windows(rules, start: datetime, days: int = 15) -> list[tuple[datetime, datetime]]:
    """从 start 前一天起往后若干天的所有营业时段，跨天相接的也合起来"""
    out = []
    d0 = start.astimezone(TZ).date() - timedelta(days=1)
    for i in range(days + 1):
        for s, e in _day_windows(rules, d0 + timedelta(days=i)):
            if out and s <= out[-1][1]:
                out[-1] = (out[-1][0], max(out[-1][1], e))
            else:
                out.append((s, e))
    return out


def now() -> datetime:
    return datetime.now(TZ)


def is_open(rules, t: datetime | None = None) -> bool:
    t = t or now()
    return any(s <= t < e for s, e in windows(rules, t, 2))


def next_open(rules, t: datetime | None = None) -> datetime | None:
    """下一次开门的时间；两周内都不开门返回 None"""
    t = t or now()
    for s, e in windows(rules, t):
        if s > t:
            return s
    return None


def next_close(rules, t: datetime | None = None) -> datetime | None:
    """现在开着的话，这一段几点关门"""
    t = t or now()
    for s, e in windows(rules, t):
        if s <= t < e:
            return e
    return None


def fmt(t: datetime | None, ref: datetime | None = None) -> str:
    """周三 12:00 这种写法；今天、明天直接说今天、明天。24 点写成 24:00"""
    if t is None:
        return "暂时没定"
    ref = (ref or now()).astimezone(TZ)
    t = t.astimezone(TZ)
    day, hm = t.date(), t.strftime("%H:%M")
    if hm == "00:00":
        day, hm = day - timedelta(days=1), "24:00"
    gap = (day - ref.date()).days
    if gap == 0:
        name = "今天"
    elif gap == 1:
        name = "明天"
    else:
        name = "周" + WEEK[day.isoweekday() - 1]
        if gap >= 7:
            name = f"{day.month} 月 {day.day} 日（{name}）"
    return f"{name} {hm}"
