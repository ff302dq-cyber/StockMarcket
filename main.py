import asyncio
import hashlib
import json
import math
import random
import re
import time
from collections import OrderedDict

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.message_components import Plain, Reply
from astrbot.api.star import Context, Star, register

from .core import schedule as S
from .core import texts as T
from .core.bank import BankNotReady, XinBank
from .core.llm import DingLLM, clip, tidy
from .core.market import arrows, parse_tiers, roll_change
from .core.store import StockStore, today

PRIVATE_TIP = "交易所只在群里开门，去群里发 {p}look 看行情吧。"
NO_BANK_TIP = "交易所的金库还没接上，请管理员在插件配置里填好辛辛拍卖行数据库的路径。"


@register(
    "astrbot_plugin_ding_stock",
    "菌菌",
    "小丁的天象交易所：群友自己写公司上市，股价每隔几分钟完全随机涨跌，金币和辛辛拍卖行通用",
    "3.13",
    "https://github.com/ff302dq-cyber/StockMarcket",
)
class DingStockPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        self.store = StockStore()
        self.bank = XinBank(str(self.config.get("xin_db_path", "") or ""), self._int("start_coins", 5000))
        self.llm = DingLLM(context, self.config.get)
        self._look_cd: dict[str, float] = {}
        self._pred_log: dict[str, list[float]] = {}
        # 小丁发出去的合并转发：消息 id -> 里面的文字。群友引用它问小丁时，把内容塞给模型
        self._sent: "OrderedDict[str, str]" = OrderedDict()
        # 上市那条消息：破产收购时小丁说话的话费记给创始人，用的就是这个。bot 重启后就没了，改用模板
        self._ipo_events: dict[int, AstrMessageEvent] = {}
        self._gdh_events: dict[int, AstrMessageEvent] = {}  # 股东大会召集那条消息，散会时话费记给创始人
        self._bot = None
        self._self_id = "0"
        self._ticker = None
        try:
            self._ticker = asyncio.get_running_loop().create_task(self._tick_loop())
        except RuntimeError:
            pass

    async def terminate(self):
        if self._ticker:
            self._ticker.cancel()

    async def _tick_loop(self):
        """每 20 秒看一眼，哪个群到了刷新时间就推一次行情，破产收购当场播报"""
        while True:
            try:
                await asyncio.sleep(20)
                await self._sched_check()
                if self._paused() or not self.bank.ready():
                    continue
                await self._gdh_tick()
                now = time.time()
                for gid in self.store.active_groups():
                    if self._next_tick(gid) <= now:
                        await self._step(gid)
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.warning(f"[交易所] 行情刷新出错: {e}")
                await asyncio.sleep(30)

    def _gap(self) -> float:
        """两次刷新之间隔多久，秒"""
        lo, hi = self._float("tick_min_minutes", 3), self._float("tick_max_minutes", 8)
        return max(30.0, random.uniform(min(lo, hi), max(lo, hi)) * 60)

    def _next_tick(self, gid: str) -> float:
        nxt = float(self.store.kv_get(f"next:{gid}", "0") or 0)
        if nxt <= 0:
            nxt = time.time() + self._gap()
            self.store.kv_set(f"next:{gid}", nxt)
        return nxt

    async def _step(self, gid: str) -> None:
        """推进行情，有破产收购就一支一条单独播报"""
        for e in self._advance(gid):
            try:
                await self._broadcast(e)
            except Exception as ex:
                logger.warning(f"[交易所] 播报 {e['code']} 失败: {ex}")

    # ========= 营业时间 =========

    CMDS = {"ipo", "buy", "sell", "look", "pred", "cmt", "cmtza", "quit", "gshelp", "caib", "gdh", "fy", "nm"}

    def _rules(self):
        return S.parse(self._list("schedule_rules"))

    def _want_open(self) -> bool:
        """按时间表现在该不该开门。没开时间表、或者规则一条都没写对，就一直开着"""
        if not self.config.get("schedule_on", True):
            return True
        rules = self._rules()
        return not rules or S.is_open(rules)

    def _paused(self) -> bool:
        """闭市中：时间表说关门，或者已经关门了但开门的收尾还没做完"""
        return not self._want_open() or self.store.kv_get("sched_state", "open") == "closed"

    def _sched_fmt(self, text: str) -> str:
        rules = self._rules()
        return text.replace("{next}", S.fmt(S.next_open(rules))).replace("{close}", S.fmt(S.next_close(rules)))

    def _remember_group(self, event) -> None:
        gid = str(event.get_group_id() or "")
        umo = str(getattr(event, "unified_msg_origin", "") or "")
        if not gid or not umo:
            return
        groups = self._groups()
        if groups.get(gid) != umo:
            groups[gid] = umo
            self.store.kv_set("sched_groups", json.dumps(groups, ensure_ascii=False))

    def _groups(self) -> dict:
        try:
            groups = json.loads(self.store.kv_get("sched_groups", "{}") or "{}")
        except ValueError:
            groups = {}
        return groups if isinstance(groups, dict) else {}

    async def _notice_all(self, text: str) -> None:
        groups = self._groups()
        for gid in self.store.active_groups():
            if gid not in groups:
                rows = self.store.active(gid)
                if rows and rows[0]["umo"]:
                    groups[gid] = rows[0]["umo"]
        for gid, umo in groups.items():
            try:
                await self.context.send_message(umo, MessageChain([Plain(text=tidy(text))]))
            except Exception as e:
                logger.warning(f"[交易所] 开闭市播报发到 {gid} 失败: {e}")

    async def _sched_check(self) -> None:
        """时间表一变就切换：关门时记下几点关的；开门时行情从现在重新计时，闭市那段不补算"""
        want = self._want_open()
        state = self.store.kv_get("sched_state", "open")
        if not want and state != "closed":
            self.store.kv_set("sched_state", "closed")
            self.store.kv_set("sched_closed_at", time.time())
            await self._notice_all(self._sched_fmt(str(self.config.get(
                "schedule_close_notice", "") or "小丁收摊了，交易所闭市，所有股价冻结。下次开市：{next}")))
        elif want and state != "closed":
            await self._sched_warn()
        elif want and state == "closed":
            since = float(self.store.kv_get("sched_closed_at", "0") or 0)
            meetings = self._meetings()
            if meetings and since > 0:  # 闭市那段不算开会时间
                for m in meetings.values():
                    m["end"] = float(m["end"]) + time.time() - since
                self._save_meetings(meetings)
            for gid in self.store.active_groups():
                self.store.kv_set(f"next:{gid}", time.time() + self._gap())
            self.store.kv_set("sched_state", "open")
            await self._notice_all(self._sched_fmt(str(self.config.get(
                "schedule_open_notice", "") or "开市了！小丁回来上班，交易所营业到 {close}。")))

    async def _sched_warn(self) -> None:
        """闭市前几分钟在群里提醒一次，每次关门只提醒一回"""
        mins = self._float("schedule_warn_minutes", 5)
        if not self.config.get("schedule_on", True) or mins <= 0:
            return
        close = S.next_close(self._rules())
        if close is None:
            return
        left = close.timestamp() - S.now().timestamp()
        mark = str(int(close.timestamp()))
        if 0 < left <= mins * 60 and self.store.kv_get("sched_warned", "") != mark:
            self.store.kv_set("sched_warned", mark)
            text = str(self.config.get("schedule_warn_notice", "") or "交易所还有 {mins} 分钟闭市，{close} 准时收摊。下次开市：{next}")
            await self._notice_all(self._sched_fmt(text.replace("{mins}", f"{max(1, round(left / 60))}")))

    @filter.event_message_type(filter.EventMessageType.ALL, priority=100100)
    async def on_closed(self, event: AstrMessageEvent):
        """闭市期间小丁的指令一律不接，只回下次开市时间"""
        if not getattr(event, "is_at_or_wake_command", True):
            return
        t = str(event.message_str or "").strip().lstrip("/*" + self._p()).strip()
        m = re.match(r"[A-Za-z]+", t)
        if not m or m.group(0).lower() not in self.CMDS:
            return
        self._remember_group(event)
        await self._sched_check()  # 刚到点还没来得及切换的话，当场切过去
        if not self._paused() or m.group(0).lower() == "look":  # 闭市也能查阅
            return
        event.stop_event()
        try:
            event.should_call_llm(False)
        except Exception:
            pass
        yield self._r(event, self._sched_fmt(str(self.config.get(
            "schedule_closed_reply", "") or "交易所闭市中，下次开市：{next}")))

    # ========= 小工具 =========

    def _int(self, key: str, default: int) -> int:
        try:
            return int(self.config.get(key, default))
        except (TypeError, ValueError):
            return default

    def _float(self, key: str, default: float) -> float:
        try:
            return float(self.config.get(key, default))
        except (TypeError, ValueError):
            return default

    def _list(self, key: str) -> list[str]:
        return [str(x).strip() for x in (self.config.get(key, []) or []) if str(x).strip()]

    def _p(self) -> str:
        return str(self.config.get("cmd_prefix", "*") or "")

    def _rand(self, lo_key: str, lo: int, hi_key: str, hi: int) -> int:
        a, b = self._int(lo_key, lo), self._int(hi_key, hi)
        return random.randint(min(a, b), max(a, b))

    @staticmethod
    def _hit(text: str, words) -> bool:
        flat = re.sub(r"[\s\W_]+", "", str(text or "")).lower()
        return any(k and re.sub(r"[\s\W_]+", "", str(k)).lower() in flat for k in words)

    def _is_bot(self, event) -> bool:
        uid = str(event.get_sender_id() or "")
        return bool(uid) and uid in set(self._list("bot_uids"))

    @staticmethod
    def _name(event) -> str:
        try:
            return str(event.get_sender_name() or "").strip() or str(event.get_sender_id())
        except Exception:
            return str(event.get_sender_id())

    @staticmethod
    def _card(event) -> str:
        """优先用群名片，没有再用昵称"""
        try:
            raw = getattr(event.message_obj, "raw_message", None)
            sender = raw.get("sender", {}) if isinstance(raw, dict) else getattr(raw, "sender", {}) or {}
            card = (sender.get("card") if isinstance(sender, dict) else getattr(sender, "card", "")) or ""
            if str(card).strip():
                return str(card).strip()
        except Exception:
            pass
        return DingStockPlugin._name(event)

    @staticmethod
    def _args(event, cmd: str) -> str:
        text = str(event.message_str or "").strip().lstrip("/*").strip()
        if text.lower().startswith(cmd):
            text = text[len(cmd):]
        return text.strip()

    @staticmethod
    def _msg_id(event) -> str:
        mid = str(getattr(event.message_obj, "message_id", "") or "").strip()
        if not mid:
            try:
                ids = event.get_extra("combined_message_ids") or []
                mid = str(ids[-1]) if ids else ""
            except Exception:
                mid = ""
        return mid

    @staticmethod
    def _money(p: float) -> str:
        return f"{p:.1f}"

    @staticmethod
    def _pct(x: float) -> str:
        return f"{x * 100:+.0f}%"

    # ========= 回复 =========

    def _r(self, event, text: str):
        """引用触发的那条消息回复"""
        text = tidy(text)
        mid = self._msg_id(event)
        if mid:
            return event.chain_result([Reply(id=mid), Plain(text=text)])
        return event.plain_result(text)

    async def _f(self, event, text: str):
        """失败提示：群里发起的发到小窗，私聊和小天干照旧原地回"""
        gid = str(event.get_group_id() or "")
        if not gid or not self.config.get("fail_to_private", True) or self._is_bot(event):
            return self._r(event, text)
        event.stop_event()
        uid = str(event.get_sender_id() or "")
        said = clip(str(event.message_str or "").strip(), 30)
        msg = tidy(f"【交易所提示】你在群里发的“{said}”\n{text}" if said else f"【交易所提示】{text}")
        ways = [{}] + ([{"group_id": int(gid)}] if gid.isdigit() else [])
        for extra in ways:
            try:
                ret = await event.bot.call_action("send_private_msg", user_id=int(uid), message=msg, **extra)
                if isinstance(ret, dict) and (ret.get("status") == "failed" or ret.get("retcode") not in (None, 0)):
                    raise RuntimeError(str(ret))
                return None
            except Exception as e:
                way = "临时会话" if extra else "好友私聊"
                logger.warning(f"[交易所] 小窗用{way}发给 {uid} 失败: {e}")
        if self.config.get("fail_private_fallback", False):
            return self._r(event, text)
        return None

    async def _forward(self, event, head: str, texts: list[str], preview: list[str] | None = None) -> bool:
        """发一条合并转发：卡片标题写 类型-【名字】，标题下露两行，点开是全文"""
        self._self_id = str(event.get_self_id() or self._self_id)
        return await self._forward_raw(event.bot, str(event.get_group_id() or ""), head, texts, preview,
                                       uid=str(event.get_sender_id()))

    async def _forward_raw(self, bot, gid: str, head: str, texts: list[str], preview: list[str] | None = None,
                           uid: str = "") -> bool:
        import astrbot.api.message_components as Comp

        texts = [tidy(t) for t in texts if str(t).strip()]
        head = tidy(head)
        preview = [tidy(x) for x in preview] if preview else preview
        if not texts or bot is None:
            return False
        self_id = self._self_id
        name = str(self.config.get("fold_node_name", "丁") or "丁")
        lines = [ln.strip() for ln in "\n".join(texts).split("\n") if ln.strip()]
        pv = [str(x) for x in (preview or lines[:2]) if str(x).strip()][:2]
        news = [{"text": clip(ln, 40)} for ln in pv] or [{"text": head}]

        async def build(body: list[str]) -> dict:
            nodes = [Comp.Node(uin=self_id, name=name, content=[Comp.Plain(text=t)]) for t in body]
            payload = await Comp.Nodes(nodes=nodes).to_dict()
            if gid:
                payload["group_id"] = gid
            else:
                payload["user_id"] = uid
            return payload

        action = "send_group_forward_msg" if gid else "send_private_forward_msg"
        api = getattr(bot, "api", bot)
        tries = [(texts, {"source": head, "news": news, "prompt": head}),
                 ([f"{head}\n{texts[0]}"] + texts[1:], {})]
        for body, extra in tries:
            try:
                result = await api.call_action(action, **(await build(body)), **extra)
                if isinstance(result, dict) and result.get("retcode") not in (None, 0, "0"):
                    raise RuntimeError(str(result))
                mid = ""
                if isinstance(result, dict):
                    data = result.get("data") if isinstance(result.get("data"), dict) else result
                    mid = str(data.get("message_id", "") or "")
                if mid:
                    self._remember(mid, f"{head}\n" + "\n".join(texts))
                return True
            except Exception as e:
                logger.warning(f"[交易所] 合并转发失败{'（带卡片样式）' if extra else ''}: {e}")
        return False

    def _remember(self, mid: str, text: str) -> None:
        self._sent[str(mid)] = text
        while len(self._sent) > 200:
            self._sent.popitem(last=False)

    async def _fold(self, event, texts: list[str], label: str, who: str = "", preview=None):
        head = f"{label}-【{who}】" if who else label
        if await self._forward(event, head, texts, preview):
            return None
        return self._r(event, "\n\n".join(t for t in texts if str(t).strip()))

    async def _s(self, event, text: str, label: str, who: str = ""):
        """成功的回复：太长就折叠，短的引用回复"""
        gid = str(event.get_group_id() or "")
        limit = self._int("fold_min_chars", 40)
        if not gid or limit <= 0 or len(text) <= limit:
            return self._r(event, text)
        return await self._fold(event, [text], label, who or self._card(event))

    async def _pm_text(self, event, text: str) -> bool:
        """成功的结果私聊发给本人：先走好友私聊，再走临时会话。发成功返回 True"""
        gid = str(event.get_group_id() or "")
        uid = str(event.get_sender_id() or "")
        ways = [{}] + ([{"group_id": int(gid)}] if gid.isdigit() else [])
        for extra in ways:
            try:
                ret = await event.bot.call_action("send_private_msg", user_id=int(uid), message=tidy(text), **extra)
                if isinstance(ret, dict) and (ret.get("status") == "failed" or ret.get("retcode") not in (None, 0)):
                    raise RuntimeError(str(ret))
                return True
            except Exception as e:
                logger.warning(f"[交易所] 私聊发给 {uid} 失败: {e}")
        return False

    async def _private(self, event, texts: list[str], label: str, preview=None, fold: bool = False):
        """买卖、look 的结果发小窗，群里不刷屏。小窗发不出去就退回群里"""
        if not event.get_group_id() or not self.config.get("trade_to_private", True):
            if fold:
                return await self._fold(event, texts, label, self._card(event), preview)
            return await self._s(event, "\n".join(texts), label)
        if fold:
            ok = await self._forward_raw(event.bot, "", f"{label}-【{self._card(event)}】", texts, preview,
                                         uid=str(event.get_sender_id()))
        else:
            ok = await self._pm_text(event, "【交易所】" + "\n".join(texts))
        if ok:
            event.stop_event()
            return None
        if fold:
            return await self._fold(event, texts, label, self._card(event), preview)
        return await self._s(event, "\n".join(texts), label)

    # ========= 前置检查 =========

    async def _gate(self, event):
        """群里才能玩、小天干不能玩、金库要接好。不通过时返回要回的话"""
        self._bot = getattr(event, "bot", None) or self._bot
        try:
            self._self_id = str(event.get_self_id() or self._self_id)
        except Exception:
            pass
        if not event.get_group_id():
            return self._r(event, PRIVATE_TIP.format(p=self._p()))
        if self._is_bot(event):
            return self._r(event, random.choice(T.T_BOT_REFUSE))
        if not self.bank.ready():
            return self._r(event, NO_BANK_TIP)
        return None

    # ========= 行情推进 =========

    def _advance(self, gid: str) -> list[dict]:
        """全群一起刷新：每到一次刷新时间，每支在市股票各自随机涨跌一次。
        错过的刷新（比如 bot 重启期间）一次补算完。返回这次新发现的破产、收购"""
        now = time.time()
        nxt = self._next_tick(gid)
        if nxt > now:
            return []
        tiers = parse_tiers(self._list("tick_tiers"))
        extreme = self._float("extreme_pct", 3)
        up, down = self._float("extreme_up_pct", 150), self._float("extreme_down_pct", 60)
        floor_pct = self._float("bankrupt_pct", 10) / 100
        cap_mult = self._float("acquire_mult", 5)
        live = {s["id"]: {"price": float(s["price"]), "hist": self.store.hist(s),
                          "ipo": float(s["ipo_price"]), "end": None} for s in self.store.active(gid)}
        # 内幕消息应验：真消息挂的额外涨跌，在这次刷新的第一步加上
        extra = {}
        if nxt <= now:
            for sid in live:
                v = float(self.store.kv_get(f"nmmove:{sid}", "0") or 0)
                if v:
                    extra[sid] = v
                    self.store.kv_set(f"nmmove:{sid}", 0)
        steps = 0
        while nxt <= now and steps < 2000:
            steps += 1
            nxt += self._gap()
            for sid, st in live.items():
                if st["end"]:
                    continue
                ch = roll_change(tiers, extreme, up, down) + extra.pop(sid, 0.0)
                ch = max(-0.99, ch)
                st["price"] = max(0.01, st["price"] * (1 + ch))
                st["hist"].append(round(ch, 4))
                if st["price"] <= st["ipo"] * floor_pct:
                    st["end"] = "bankrupt"
                elif cap_mult > 1 and st["price"] >= st["ipo"] * cap_mult:
                    st["price"] = st["ipo"] * cap_mult
                    st["end"] = "acquired"
        if nxt <= now:
            nxt = now + self._gap()
        self.store.kv_set(f"next:{gid}", nxt)
        events = []
        for sid, st in live.items():
            self.store.save_price(sid, st["price"], st["hist"], 0)
            if st["end"]:
                events.append(self._finish(sid, st["end"], st["price"]))
        return [e for e in events if e]

    def _finish(self, sid: int, kind: str, price: float) -> dict:
        s = self.store.stock(sid)
        holders = self.store.holders(sid)
        payouts = []
        if kind == "acquired":
            for h in holders:
                got = int(math.floor(h["shares"] * price))
                if got > 0:
                    self.bank.add(h["uid"], got, h["name"])
                payouts.append((h["name"], got))
        else:
            cd = self._float("bankrupt_cooldown_hours", 6) * 3600
            if cd > 0:
                self.store.kv_set(f"bkcd:{s['group_id']}:{s['founder_uid']}", time.time() + cd)
        self.store.clear_holdings(sid)
        buyer = random.choice(T.ACQUIRERS) if kind == "acquired" else ""  # 模型会重新编一个
        self.store.end(sid, kind, buyer)
        return {"kind": kind, "sid": int(sid), "gid": s["group_id"], "umo": s["umo"], "code": s["code"],
                "name": s["name"], "biz": s["biz"], "founder": s["founder_name"], "founder_uid": s["founder_uid"],
                "holders": len(holders), "payouts": payouts, "price": price, "buyer": buyer}

    async def _broadcast(self, e: dict) -> None:
        """破产、收购：每支股票单独一条播报，默认不折叠。
        小丁那句话每支股票只生成一次，话费记给创始人（用的是ta上市时那条消息；bot 重启过就改用模板）"""
        line = None
        ipo_ev = self._ipo_events.pop(e["sid"], None)
        if e.get("shock"):
            # 股市震荡：只用模板，不调模型、不花钱
            pool = T.T_SHOCK_BANKRUPT if e["kind"] == "bankrupt" else T.T_SHOCK_ACQUIRE
            line = "【突发事件】" + random.choice(pool).format(name=e["name"], buyer=e["buyer"])
        elif self.config.get("event_with_llm", True) and ipo_ev is not None:
            if e["kind"] == "bankrupt":
                line = await self.llm.text(ipo_ev, "stock_event", T.event_prompt(e))
                line = clip(line, 90) if line else None
            else:
                data = await self.llm.json(ipo_ev, "stock_event", T.event_prompt(e)) or {}
                line = clip(data.get("line"), 90) or None
                buyer = clip(data.get("buyer"), 12).strip("“”【】")
                if buyer:
                    e["buyer"] = buyer
                    self.store.end(e["sid"], "acquired", buyer)
        if not line:
            tried = not e.get("shock") and self.config.get("event_with_llm", True) and ipo_ev is not None
            line = random.choice(T.T_BANKRUPT) if e["kind"] == "bankrupt" else random.choice(T.T_ACQUIRE).format(buyer=e["buyer"])
            if tried:
                line += T.no_fee("情况")
        self.store.set_end_line(e["sid"], line)
        if e["kind"] == "bankrupt":
            label = "破产退市"
            sys_line = f"【{e['code']} {e['name']} 破产退市，{e['holders']} 位股东的持股清零】"
        else:
            label = "公司被收购"
            paid = "，".join(f"{n} 到账 {g}" for n, g in e["payouts"][:12]) or "没有股东"
            sys_line = f"【{e['code']} {e['name']} 被{e['buyer']}收购，每份 {self._money(e['price'])}，{paid}】"
        text = f"{line}\n{sys_line}" if e.get("shock") else f"{sys_line}\n{line}"
        title = f"{label}-【{e['name']}】"
        if e.get("shock"):
            # 卡片标题一行放不下，公司名太长就只留开头几个字
            short = e["name"] if len(e["name"]) <= 6 else e["name"][:5] + "…"
            title = f"突发事件-{'破产' if e['kind'] == 'bankrupt' else '被收购'}【{short}】"
        if self.config.get("event_fold", False) and self._bot is not None:
            if await self._forward_raw(self._bot, e["gid"], title, [text], [sys_line, line]):
                return
        if e["umo"]:
            await self.context.send_message(e["umo"], MessageChain([Plain(text=tidy(text))]))

    async def _shock(self, gid: str) -> None:
        """突发事件：有人 look 时按概率触发，随机挑一家：破产、被收购、大涨、大跌。全用预设文案，不调模型"""
        if random.random() * 100 >= self._float("shock_pct", 10):
            return
        stocks = self.store.active(gid)
        if not stocks:
            return
        table = [("bankrupt", 20), ("acquired", 15), ("surge", 35), ("crash", 30),
                 ("angel", 15), ("family", 15), ("scandal", 15), ("gossip", 15), ("praise", 15),
                 ("policy_up", 15), ("policy_down", 15), ("dividend", 10), ("tax", 10)]
        names = {"acquired": "shock_w_acquire"}
        kinds = [k for k, _ in table]
        weights = [max(0.0, self._float(names.get(k, f"shock_w_{k}"), d)) for k, d in table]
        if len(stocks) < self._int("shock_min_active", 5):
            weights[0] = weights[1] = 0  # 公司太少时不让人出局，只涨跌
        if sum(weights) <= 0:
            return
        kind = random.choices(kinds, weights=weights)[0]
        s = random.choice(stocks)
        price, ipo = float(s["price"]), float(s["ipo_price"])
        buyer = random.choice(T.SHOCK_BUYERS)
        if kind in ("angel", "family", "dividend"):
            await self._shock_money(gid, kind, s, stocks)
            return
        extra = ""
        if kind == "tax":
            lo, hi = sorted((self._int("shock_tax_min", 300), self._int("shock_tax_max", 3000)))
            took = self.bank.take_up_to(s["founder_uid"], random.randint(lo, hi), s["founder_name"])
            extra = f"【创始人【{s['founder_name']}】补缴税款和罚款 {took} 金币】"
        moves = {  # 种类: (方向, 最低配置, 最低默认, 最高配置, 最高默认)
            "surge": (1, "shock_surge_min", 30, "shock_surge_max", 100),
            "crash": (-1, "shock_crash_min", 30, "shock_crash_max", 60),
            "scandal": (-1, "shock_scandal_min", 10, "shock_scandal_max", 40),
            "gossip": (random.choice((1, -1)), "shock_gossip_min", 10, "shock_gossip_max", 40),
            "praise": (1, "shock_praise_min", 10, "shock_praise_max", 40),
            "policy_up": (1, "shock_policy_min", 15, "shock_policy_max", 50),
            "policy_down": (-1, "shock_policy_min", 15, "shock_policy_max", 50),
            "tax": (-1, "shock_tax_drop_min", 5, "shock_tax_drop_max", 15),
        }
        if kind in moves:
            sign, k1, d1, k2, d2 = moves[kind]
            lo, hi = sorted((self._float(k1, d1), self._float(k2, d2)))
            ch = sign * random.uniform(lo, hi) / 100
            new = max(0.01, price * (1 + ch))
            hist = self.store.hist(s) + [round(ch, 4)]
            cap_mult = self._float("acquire_mult", 5)
            if new <= ipo * self._float("bankrupt_pct", 10) / 100:
                self.store.save_price(s["id"], new, hist, 0)
                kind = "bankrupt"
                price = new
            elif cap_mult > 1 and new >= ipo * cap_mult:
                self.store.save_price(s["id"], ipo * cap_mult, hist, 0)
                kind = "acquired"
                price = ipo * cap_mult
            else:
                self.store.save_price(s["id"], new, hist, 0)
                await self._broadcast_move(s, kind, ch, new, buyer, extra)
                return
        if kind == "acquired":
            if price == float(s["price"]):
                lo, hi = self._float("shock_premium_min", 1.2), self._float("shock_premium_max", 2.0)
                price = price * random.uniform(min(lo, hi), max(lo, hi))
            e = self._finish(s["id"], "acquired", price)
            e["buyer"] = buyer
            self.store.end(s["id"], "acquired", buyer)
        else:
            e = self._finish(s["id"], "bankrupt", price)
        e["shock"] = True
        await self._broadcast(e)

    SHOCK_TITLES = {"surge": "大涨", "crash": "大跌", "scandal": "丑闻", "gossip": "绯闻", "praise": "美谈",
                    "policy_up": "政策扶持", "policy_down": "政策收紧", "tax": "税务稽查",
                    "angel": "天使投资", "family": "家里有人炒股", "dividend": "分红"}

    def _shock_pool(self, kind: str, ch: float = 0.0) -> list[str]:
        if kind == "gossip":
            return T.T_SHOCK_GOSSIP_UP if ch >= 0 else T.T_SHOCK_GOSSIP_DOWN
        return {"surge": T.T_SHOCK_SURGE, "crash": T.T_SHOCK_CRASH, "scandal": T.T_SHOCK_SCANDAL,
                "praise": T.T_SHOCK_PRAISE, "policy_up": T.T_SHOCK_POLICY_UP, "policy_down": T.T_SHOCK_POLICY_DOWN,
                "tax": T.T_SHOCK_TAX, "angel": T.T_SHOCK_ANGEL, "family": T.T_SHOCK_FAMILY,
                "dividend": T.T_SHOCK_DIVIDEND}[kind]

    async def _shock_say(self, s, kind: str, line: str, sys_line: str) -> None:
        """突发事件播报：公司还在市，只发一条"""
        text = f"{line}\n{sys_line}"
        short = s["name"] if len(s["name"]) <= 6 else s["name"][:5] + "…"
        title = f"突发事件-{self.SHOCK_TITLES.get(kind, '突发')}【{short}】"
        if self.config.get("event_fold", False) and self._bot is not None:
            if await self._forward_raw(self._bot, s["group_id"], title, [text], [sys_line.split(chr(10))[0], line]):
                return
        if s["umo"]:
            await self.context.send_message(s["umo"], MessageChain([Plain(text=tidy(text))]))

    async def _broadcast_move(self, s, kind: str, ch: float, price: float, buyer: str, extra: str = "") -> None:
        """突发涨跌：公司还在市，只播报一下"""
        line = "【突发事件】" + random.choice(self._shock_pool(kind, ch)).format(
            name=s["name"], buyer=buyer, founder=s["founder_name"])
        word = "暴涨" if kind == "surge" else "暴跌" if kind == "crash" else ("上涨" if ch >= 0 else "下跌")
        sys_line = f"【{s['code']} {s['name']} {word} {abs(ch) * 100:.0f}%，现价 {self._money(price)}】"
        if extra:
            sys_line = f"{extra}\n{sys_line}"
        await self._shock_say(s, kind, line, sys_line)

    async def _shock_money(self, gid: str, kind: str, s, stocks) -> None:
        """动钱不动股价的突发事件：天使投资、家里有人炒股、分红"""
        if kind == "angel":
            lo, hi = sorted((self._int("shock_angel_min", 500), self._int("shock_angel_max", 6000)))
            amount = random.randint(lo, hi)
            self.bank.add(s["founder_uid"], amount, s["founder_name"])
            line = random.choice(T.T_SHOCK_ANGEL).format(name=s["name"], founder=s["founder_name"], amount=amount)
            await self._shock_say(s, kind, "【突发事件】" + line, f"【创始人【{s['founder_name']}】收到 {amount} 金币】")
            return
        if kind == "dividend":
            withh = [x for x in stocks if self.store.holders(x["id"])]
            if not withh:
                return
            s = random.choice(withh)
            holders = self.store.holders(s["id"])
            lo, hi = sorted((self._int("shock_dividend_min", 200), self._int("shock_dividend_max", 2000)))
            pot = random.randint(lo, hi)
            total = sum(int(h["shares"]) for h in holders) or 1
            parts = []
            for h in holders:
                got = max(1, int(pot * int(h["shares"]) / total))
                self.bank.add(h["uid"], got, h["name"])
                parts.append(f"【{h['name']}】{got}")
            line = random.choice(T.T_SHOCK_DIVIDEND).format(name=s["name"], founder=s["founder_name"])
            await self._shock_say(s, kind, "【突发事件】" + line,
                                  f"【{s['code']} {s['name']} 分红，{len(holders)} 位股东按持股分得】\n" + "，".join(parts))
            return
        # 家里有人偷偷炒股：从玩过的人里挑，金币刚好是初始金额的当成没玩过，跳过
        start = self._int("start_coins", 5000)
        bots = set(self._list("bot_uids"))
        cap = self._int("hold_cap", 20000)
        lo, hi = sorted((self._int("shock_family_min", 1), self._int("shock_family_max", 3)))
        people = [(u, n) for u, n in self.store.players(gid).items() if u not in bots]
        random.shuffle(people)
        for uid, name in people:
            coins = self.bank.coins(uid, name)
            if coins == start:
                continue
            for x in random.sample(list(stocks), len(stocks)):
                price = float(x["price"])
                held = self.store.holding(x["id"], uid)
                held_n = int(held["shares"]) if held else 0
                room = int(cap // price) - held_n if cap > 0 else hi
                n = min(random.randint(max(1, lo), max(1, hi)), int(coins // max(price, 0.01)), room)
                if n < 1:
                    continue
                cost = int(math.ceil(price * n))
                if not self.bank.try_spend(uid, cost, name):
                    continue
                self.store.add_shares(x["id"], uid, name, n, cost)
                line = random.choice(T.T_SHOCK_FAMILY).format(name=x["name"], who=name, n=n)
                await self._shock_say(x, kind, "【突发事件】" + line,
                                      f"【【{name}】被买入 {x['code']} {x['name']} {n} 份，每份 {self._money(price)}，扣了 {cost} 金币】")
                return

    # ========= 上市 =========

    @filter.command("ipo")
    async def cmd_ipo(self, event: AstrMessageEvent):
        """上市：*ipo 公司名 主营业务"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)

        parts = self._args(event, "ipo").split(maxsplit=1)
        if len(parts) < 2:
            yield await self._f(event, f"上市要写公司名和主营业务，中间空一格：{self._p()}ipo 庚记剃须刀 专为铁面将军打造")
            return
        cname, biz = parts[0].strip("“”【】"), parts[1].strip()
        if len(cname) > self._int("name_max_len", 12):
            yield await self._f(event, f"公司名太长了，{self._int('name_max_len', 12)} 个字以内。")
            return
        if len(biz) > self._int("biz_max_len", 30):
            yield await self._f(event, f"主营业务太长了，{self._int('biz_max_len', 30)} 个字以内。")
            return
        full = cname + biz
        if self._hit(full, T.DANGER_KEYWORDS):
            yield await self._f(event, T.T_REJECT_DANGER)
            return
        if self._hit(full, T.INTIMATE_KEYWORDS):
            yield await self._f(event, T.T_REJECT_INTIMATE)
            return
        if self._hit(full, self._list("banned_keywords")):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return

        mine = self.store.founder_active(gid, uid)
        cap_found = self._int("founder_max_active", 1)
        if cap_found > 0 and len(mine) >= cap_found:
            names = "、".join(f"{s['code']} {s['name']}" for s in mine)
            yield await self._f(event, f"你已经是 {names} 的创始人了，每人同时最多创办 {cap_found} 家在市公司，等有一家退市再来。")
            return
        until = float(self.store.kv_get(f"qcd:{gid}:{uid}", "0") or 0)
        if until > time.time():
            yield await self._f(event, f"上一家公司刚卖掉，{self._mins(until - time.time())}后才能再申请上市。")
            return
        until = float(self.store.kv_get(f"bkcd:{gid}:{uid}", "0") or 0)
        if until > time.time():
            left = int(until - time.time())
            yield await self._f(event, f"上一家公司刚倒闭，还得缓 {left // 3600} 小时 {left % 3600 // 60} 分钟才能再申请。")
            return
        if len(self.store.active(gid)) >= self._int("max_active", 20):
            yield await self._f(event, f"交易所的 {self._int('max_active', 20)} 个席位都满了，等有公司退市再来。")
            return
        day_key = f"ipo:{gid}:{today()}"
        if int(self.store.kv_get(day_key, "0") or 0) >= self._int("daily_ipo_limit", 40):
            yield await self._f(event, "今天上市的名额用完了，明天再来。")
            return

        fee = int(round(self._rand("ipo_fee_min", 800, "ipo_fee_max", 2000) / 10)) * 10
        have = self.bank.coins(uid, name)
        if have < fee:
            yield await self._f(event, f"这次上市费要 {fee} 金币，你只有 {have}。")
            return
        lo, hi = self._float("ipo_price_min", 10), self._float("ipo_price_max", 100)
        price = round(random.uniform(min(lo, hi), max(lo, hi)), 1)
        reject = random.randint(1, 100) <= self._int("ipo_reject_pct", 30)

        accept, comment = (not reject), None
        data = await self.llm.json(event, "stock_ipo", T.ipo_prompt(name, cname, biz, fee, price, reject))
        if data is not None:
            if data.get("accept") is False:
                accept = False
            comment = clip(data.get("comment"), 90) or None

        if not accept:
            took = self.bank.take_up_to(uid, self._rand("reject_fee_min", 100, "reject_fee_max", 300), name)
            text = (comment or random.choice(T.T_REJECT_FALLBACK) + T.no_fee("业务")) + f"\n【驳回，扣审核费 {took} 金币】"
            yield await self._s(event, text, "上市驳回")
            return

        if not self.bank.try_spend(uid, fee, name):
            yield await self._f(event, f"这次上市费要 {fee} 金币，你的钱不够了。")
            return
        used = self.store.used_codes(gid)
        free = [c for c in range(1000, 10000) if str(c) not in used] or list(range(1000, 10000))
        code = str(random.choice(free))
        sid = self.store.create(group_id=gid, code=code, name=cname, biz=biz,
                                founder_uid=uid, founder_name=name, price=price, umo=event.unified_msg_origin)
        self._ipo_events[sid] = event
        gift = max(1, int(round(fee * self._int("founder_share_pct", 50) / 100 / price)))
        self.store.add_shares(sid, uid, name, gift, 0)
        self.store.kv_incr(day_key)
        comment = comment or random.choice(T.T_IPO_FALLBACK) + T.no_fee("业务")
        text = (f"{code} {cname} 上市\n主营：{biz}\n{comment}\n"
                f"【发行价 {self._money(price)}，上市费 {fee}，创始人【{name}】获赠 {gift} 份】\n"
                f"买入发 {self._p()}buy {code} 份数")
        res = await self._fold(event, [text], "上市结果", self._card(event),
                               preview=[f"{code} {cname} 上市，发行价 {self._money(price)}", clip(comment, 40)])
        if res is not None:
            yield res

    # ========= 买卖 =========

    def _trade_args(self, event, cmd: str):
        m = re.fullmatch(r"(\d{4})\s+(\d+|全部|all)", self._args(event, cmd), flags=re.I)
        if not m:
            return None, None
        n = m.group(2)
        return m.group(1), (-1 if n in ("全部", "all", "ALL", "All") else int(n))

    @filter.command("buy")
    async def cmd_buy(self, event: AstrMessageEvent):
        """买入：*buy 代码 份数"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        code, n = self._trade_args(event, "buy")
        if code is None or n == -1 or n <= 0:
            yield await self._f(event, f"买入写成 {self._p()}buy 四位代码 份数，比如 {self._p()}buy 1234 10，份数只写整数。")
            return
        s = self.store.by_code(gid, code)
        if s is None:
            yield await self._f(event, f"没有 {code} 这支股票，发 {self._p()}look 看看在市的。")
            return
        if s["status"] != "active":
            yield await self._f(event, f"{code} {s['name']} 已经退市了。")
            return
        price = float(s["price"])
        cost = int(math.ceil(price * n))
        fee = max(1, int(math.ceil(cost * self._float("trade_fee_pct", 1) / 100)))
        held = self.store.holding(s["id"], uid)
        held_n = int(held["shares"]) if held else 0
        left = self._za_locked(s["id"], uid)
        if left > 0:
            yield await self._f(event, f"你在 {code} {s['name']} 上的锁仓还没解除（砸钱、发财报、开股东大会都会锁），{self._mins(left)}后才能交易。")
            return
        cap = self._int("hold_cap", 20000)
        if cap > 0 and (held_n + n) * price > cap:
            room = max(0, int(cap // price) - held_n)
            yield await self._f(event, f"每支股票最多持有价值 {cap} 金币，按现价 {self._money(price)}，你最多还能买 {room} 份。")
            return
        if not self.bank.try_spend(uid, cost + fee, name):
            yield await self._f(event, f"买 {n} 份要 {cost + fee} 金币（含手续费 {fee}），你只有 {self.bank.coins(uid)}。")
            return
        self.store.add_shares(s["id"], uid, name, n, cost + fee)
        self.store.remember_player(gid, uid, name)
        div = 0
        if uid != s["founder_uid"]:
            div = int(math.floor(cost * self._float("dividend_pct", 2) / 100))
            if div > 0:
                self.bank.add(s["founder_uid"], div, s["founder_name"])
        text = f"买入 {code} {s['name']} {n} 份，每份 {self._money(price)}，花 {cost + fee}（手续费 {fee}）"
        yield await self._private(event, [text], "买入结果")

    @filter.command("sell")
    async def cmd_sell(self, event: AstrMessageEvent):
        """卖出：*sell 代码 份数（份数可以写“全部”）"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        code, n = self._trade_args(event, "sell")
        if code is None or n == 0:
            yield await self._f(event, f"卖出写成 {self._p()}sell 四位代码 份数，比如 {self._p()}sell 1234 10，全卖写 {self._p()}sell 1234 全部。")
            return
        s = self.store.by_code(gid, code)
        if s is None or s["status"] != "active":
            yield await self._f(event, f"{code} 不在市了，手上的持股已经跟着结算掉了。")
            return
        held = self.store.holding(s["id"], uid)
        held_n = int(held["shares"]) if held else 0
        if held_n <= 0:
            yield await self._f(event, f"你没有 {code} {s['name']} 的股份。")
            return
        if n == -1:
            n = held_n
        if n > held_n:
            yield await self._f(event, f"你只有 {held_n} 份 {code} {s['name']}。")
            return
        left = self._za_locked(s["id"], uid)
        if left > 0:
            yield await self._f(event, f"你在 {code} {s['name']} 上的锁仓还没解除（砸钱、发财报、开股东大会都会锁），{self._mins(left)}后才能交易。")
            return
        price = float(s["price"])
        gross = int(math.floor(price * n))
        fee = min(gross, max(1, int(math.ceil(gross * self._float("trade_fee_pct", 1) / 100)))) if gross else 0
        part_cost = int(round(int(held["cost"]) * n / held_n))
        self.store.set_holding(s["id"], uid, held_n - n, int(held["cost"]) - part_cost)
        got = gross - fee
        if got > 0:
            self.bank.add(uid, got, name)
        pnl = got - part_cost
        tag = f"赚 {pnl}" if pnl >= 0 else f"亏 {-pnl}"
        text = f"卖出 {code} {s['name']} {n} 份，每份 {self._money(price)}，到手 {got}，这笔{tag}"
        yield await self._private(event, [text], "卖出结果")

    # ========= 看行情 =========

    @filter.command("look")
    async def cmd_look(self, event: AstrMessageEvent):
        """看全群股票的行情和自己的持仓"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid = str(event.get_group_id()), str(event.get_sender_id())
        cd = self._int("look_cooldown_seconds", 30)
        key = f"{gid}:{uid}"
        if cd > 0 and time.time() - self._look_cd.get(key, 0) < cd:
            return  # 冷却中，不理
        self._look_cd[key] = time.time()
        closed = self._paused()
        if not closed:  # 闭市只给看，行情和突发事件都不动
            await self._step(gid)
            await self._shock(gid)

        stocks = self.store.active(gid)
        if not stocks:
            yield self._r(event, f"交易所里一支股票都没有，发 {self._p()}ipo 公司名 主营业务 来当第一家吧。")
            return
        n_trend = self._int("trend_hours", 6)
        left = max(0, int(self._next_tick(gid) - time.time()))
        sep = "——————"
        rows, blocks = [], []
        for s in stocks:
            price = float(s["price"])
            vs = price / float(s["ipo_price"]) - 1
            rows.append((vs, s))
            trend = arrows(self.store.hist(s), n_trend) or "刚上市"
            blocks.append("\n".join([
                f"【代码】{s['code']}",
                f"【公司名】{s['name']}",
                f"【主营】{s['biz']}",
                f"【创始人】{s['founder_name']}",
                f"【现价】{self._money(price)}",
                f"【较发行】{self._pct(vs)}",
                f"【走势】{trend}",
            ]))
        # 每几支股票一个节点，第一个节点开头写离下次刷新还有多久
        per = max(1, self._int("look_per_node", 5))
        texts = [f"\n{sep}\n".join(blocks[i:i + per]) for i in range(0, len(blocks), per)]
        cap_n = self._int("max_active", 20)
        day_left = self._int("daily_ipo_limit", 40) - int(self.store.kv_get(f"ipo:{gid}:{today()}", "0") or 0)
        can = max(0, min(cap_n - len(stocks), day_left))
        if closed:
            nxt = S.fmt(S.next_open(self._rules()))
            texts[0] = (f"【已经闭市，仅供查阅】\n【下次开市】{nxt}\n"
                        f"【在市公司】{len(stocks)} 家\n{sep}\n") + texts[0]
        else:
            texts[0] = (f"【在市公司】{len(stocks)} 家\n【本群还能上市】{can} 家\n"
                        f"【下次刷新】还有 {left // 60} 分 {left % 60} 秒\n{sep}\n") + texts[0]

        mine = self.store.my_holdings(gid, uid)
        who = self._name(event)
        if mine:
            total_v = total_c = 0
            hb = []
            for h in mine:
                v = int(math.floor(int(h["shares"]) * float(h["price"])))
                d = v - int(h["cost"])
                total_v += v
                total_c += int(h["cost"])
                hb.append("\n".join([
                    f"【代码】{h['code']}",
                    f"【公司名】{h['sname']}",
                    f"【持有】{h['shares']} 份",
                    f"【成本】{h['cost']}",
                    f"【市值】{v}",
                    f"【{'浮盈' if d >= 0 else '浮亏'}】{abs(d)}",
                ]))
            d = total_v - total_c
            texts.append(f"【{who}的持仓】\n{sep}\n" + f"\n{sep}\n".join(hb)
                         + f"\n{sep}\n【合计市值】{total_v}\n【合计{'浮盈' if d >= 0 else '浮亏'}】{abs(d)}")
        else:
            texts.append(f"【{who}的持仓】\n还没有入股任何公司。")
        best = max(rows, key=lambda r: r[0])
        worst = min(rows, key=lambda r: r[0])
        preview = [f"领涨 {best[1]['code']} {best[1]['name']} 较发行{self._pct(best[0])}"]
        if len(rows) > 1:
            preview.append(f"垫底 {worst[1]['code']} {worst[1]['name']} 较发行{self._pct(worst[0])}")
        if closed:
            preview = ["已经闭市，仅供查阅"] + preview[:1]
        res = await self._private(event, texts, "天象行情", preview, fold=True)
        if res is not None:
            yield res

    @filter.command("pred")
    async def cmd_pred(self, event: AstrMessageEvent):
        """预测：*pred 代码。小丁装模作样地点评，和真实走势毫无关系"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid = str(event.get_group_id()), str(event.get_sender_id())
        await self._step(gid)
        m = re.fullmatch(r"(\d{4})", self._args(event, "pred"))
        if not m:
            yield await self._f(event, f"预测写成 {self._p()}pred 四位代码，比如 {self._p()}pred 1234。")
            return
        code = m.group(1)
        s = self.store.by_code(gid, code)
        if s is None or s["status"] != "active":
            yield await self._f(event, f"{code} 不在市，没有这家公司了。")
            return
        win = self._float("pred_window_minutes", 5) * 60
        limit = self._int("pred_limit", 3)
        key = f"{gid}:{uid}:{code}"
        now = time.time()
        log = [t for t in self._pred_log.get(key, []) if now - t < win]
        if limit > 0 and len(log) >= limit:
            wait = int(win - (now - log[0])) + 1
            yield await self._f(event, f"{code} {s['name']} 你刚问过 {limit} 次了，行情没那么快变，{wait // 60} 分 {wait % 60} 秒后再来。")
            self._pred_log[key] = log
            return
        log.append(now)
        self._pred_log[key] = log

        price = float(s["price"])
        vs = self._pct(price / float(s["ipo_price"]) - 1)
        trend = arrows(self.store.hist(s), self._int("trend_hours", 6)) or "刚上市"
        mood = random.choice(T.PRED_MOODS)
        data = await self.llm.json(event, "stock_pred",
                                   T.pred_prompt(code, s["name"], s["biz"], s["founder_name"],
                                                 self._money(price), vs, trend, mood)) or {}
        comment = clip(data.get("comment"), 240) or random.choice(T.T_PRED_FALLBACK) + T.no_fee("公司")

        def num(k, d):
            try:
                return max(0, int(float(data.get(k, d))))
            except (TypeError, ValueError):
                return d
        up, down, flat = num("up", random.randint(20, 70)), num("down", random.randint(20, 60)), num("flat", random.randint(0, 20))
        tot = up + down + flat or 1
        up, down = round(up * 100 / tot), round(down * 100 / tot)
        flat = max(0, 100 - up - down)
        conf = min(5, max(1, num("confidence", random.randint(1, 5))))
        detail = "\n".join([
            "【小丁对下次刷新的预测结果】",
            f"【代码】{code}",
            f"【公司名】{s['name']}",
            f"【上涨】{up}%",
            f"【下跌】{down}%",
            f"【横盘】{flat}%",
            f"【小丁的信心】{'★' * conf}{'☆' * (5 - conf)}",
            "（小丁个人观点，仅供参考）",
        ])
        res = await self._fold(event, [comment, detail], "天象预测", s["name"],
                               preview=[clip(comment, 40), f"预测 上涨 {up}%  下跌 {down}%  横盘 {flat}%"])
        if res is not None:
            yield res

    def _cmt_hit(self, s, ch: float):
        """发言当场改一支股票的价格，返回 (新价, 结局, 结果四行)"""
        price, ipo = float(s["price"]), float(s["ipo_price"])
        new = max(0.01, price * (1 + ch))
        hist = self.store.hist(s) + [round(ch, 4)]
        end = None
        cap_mult = self._float("acquire_mult", 5)
        if new <= ipo * self._float("bankrupt_pct", 10) / 100:
            end = "bankrupt"
        elif cap_mult > 1 and new >= ipo * cap_mult:
            new, end = ipo * cap_mult, "acquired"
        self.store.save_price(s["id"], new, hist, 0)
        word = "上涨" if ch >= 0 else "下跌"
        result = "\n".join([
            f"【代码】{s['code']}",
            f"【公司名】{s['name']}",
            f"【受此影响】{word} {abs(ch) * 100:.0f}%",
            f"【现价】{self._money(new)}",
        ])
        return new, end, result

    def _cmt_roll(self) -> float:
        lo, hi = self._float("cmt_min_pct", -20), self._float("cmt_max_pct", 20)
        return random.uniform(min(lo, hi), max(lo, hi)) / 100

    def _stock_line(self, s) -> str:
        price = float(s["price"])
        vs = self._pct(price / float(s["ipo_price"]) - 1)
        trend = arrows(self.store.hist(s), self._int("trend_hours", 6)) or "刚上市"
        return T._stock_line(str(s["code"]), s["name"], s["biz"], s["founder_name"], self._money(price), vs, trend)

    @staticmethod
    def _judge_pct(v, lo: float, hi: float) -> float | None:
        """模型给的涨跌百分比：读不出数就返回 None，读出来了就卡进范围，0 改成 1"""
        try:
            x = float(v)
        except (TypeError, ValueError):
            return None
        if math.isnan(x):
            return None
        x = max(min(lo, hi), min(max(lo, hi), x))
        if abs(x) < 1:
            x = 1.0 if x >= 0 else -1.0
        return round(x) / 100

    def _cmt_gate_log(self, key: str, kind: str = "cmt"):
        """发言、砸钱的次数限制：超了返回 (日志, 还要等几秒)，没超返回 (日志, 0)"""
        win = self._float(f"{kind}_window_minutes", 10) * 60
        limit = self._int(f"{kind}_limit", 2)
        now = time.time()
        log = [t for t in self._pred_log.get(key, []) if now - t < win]
        if limit > 0 and len(log) >= limit:
            self._pred_log[key] = log
            return log, int(win - (now - log[0])) + 1
        return log, 0

    def _cmt_global(self, gid: str):
        """全群 cmt、cmt 代码、cmtza 合起来的次数限制：超了返回还要等几秒，没超返回 0"""
        win = self._float("cmt_global_window_minutes", 10) * 60
        limit = self._int("cmt_global_limit", 5)
        if limit <= 0 or win <= 0:
            return 0
        now = time.time()
        log = [t for t in self._pred_log.get(f"cmtall:{gid}", []) if now - t < win]
        self._pred_log[f"cmtall:{gid}"] = log
        return int(win - (now - log[0])) + 1 if len(log) >= limit else 0

    def _cmt_global_hit(self, gid: str, stamp: float | None = None) -> None:
        self._pred_log.setdefault(f"cmtall:{gid}", []).append(stamp or time.time())

    def _unstamp(self, key: str, stamp: float) -> None:
        """占好的名额退回去：被小丁打回、钱不够这类没发成的"""
        log = self._pred_log.get(key) or []
        if stamp in log:
            log.remove(stamp)

    def _cmt_global_tip(self, wait: int) -> str:
        mins = self._float("cmt_global_window_minutes", 10)
        mins = int(mins) if mins == int(mins) else mins
        return (f"全群 {mins} 分钟内已经发过 {self._int('cmt_global_limit', 5)} 次见解和砸钱了，"
                f"市场消化不过来，{wait // 60} 分 {wait % 60} 秒后再来。")

    def _cmt_dup(self, gid: str, words: str):
        """复读检查：同一句话（带不带代码都算，不分是谁发的）在时间窗里已经说过够多次，就返回 (键, None) 打回；
        没到上限返回 (键, 时间列表)，发成功以后把这次记进去"""
        limit = self._int("cmt_dup_limit", 2)
        norm = re.sub(r"[\s\W_]+", "", words).lower()  # 空格标点大小写不同也算同一句
        key = f"cmtdup:{gid}:{hashlib.md5(norm.encode('utf-8')).hexdigest()}"
        mins = self._float("cmt_dup_minutes", 1440)
        now = time.time()
        try:
            log = [float(t) for t in json.loads(self.store.kv_get(key, "[]") or "[]")
                   if mins <= 0 or now - float(t) < mins * 60]
        except (ValueError, TypeError):
            log = []
        if limit > 0 and len(log) >= limit:
            return key, None
        return key, log

    @filter.command("cmt")
    async def cmd_cmt(self, event: AstrMessageEvent):
        """发言：*cmt 代码 理由 给一支股票吹风；*cmt 理由 对整个市场发表见解，波及几支股票。
        一部分发言由小丁真的读懂了决定涨跌（真判断），其余的代码先定涨跌、小丁负责圆。
        真判断要模型调成功才算，哪一步不成就退回代码随机加预设台词"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        args = self._args(event, "cmt").strip()
        mm = re.fullmatch(r"(\d{4})\s+(.+)", args, flags=re.S)
        if not args or re.fullmatch(r"\d{4}", args):
            yield await self._f(event, f"发言写成 {self._p()}cmt 四位代码 你想说的话，比如 {self._p()}cmt 1234 这家公司明天就要上天；"
                                       f"想对整个市场发表见解就直接 {self._p()}cmt 你想说的话，会影响几支股票。")
            return
        market = mm is None
        code, words = (None, args) if market else (mm.group(1), mm.group(2).strip())
        if len(words) > self._int("cmt_max_len", 100):
            yield await self._f(event, f"发言太长了，{self._int('cmt_max_len', 100)} 个字以内。")
            return
        if self._hit(words, T.DANGER_KEYWORDS + T.INTIMATE_KEYWORDS + self._list("banned_keywords")):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return
        if market:
            stocks = list(self.store.active(gid))
            if not stocks:
                yield await self._f(event, "市场上一家在市公司都没有，你的高见暂时无处落地。")
                return
        else:
            s = self.store.by_code(gid, code)
            if s is None or s["status"] != "active":
                yield await self._f(event, f"{code} 不在市，没有这家公司了。")
                return
            stocks = [s]
        key = f"cmt:{gid}:{uid}:{'market' if market else code}"
        log, wait = self._cmt_gate_log(key)
        if wait:
            target = "整个市场" if market else f"{code} {stocks[0]['name']}"
            yield await self._f(event, f"你刚对{target}说过 {self._int('cmt_limit', 2)} 次话了，{wait // 60} 分 {wait % 60} 秒后再来。")
            return
        gwait = self._cmt_global(gid)
        if gwait:
            yield await self._f(event, self._cmt_global_tip(gwait))
            return
        dup_key, dup = self._cmt_dup(gid, words)
        if dup is None:
            yield await self._f(event, random.choice(T.T_CMT_DUP))
            return
        # 检查一过就先把名额占上：小丁写回复要好几秒，不先占的话几个人同时复读会一起漏过去
        stamp = time.time()
        log.append(stamp)
        self._pred_log[key] = log
        self._cmt_global_hit(gid, stamp)
        dup.append(stamp)
        self.store.kv_set(dup_key, json.dumps(dup))

        def release():
            self._unstamp(key, stamp)
            self._unstamp(f"cmtall:{gid}", stamp)
            try:
                left = [t for t in json.loads(self.store.kv_get(dup_key, "[]") or "[]") if float(t) != stamp]
                self.store.kv_set(dup_key, json.dumps(left))
            except (ValueError, TypeError):
                pass

        lo, hi = self._float("cmt_min_pct", -20), self._float("cmt_max_pct", 20)
        a, b = self._int("cmt_market_min", 1), self._int("cmt_market_max", 3)
        a, b = max(1, min(a, b)), max(1, max(a, b))
        judge = random.random() * 100 < self._float("cmt_judge_pct", 50)
        picks = chs = replies = None  # 三样都定下来才算成了
        if judge:
            if market:
                pool = random.sample(stocks, min(10, len(stocks)))
                data = await self.llm.json(event, "stock_cmt", T.market_judge_prompt(
                    name, words, [self._stock_line(x) for x in pool], lo, hi, a, b))
            else:
                data = await self.llm.json(event, "stock_cmt", T.cmt_judge_prompt(
                    name, self._stock_line(stocks[0]), words, lo, hi))
            if data and data.get("ok") is False:
                release()
                yield await self._f(event, clip(data.get("reply"), 80) or T.T_REJECT_DIRTY)
                return
            if data and market:
                by_code = {str(x["code"]): x for x in pool}
                got, seen = [], set()
                for it in data.get("picks") if isinstance(data.get("picks"), list) else []:
                    if not isinstance(it, dict):
                        continue
                    c = str(it.get("code", "")).strip()
                    ch = self._judge_pct(it.get("pct"), lo, hi)
                    rp = clip(it.get("reply"), 120)
                    if c in by_code and c not in seen and ch is not None and rp:
                        seen.add(c)
                        got.append((by_code[c], ch, rp))
                if got:
                    got = got[:b]
                    picks, chs, replies = [x[0] for x in got], [x[1] for x in got], [x[2] for x in got]
            elif data:
                ch = self._judge_pct(data.get("pct"), lo, hi)
                rp = clip(data.get("reply"), 120)
                if ch is not None and rp:
                    picks, chs, replies = stocks, [ch], [rp]
            if picks is None:  # 真判断没成：代码随机定涨跌，配预设台词，不再调模型
                picks = random.sample(stocks, min(len(stocks), random.randint(a, b))) if market else stocks
                chs = [self._cmt_roll() for _ in picks]
                replies = [random.choice(T.T_CMT_UP if c >= 0 else T.T_CMT_DOWN) + T.no_fee() for c in chs]
        else:
            picks = random.sample(stocks, min(len(stocks), random.randint(a, b))) if market else stocks
            chs = [self._cmt_roll() for _ in picks]
            if market:
                items = [(str(x["code"]), x["name"], x["biz"], x["founder_name"], c) for x, c in zip(picks, chs)]
                data = await self.llm.json(event, "stock_cmt", T.market_cmt_prompt(name, words, items)) or {}
            else:
                x = picks[0]
                data = await self.llm.json(event, "stock_cmt", T.cmt_prompt(name, code, x["name"], x["biz"],
                                                                            x["founder_name"], words, chs[0])) or {}
            if data.get("ok") is False:
                release()
                yield await self._f(event, clip(data.get("reply"), 80) or T.T_REJECT_DIRTY)
                return
            raw = data.get("replies") if market else [data.get("reply")]
            raw = raw if isinstance(raw, list) else []
            replies = [clip(raw[i] if i < len(raw) else "", 120)
                       or random.choice(T.T_CMT_UP if c >= 0 else T.T_CMT_DOWN) + T.no_fee()
                       for i, c in enumerate(chs)]

        said = f"【{name}】{'对整个市场发表见解' if market else '说'}：“{clip(words, 100)}”"
        nodes, ends, brief = [said], [], []
        for x, c, reply in zip(picks, chs, replies):
            new, end, result = self._cmt_hit(x, c)
            if market:
                nodes.append(f"{reply}\n——————\n{result}")
            else:
                nodes += [reply, result]
            if end:
                ends.append((x["id"], end, new))
            brief.append(f"{x['name']}{'涨' if c >= 0 else '跌'}{abs(c) * 100:.0f}%")
        if market:
            res = await self._fold(event, nodes, "股民见解", name,
                                   preview=[clip(said, 40), clip("受此影响 " + "，".join(brief), 40)])
        else:
            word = "上涨" if chs[0] >= 0 else "下跌"
            res = await self._fold(event, nodes, "股民发言", picks[0]["name"],
                                   preview=[clip(said, 40), f"{code} {picks[0]['name']} 受此影响{word} {abs(chs[0]) * 100:.0f}%"])
        if res is not None:
            yield res
        for sid, end, new in ends:
            await self._broadcast(self._finish(sid, end, new))

    @staticmethod
    def _pair(text, default: tuple[float, float]) -> tuple[float, float]:
        try:
            lo, hi = [float(x) for x in str(text).replace("，", ",").split(",")[:2]]
            return (min(lo, hi), max(lo, hi)) if lo >= 0 else default
        except ValueError:
            return default

    def _za_roll(self, amount: int) -> float:
        """砸钱的涨跌（彩票制）：金额决定抽中大档的概率，不决定能不能抽中。
        先掷翻车；没翻车就按档位表抽：每档在砸满参考金额时的概率写在表里，砸得少按比例缩小，剩下的落进保底档。
        档位的涨幅都按“砸钱最高涨幅”的百分比写，最高涨幅从配置读"""
        if random.random() * 100 < self._float("za_backfire_pct", 10):
            lo, hi = sorted((abs(self._float("za_min_down_pct", 10)), abs(self._float("za_max_down_pct", 30))))
            return -max(1.0, random.uniform(lo, hi)) / 100
        top = max(1.0, self._float("za_max_up_pct", 500))
        r = min(1.0, amount / max(1.0, self._float("za_ref_amount", 20000)))
        roll = random.random() * 100
        for line in self._list("za_tiers") or ["30,10,30", "25,30,60", "15,60,100"]:
            try:
                w, lo, hi = [float(x) for x in str(line).replace("，", ",").split(",")[:3]]
            except ValueError:
                continue
            if w <= 0 or not 0 <= lo <= hi:
                continue
            roll -= w * r
            if roll < 0:
                return max(1.0, top * random.uniform(lo, hi) / 100) / 100
        lo, hi = self._pair(self.config.get("za_floor_tier", "4,10"), (4.0, 10.0))
        return max(1.0, top * random.uniform(lo, hi) / 100) / 100

    def _za_fatigue(self, sid) -> tuple[float, str]:
        """市场疲劳：同一支股票一段时间内被砸的次数越多（不管谁砸），效果越弱，第 n 次只剩 1/n。返回 (倍数, 键)"""
        mins = self._float("za_fatigue_minutes", 30)
        key = f"zalog:{sid}"
        now = time.time()
        try:
            log = [float(t) for t in json.loads(self.store.kv_get(key, "[]") or "[]") if now - float(t) < mins * 60]
        except (ValueError, TypeError):
            log = []
        log.append(now)
        self.store.kv_set(key, json.dumps(log))
        return (1 / len(log) if mins > 0 else 1.0), key

    def _za_locked(self, sid, uid: str) -> float:
        """砸钱以后这支股票还要锁多少秒（不能买也不能卖）"""
        return float(self.store.kv_get(f"zalock:{sid}:{uid}", "0") or 0) - time.time()

    @staticmethod
    def _mins(sec: float) -> str:
        sec = max(1, int(sec))
        h, m, s = sec // 3600, sec % 3600 // 60, sec % 60
        if h:
            return f"{h} 小时 {m} 分"
        return f"{m} 分 {s} 秒" if m else f"{s} 秒"

    @filter.command("cmtza")
    async def cmd_cmtza(self, event: AstrMessageEvent):
        """砸钱造势：*cmtza 代码 金额 想说的话。钱花在舆论投流上，涨跌全由代码按彩票制随机（以涨为主，
        砸得越多越容易中大档），小丁只负责审核和圆。砸完这支股票锁仓一段时间，不能买也不能卖"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        p = self._p()
        mm = re.fullmatch(r"(\d{4})\s+(\d+)(?:\s+(.+))?", self._args(event, "cmtza").strip(), flags=re.S)
        if not mm:
            yield await self._f(event, f"砸钱写成 {p}cmtza 四位代码 金额 想说的话，比如 {p}cmtza 1234 500 这家公司我包了。话可以不写，金额只写整数。")
            return
        code, amount, words = mm.group(1), int(mm.group(2)), (mm.group(3) or "").strip()
        lo_amt, hi_amt = self._int("za_min_amount", 100), self._int("za_max_amount", 0)
        if amount < lo_amt:
            yield await self._f(event, f"这点钱连一条通稿都买不起，最少砸 {lo_amt} 金币。")
            return
        if hi_amt > 0 and amount > hi_amt:
            yield await self._f(event, f"一次最多砸 {hi_amt} 金币，钱再多也得分几次花。")
            return
        if len(words) > self._int("cmt_max_len", 100):
            yield await self._f(event, f"喊的话太长了，{self._int('cmt_max_len', 100)} 个字以内。")
            return
        if words and self._hit(words, T.DANGER_KEYWORDS + T.INTIMATE_KEYWORDS + self._list("banned_keywords")):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return
        s = self.store.by_code(gid, code)
        if s is None or s["status"] != "active":
            yield await self._f(event, f"{code} 不在市，没有这家公司了。")
            return
        key = f"za:{gid}:{uid}:{code}"
        log, wait = self._cmt_gate_log(key, "za")
        if wait:
            yield await self._f(event, f"你刚给 {code} {s['name']} 砸过 {self._int('za_limit', 2)} 次钱了，{wait // 60} 分 {wait % 60} 秒后再来。")
            return
        gwait = self._cmt_global(gid)
        if gwait:
            yield await self._f(event, self._cmt_global_tip(gwait))
            return
        if self.bank.coins(uid, name) < amount:
            yield await self._f(event, f"你只有 {self.bank.coins(uid, name)} 金币，砸不出 {amount}。")
            return
        stamp = time.time()  # 先占名额，免得几个人同时砸一起漏过去
        log.append(stamp)
        self._pred_log[key] = log
        self._cmt_global_hit(gid, stamp)

        # 混乱邪恶：砸多少钱跟涨多少没关系，涨跌全由代码随机，小丁只负责圆
        ch = self._za_roll(amount)
        data = await self.llm.json(event, "stock_za", T.za_prompt(name, self._stock_line(s), amount, words, ch))
        if data and data.get("ok") is False:
            self._unstamp(key, stamp)
            self._unstamp(f"cmtall:{gid}", stamp)
            yield await self._f(event, (clip(data.get("reply"), 80) or T.T_REJECT_DIRTY) + "\n【没砸出去，不扣钱】")
            return
        reply = (clip(data.get("reply"), 120) if data else "") or \
            random.choice(T.T_ZA_UP if ch >= 0 else T.T_ZA_DOWN) + T.no_fee("砸钱")
        if not self.bank.try_spend(uid, amount, name):
            self._unstamp(key, stamp)
            self._unstamp(f"cmtall:{gid}", stamp)
            yield await self._f(event, "就差一点，你的钱不够砸了。")
            return

        to_founder = 0
        founder_uid = str(s["founder_uid"] or "")
        if founder_uid and founder_uid != uid and random.random() * 100 < self._float("za_founder_pct", 30):
            to_founder = int(amount * self._float("za_founder_share", 50) / 100)
            if to_founder > 0:
                self.bank.add(founder_uid, to_founder, s["founder_name"])
        if to_founder:
            where = f"【去向】{amount - to_founder} 金币砸进了舆论投流和媒体通稿，{to_founder} 金币进了创始人【{s['founder_name']}】的腰包"
        else:
            where = "【去向】全部砸进了舆论投流和媒体通稿"
        mult, _ = self._za_fatigue(s["id"])
        if mult < 1:  # 疲劳只削幅度，方向不变，最少 1%
            ch = (1 if ch >= 0 else -1) * max(0.01, abs(ch) * mult)
        until = time.time() + max(0.0, self._float("za_lock_minutes", 10)) * 60
        self.store.kv_set(f"zalock:{s['id']}:{uid}", max(until, time.time() + self._za_locked(s["id"], uid)))
        new, end, result = self._cmt_hit(s, ch)
        said = f"【{name}】给 {code} {s['name']} 砸了 {amount} 金币" + (f"：“{clip(words, 100)}”" if words else "")
        word = "上涨" if ch >= 0 else "下跌"
        res = await self._fold(event, [said, reply, f"{result}\n【砸了】{amount} 金币\n{where}\n【锁仓】{self._mins(self._za_locked(s['id'], uid))}内不能买卖这支股票"], "砸钱造势", s["name"],
                               preview=[clip(said, 40), f"{code} {s['name']} 受此影响{word} {abs(ch) * 100:.0f}%"])
        if res is not None:
            yield res
        if end:
            await self._broadcast(self._finish(s["id"], end, new))

    # ========= 财报 =========

    def _lock(self, sid, uid: str, minutes: float) -> None:
        """锁仓：这段时间里不能买卖这支股票（砸钱、发财报、开股东大会都用这把锁）"""
        if minutes <= 0:
            return
        until = time.time() + minutes * 60
        self.store.kv_set(f"zalock:{sid}:{uid}", max(until, time.time() + self._za_locked(sid, uid)))

    def _roll(self, lo_key: str, lo: float, hi_key: str, hi: float) -> float:
        a, b = self._float(lo_key, lo), self._float(hi_key, hi)
        x = random.uniform(min(a, b), max(a, b))
        if abs(x) < 1:
            x = 1.0 if x >= 0 else -1.0
        return x / 100

    def _clean(self, text: str) -> bool:
        return not self._hit(text, T.DANGER_KEYWORDS + T.INTIMATE_KEYWORDS + self._list("banned_keywords"))

    @filter.command("caib")
    async def cmd_caib(self, event: AstrMessageEvent):
        """财报：*caib 代码 想补充的话。创始人发布本期财报，一半由小丁读懂了定涨跌，一半代码定好让小丁圆。话费记给创始人"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        p = self._p()
        mm = re.fullmatch(r"(\d{4})(?:\s+(.+))?", self._args(event, "caib").strip(), flags=re.S)
        if not mm:
            yield await self._f(event, f"发财报写成 {p}caib 代码 想补充的话，补充的话可以不写，比如 {p}caib 6095 本季度我们卖出了一千杯奶茶。")
            return
        code, words = mm.group(1), (mm.group(2) or "").strip()
        s = self.store.by_code(gid, code)
        if s is None or s["status"] != "active":
            yield await self._f(event, f"{code} 不在市，没有这家公司了。")
            return
        if str(s["founder_uid"]) != uid:
            yield await self._f(event, f"财报只有创始人【{s['founder_name']}】能发。")
            return
        if words and not self._clean(words):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return
        wait = float(self.store.kv_get(f"cbcd:{s['id']}", "0") or 0) - time.time()
        if wait > 0:
            yield await self._f(event, f"{code} {s['name']} 的上一期财报刚发不久，{self._mins(wait)}后才能发下一期。")
            return
        words = clip(words, 100)
        lo, hi = self._float("cb_min_pct", -80), self._float("cb_max_pct", 80)
        ch = report = None
        if random.random() * 100 < self._float("cb_judge_pct", 50):
            data = await self.llm.json(event, "stock_cb", T.cb_judge_prompt(name, self._stock_line(s), words, lo, hi))
            if data and data.get("ok") is False:
                yield await self._f(event, clip(data.get("reply"), 80) or T.T_REJECT_DIRTY)
                return
            if data:
                ch, report = self._judge_pct(data.get("pct"), lo, hi), clip(data.get("report"), 400)
            if ch is None or not report:  # 真判断没成：代码定涨跌，配预设
                ch = self._roll("cb_min_pct", -80, "cb_max_pct", 80)
                report = random.choice(T.T_CB_UP if ch >= 0 else T.T_CB_DOWN) + T.no_fee("财报")
        else:
            ch = self._roll("cb_min_pct", -80, "cb_max_pct", 80)
            data = await self.llm.json(event, "stock_cb", T.cb_prompt(name, self._stock_line(s), words, ch)) or {}
            if data.get("ok") is False:
                yield await self._f(event, clip(data.get("reply"), 80) or T.T_REJECT_DIRTY)
                return
            report = clip(data.get("report"), 400) or random.choice(T.T_CB_UP if ch >= 0 else T.T_CB_DOWN) + T.no_fee("财报")
        self.store.kv_set(f"cbcd:{s['id']}", time.time() + self._float("cb_cooldown_minutes", 10) * 60)
        self._lock(s["id"], uid, self._float("cb_lock_minutes", 10))
        new, end, result = self._cmt_hit(s, ch)
        said = f"【{name}】发布 {code} {s['name']} 本期财报" + (f"：“{words}”" if words else "")
        lock = self._za_locked(s["id"], uid)
        tail = f"\n【锁仓】创始人{self._mins(lock)}内不能买卖这支股票" if lock > 0 else ""
        word = "上涨" if ch >= 0 else "下跌"
        res = await self._fold(event, [said, report, result + tail], "公司财报", s["name"],
                               preview=[clip(said, 40), f"{code} {s['name']} 受此影响{word} {abs(ch) * 100:.0f}%"])
        if res is not None:
            yield res
        if end:
            await self._broadcast(self._finish(s["id"], end, new))

    # ========= 股东大会 =========

    def _meetings(self) -> dict:
        try:
            m = json.loads(self.store.kv_get("gdh_all", "{}") or "{}")
        except ValueError:
            m = {}
        return m if isinstance(m, dict) else {}

    def _save_meetings(self, m: dict) -> None:
        self.store.kv_set("gdh_all", json.dumps(m, ensure_ascii=False))

    async def _pm_uid(self, uid: str, gid: str, text: str) -> bool:
        """没有触发消息时私聊某人：先走好友私聊，再带群号走临时会话"""
        bot = self._bot
        if bot is None or not str(uid).isdigit():
            return False
        ways = [{}] + ([{"group_id": int(gid)}] if str(gid).isdigit() else [])
        for extra in ways:
            try:
                ret = await bot.call_action("send_private_msg", user_id=int(uid), message=tidy(text), **extra)
                if isinstance(ret, dict) and (ret.get("status") == "failed" or ret.get("retcode") not in (None, 0)):
                    raise RuntimeError(str(ret))
                return True
            except Exception as e:
                logger.warning(f"[交易所] 私聊发给 {uid} 失败: {e}")
        return False

    async def _say_group(self, gid: str, umo: str, head: str, texts: list[str], preview=None) -> None:
        """没有触发消息时往群里发：能折叠就折叠，不能就发普通消息"""
        if self._bot is not None and await self._forward_raw(self._bot, gid, head, texts, preview):
            return
        if umo:
            await self.context.send_message(umo, MessageChain([Plain(text=tidy("\n\n".join(texts)))]))

    @filter.command("gdh")
    async def cmd_gdh(self, event: AstrMessageEvent):
        """股东大会：*gdh 代码 议题。创始人召集，股东用 *fy 发言，到点小丁写会议记录，可能改名改主营，股价跟着动"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        p = self._p()
        mm = re.fullmatch(r"(\d{4})\s+(.+)", self._args(event, "gdh").strip(), flags=re.S)
        if not mm:
            yield await self._f(event, f"开股东大会写成 {p}gdh 代码 议题，比如 {p}gdh 6095 公司要不要转型卖棺材。")
            return
        code, topic = mm.group(1), clip(mm.group(2).strip(), 60)
        s = self.store.by_code(gid, code)
        if s is None or s["status"] != "active":
            yield await self._f(event, f"{code} 不在市，没有这家公司了。")
            return
        if str(s["founder_uid"]) != uid:
            yield await self._f(event, f"股东大会只有创始人【{s['founder_name']}】能召集。")
            return
        if not self._clean(topic):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return
        meetings = self._meetings()
        if str(s["id"]) in meetings:
            yield await self._f(event, f"{code} {s['name']} 的股东大会正在开，等这场散会再说。")
            return
        wait = float(self.store.kv_get(f"gdhcd:{s['id']}", "0") or 0) - time.time()
        if wait > 0:
            yield await self._f(event, f"{code} {s['name']} 刚开过股东大会，{self._mins(wait)}后才能再开。")
            return
        holders = {str(h["uid"]): h["name"] for h in self.store.holders(s["id"])
                   if int(h["shares"]) > 0 and str(h["uid"]) != uid}
        mins = max(1.0, self._float("gdh_minutes", 10))
        meetings[str(s["id"])] = {
            "gid": gid, "umo": event.unified_msg_origin, "code": code, "topic": topic,
            "founder_uid": uid, "founder": name, "end": time.time() + mins * 60,
            "holders": holders, "speeches": {}, "reminded": False,
        }
        self._save_meetings(meetings)
        self._gdh_events[int(s["id"])] = event
        self.store.kv_set(f"gdhcd:{s['id']}", time.time() + self._float("gdh_cooldown_minutes", 20) * 60)
        who = "、".join(f"【{n}】" for n in holders.values()) or "（除了创始人，暂时没有别的股东）"
        text = (f"【{name}】召集 {code} {s['name']} 股东大会\n【议题】{topic}\n【应到股东】{who}\n"
                f"【发言方式】{mins:g} 分钟内发 {p}fy {code} 你的发言，每位股东都要发言，说什么都会被记进会议记录")
        res = await self._fold(event, [text], "股东大会", s["name"], preview=[f"议题：{clip(topic, 30)}", f"{mins:g} 分钟内用 {p}fy {code} 发言"])
        if res is not None:
            yield res

    @filter.command("fy")
    async def cmd_fy(self, event: AstrMessageEvent):
        """股东大会发言：*fy 代码 发言内容"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        p = self._p()
        mm = re.fullmatch(r"(\d{4})(?:\s+(.+))?", self._args(event, "fy").strip(), flags=re.S)
        if not mm:
            yield await self._f(event, f"股东大会发言写成 {p}fy 代码 你的发言。")
            return
        code, words = mm.group(1), (mm.group(2) or "").strip()
        s = self.store.by_code(gid, code)
        meetings = self._meetings()
        m = meetings.get(str(s["id"])) if s is not None else None
        if m is None:
            yield await self._f(event, f"{code} 现在没在开股东大会。")
            return
        if uid != m["founder_uid"] and uid not in m["holders"]:
            yield await self._f(event, "你不是这家公司开会时的股东，这场会轮不到你发言。")
            return
        if not words:
            yield await self._f(event, f"股东大会不能不发言，写成 {p}fy {code} 你的发言。")
            return
        if not self._clean(words):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return
        words = clip(words, 100)
        # 发言当场让小丁写成会议记录里的一段，话费记给发言的人自己
        data = await self.llm.json(event, "stock_gdh_fy", T.gdh_fy_prompt(name, self._stock_line(s), m["topic"], words))
        if data and data.get("ok") is False:
            yield await self._f(event, clip(data.get("reply"), 80) or T.T_REJECT_DIRTY)
            return
        record = clip((data or {}).get("record"), 160) or f"【{name}】发言：“{words}”" + T.no_fee("发言")
        meetings = self._meetings()  # 写记录花了几秒，重新读一遍免得盖掉别人的发言
        m = meetings.get(str(s["id"]))
        if m is None:
            yield await self._f(event, "刚刚散会了，这段发言没赶上。")
            return
        m["speeches"][uid] = [name, words, record]
        self._save_meetings(meetings)
        left = max(0, m["end"] - time.time())
        res = await self._s(event, f"{record}\n【已记入 {code} {s['name']} 股东大会记录，{self._mins(left)}后散会，再发一次会覆盖】", "股东发言")
        if res is not None:
            yield res

    async def _gdh_tick(self) -> None:
        """每次行情循环看一眼：快散会了提醒没发言的股东，到点就散会"""
        meetings = self._meetings()
        if not meetings:
            return
        now = time.time()
        changed = False
        for sid, m in list(meetings.items()):
            if now >= m["end"]:
                meetings.pop(sid)
                self._save_meetings(meetings)
                try:
                    await self._gdh_settle(int(sid), m)
                except Exception as e:
                    logger.warning(f"[交易所] 股东大会 {m.get('code')} 散会出错: {e}")
                continue
            if not m.get("reminded") and now >= m["end"] - self._float("gdh_remind_minutes", 3) * 60:
                m["reminded"] = changed = True
                s = self.store.stock(int(sid))
                cname = s["name"] if s is not None else ""
                for huid in m["holders"]:
                    if huid not in m["speeches"]:
                        await self._pm_uid(huid, m["gid"], (
                            f"【交易所】你是 {m['code']} {cname} 的股东，股东大会还有 {self._mins(m['end'] - now)}散会，"
                            f"议题是“{m['topic']}”。发 {self._p()}fy {m['code']} 你的发言 参会，不发言会被记成缺席。"))
        if changed:
            self._save_meetings(meetings)

    async def _gdh_settle(self, sid: int, m: dict) -> None:
        s = self.store.stock(sid)
        event = self._gdh_events.pop(sid, None)
        if s is None or s["status"] != "active":
            return
        speeches = [tuple(v) + ("",) * (3 - len(v)) for v in m["speeches"].values()]
        records = [r or f"【{n}】发言：“{t}”" for n, t, r in speeches]
        absent = [n for u, n in m["holders"].items() if u not in m["speeches"]]
        lo, hi = self._float("gdh_min_pct", -80), self._float("gdh_max_pct", 80)
        judge = random.random() * 100 < self._float("gdh_judge_pct", 50)
        ch = None if judge else self._roll("gdh_min_pct", -80, "gdh_max_pct", 80)
        nmax, bmax = self._int("name_max_len", 12), self._int("biz_max_len", 30)
        data = None
        if event is not None:
            data = await self.llm.json(event, "stock_gdh", T.gdh_prompt(
                m["founder"], self._stock_line(s), m["topic"], records, absent, judge, lo, hi, ch or 0, nmax, bmax))
        opening = clip((data or {}).get("opening"), 200)
        resolution = clip((data or {}).get("resolution"), 300)
        if judge:
            ch = self._judge_pct((data or {}).get("pct"), lo, hi)
        if not opening or not resolution or ch is None:  # 哪一步没成都退回代码随机加预设
            data = {}
            ch = ch if (ch is not None and not judge) else self._roll("gdh_min_pct", -80, "gdh_max_pct", 80)
            opening = random.choice(T.T_GDH_OPEN).format(founder=m["founder"], topic=m["topic"])
            resolution = random.choice(T.T_GDH) + T.no_fee("会议")
        minutes = "\n".join([opening] + records + [resolution])
        changes = []
        new_name = clip(str(data.get("name") or "").strip("“”【】 "), nmax)
        new_biz = clip(str(data.get("biz") or "").strip(), bmax)
        if new_name and (new_name == s["name"] or not self._clean(new_name)):
            new_name = ""
        if new_biz and (new_biz == s["biz"] or not self._clean(new_biz)):
            new_biz = ""
        if new_name or new_biz:
            self.store.rename(sid, new_name or None, new_biz or None)
            if new_name:
                changes.append(f"【改名】{s['name']} → {new_name}")
            if new_biz:
                changes.append(f"【主营】{s['biz']} → {new_biz}")
            s = self.store.stock(sid)
        self._lock(sid, m["founder_uid"], self._float("gdh_lock_minutes", 10))
        new, end, result = self._cmt_hit(s, ch)
        head = (f"【{m['founder']}】召集的 {m['code']} 股东大会散会了\n【议题】{m['topic']}\n"
                f"【发言】{len(speeches)} 位\n【缺席】{'、'.join(f'【{n}】' for n in absent) or '无'}")
        body = "\n".join(changes + [result])
        word = "上涨" if ch >= 0 else "下跌"
        await self._say_group(m["gid"], m["umo"], f"股东散会-【{s['name']}】", [head, minutes, body],
                              [f"议题：{clip(m['topic'], 30)}", f"{m['code']} {s['name']} {word} {abs(ch) * 100:.0f}%"])
        if end:
            await self._broadcast(self._finish(sid, end, new))

    # ========= 内幕消息 =========

    @filter.command("nm")
    async def cmd_nm(self, event: AstrMessageEvent):
        """内幕消息：花钱买小丁一条小道消息，真假和方向由代码决定，真的话下次刷新应验。消息发群里，话费记给买的人"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        stocks = self.store.active(gid)
        if not stocks:
            yield await self._f(event, "交易所里一支股票都没有，没什么内幕可卖。")
            return
        day_key = f"nm:{gid}:{uid}:{today()}"
        used = int(self.store.kv_get(day_key, "0") or 0)
        limit = self._int("nm_daily_limit", 15)
        if limit > 0 and used >= limit:
            yield await self._f(event, f"今天已经买过 {limit} 条内幕了，听多了容易走火入魔，明天再来。")
            return
        price = self._int("nm_price", 1000)
        if self.bank.coins(uid, name) < price:
            yield await self._f(event, f"一条内幕 {price} 金币，你只有 {self.bank.coins(uid, name)}。")
            return
        s = random.choice(stocks)
        up = random.random() < 0.5
        true = random.random() * 100 < self._float("nm_true_pct", 50)
        tip = await self.llm.text(event, "stock_nm", T.nm_prompt(name, self._stock_line(s), up))
        tip = clip(tip, 150) if tip else random.choice(T.T_NM_UP if up else T.T_NM_DOWN).format(
            code=s["code"], name=s["name"]) + T.no_fee("内幕")
        if not self.bank.try_spend(uid, price, name):
            yield await self._f(event, "就差一点，你的钱不够买这条内幕了。")
            return
        self.store.kv_set(day_key, used + 1)
        if true:  # 真消息：下次行情刷新时这支股票额外涨跌一截
            mag = self._roll("nm_min_pct", 30, "nm_max_pct", 90)
            pend = float(self.store.kv_get(f"nmmove:{s['id']}", "0") or 0)
            self.store.kv_set(f"nmmove:{s['id']}", pend + (abs(mag) if up else -abs(mag)))
        text = f"{tip}\n【{name} 花了 {price} 金币买的】是真是假，下次行情刷新见分晓。"
        res = await self._s(event, text, "内幕消息")
        if res is not None:
            yield res

    @filter.command("quit")
    async def cmd_quit(self, event: AstrMessageEvent):
        """主动退市：*quit 代码 想说的话。创始人把公司卖掉，卖价是现价乘一个随机倍数，
        全体股东按卖价强制套现，创始人另抽一笔转让费。话费记给创始人"""
        event.stop_event()
        g = await self._gate(event)
        if g is not None:
            yield g
            return
        gid, uid, name = str(event.get_group_id()), str(event.get_sender_id()), self._name(event)
        await self._step(gid)
        p = self._p()
        mm = re.fullmatch(r"(\d{4})(?:\s+(.+))?", self._args(event, "quit").strip(), flags=re.S)
        if not mm:
            yield await self._f(event, f"退市写成 {p}quit 四位代码 想说的话，比如 {p}quit 1234 这行没前途了。话可以不写。")
            return
        code, words = mm.group(1), (mm.group(2) or "").strip()
        if len(words) > self._int("cmt_max_len", 100):
            yield await self._f(event, f"临别感言太长了，{self._int('cmt_max_len', 100)} 个字以内。")
            return
        if words and self._hit(words, T.DANGER_KEYWORDS + T.INTIMATE_KEYWORDS + self._list("banned_keywords")):
            yield await self._f(event, T.T_REJECT_DIRTY)
            return
        s = self.store.by_code(gid, code)
        if s is None or s["status"] != "active":
            yield await self._f(event, f"{code} 不在市，没有这家公司了。")
            return
        if str(s["founder_uid"]) != uid:
            yield await self._f(event, f"{code} {s['name']} 的创始人是【{s['founder_name']}】，只有创始人能把公司卖掉。")
            return
        wait = float(s["created"]) + self._float("quit_min_minutes", 30) * 60 - time.time()
        if wait > 0:
            yield await self._f(event, f"{code} {s['name']} 才刚上市，{self._mins(wait)}后才能退市。")
            return
        left = self._za_locked(s["id"], uid)
        if left > 0:
            yield await self._f(event, f"你刚给 {code} {s['name']} 砸过钱，这支股票还锁着，{self._mins(left)}后才能退市。")
            return

        lo, hi = sorted((self._float("quit_mult_min", 0.3), self._float("quit_mult_max", 3)))
        mult = random.uniform(max(0.01, lo), max(0.01, hi))
        price = max(0.01, float(s["price"]) * mult)
        holders = self.store.holders(s["id"])
        data = await self.llm.json(event, "stock_quit", T.quit_prompt(
            name, self._stock_line(s), words, mult, self._money(price), len(holders)))
        if data and data.get("ok") is False:
            yield await self._f(event, (clip(data.get("reply"), 80) or T.T_REJECT_DIRTY) + "\n【没卖成，公司还在】")
            return
        buyer = clip(data.get("buyer"), 12).strip("“”【】") if data else ""
        reply = clip(data.get("reply"), 160) if data else ""
        if not reply:
            reply = random.choice(T.T_QUIT) + T.no_fee("退市")
        buyer = buyer or random.choice(T.ACQUIRERS)

        total, lines = 0, []
        for h in holders:
            got = int(math.floor(h["shares"] * price))
            if got > 0:
                self.bank.add(h["uid"], got, h["name"])
            total += got
            lines.append(f"【{h['name']}】{h['shares']} 份，到手 {got}")
        bonus = int(math.floor(total * self._float("quit_founder_pct", 10) / 100))
        if bonus > 0:
            self.bank.add(uid, bonus, name)
        self.store.clear_holdings(s["id"])
        self.store.end(s["id"], "quit", buyer)
        self.store.set_end_line(s["id"], reply)
        cd = self._float("quit_cooldown_minutes", 60) * 60
        if cd > 0:
            self.store.kv_set(f"qcd:{gid}:{uid}", time.time() + cd)

        said = f"【{name}】把 {code} {s['name']} 卖了" + (f"：“{clip(words, 100)}”" if words else "")
        settle = [
            f"【代码】{code}",
            f"【公司名】{s['name']}",
            f"【买家】{buyer}",
            f"【卖价】现价 {self._money(float(s['price']))} 的 {mult * 100:.0f}%，每份 {self._money(price)}",
            f"【股东套现】{len(holders)} 位，共 {total} 金币" if holders else "【股东套现】没有股东",
        ] + lines + [f"【创始人转让费】{bonus} 金币"]
        res = await self._fold(event, [said, reply, "\n".join(settle)], "主动退市", s["name"],
                               preview=[clip(said, 40), f"{code} {s['name']} 以现价的 {mult * 100:.0f}% 卖给{buyer}"])
        if res is not None:
            yield res

    @filter.command("gshelp")
    async def cmd_help(self, event: AstrMessageEvent):
        """交易所说明"""
        event.stop_event()
        p = self._p()
        cap = self._int("hold_cap", 20000)
        text = [
            "天象交易所\n指令字母后面要带空格，股票代码是四位数，份数只写整数。",
            f"{p}ipo 公司名 主营业务\n申请上市。小丁可能驳回，驳回扣一点审核费；通过要交上市费，创始人白拿一些股份。"
            f"每人同时最多创办 {self._int('founder_max_active', 1)} 家在市公司，每群最多 {self._int('max_active', 20)} 家同时在市。",
            f"{p}buy 代码 份数\n按现价买入，结果发小窗，收一点手续费。每支股票最多持有价值 {cap} 金币。别人买你创办的公司，你能拿分红。",
            f"{p}sell 代码 份数\n按现价卖出，结果发小窗。全卖写 {p}sell 代码 全部。",
            f"{p}pred 代码\n请小丁分析一支在市股票，给出下次刷新的涨跌概率和他的信心。每次调一次模型，话费记给发起的人。\n"
            f"同一支股票每人 {self._int('pred_window_minutes', 5)} 分钟内最多问 {self._int('pred_limit', 3)} 次。",
            f"{p}cmt 代码 你想说的话\n给一支股票发言造势：吹牛、夸、损、求小丁都行。小丁看完会点评，市场当场跟着反应，股价可能涨也可能跌。每次调一次模型，话费记给发言的人。"
            f"同一支股票每人 {self._int('cmt_window_minutes', 10)} 分钟内最多发言 {self._int('cmt_limit', 2)} 次。",
            f"{p}cmt 你想说的话\n不带代码，对整个市场发表见解。市场会随机挑 {self._int('cmt_market_min', 1)} 到 {self._int('cmt_market_max', 3)} 支在市股票各自涨跌，后果和点名发言一样。"
            f"每人 {self._int('cmt_window_minutes', 10)} 分钟内最多发表 {self._int('cmt_limit', 2)} 次。",
            f"{p}cmtza 代码 金额 你想说的话\n给一支股票砸钱造势，钱花在舆论、投流、媒体通稿上。市场玄学得很，大多数时候会涨，砸得越多越容易涨疯，但砸得少也可能中大奖，偶尔还会翻车；同一支股票短时间内被砸得越多，效果越弱。"
            f"砸完这支股票锁仓 {self._float('za_lock_minutes', 10):g} 分钟，锁着的时候不能买也不能卖。每次调一次模型，话费记给砸钱的人。",
            f"{p}quit 代码 想说的话\n创始人主动把自己的公司卖掉退市，话可以不写。买家出价有高有低，全体股东按卖价强制套现，创始人另拿一笔转让费。"
            f"上市满 {self._float('quit_min_minutes', 30):g} 分钟才能卖。调一次模型，话费记给创始人。",
            f"{p}caib 代码 想补充的话\n创始人发布公司财报，补充的话可以不写。小丁现编一份财报，市场看完当场涨跌，幅度可能很大。"
            f"同一家公司 {self._float('cb_cooldown_minutes', 10):g} 分钟只能发一期，发完创始人锁仓 {self._float('cb_lock_minutes', 10):g} 分钟。调一次模型，话费记给创始人。",
            f"{p}gdh 代码 议题\n创始人召集股东大会。开会期间股东用 {p}fy 代码 你的发言 参会，每位股东都要发言，快散会还没发言的会收到小窗提醒。"
            f"开 {self._float('gdh_minutes', 10):g} 分钟后小丁写会议记录，所有发言都会被编进去；会上要是决定改名、改主营，公司就真的改，股价也跟着动。股东每次发言小丁当场记一段，话费记给发言的人；散会写开场和决议那次记给创始人。",
            f"{p}nm\n花 {self._int('nm_price', 1000)} 金币找小丁买一条内幕消息，消息发在群里。消息有真有假，真的话下次行情刷新时应验。每人每天最多买 {self._int('nm_daily_limit', 15)} 条，话费记给买的人。",
            f"{p}look\n看全群股票的现价、较发行价的涨跌、最近几次的走势，最后单独列出你的持仓。结果发小窗。",
            f"股价每隔 {self._int('tick_min_minutes', 3)} 到 {self._int('tick_max_minutes', 8)} 分钟全场随机涨跌一次，不通知，look 里能看到离下次刷新还有多久。"
            "跌破发行价的一成就破产退市，持股清零；冲到发行价的几倍就会被整个收购，股东按顶价套现。"
            "市场还会有突发事件，随机让某家公司暴涨、暴跌、突然倒闭或者被高价收购，都会在群里当场播报。",
            "金币和辛辛拍卖行通用。",
        ]
        res = await self._fold(event, text, "交易所说明", "")
        if res is not None:
            yield res

    # ========= 引用行情问小丁 =========

    @filter.on_llm_request()
    async def inject_quoted(self, event: AstrMessageEvent, req):
        """群友引用小丁发的折叠消息来问话时，模型看不到合并转发里的内容，这里把内容补进去"""
        try:
            chain = getattr(event.message_obj, "message", []) or []
            for seg in chain:
                if type(seg).__name__ != "Reply":
                    continue
                text = self._sent.get(str(getattr(seg, "id", "") or ""))
                if text:
                    req.prompt = f"{req.prompt}\n\n（对方引用的是你之前发的这条交易所消息：\n{text}\n）"
                    return
        except Exception as e:
            logger.debug(f"[交易所] 补充引用内容失败: {e}")
