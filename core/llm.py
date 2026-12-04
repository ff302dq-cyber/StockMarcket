# core/llm.py
"""调模型：一律走 bill，记到触发的人头上；话费不足或出错返回 None，调用方改用模板。"""

from __future__ import annotations

import json
import re

from astrbot.api import logger

from .._ledger_shim import billed_generate  # ledger patch
from .texts import STYLE, banned_rule


class DingLLM:
    def __init__(self, context, cfg_getter):
        self.context = context
        self._cfg = cfg_getter

    async def _persona(self, event) -> str:
        try:
            mgr = getattr(self.context, "persona_manager", None)
            if mgr:
                persona = await mgr.get_default_persona_v3(umo=event.unified_msg_origin)
                if isinstance(persona, dict):
                    return str(persona.get("prompt", "") or "").strip()
        except Exception as e:
            logger.debug(f"[交易所] 读取人设失败: {e}")
        return ""

    async def _provider_id(self, event) -> str:
        pid = str(self._cfg("provider_id", "") or "").strip()
        if pid:
            return pid
        try:
            return await self.context.get_current_chat_provider_id(umo=event.unified_msg_origin)
        except Exception:
            return ""

    async def text(self, event, kind: str, prompt: str, image_urls=None) -> str | None:
        """kind 会显示在 bill 账单里"""
        if event is None:
            return None
        try:
            pid = await self._provider_id(event)
            if not pid:
                return None
            persona = await self._persona(event)
            system = (persona + "\n\n" if persona else "") + STYLE + banned_rule(self._cfg("banned_words", []))
            kwargs = dict(chat_provider_id=pid, prompt=prompt, system_prompt=system)
            if image_urls:
                kwargs["image_urls"] = list(image_urls)
            try:
                resp = await billed_generate(self.context, event, kind, silent=True, **kwargs)
            except Exception as e:
                if not image_urls:
                    raise
                # 模型看不了图（或者图下载失败），去掉图再问一次
                logger.warning(f"[交易所] 带图调用失败，改成不带图（{kind}）: {e}")
                kwargs.pop("image_urls", None)
                kwargs["prompt"] = prompt
                resp = await billed_generate(self.context, event, kind, silent=True, **kwargs)
            if resp is None:
                return None
            out = tidy(getattr(resp, "completion_text", "")).strip()
            return out or None
        except Exception as e:
            logger.warning(f"[交易所] 调用模型失败（{kind}）: {e}")
            return None

    async def json(self, event, kind: str, prompt: str, image_urls=None) -> dict | None:
        out = await self.text(event, kind, prompt, image_urls)
        return parse_json(out) if out else None


def parse_json(text: str) -> dict | None:
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", str(text or "").strip(), flags=re.I)
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        return None
    try:
        data = json.loads(text[start : end + 1])
        return data if isinstance(data, dict) else None
    except json.JSONDecodeError:
        return None


_TIDY = str.maketrans({"\u300c": "“", "\u300d": "”", "\u300e": "“", "\u300f": "”",
                       "\u00b7": "", "\u30fb": "", "\u2027": "", "\u2022": ""})


def tidy(text) -> str:
    """发出去的文字统一过一遍：直角引号换成双引号，间隔点直接去掉"""
    return str(text or "").translate(_TIDY)


def clip(text, limit: int) -> str:
    text = re.sub(r"\s+", " ", str(text or "")).strip().strip("\u300c\u300d\"'")
    return text[:limit]
