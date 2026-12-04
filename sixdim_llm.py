"""六维评分的大模型层。

复用 opvlab 相同的 OpenAI 兼容协议（`POST {base_url}/chat/completions`），
配置优先级：
1. 本项目 `.env` 中的 `SIXDIM_LLM_*`
2. 沿用 `OPENVLAB_LLM_*`（与 opvlab 共用同一套模型配置）
3. opvlab 目录下的 `.env` 兜底读取（只读）

职责：把本地采集到的六维原始数据交给模型，让模型检索基本面并逐维给出
score(-1..1) + evidence，然后由 sixdim_score.aggregate 按 opvlab 权重聚合。
模型不可用时抛 `LLMError`，调用方自动降级为纯规则结果。
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import sixdim_score

ROOT = Path(__file__).resolve().parent
OPVLAB_ENV_PATH = Path(r"C:\code\yacaoCOde\opvlab\.env")

DEFAULT_TIMEOUT_SEC = float(os.environ.get("SIXDIM_LLM_TIMEOUT_SEC", "90"))
DEFAULT_MAX_TOKENS = int(os.environ.get("SIXDIM_LLM_MAX_TOKENS", "1600"))

_ENV_LOCK = threading.RLock()
_ENV_CACHE: Dict[str, Any] = {"t": 0.0, "values": {}}


class LLMError(RuntimeError):
    pass


def _read_env_file(path: Path) -> Dict[str, str]:
    out: Dict[str, str] = {}
    try:
        if not path.exists():
            return out
        for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            out[key.strip()] = val.strip().strip('"').strip("'")
    except Exception:
        return {}
    return out


def _settings() -> Dict[str, str]:
    """读取模型配置（进程环境优先，其次 opvlab .env），60 秒内复用。"""
    with _ENV_LOCK:
        now = time.time()
        if now - float(_ENV_CACHE.get("t") or 0) < 60 and _ENV_CACHE.get("values"):
            return dict(_ENV_CACHE["values"])
        fallback = _read_env_file(OPVLAB_ENV_PATH) if OPVLAB_ENV_PATH.exists() else {}

        def pick(*names: str) -> str:
            for name in names:
                val = str(os.environ.get(name, "") or "").strip()
                if val:
                    return val
            for name in names:
                val = str(fallback.get(name, "") or "").strip()
                if val:
                    return val
            return ""

        values = {
            "base_url": pick("SIXDIM_LLM_BASE_URL", "OPENVLAB_LLM_BASE_URL"),
            "api_key": pick("SIXDIM_LLM_API_KEY", "OPENVLAB_LLM_API_KEY"),
            "model": pick("SIXDIM_LLM_MODEL", "OPENVLAB_LLM_MODEL"),
        }
        _ENV_CACHE["t"] = now
        _ENV_CACHE["values"] = values
        return dict(values)


def env_value(name: str) -> str:
    """读取单个配置项（进程环境优先，其次 opvlab .env）。"""
    val = str(os.environ.get(name, "") or "").strip()
    if val:
        return val
    if OPVLAB_ENV_PATH.exists():
        return str(_read_env_file(OPVLAB_ENV_PATH).get(name, "") or "").strip()
    return ""


def status() -> Dict[str, Any]:
    cfg = _settings()
    return {
        "enabled": bool(cfg["base_url"] and cfg["model"]),
        "model": cfg["model"],
        "base_url": cfg["base_url"],
        "has_key": bool(cfg["api_key"]),
    }


def _endpoint(base_url: str) -> str:
    base = str(base_url or "").strip().rstrip("/")
    if not base:
        raise LLMError("未配置模型 base_url")
    if base.endswith("/chat/completions"):
        return base
    return f"{base}/chat/completions"


def chat(
    messages: List[Dict[str, str]],
    temperature: float = 0.2,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    timeout: float = DEFAULT_TIMEOUT_SEC,
) -> str:
    cfg = _settings()
    if not cfg["base_url"] or not cfg["model"]:
        raise LLMError("未配置六维评分模型（SIXDIM_LLM_* / OPENVLAB_LLM_*）")
    payload = {
        "model": cfg["model"],
        "messages": messages,
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    headers = {"Content-Type": "application/json"}
    if cfg["api_key"]:
        headers["Authorization"] = f"Bearer {cfg['api_key']}"
    req = urllib.request.Request(
        _endpoint(cfg["base_url"]),
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        raise LLMError(f"模型接口 HTTP {exc.code}: {detail}") from exc
    except Exception as exc:
        raise LLMError(f"模型接口调用失败: {exc}") from exc

    choices = body.get("choices") if isinstance(body, Mapping) else None
    if not choices:
        raise LLMError("模型返回无 choices")
    message = choices[0].get("message") or {}
    content = message.get("content")
    if isinstance(content, list):
        content = "".join(str(part.get("text") or "") for part in content if isinstance(part, Mapping))
    text = str(content or "").strip()
    if not text:
        raise LLMError("模型返回空内容")
    return text


_CODE_FENCE = re.compile(r"```(?:json)?\s*(.*?)```", re.S)


def extract_json(text: str) -> Any:
    raw = str(text or "").strip()
    fence = _CODE_FENCE.search(raw)
    if fence:
        raw = fence.group(1).strip()
    try:
        return json.loads(raw)
    except Exception:
        pass
    start = raw.find("{")
    end = raw.rfind("}")
    if start >= 0 and end > start:
        try:
            return json.loads(raw[start : end + 1])
        except Exception:
            pass
    raise LLMError("模型返回不是有效 JSON")


def _fmt_num(value: Any, digits: int = 2) -> str:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return "--"
    if num != num or num in (float("inf"), float("-inf")):
        return "--"
    return f"{num:.{digits}f}"


def _compact_context(ctx: Mapping[str, Any]) -> Dict[str, Any]:
    """压缩上下文，控制 token 同时保留判读所需信息。"""
    out: Dict[str, Any] = {}
    for key in ("symbol", "resolved_symbol", "product", "product_name", "spot", "as_of"):
        if ctx.get(key) not in (None, ""):
            out[key] = ctx[key]

    trend = ctx.get("trend") or {}
    if trend:
        out["trend"] = {
            "close": trend.get("close"),
            "ma20": trend.get("ma20"),
            "ma60": trend.get("ma60"),
            "atr14": trend.get("atr14"),
            "chg_5d_pct": trend.get("chg_5d_pct"),
            "chg_20d_pct": trend.get("chg_20d_pct"),
            "range20_pos": trend.get("range20_pos"),
            "high60": trend.get("high60"),
            "low60": trend.get("low60"),
        }

    term = ctx.get("term_structure") or {}
    exps = term.get("exps") if isinstance(term, Mapping) else None
    if isinstance(exps, Mapping):
        rows: List[tuple] = []
        for code, info in exps.items():
            if not isinstance(info, Mapping):
                continue
            rows.append(
                (
                    str(code),
                    info.get("days_to_expiry"),
                    info.get("future_tday"),
                    info.get("oi_tday"),
                )
            )
        rows.sort(key=lambda r: (r[1] if isinstance(r[1], (int, float)) else 1e9))
        # 剔除临近交割（散户无法参与）与极低持仓的月份，避免扭曲曲线判读
        oi_values = sorted(
            float(r[3]) for r in rows if isinstance(r[3], (int, float)) and float(r[3]) > 0
        )
        median_oi = oi_values[len(oi_values) // 2] if oi_values else 0.0
        min_oi = median_oi * 0.05
        valid = [
            r for r in rows
            if not (isinstance(r[1], (int, float)) and r[1] <= 20)
            and not (median_oi > 0 and isinstance(r[3], (int, float)) and float(r[3]) < min_oi)
        ]
        if len(valid) >= 2:
            rows = valid
        # 覆盖整条曲线：样本多时按均匀间隔抽样，保证中远端月份也进入提示词
        sample = rows
        if len(rows) > 16:
            step = (len(rows) - 1) / 15.0
            sample = [rows[round(i * step)] for i in range(16)]
        out["term_structure"] = [
            {"expiry": code, "days": days, "price": price, "oi": oi} for code, days, price, oi in sample
        ]

    seat = ctx.get("seat_net") or {}
    if seat:
        out["seat_net"] = {
            k: seat.get(k)
            for k in ("institution_net", "institution_net_change", "retail_net", "retail_net_change", "day")
            if seat.get(k) is not None
        }

    wh = ctx.get("warehouse") or {}
    if wh:
        out["warehouse"] = {
            k: wh.get(k)
            for k in ("product_name", "source", "latest", "week_change", "increaseNumber", "increaseRatio", "trading_day", "asof", "type")
            if wh.get(k) is not None
        }

    # GEX 期权链缺失时，规则层用东方财富同品种期货持仓/成交作资金参与度兜底
    options_fallback = ctx.get("options_fallback")
    if isinstance(options_fallback, Mapping) and options_fallback:
        out["options_fallback"] = {
            k: options_fallback.get(k) for k in ("score", "label", "evidence") if options_fallback.get(k) is not None
        }

    gex = ctx.get("gex") or {}
    if gex:
        pcr = gex.get("oi_pcr")
        pcr_val = pcr.get("value") if isinstance(pcr, Mapping) else pcr
        out["options"] = {
            "oi_pcr": pcr_val,
            "net_ratio": gex.get("net_ratio"),
            "spot": gex.get("spot"),
            "net_gex": gex.get("net_gex"),
        }

    rule_dims = ctx.get("rule_dims") or {}
    if rule_dims:
        out["rule_prefill"] = {
            key: {
                "score": (val or {}).get("score"),
                "signal": (val or {}).get("label"),
                "evidence": (val or {}).get("evidence"),
            }
            for key, val in rule_dims.items()
        }

    news = ctx.get("news")
    if news:
        out["news"] = news
    status_map = ctx.get("context_status")
    if isinstance(status_map, Mapping) and status_map:
        out["context_available"] = dict(status_map)
    return out


_SYSTEM_PROMPT = """你是大宗商品期货的六维评分引擎。请基于给定的量化数据，并结合你已知的品种基本面知识，对六个维度分别给出 -1 到 +1 的分数与依据。

六个维度：
1. trend 趋势：价格相对均线、ATR 偏离、区间位置
2. term_structure 期限结构：分析整条远期曲线（近端主力/次月、中段远月、近月与最远月整体斜率），backwardation 偏多 / contango 偏空，注意曲线形态是否单调倾斜或局部背离；临近交割（散户无法参与）或持仓极低的月份已剔除，不应据此判断流动性差
3. position 持仓：机构与散户净持仓变化、总持仓与价格配合
4. inventory 库存仓单：累库偏空、去库偏多
5. options 期权情绪：OI PCR 与净 Gamma 偏向（若仅有 options_fallback，则为东方财富期货持仓/成交，属资金参与度，不能作为方向依据）
6. fundamental 基本面：供需、政策、季节性、宏观（可结合你掌握的知识，但必须说明依据）

要求：
- 分数区间 [-1, 1]，0 表示中性；|score| >= 0.3 才算给出方向。
- 数据缺失（null 或未提供）的维度，score 置为 null，并在 evidence 写明缺失原因，禁止编造数值。
- options 维度只有 options_fallback 时，score 置为 0，并在 evidence 说明“仅有期货持仓，缺少期权 PCR 与 Gamma”。
- evidence 用中文，一句话讲清判断依据，引用具体数值。
- 只输出 JSON，不要输出任何解释或 markdown。

输出格式：
{"dims":{"trend":{"score":0.5,"evidence":"..."},"term_structure":{"score":...,"evidence":"..."},"position":{...},"inventory":{...},"options":{...},"fundamental":{...}},"summary":"一句话总体判断"}"""


def analyze(ctx: Mapping[str, Any], timeout: float = DEFAULT_TIMEOUT_SEC) -> Dict[str, Any]:
    """调用大模型判读六维，返回 {"dims": {...}, "summary": str, "model": str}。"""
    compact = _compact_context(ctx)
    user_prompt = "品种数据如下（JSON）：\n" + json.dumps(compact, ensure_ascii=False, default=str)
    text = chat(
        [
            {"role": "system", "content": _SYSTEM_PROMPT},
            {"role": "user", "content": user_prompt},
        ],
        temperature=0.2,
        timeout=timeout,
    )
    data = extract_json(text)
    if not isinstance(data, Mapping):
        raise LLMError("模型返回结构异常")
    dims = data.get("dims")
    if not isinstance(dims, Mapping):
        raise LLMError("模型返回缺少 dims")

    clean: Dict[str, Dict[str, Any]] = {}
    for key, val in dims.items():
        if not isinstance(val, Mapping):
            continue
        score = val.get("score")
        try:
            score_val: Optional[float] = None if score is None else float(score)
        except (TypeError, ValueError):
            score_val = None
        if score_val is not None:
            score_val = max(-1.0, min(1.0, score_val))
        clean[str(key)] = {
            "score": score_val,
            "evidence": str(val.get("evidence") or "").strip()[:400],
        }
    if not clean:
        raise LLMError("模型未给出任何维度")
    return {
        "dims": clean,
        "summary": str(data.get("summary") or "").strip()[:400],
        "model": _settings().get("model", ""),
    }

def merge_dims(rule_dims: Mapping[str, Mapping[str, Any]], llm: Mapping[str, Any]) -> Dict[str, Dict[str, Any]]:
    """把大模型判读合并到规则预填上：模型给出分数则采用模型值，否则保留规则值。"""
    merged: Dict[str, Dict[str, Any]] = {}
    llm_dims = (llm or {}).get("dims") or {}
    for key, base in rule_dims.items():
        item = dict(base or {})
        upd = llm_dims.get(key) if isinstance(llm_dims, Mapping) else None
        if isinstance(upd, Mapping) and upd.get("score") is not None:
            item["score"] = round(float(upd["score"]), 4)
            item["evidence"] = str(upd.get("evidence") or item.get("evidence") or "")[:400]
            item["desc"] = item["evidence"]
            item["source"] = "llm"
            item["available"] = True
            sig = sixdim_score.signal_from_score(item["score"])
            item["signal"] = sig if sig is not None else 0
            item["signal_code"] = {None: "missing", -1: "bear", 0: "neutral", 1: "bull"}[sig]
            item["label"] = {None: "缺失", -1: "看空", 0: "中性", 1: "看多"}[sig]
        merged[key] = item
    return merged
