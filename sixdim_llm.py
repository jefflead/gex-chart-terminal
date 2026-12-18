"""三维度评分的大模型层（基本面 / 库存仓单 / 期限结构）。

复用 opvlab 相同的 OpenAI 兼容协议（`POST {base_url}/chat/completions`），
配置优先级：
1. 本项目 `.env` 中的 `SIXDIM_LLM_*`
2. 沿用 `OPENVLAB_LLM_*`（与 opvlab 共用同一套模型配置）
3. opvlab 目录下的 `.env` 兜底读取（只读）

职责：把本地采集到的三个维度原始数据交给模型，让模型检索基本面并逐维给出
score(-1..1) + evidence，然后由 sixdim_score.aggregate 按权重聚合。
模型不可用时抛 `LLMError`，调用方自动降级为纯规则结果。
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import sixdim_score

ROOT = Path(__file__).resolve().parent
ROOT_ENV_PATH = ROOT / ".env"
OPVLAB_ENV_PATH = Path(r"C:\code\yacaoCOde\opvlab\.env")

DEFAULT_TIMEOUT_SEC = float(os.environ.get("SIXDIM_LLM_TIMEOUT_SEC", "90"))
DEFAULT_MAX_TOKENS = int(os.environ.get("SIXDIM_LLM_MAX_TOKENS", "2400"))

_ENV_LOCK = threading.RLock()
_ENV_CACHE: Dict[str, Any] = {"t": 0.0, "values": {}}

# 降级游标：记录上次成功的候选下标，主通道持续故障时不必每次都先撞一遍。
# 进程内共享，进程重启后从主模型重新开始。
# switched_at 记录切入备用模型的时刻；超过 FALLBACK_PROBE_SEC 会强制回主模型探一次，
# 便于主通道恢复后自动回归（否则会一直贴在备用模型上）。
_MODEL_CURSOR: Dict[str, Any] = {"idx": 0, "fallback_hits": 0, "switched_at": 0.0}
FALLBACK_PROBE_SEC = float(os.environ.get("SIXDIM_LLM_FALLBACK_PROBE_SEC", "600"))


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
        local = _read_env_file(ROOT_ENV_PATH) if ROOT_ENV_PATH.exists() else {}

        def pick(*names: str) -> str:
            # 优先级：进程环境 > 本项目 .env > opvlab .env
            for name in names:
                val = str(os.environ.get(name, "") or "").strip()
                if val:
                    return val
            for name in names:
                val = str(local.get(name, "") or "").strip()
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
            "fallback_models": pick("SIXDIM_LLM_FALLBACK_MODELS"),
            "fallback_model": pick("SIXDIM_LLM_FALLBACK_MODEL"),
        }
        _ENV_CACHE["t"] = now
        _ENV_CACHE["values"] = values
        return dict(values)


def _candidate_configs() -> List[Dict[str, str]]:
    """按顺序返回可尝试的模型配置：主模型在前，降级模型在后。

    降级链来源（都可选，逗号/空白分隔，按书写顺序依次尝试）：
      - SIXDIM_LLM_FALLBACK_MODELS：多个备用「模型名」，沿用主模型的 base_url / api_key
      - SIXDIM_LLM_FALLBACK_MODEL ：单个备用模型名（兼容单数写法）

    典型用法（同一个分发代理下有多个通道，同名模型速度差很多）：
      SIXDIM_LLM_MODEL=workbuddyai/deepseek-v4.1-flash
      SIXDIM_LLM_FALLBACK_MODELS=traework/deepseek-v4.1-flash,workbuddy/deepseek-v4.1-flash

    去重后返回；主模型为空时直接空列表（调用方会报「未配置模型」）。
    """
    cfg = _settings()
    primary = str(cfg.get("model") or "").strip()
    if not primary or not str(cfg.get("base_url") or "").strip():
        return []
    seen = {primary}
    chain: List[Dict[str, str]] = [{
        "base_url": str(cfg.get("base_url") or "").strip(),
        "api_key": str(cfg.get("api_key") or "").strip(),
        "model": primary,
    }]
    for raw in (cfg.get("fallback_models") or "", cfg.get("fallback_model") or ""):
        for name in re.split(r"[,\s]+", str(raw or "")):
            name = name.strip()
            if not name or name in seen:
                continue
            seen.add(name)
            chain.append({
                "base_url": str(cfg.get("base_url") or "").strip(),
                "api_key": str(cfg.get("api_key") or "").strip(),
                "model": name,
            })
    return chain


def env_value(name: str) -> str:
    """读取单个配置项（进程环境优先，其次 opvlab .env）。"""
    val = str(os.environ.get(name, "") or "").strip()
    if val:
        return val
    if ROOT_ENV_PATH.exists():
        val = str(_read_env_file(ROOT_ENV_PATH).get(name, "") or "").strip()
        if val:
            return val
    if OPVLAB_ENV_PATH.exists():
        return str(_read_env_file(OPVLAB_ENV_PATH).get(name, "") or "").strip()
    return ""


def status() -> Dict[str, Any]:
    cfg = _settings()
    chain = []
    try:
        chain = [str(c.get("model") or "") for c in _candidate_configs()]
    except Exception:
        chain = []
    return {
        "enabled": bool(cfg["base_url"] and cfg["model"]),
        "model": cfg["model"],
        "base_url": cfg["base_url"],
        "has_key": bool(cfg["api_key"]),
        # 降级链与实际生效的候选（第一个是主模型，其余按顺序降级）
        "fallback_models": [m for m in chain[1:]] if len(chain) > 1 else [],
        "model_chain": chain,
        "active_index": int(_MODEL_CURSOR.get("idx", 0)),
        "active_model": chain[int(_MODEL_CURSOR.get("idx", 0))] if chain else "",
        "fallback_hits": int(_MODEL_CURSOR.get("fallback_hits", 0)),
        "probe_interval_sec": int(FALLBACK_PROBE_SEC),
    }


def _endpoint(base_url: str) -> str:
    base = str(base_url or "").strip().rstrip("/")
    if not base:
        raise LLMError("未配置模型 base_url")
    if base.endswith("/chat/completions"):
        return base
    return f"{base}/chat/completions"


def _search_endpoint() -> str:
    return str(env_value("SIXDIM_SEARCH_URL") or "").strip()


def _search_enabled() -> bool:
    """是否对维度判读开启联网检索（tools/function-calling 方案）。

    - 配了 SIXDIM_SEARCH_URL → 调该搜索接口（如 Tavily）；
    - 未配 URL 但 SIXDIM_WEB_SEARCH=free → 用免费网页搜索兜底；
    - 都未配置 → 不启用，改走模型知识兜底（见 _model_reports）。
    """
    if not _web_search_enabled():
        return False
    if _search_endpoint():
        return True
    return _web_search_provider() == "free"


def _model_reports_enabled() -> bool:
    """无独立检索接口时，是否改用模型额度直接整理研报观点（默认开启）。"""
    val = env_value("SIXDIM_LLM_MODEL_REPORTS")
    return str(val or "1").strip().lower() not in ("0", "false", "off", "no")


_REPORTS_PROMPT = """你是期货研究员。请针对给定品种，整理近期国内期货公司（如中信期货、国泰君安期货、永安期货、南华期货、银河期货、方正中期等）公开发布的研究报告观点，聚焦基本面：供需、库存、开工、利润、进出口、政策与季节性。

要求：
- 只输出 JSON，不要任何解释。
- 每条观点包含机构名 firm、核心观点 title、日期 date（未知填空字符串）、链接 url（未知填空字符串）。
- 最多 6 条；若确实无法给出可靠观点，返回 {"reports": []}。
- 禁止编造机构名与具体日期；不确定就不写。

输出格式：
{"reports":[{"firm":"中信期货","title":"供需格局偏宽松，反弹高度有限","date":"2026-12-01","url":""}]}"""


def _model_reports(compact: Mapping[str, Any], timeout: float) -> List[Dict[str, str]]:
    """用模型额度直接产出研报观点（不依赖外部搜索接口）。失败时返回空列表。"""
    try:
        name = compact.get("product_name") or compact.get("product") or compact.get("symbol") or ""
        code = compact.get("symbol") or ""
        ask = "品种：" + str(name) + (f"（代码 {code}）" if code else "")
        text = chat(
            [
                {"role": "system", "content": _REPORTS_PROMPT},
                {"role": "user", "content": ask},
            ],
            temperature=0.3,
            max_tokens=1800,
            timeout=min(timeout, 60),
            search=False,
        )
        data = extract_json(text)
        if not isinstance(data, Mapping):
            return []
        return _clean_sources(data.get("reports"))
    except Exception:
        return []


def _prefetch_reports(compact: Mapping[str, Any], timeout: float) -> List[Dict[str, str]]:
    """判读前用联网检索预取一份研报观点（含库存/仓单角度），供 fundamental 与 inventory 共用。

    失败或无结果时返回空列表，不影响后续判读（判读中模型仍可再调工具检索）。
    """
    try:
        name = str(compact.get("product_name") or compact.get("product") or compact.get("symbol") or "").strip()
        if not name:
            return []
        endpoint = _search_endpoint()
        if not endpoint:
            return []
        queries = [f"{name} 期货 研报 观点 基本面", f"{name} 库存 仓单 社会库存"]
        merged: List[Dict[str, str]] = []
        seen = set()
        for q in queries:
            raw = _run_remote_search(q, endpoint)
            try:
                data = json.loads(raw)
            except Exception:
                continue
            items = data.get("results") if isinstance(data, Mapping) else None
            if not isinstance(items, list):
                continue
            for it in items:
                if not isinstance(it, Mapping):
                    continue
                title = str(it.get("title") or "").strip()
                content = str(it.get("content") or it.get("snippet") or "").strip()
                source = str(it.get("source") or it.get("site") or "").strip()
                date = str(it.get("date") or "").strip()
                url = str(it.get("url") or "").strip()
                key = (title[:60], source[:30])
                if key in seen or (not title and not content):
                    continue
                seen.add(key)
                item = {"firm": source[:40], "title": (title or content)[:120], "date": date[:20]}
                if content and content != title:
                    item["summary"] = content[:200]
                if url:
                    item["url"] = url[:300]
                merged.append(item)
                if len(merged) >= 8:
                    break
            if len(merged) >= 8:
                break
        return merged[:8]
    except Exception:
        return []


_SEARCH_TOOL_SCHEMA: Dict[str, Any] = {
    "type": "function",
    "function": {
        "name": "search_research_reports",
        "description": "联网搜索网页，用于检索国内期货公司（如中信期货、国泰君安期货、永安期货、南华期货、银河期货、方正中期等）针对指定期货品种的最新研报观点与基本面信息，返回标题、摘要、来源、日期与链接。可多次调用，建议分别检索“品种 研报 观点”“品种 供需 库存”“品种 政策 宏观”等不同角度。",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "检索关键词，如“螺纹钢 期货 研报 基本面 观点”"},
            },
            "required": ["query"],
        },
    },
}


def _web_search_provider() -> str:
    """网页搜索通道：auto（默认，未配 URL 时用免费源）/ bocha / tavily / off。"""
    val = str(env_value("SIXDIM_WEB_SEARCH") or "auto").strip().lower()
    return val or "auto"


def _web_search_enabled() -> bool:
    if _web_search_provider() == "off":
        return False
    val = env_value("SIXDIM_LLM_ENABLE_SEARCH")
    return str(val or "1").strip().lower() not in ("0", "false", "off", "no")


def _get_json(url: str, timeout: float = 20) -> Any:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", errors="replace"))


def _duckduckgo_search(query: str, count: int) -> List[Dict[str, str]]:
    """免费的 DuckDuckGo 搜索（无需 API Key）。"""
    data = _get_json(
        "https://api.duckduckgo.com/?q=" + urllib.parse.quote(query) +
        "&format=json&no_html=1&skip_disambig=1&kl=cn-zh"
    )
    out: List[Dict[str, str]] = []
    abstract = str(data.get("AbstractText") or "").strip()
    if abstract:
        out.append(
            {
                "title": str(data.get("Heading") or query)[:200],
                "content": abstract[:600],
                "source": str(data.get("AbstractSource") or "DuckDuckGo")[:60],
                "date": "",
                "url": str(data.get("AbstractURL") or "")[:300],
            }
        )
    for topic in data.get("RelatedTopics") or []:
        if len(out) >= count:
            break
        if not isinstance(topic, Mapping):
            continue
        text = str(topic.get("Text") or "").strip()
        if not text:
            continue
        out.append(
            {
                "title": text.split(" - ")[0][:200],
                "content": text[:600],
                "source": "DuckDuckGo",
                "date": "",
                "url": str(topic.get("FirstURL") or "")[:300],
            }
        )
    return out[:count]


def _bing_cn_search(query: str, count: int) -> List[Dict[str, str]]:
    """免费的 bing 中文站搜索（无需 API Key），解析 HTML 结果。"""
    url = "https://cn.bing.com/search?q=" + urllib.parse.quote(query) + "&ensearch=0"
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            "Accept-Language": "zh-CN,zh;q=0.9",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        html = resp.read().decode("utf-8", errors="replace")
    out: List[Dict[str, str]] = []
    for block in re.findall(r'<li class="b_algo".*?</li>', html, flags=re.S):
        m = re.search(r'<h2>.*?<a[^>]*href="([^"]+)"[^>]*>(.*?)</a>', block, flags=re.S)
        if not m:
            continue
        link = m.group(1)
        title = re.sub(r"<[^>]+>", "", m.group(2)).strip()
        if link.startswith("/"):
            link = "https://cn.bing.com" + link
        snippet = ""
        ms = re.search(r'<p[^>]*>(.*?)</p>', block, flags=re.S)
        if ms:
            snippet = re.sub(r"<[^>]+>", "", ms.group(1)).strip()
        if not title:
            continue
        out.append(
            {
                "title": title[:200],
                "content": snippet[:600],
                "source": "bing",
                "date": "",
                "url": link[:300],
            }
        )
        if len(out) >= count:
            break
    return out


def _free_web_search(query: str, count: int = 6) -> List[Dict[str, str]]:
    """先用 bing 中文站，不行再退 DuckDuckGo。"""
    for fn in (_bing_cn_search, _duckduckgo_search):
        try:
            items = fn(query, count)
            if items:
                return items
        except Exception:
            continue
    return []


def _run_search_tool(args: Mapping[str, Any]) -> str:
    """执行研报检索工具，返回规整后的 JSON 文本。

    通道优先级：
    1. 配置了 SIXDIM_SEARCH_URL → 调该检索接口（如博查）；
    2. 否则 → 用免费网页搜索（bing 中文站 / DuckDuckGo），模型自主多次查询。
    """
    query = str((args or {}).get("query") or "").strip()
    if not query:
        return json.dumps({"error": "检索关键词为空"}, ensure_ascii=False)
    endpoint = _search_endpoint()
    provider = _web_search_provider()
    if endpoint and provider != "free":
        return _run_remote_search(query, endpoint)
    items = _free_web_search(query)
    if not items:
        return json.dumps({"query": query, "results": [], "note": "免费搜索未返回结果"}, ensure_ascii=False)
    return json.dumps({"query": query, "results": items}, ensure_ascii=False)


_SEARCH_KEY_CURSOR = 0


def _search_keys() -> List[str]:
    """读取搜索 API key 池：SIXDIM_SEARCH_API_KEYS（逗号/换行分隔）优先，其次单个 SIXDIM_SEARCH_API_KEY。"""
    raw = str(env_value("SIXDIM_SEARCH_API_KEYS") or "")
    keys = [k.strip() for k in re.split(r"[,\s]+", raw) if k.strip()]
    if not keys:
        single = str(env_value("SIXDIM_SEARCH_API_KEY") or "").strip()
        if single:
            keys = [single]
    return keys


def _run_remote_search(query: str, endpoint: str) -> str:
    global _SEARCH_KEY_CURSOR
    payload: Dict[str, Any] = {"query": query}
    body_json = env_value("SIXDIM_SEARCH_BODY")
    count = env_value("SIXDIM_SEARCH_COUNT")
    is_tavily = "tavily" in endpoint.lower()
    is_exa = "exa.ai" in endpoint.lower()
    try:
        if body_json:
            extra = json.loads(body_json)
            if isinstance(extra, Mapping):
                payload.update(extra)
        if count:
            if is_exa:
                payload.setdefault("numResults", int(count))
            elif is_tavily:
                payload.setdefault("max_results", int(count))
            else:
                payload.setdefault("count", int(count))
    except Exception:
        pass
    keys = _search_keys()
    if not keys:
        keys = [""]
    # 从游标处开始依次尝试，遇额度/鉴权错误自动换下一个 key
    start = _SEARCH_KEY_CURSOR % len(keys)
    ordered = keys[start:] + keys[:start]
    last_err = ""
    for offset, key in enumerate(ordered):
        body = dict(payload)
        headers = {"Content-Type": "application/json"}
        if is_tavily:
            if key:
                body["api_key"] = key
            body.setdefault("search_depth", "basic")
            body.setdefault("max_results", 6)
        elif is_exa:
            if key:
                headers["x-api-key"] = key
            body.setdefault("type", "auto")
            body.setdefault("contents", {"text": {"maxCharacters": 1200}})
            body.setdefault("numResults", 6)
        elif key:
            headers["Authorization"] = f"Bearer {key}"
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", errors="replace")[:300]
            except Exception:
                pass
            last_err = f"HTTP {exc.code}: {detail}"
            # 额度耗尽 / 鉴权失败 / 限流 → 换下一个 key 重试
            if exc.code in (401, 402, 403, 429, 432) and len(ordered) > 1:
                continue
            return json.dumps({"error": f"检索接口 {last_err}"}, ensure_ascii=False)
        except Exception as exc:
            last_err = f"调用失败: {exc}"
            if len(ordered) > 1:
                continue
            return json.dumps({"error": f"检索接口 {last_err}"}, ensure_ascii=False)
        # 成功：把游标推进到本次使用的 key 的下一个
        _SEARCH_KEY_CURSOR = (start + offset + 1) % len(keys)
        return _normalize_search_result(raw, query)
    return json.dumps({"error": f"所有搜索 key 均失败: {last_err}"}, ensure_ascii=False)


def _normalize_search_result(raw: str, query: str) -> str:
    """把不同搜索接口的返回统一规整为 {query, results:[{title, content, source, date, url}]}。"""
    try:
        data = json.loads(raw)
    except Exception:
        return json.dumps({"query": query, "raw": raw[:2000]}, ensure_ascii=False)
    items: List[Any] = []
    if isinstance(data, Mapping):
        for key in ("results", "data", "items", "webPages", "value"):
            val = data.get(key)
            if isinstance(val, list) and val:
                items = val
                break
            if isinstance(val, Mapping):
                for sub in ("results", "value", "items"):
                    if isinstance(val.get(sub), list):
                        items = val[sub]
                        break
                if items:
                    break
    elif isinstance(data, list):
        items = data
    results: List[Dict[str, str]] = []
    for it in items[:6]:
        if not isinstance(it, Mapping):
            results.append({"title": str(it)[:200]})
            continue
        url = str(it.get("url") or it.get("link") or "")[:300]
        source = str(it.get("source") or it.get("site") or it.get("publisher") or it.get("siteName") or "")[:60]
        if not source and url:
            try:
                source = urllib.parse.urlparse(url).netloc[:60]
            except Exception:
                source = ""
        results.append(
            {
                "title": str(it.get("title") or it.get("name") or "")[:200],
                "content": str(it.get("content") or it.get("snippet") or it.get("summary") or it.get("text") or "")[:600],
                "source": source,
                "date": str(it.get("date") or it.get("published") or it.get("pubDate") or it.get("datePublished") or it.get("publishedDate") or "")[:20],
                "url": url,
            }
        )
    return json.dumps({"query": query, "results": results}, ensure_ascii=False)


def _message_tool_calls(message: Mapping[str, Any]) -> List[Dict[str, Any]]:
    raw = message.get("tool_calls") if isinstance(message, Mapping) else None
    return raw if isinstance(raw, list) else []


def chat(
    messages: List[Dict[str, str]],
    temperature: float = 0.2,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    timeout: float = DEFAULT_TIMEOUT_SEC,
    search: bool = False,
    max_rounds: int = 4,
) -> str:
    """调用 OpenAI 兼容模型；search=True 时以 function-calling 方式提供研报检索工具。

    主模型失败（接口报错 / 空内容 / 无 choices）时，按 SIXDIM_LLM_FALLBACK_MODELS
    配置的顺序自动降级重试。降级只发生在单次 chat 内部，调用方无感知。
    """
    chain = _candidate_configs()
    if not chain:
        raise LLMError("未配置维度评分模型（SIXDIM_LLM_* / OPENVLAB_LLM_*）")
    last_exc: Optional[BaseException] = None
    # 优先从上次成功的候选开始，避免主通道持续故障时每次都先撞一次超时；
    # 但每隔 FALLBACK_PROBE_SEC 强制回到主模型探一次，主通道恢复后能自动切回来。
    now = time.time()
    sticky = int(_MODEL_CURSOR.get("idx", 0)) % len(chain)
    probe_due = (sticky != 0) and (now - float(_MODEL_CURSOR.get("switched_at") or 0.0) >= FALLBACK_PROBE_SEC)
    start = 0 if probe_due else sticky
    order = chain[start:] + chain[:start]
    for pos, cfg in enumerate(order):
        try:
            text = _chat_once(
                cfg, messages,
                temperature=temperature,
                max_tokens=max_tokens,
                timeout=timeout,
                search=search,
                max_rounds=max_rounds,
            )
            new_idx = (start + pos) % len(chain)
            if new_idx != sticky:
                _MODEL_CURSOR["switched_at"] = time.time()
            _MODEL_CURSOR["idx"] = new_idx
            if start != 0 or pos > 0:
                _MODEL_CURSOR["fallback_hits"] = int(_MODEL_CURSOR.get("fallback_hits", 0)) + 1
            return text
        except Exception as exc:
            last_exc = exc
            if len(order) > 1:
                print(f"[sixdim_llm] 模型 {cfg.get('model')} 调用失败，尝试降级：{exc}")
            continue
    raise LLMError(f"所有候选模型均失败：{last_exc}")


def _chat_once(
    cfg: Dict[str, str],
    messages: List[Dict[str, str]],
    temperature: float,
    max_tokens: int,
    timeout: float,
    search: bool,
    max_rounds: int,
) -> str:
    """用指定的一份模型配置完成一次完整对话（含工具轮次）。"""
    use_tools = bool(search and _search_enabled())
    msgs: List[Dict[str, Any]] = [dict(m) for m in messages]
    for _ in range(max(1, max_rounds)):
        payload: Dict[str, Any] = {
            "model": cfg["model"],
            "messages": msgs,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        if use_tools:
            payload["tools"] = [_SEARCH_TOOL_SCHEMA]
            payload["tool_choice"] = "auto"
        body = _post_chat(payload, cfg, timeout)
        choices = body.get("choices") if isinstance(body, Mapping) else None
        if not choices:
            raise LLMError("模型返回无 choices")
        message = choices[0].get("message") or {}
        calls = _message_tool_calls(message)
        if not (use_tools and calls):
            return _message_text(message)
        # 模型发起工具调用：执行检索后回填结果，继续下一轮
        msgs.append(message)
        for call in calls:
            fn = (call or {}).get("function") or {}
            name = str(fn.get("name") or "")
            raw_args = fn.get("arguments") or "{}"
            try:
                args = json.loads(raw_args) if isinstance(raw_args, str) else (raw_args or {})
            except Exception:
                args = {}
            if name == "search_research_reports":
                content = _run_search_tool(args)
            else:
                content = json.dumps({"error": f"未知工具 {name}"}, ensure_ascii=False)
            msgs.append(
                {
                    "role": "tool",
                    "tool_call_id": str((call or {}).get("id") or ""),
                    "content": content,
                }
            )
    # 工具轮次耗尽：追加要求直接给出结论，并禁用工具调用，强制输出正文（推理模型需留足 token）
    msgs.append({"role": "user", "content": "请基于已检索到的研报信息，直接输出最终三个维度（fundamental/inventory/term_structure）的 JSON，不要继续调用工具。"})
    payload = {"model": cfg["model"], "messages": msgs, "temperature": temperature, "max_tokens": max_tokens}
    if use_tools:
        payload["tools"] = [_SEARCH_TOOL_SCHEMA]
        payload["tool_choice"] = "none"
    body = _post_chat(payload, cfg, timeout)
    choices = body.get("choices") if isinstance(body, Mapping) else None
    if not choices:
        raise LLMError("模型返回无 choices")
    return _message_text(choices[0].get("message") or {})


def _post_chat(payload: Dict[str, Any], cfg: Dict[str, str], timeout: float) -> Any:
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
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        raise LLMError(f"模型接口 HTTP {exc.code}: {detail}") from exc
    except Exception as exc:
        raise LLMError(f"模型接口调用失败: {exc}") from exc


def _message_text(message: Mapping[str, Any]) -> str:
    content = message.get("content")
    if isinstance(content, list):
        content = "".join(str(part.get("text") or "") for part in content if isinstance(part, Mapping))
    text = str(content or "").strip()
    if text:
        return text
    # 推理模型（如 hy4flash）会把思考放在 reasoning_content；正文为空且未发起工具调用时，
    # 若思考内容里已有结论，尝试兜底使用，避免误判为“空内容”。
    reasoning = str(message.get("reasoning_content") or "").strip()
    if message.get("tool_calls"):
        raise LLMError("模型仅返回工具调用，未给出正文内容")
    if reasoning:
        raise LLMError("模型仅返回思考过程（max_tokens 可能不足），未输出正文")
    raise LLMError("模型返回空内容")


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

    wh = ctx.get("warehouse") or {}
    if wh:
        out["warehouse"] = {
            k: wh.get(k)
            for k in ("product_name", "source", "latest", "week_change", "increaseNumber", "increaseRatio", "trading_day", "asof", "type")
            if wh.get(k) is not None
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
    reports = ctx.get("research_reports")
    if reports:
        out["research_reports"] = reports
    status_map = ctx.get("context_status")
    if isinstance(status_map, Mapping) and status_map:
        out["context_available"] = dict(status_map)
    return out


_SYSTEM_PROMPT = """你是大宗商品期货的三维评分引擎。请基于给定的量化数据，对三个维度分别给出 -1 到 +1 的分数与依据。你可调用 search_research_reports 工具联网检索期货公司研报，请务必用于 fundamental 维度的研报观点收集。

三个维度：
1. fundamental 基本面：**必须基于各期货公司最新研报观点**（如中信期货、国泰君安期货、永安期货、南华期货、银河期货、方正中期等，优先最近 30 天），综合这些机构对供需、库存、政策、季节性、宏观的判断得出方向。若上下文提供了 research_reports，则以其为研报依据；若开启了 search_research_reports 工具则先检索再判断；evidence 写明引用来源。
2. inventory 库存仓单：累库偏空、去库偏多。优先用上下文的 warehouse（仓单存量/周变化/单日变化）判断；**若 warehouse 缺失或无有效数值，则从 research_reports（各期货公司研报）中提取与库存/仓单相关的观点（如“冷库库存创同期新高”“社会库存去化”“仓单大幅增加”等）作为替代依据给出方向**，evidence 注明来自研报；若研报也未提及库存，才判为缺失。
3. term_structure 期限结构：分析整条远期曲线（近端主力/次月、中段远月、近月与最远月整体斜率），backwardation 偏多 / contango 偏空，注意曲线形态是否单调倾斜或局部背离；临近交割（散户无法参与）或持仓极低的月份已剔除，不应据此判断流动性差。

要求：
- 分数区间 [-1, 1]，0 表示中性；|score| >= 0.3 才算给出方向。
- 数据缺失（null 或未提供）的维度，score 置为 null，并在 evidence 写明缺失原因，禁止编造数值。
- fundamental 维度：若检索到期货公司研报观点，参考其方向与理由后给出评分，并在 `sources` 中列出引用来源（机构名、观点标题或要点、发布日期）；若检索不到任何研报，score 置为 null 且 `sources` 为空数组，禁止编造机构与观点。
- 预测价格抽取：当研报中有明确的机构预测价/运行区间/目标位（如“运行区间2900-3100”“上方压力位3200”“目标价看至XX”“预计XX-XX”）时，在该条 source 里附带 `"range":[low, high]`（数值型，low<high，单位同品种报价）。**只有研报明确给出了数字才写**；研报只有定性方向（如“偏弱震荡”“承压”）时不要写 range，也不要自行推算或编造。没有机构给出区间时不输出 `price_forecast`。
- evidence 用中文，一句话讲清判断依据，引用具体数值或机构观点。
- 只输出这三个维度，不要输出 trend / position / options 等其他维度。
- 只输出 JSON，不要输出任何解释或 markdown。

输出格式：
{"dims":{"fundamental":{"score":...,"evidence":"...","sources":[{"firm":"南华期货","title":"观点标题或要点","date":"2026-12-01","range":[2900,3100]}],"price_forecast":{"low":2900,"high":3100,"basis":"南华期货"}},"inventory":{"score":...,"evidence":"..."},"term_structure":{"score":...,"evidence":"..."}},"summary":"一句话总体判断"}"""


def _clean_range(raw: Any) -> Optional[List[float]]:
    """规整研报里的预测区间：接受 [low, high] / "2900-3100" / {"low":..,"high":..}。

    返回 [low, high]（保留两位小数，low < high）；无效/单值/颠倒时返回 None。
    只做格式校验不猜数值，模型没给就返回空，禁止补造。
    """
    low = high = None
    if isinstance(raw, Mapping):
        low, high = raw.get("low"), raw.get("high")
    elif isinstance(raw, (list, tuple)) and len(raw) >= 2:
        low, high = raw[0], raw[1]
    elif isinstance(raw, str):
        # 先按常见分隔符切分（2900-3100 / 2900~3100 / 2900至3100），避免把连字符误当负号
        parts = re.split(r"[-~～至到,，/]+", raw)
        nums = [p.strip() for p in parts if re.fullmatch(r"\d+(?:\.\d+)?", (p or "").strip())]
        if len(nums) >= 2:
            low, high = nums[0], nums[1]
    try:
        lo = float(low)
        hi = float(high)
    except (TypeError, ValueError):
        return None
    if lo != lo or hi != hi or lo <= 0 or hi <= 0:
        return None
    if lo > hi:
        lo, hi = hi, lo
    if lo == hi:
        return None
    # 区间过宽视为异常（>5 倍价差），不采纳
    if hi > lo * 5:
        return None
    return [round(lo, 2), round(hi, 2)]


def _clean_sources(raw: Any) -> List[Dict[str, Any]]:
    """规整模型返回的研报来源列表，最多保留 5 条，缺字段的丢弃。

    每条可携带预测区间 range=[low, high]（来自研报中的运行区间/目标价表述）。
    """
    if not isinstance(raw, list):
        return []
    out: List[Dict[str, Any]] = []
    for entry in raw:
        if isinstance(entry, Mapping):
            firm = str(entry.get("firm") or entry.get("source") or "").strip()
            title = str(entry.get("title") or entry.get("point") or "").strip()
            date = str(entry.get("date") or "").strip()
            url = str(entry.get("url") or "").strip()
            raw_range = entry.get("range") if entry.get("range") is not None else entry.get("price_range")
        else:
            firm, title, date, url = "", str(entry or "").strip(), "", ""
            raw_range = None
        if not firm and not title:
            continue
        item: Dict[str, Any] = {"firm": firm[:40], "title": title[:120], "date": date[:20]}
        if url:
            item["url"] = url[:300]
        rng = _clean_range(raw_range)
        if rng:
            item["range"] = rng
        out.append(item)
        if len(out) >= 5:
            break
    return out


def _clean_forecast(sources: List[Mapping[str, Any]], raw: Any = None) -> Optional[Dict[str, Any]]:
    """汇总研报预测区间：优先用模型给的 price_forecast，再从 sources 的区间兜底合成。

    返回 {"low": min, "high": max, "firms": 来源机构列表} 或 None（无任何区间）。
    """
    pairs: List[List[float]] = []
    firms: List[str] = []
    for s in sources or []:
        if not isinstance(s, Mapping):
            continue
        rng = _clean_range(s.get("range"))
        if rng:
            pairs.append(rng)
            firm = str(s.get("firm") or s.get("title") or "").strip()
            if firm and firm not in firms:
                firms.append(firm)
    if not pairs and isinstance(raw, Mapping):
        rng = _clean_range(raw)
        if rng:
            pairs.append(rng)
            firm = str(raw.get("basis") or raw.get("firm") or "").strip()
            if firm:
                firms.append(firm)
    if not pairs:
        return None
    low = min(p[0] for p in pairs)
    high = max(p[1] for p in pairs)
    return {"low": round(low, 2), "high": round(high, 2), "firms": firms[:5]}


def analyze(ctx: Mapping[str, Any], timeout: float = DEFAULT_TIMEOUT_SEC) -> Dict[str, Any]:
    """调用大模型判读三个维度，返回 {"dims": {...}, "summary": str, "model": str}。

    优先级：
    1. 配置了 SIXDIM_SEARCH_URL → 模型通过 tools 调用研报检索；
    2. 未配置 → 用模型额度先整理一份研报观点（fundamental 参考），再判读三个维度。
    """
    compact = _compact_context(ctx)
    # 判读前先预取一份研报观点，供 fundamental 与 inventory（库存仓单缺失时）共用。
    # 优先用联网检索（Exa 等）；未配置检索接口时用模型额度整理。
    if not isinstance(compact.get("research_reports"), list) or not compact.get("research_reports"):
        reports: list = []
        if _search_enabled():
            try:
                reports = _prefetch_reports(compact, timeout)
            except Exception:
                reports = []
        if not reports and _model_reports_enabled():
            reports = _model_reports(compact, timeout) or []
        if reports:
            compact["research_reports"] = reports
    user_prompt = "品种数据如下（JSON）：\n" + json.dumps(compact, ensure_ascii=False, default=str)
    text = chat(
        [
            {"role": "system", "content": _SYSTEM_PROMPT},
            {"role": "user", "content": user_prompt},
        ],
        temperature=0.2,
        max_tokens=max(DEFAULT_MAX_TOKENS, 4096),
        timeout=timeout,
        search=True,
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
        item: Dict[str, Any] = {
            "score": score_val,
            "evidence": str(val.get("evidence") or "").strip()[:400],
        }
        # 基本面维度：解析模型引用的期货公司研报来源与预测区间
        if str(key) == "fundamental":
            sources = _clean_sources(val.get("sources"))
            if sources:
                item["sources"] = sources
            forecast = _clean_forecast(sources, val.get("price_forecast"))
            if forecast:
                item["price_forecast"] = forecast
        clean[str(key)] = item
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
            if key == "fundamental":
                sources = _clean_sources(upd.get("sources"))
                if sources:
                    item["sources"] = sources
                forecast = _clean_forecast(sources, upd.get("price_forecast"))
                if forecast:
                    item["price_forecast"] = forecast
        merged[key] = item
    return merged
