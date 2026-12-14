import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import queue
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from fastapi import APIRouter, FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request
from starlette.responses import RedirectResponse, Response


import sixdim_llm
import sixdim_score
from tq_proxy import TqApi, TqAuth, configure_outbound_proxy
from indicators import candles_from_ohlcv, compute_volume_profile_range, cvd_oscillator, open_interest_flow
from symbol_resolver import resolve_main_underlying, resolve_secondary_underlying, resolve_underlying
from tq_service import SubKey, TqKlineService
try:
    from gex_core import fetch_snapshot, warm_snapshot_context, resolve_option_underlying
    GEX_CORE_IMPORT_ERROR = None
except Exception as _gex_exc:
    fetch_snapshot = None
    warm_snapshot_context = None
    resolve_option_underlying = None
    GEX_CORE_IMPORT_ERROR = str(_gex_exc)
try:
    from feishu_webhook import send_text as feishu_send_text, send_card as feishu_send_card
except Exception:
    feishu_send_text = None
    feishu_send_card = None


from app.core.config import GEX_REGIME_DISK_CACHE_DIR, INTERVAL_TO_BAR_SECONDS, _GEX_REGIME_ANALYSIS_TTL_SEC, _GEX_REGIME_DISK_MAX_FILES, _GEX_REGIME_DISK_RETENTION_SEC

def _gex_regime_ttl_sec(interval: str) -> float:
    """分析缓存有效期跟随图表周期：1d→1天、1h→1小时、15m→15分钟、1w→7天。
    新 K 线由前端在 cache_key 里带上 lastBarTime 自动换 key 重算，不受 TTL 阻挡。"""
    itv = str(interval or "").strip().lower()
    if itv == "1w":
        return 7 * 86400.0
    if itv == "2h":
        return 2 * 3600.0
    secs = INTERVAL_TO_BAR_SECONDS.get(itv)
    if not secs:
        return float(_GEX_REGIME_ANALYSIS_TTL_SEC)
    return float(max(60, int(secs)))


def _gex_regime_cache_path(cache_key: str) -> Path:
    """与项目其它落盘缓存同风格：可读前缀 + 完整 key 的 sha1 摘要，避免超长文件名与冲突。"""
    digest = hashlib.sha1(cache_key.encode("utf-8")).hexdigest()[:16]
    head = re.sub(r"[^A-Za-z0-9_.-]+", "_", cache_key[:40])
    return GEX_REGIME_DISK_CACHE_DIR / f"{head}__{digest}.json"


def _gex_regime_prune_disk() -> None:
    """按 mtime 清理超期文件并限制总数；写入路径的 tmp 后缀不会被 glob('*.json') 命中。"""
    try:
        if not GEX_REGIME_DISK_CACHE_DIR.exists():
            return
        expire_before = time.time() - _GEX_REGIME_DISK_RETENTION_SEC
        files = []
        for fp in GEX_REGIME_DISK_CACHE_DIR.glob("*.json"):
            try:
                mt = fp.stat().st_mtime
                if mt < expire_before:
                    fp.unlink(missing_ok=True)
                else:
                    files.append((mt, fp))
            except Exception:
                continue
        if len(files) > _GEX_REGIME_DISK_MAX_FILES:
            files.sort(key=lambda x: x[0])
            for _, fp in files[:len(files) - _GEX_REGIME_DISK_MAX_FILES]:
                try:
                    fp.unlink(missing_ok=True)
                except Exception:
                    pass
    except Exception:
        pass


def _gex_regime_bar_start_sec(cache_key: str) -> float:
    """从 cache_key（resolved|interval|gex_sig|lastBarTime）里取结论所属 K 线的起始秒。"""
    try:
        parts = str(cache_key).split("|")
        lb = float(parts[-1] if parts else "")
        return lb / 1000.0 if lb > 1e11 else lb
    except Exception:
        return 0.0


def _gex_regime_expire_at(cache_key: str, written_t: float, ttl: float) -> float:
    """兜底失效时刻：写入时刻 + 周期长度。

    正常情况下结论的有效性由 cache_key 里的 lastBarTime 决定（同一根 K 线永远命中，
    出新 K 线自动换 key 重算），这个时间兜底只在 key 里拿不到 K 线时间时才会用到，
    避免脏数据把一条结论永久留存。与前端 `regimeEntryExpireAt` 保持同一口径。
    """
    if _gex_regime_bar_start_sec(cache_key) > 0:
        return float("inf")
    return float(written_t or 0.0) + float(ttl)


def _gex_regime_cache_get(cache_key: str, ttl: float) -> Optional[Dict[str, object]]:
    """读取落盘结论；判定过期时顺手删除文件。

    有效性口径：按 K 线判活 —— cache_key 的第四段就是 lastBarTime，同一根 K 线内的
    结论一直可用（第 4 分钟算出的 5m 结论，第 5 分钟仍然命中；第 6 分钟因为出了新 K 线，
    key 变了，自然会重新计算）。不按分钟计时淘汰结论。
    """
    fp = _gex_regime_cache_path(cache_key)
    try:
        if not fp.exists():
            return None
        entry = json.loads(fp.read_text(encoding="utf-8") or "{}")
        t = float(entry.get("t") or 0.0)
        result = entry.get("result")
        if t <= 0 or not isinstance(result, dict):
            return None
        # 兼容旧缓存：结果里还没有 generated_at 时，用落盘时刻（t）作为分析时间
        if not result.get("generated_at"):
            result = dict(result)
            result["generated_at"] = datetime.fromtimestamp(t).strftime("%Y-%m-%d %H:%M")
        if time.time() >= _gex_regime_expire_at(cache_key, t, ttl):
            try:
                fp.unlink(missing_ok=True)
            except Exception:
                pass
            return None
        return dict(result)
    except Exception:
        return None


def _gex_regime_cache_get_any_for_bar(resolved: str, interval: str, last_bar_time: str) -> Optional[Dict[str, object]]:
    """兼容旧 key 格式：精确 key 未命中时，按「合约 + 周期 + 同一根 K 线」找回已有结论。

    旧版本的 key 第三段是 GEX quote_time（盘中每几秒变），新版本改为 has/none。
    升级后立刻用手机打开时，电脑上刚测的那份结论还挂在旧 key 下，直接按精确 key 查
    会扑空、又要重算一次。这里扫描同合约同周期的文件，用结果里的 quote_time 还原旧 key
    并核对文件摘要，确认是同一根 K 线的结论就复用。只在未命中时执行，不影响正常命中路径。
    """
    try:
        if not GEX_REGIME_DISK_CACHE_DIR.exists() or not str(last_bar_time or ""):
            return None
        for fp in GEX_REGIME_DISK_CACHE_DIR.glob("*.json"):
            try:
                entry = json.loads(fp.read_text(encoding="utf-8") or "{}")
            except Exception:
                continue
            if (str(entry.get("symbol") or "") != str(resolved)
                    or str(entry.get("interval") or "") != str(interval)):
                continue
            result = entry.get("result")
            if not isinstance(result, dict) or not result.get("ok"):
                continue
            qt = str(result.get("quote_time") or "")
            sigs = ([qt] if qt else []) + ["has", "none"]
            for sig in sigs:
                candidate = "|".join([str(resolved), str(interval), sig, str(last_bar_time)])
                if _gex_regime_cache_path(candidate) != fp:
                    continue
                out = dict(result)
                if not out.get("generated_at"):
                    t = float(entry.get("t") or 0.0)
                    out["generated_at"] = datetime.fromtimestamp(t).strftime("%Y-%m-%d %H:%M")
                return out
    except Exception:
        pass
    return None


def _gex_regime_cache_put(cache_key: str, ttl: float, interval: str, symbol: str,
                          result: Dict[str, object]) -> None:
    """原子写入（tmp + replace），t 取实际完成时间，并顺带做一次磁盘清理。"""
    try:
        GEX_REGIME_DISK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fp = _gex_regime_cache_path(cache_key)
        tmp = fp.with_suffix(fp.suffix + ".tmp")
        tmp.write_text(json.dumps({
            "t": time.time(), "ttl": float(ttl), "interval": interval,
            "symbol": symbol, "result": result,
        }, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp.replace(fp)
        _gex_regime_prune_disk()
    except Exception:
        pass


def _gex_regime_prompt(payload: Dict[str, object], gex: Dict[str, object], sixdim: Optional[Dict[str, object]], interval: str = "1h", brief: bool = False) -> str:
    """把持仓分布摘要 + 期权 GEX + 六维基本面拼成一段给模型的分析指令。

    brief=True 输出精简 schema（只含结论与关键价位），用于首屏快速出线。
    brief=False 输出完整 schema 中的 detail 单字段，用于用户点开卡片后按需拉取长文。
    """
    pos = payload.get("position") if isinstance(payload.get("position"), dict) else {}
    bars = payload.get("bars") if isinstance(payload.get("bars"), list) else []
    oi_change = payload.get("oiChange") if isinstance(payload.get("oiChange"), list) else []
    oi_change_summary = str(payload.get("oiChangeSummary") or "")
    vol = payload.get("volatility") if isinstance(payload.get("volatility"), dict) else {}
    vol_summary = str(payload.get("volatilitySummary") or "")

    def fnum(v, digits=1):
        try:
            return f"{float(v):.{digits}f}"
        except Exception:
            return "--"

    itv_label_map = {
        "1m": "1分钟", "2m": "2分钟", "5m": "5分钟", "15m": "15分钟", "30m": "30分钟",
        "1h": "1小时", "2h": "2小时", "4h": "4小时", "1d": "日线", "1w": "周线",
    }
    itv_label = itv_label_map.get(str(interval).strip().lower(), str(interval).strip() or "1小时")

    lines: List[str] = []
    lines.append("你是一位期货期权量化分析师。请基于下面五块数据，给出一段严谨、可执行的中文研判。")
    lines.append(f"【分析周期】当前图表为 {itv_label}（{interval}）。持仓分布、持仓均价线、逐根K线价仓、持仓变化柱均基于此周期；")
    lines.append("请严格按该周期口径解读——例如 15m 的「近日」应理解为「近几根15分钟K线」，不可当作日线级别的趋势；结论的时间尺度也要与该周期匹配。")
    lines.append("注意：期权 GEX、波动率/偏度、六维基本面都是基于标的现价/最新评级的快照，不随图表周期变化，不要把它们当成该周期的序列数据。")
    lines.append("要求：结论先行；明确区分「已经确认的事实」与「需要等待确认的推断」；给出关键价位；必须提示失效条件；不要杜撰数据。")
    lines.append("")
    lines.append("【一、持仓分布（来自图上多空持仓柱与均价线）】")
    lines.append("字段口径（请务必按此理解，勿按字面望文生义）：")
    lines.append("- 持仓峰值价(黄线)：当前可见K线范围内，把每根K线的持仓变化量|ΔOI|按价格分桶累积后，最厚那个桶的中心价。多空都算、不分开仓还是平仓；既不是成交量密集区(POC)，也不代表筹码成本或套牢盘。它只说明该价位持仓变动最剧烈。")
    lines.append("- 多头均价(绿线)/空头均价(红线)：按K线涨跌方向（阳线记多、阴线记空）对持仓变化量加权得到的成本重心；不是成交量加权均价(VWAP)，也不是持仓成本价。")
    lines.append("- nature 标签(多头增仓/减仓、空头增仓/减仓)：由「K线涨跌方向 + 持仓增减符号」推断出的定性标签，不是逐笔成交直接观测到的主动开平方向，仅供参考，不等于主力真实意图。")
    lines.append(f"- 当前价：{fnum(pos.get('price'))}")
    lines.append(f"- 多头均价(绿线)：{fnum(pos.get('longAvg'))}；空头均价(红线)：{fnum(pos.get('shortAvg'))}")
    lines.append(f"- 持仓峰值价(黄线)：{fnum(pos.get('peak'))}；相对现价位置：{pos.get('peakSide', '--')}（仅为相对位置，是否构成压力/支撑请结合其他维度自行判断）")
    lines.append(f"- 价格相对均价位置：{pos.get('regime', '--')}")
    if pos.get("multiDay"):
        lines.append(f"- 近日价仓变化：{pos.get('multiDay')}")
    if bars:
        lines.append("- 近几根K线(日期/收盘/涨跌%/持仓/仓差)：")
        for b in bars[-6:]:
            if isinstance(b, dict):
                lines.append(
                    f"  {b.get('date', '--')} / {fnum(b.get('close'))} / {fnum(b.get('chg'), 2)}% / "
                    f"{fnum(b.get('oi'), 0)} / {fnum(b.get('dOI'), 0)} ({b.get('nature', '--')})"
                )
    if oi_change or oi_change_summary:
        lines.append("- K线下方总持仓变化柱（逐笔口径，蓝=多头主导、红=空头主导；向上增仓、向下减仓）：")
        if oi_change_summary:
            lines.append(f"  汇总：{oi_change_summary}")
        for h in oi_change[-6:]:
            if isinstance(h, dict):
                lines.append(f"  {h.get('date', '--')} / 净仓差 {fnum(h.get('dOI'), 0)} / {h.get('nature', '--')}")
        lines.append("  请结合净仓差与价仓关系自行判断空头回补(空头减仓)、多头离场(多头减仓)、多空谁在主动增仓；上方 nature 标签为推断值，勿直接当作已确认事实复述。")
    lines.append("")
    lines.append("【二、期权 GEX 信息】")
    if gex:
        lines.append(f"- 标的现价：{fnum(gex.get('spot_price'))}；报价时间：{gex.get('quote_time', '--')}")
        lines.append(f"- 净GEX：{fnum(gex.get('estimated_net_gex'), 0)}；方向：{gex.get('estimated_net_sign', '--')}；等级：{gex.get('net_level', '--')}/{gex.get('net_tag', '--')}")
        lines.append(f"- 总GEX：{fnum(gex.get('total_gex'), 0)}；净偏向：{gex.get('net_bias', '--')}；估算方式：{gex.get('net_mode_label', '--')}")
        gf = gex.get("gamma_flip") or {}
        ngf = gex.get("net_gamma_flip") or {}
        lines.append(f"- Gamma翻转位：{fnum(gf.get('strike'))}；净Gamma翻转位：{fnum(ngf.get('strike'))}")
        gl = gex.get("gamma_levels") or {}
        zg = (gl.get("zero_gamma") or {}) if isinstance(gl, dict) else {}
        if zg.get("strike") is not None:
            lines.append(f"- 零Gamma位：{fnum(zg.get('strike'))}（{zg.get('method', '--')}/{zg.get('tier', '--')}）；到期：{gl.get('expiry_date', '--')}")
        mp = gex.get("max_pain")
        if mp is not None:
            lines.append(f"- 最大痛点(Max Pain)：{fnum(mp)}")
        cw0 = gex.get("closest_wall") or {}
        if cw0.get("strike") is not None:
            lines.append(f"- 离现价最近的墙：{fnum(cw0.get('strike'))}（距现价 {fnum(cw0.get('distance_to_spot'), 0)}，GEX {fnum(cw0.get('gex'), 0)}）")
        pcr = gex.get("oi_pcr") or {}
        lines.append(f"- 持仓PCR：{fnum(pcr.get('value'), 2)}（Call {fnum(pcr.get('call_open_interest'), 0)} / Put {fnum(pcr.get('put_open_interest'), 0)}）")
        cw = gex.get("strongest_call_wall") or {}
        pw = gex.get("strongest_put_wall") or {}
        lines.append(f"- 最强Call墙：{fnum(cw.get('strike'))}（GEX {fnum(cw.get('gex'), 0)}）；最强Put墙：{fnum(pw.get('strike'))}（GEX {fnum(pw.get('gex'), 0)}）")
        topc = (gex.get("top_call_walls") or [])[:3]
        topp = (gex.get("top_put_walls") or [])[:3]
        lines.append("- 主要Call墙：" + ", ".join(f"{fnum(x.get('strike'))}" for x in topc if isinstance(x, dict)))
        lines.append("- 主要Put墙：" + ", ".join(f"{fnum(x.get('strike'))}" for x in topp if isinstance(x, dict)))
    else:
        lines.append("- 期权数据暂不可用，请只基于持仓分布分析，并注明缺少期权维度。")
    lines.append("")
    lines.append("【三、六维基本面（若提供，快照口径）】")
    if sixdim:
        dims = sixdim.get("dims") or {}
        if sixdim.get("total") is not None or sixdim.get("bias"):
            lines.append(f"- 综合评分：{fnum(sixdim.get('total'), 2)}；倾向：{sixdim.get('bias', '--')}")
        dim_labels = {
            "trend": "趋势", "term_structure": "期限结构", "position": "持仓",
            "inventory": "库存仓单", "options": "期权情绪", "fundamental": "基本面",
        }
        for key, label in dim_labels.items():
            d = (dims.get(key) or {}) if isinstance(dims, dict) else {}
            txt = d.get("desc") or d.get("evidence")
            if txt:
                sig = d.get("label") or d.get("signal_code") or "--"
                lines.append(f"- {label}({sig}, 分 {fnum(d.get('score'), 2)}): {txt}")
    else:
        lines.append("- 六维基本面暂不可用。")
    lines.append("")
    lines.append("【四、波动率与偏度（快照口径）】")
    if vol or vol_summary:
        if vol_summary:
            lines.append(f"- {vol_summary}")
        else:
            lines.append(f"- 平值隐波：{fnum(vol.get('atmv'), 2)}；隐波历史分位：{fnum(vol.get('atmvPct'), 1)}%；RV22：{fnum(vol.get('rv22'), 2)}")
            lines.append(f"- 偏度：{fnum(vol.get('skew'), 2)}；偏度历史分位：{fnum(vol.get('skewPct'), 1)}%")
        lines.append("  请据此判断：波动率是拥挤还是低迷、IV 相对 RV 是溢价还是折价、Gamma 对冲效应会被放大还是抑制、是否存在波动率挤压或卖方占优的环境；")
        lines.append("  波动率与偏度只描述「环境与幅度」，不要单独当作方向信号，须与 GEX 墙位和持仓变化柱结合使用。")
    else:
        lines.append("- 波动率/偏度数据暂不可用，请勿杜撰相关判断。")
    lines.append("")
    if brief:
        # 精简模式（首屏关键位）：只要求结论与价位，不产出 detail 长文。
        # 本地推理服务的耗时几乎与输出 token 数成正比——一次调用若要写 300-500 字解读
        # 要 30 秒左右，而图上画线只需要 resistances/supports 这几个数字。
        # 因此首屏走这条精简 schema（约 2-4 秒返回），详细解读等用户点击后再单独取。
        lines.append("请输出严格的 JSON（不要 markdown 代码块，不要多余文字），字段：")
        lines.append('{"tone":"long|short|range|neutral","title":"不超过14字的结论标题","sub":"80字以内的核心依据","keyLevels":"关键价位一句话","resistances":[上方阻力价位数字数组,最多3个,升序],"supports":[下方支撑价位数字数组,最多3个,降序]}')
        lines.append("本次只需结论与价位，不要输出 detail 长文；sub 与 keyLevels 合计控制在 120 字以内。")
    else:
        # 完整模式（详细解读，用户点开卡片时按需生成）
        lines.append("请输出严格的 JSON（不要 markdown 代码块，不要多余文字），字段：")
        lines.append('{"detail":"分段分析：先给持仓分布解读，接着解读K线下方持仓变化柱(点明空头回补/多头离场/谁在主动增仓)，再给期权GEX解读(含最大痛点/最近墙/零Gamma位)，然后解读波动率与偏度环境及其对Gamma效应强弱的影响，最后给关键价位与失效条件，300-500字"}')
        lines.append("本次只需输出 detail 一个字段，不要重复输出 tone/title/sub/keyLevels/resistances/supports。")
    lines.append('resistances/supports 必须是纯数字数组（如 [5600, 5666.8]），只填确实可信的关键价位，不要填不确定的；没有就填空数组 []。这两个数组会被直接画到图表上，务必与 keyLevels 中提到的价位一致。')
    lines.append('若你判断持仓峰值价构成有效压力/支撑，请把它纳入对应的 resistances/supports 并在 detail 说明理由；它与期权关键位(最大痛点/Gamma翻转/最强墙)同等对待，不要遗漏。')
    return "\n".join(lines)

