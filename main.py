"""GEX Chart Terminal - application entry.

项目分层见 app/：core（配置/状态/认证）、services（业务逻辑）、api（路由）。
"""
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

from app.core import config  # noqa: F401 -- 必须先导入以加载 .env
from app.core.security import StaticCacheMiddleware, auth_middleware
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

from app.services import stream as stream_svc  # noqa: F401
from app.core.config import IV_DAILY_ONLY
from app.services.favorites import _bootstrap_main_pool_from_disk, _flush_watch_hits, _load_favorites, _load_main_pool
from app.services.gex import _start_gex_background_thread, _start_gex_hit_monitor, _stop_gex_background_thread, _stop_gex_hit_monitor
from app.services.options import _openvlab_ctamap_snapshot_load
from app.services.seat import _SEAT_RANKING_SERVICE
from app.services.sixdim import _sixdim_auto_targets, _sixdim_backfill_vol_metrics, _sixdim_cache_load, _sixdim_warm_series, _start_sixdim_auto_thread, _stop_sixdim_auto_thread
from app.services.stream import hub, svc
from app.api import system as api_system_mod
from app.api import market as api_market_mod
from app.api import gex as api_gex_mod
from app.api import sixdim as api_sixdim_mod
from app.api import seat as api_seat_mod
from app.api import volatility as api_volatility_mod
from app.api import favorites as api_favorites_mod
from app.api import stream as api_stream_mod

# 向后兼容导出：tools/ 与 tests/ 下的脚本历史上直接引用 main.XXX。
# 分层重构后这些符号下沉到各子模块，这里保留别名，避免外部脚本失效。
from app.core.config import AUTH_COOKIE_MAX_AGE_SEC, GEX_ENTRY_MIN_SCORE
from app.core.security import _auth_token, _cookie_ok
from app.services.market import compute_series
from app.services.options import _openvlab_source_resolution_param, _parse_openvlab_time_to_epoch_sec
from app.services.gex import _score_wall_entry

@asynccontextmanager
async def lifespan(_: FastAPI):
    # uvicorn 的 dictConfig 会重建日志配置，这里重新压低第三方 DEBUG 洪水
    config.apply_log_level_policy()
    _bootstrap_main_pool_from_disk()
    _start_gex_background_thread()
    _start_gex_hit_monitor()
    _sixdim_cache_load()
    # 恢复当天 ctamap 快照：进程重启后不必再向 OpenVLab 请求一次隐波分位
    if IV_DAILY_ONLY:
        _openvlab_ctamap_snapshot_load()
    _start_sixdim_auto_thread()
    # 启动后先补齐隐波分位：老缓存没有 vol_metrics，等第一轮算分太慢，这里一次 ctamap 全补
    threading.Thread(
        target=lambda: _sixdim_backfill_vol_metrics(_sixdim_auto_targets()),
        name="sixdim-iv-backfill",
        daemon=True,
    ).start()
    # 启动 ws 推送循环（K 线增量推送），否则前端订阅后收不到实时更新
    await hub.start()
    # 天勤登录 + 建连需十几秒到几十秒，启动即预热，避免首个切换请求干等超时
    try:
        svc.prewarm()
    except Exception:
        pass
    # 自选品种先订阅日线让行情连接就绪，再解析合约预热 GEX
    try:
        threading.Thread(
            target=_sixdim_warm_series,
            args=(list(_load_favorites()),),
            name="sixdim-series-prewarm",
            daemon=True,
        ).start()
    except Exception:
        pass
    # 后端完全启动后再预热主力池，避免与启动初始化抢天勤连接
    threading.Thread(
        target=lambda: (
            time.sleep(45),
            _sixdim_warm_series(list(_load_main_pool())),
        ),
        name="sixdim-pool-prewarm",
        daemon=True,
    ).start()
    yield
    await hub.stop()
    _stop_sixdim_auto_thread()
    _stop_gex_background_thread()
    _stop_gex_hit_monitor()
    _SEAT_RANKING_SERVICE.close()
    svc.close()
    # 自选访问计数有合并写盘（每秒一次），退出前兜底落盘，避免丢掉最后一秒的点击
    try:
        _flush_watch_hits()
    except Exception:
        pass


app = FastAPI(lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1024)
app.add_middleware(StaticCacheMiddleware)
app.middleware("http")(auth_middleware)
app.include_router(api_system_mod.router)
app.include_router(api_market_mod.router)
app.include_router(api_gex_mod.router)
app.include_router(api_sixdim_mod.router)
app.include_router(api_seat_mod.router)
app.include_router(api_volatility_mod.router)
app.include_router(api_favorites_mod.router)
app.include_router(api_stream_mod.router)


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8012"))
    # 日志默认安静：访问日志可由 ACCESS_LOG=1 打开；级别由 LOG_LEVEL 控制（默认 WARNING）
    log_level = os.environ.get("LOG_LEVEL", "WARNING").strip().lower()
    access_log = os.environ.get("ACCESS_LOG", "0").strip().lower() in ("1", "true", "yes", "on")
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        reload=False,
        access_log=access_log,
        log_level=log_level,
    )
